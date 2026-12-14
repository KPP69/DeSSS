//! Strategy 1 (`spread`) rate-budget, transient-pause, and 3-strike symbol
//! cooldown state (memory only, restart resets).
//!
//! Strictly scoped to `spread` opening/adding paths and NEVER blocks
//! holding-period `rescue` or `reduce_only` position closes.

use std::collections::{HashMap, VecDeque};

/// Sliding window for per-exchange active order budget (60 seconds).
pub const ORDER_BUDGET_WINDOW_MS: i64 = 60_000;
/// Transient pause duration on HTTP 429 rate-limit or margin rejection (10 seconds).
pub const TRANSIENT_PAUSE_MS: i64 = 10_000;
/// Consecutive miss / single-leg-rescue rounds before triggering symbol cooldown.
pub const COOLDOWN_STRIKE_THRESHOLD: u32 = 3;

/// Per-exchange sliding 60-second order budget (capability-driven via `Venue`).
pub fn exchange_order_limit(exchange_id: &str) -> usize {
    crate::venues::by_id(exchange_id)
        .map(|v| v.order_rate_limit_per_min())
        .unwrap_or(60)
}

/// True if an order error indicates exchange HTTP 429 / 418 / 405 rate throttling.
pub fn is_rate_limit_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("429")
        || lower.contains("http 418")
        || lower.contains("rate limit")
        || lower.contains("rate_limit")
        || lower.contains("ratelimit")
        || lower.contains("too many requests")
        || err.contains("请求过于频繁")
        || err.contains("限流")
        || err.contains("频率超限")
}

/// True if an order error indicates insufficient margin / collateral
/// (Hyperliquid `PerpMargin`, code `-2019`, Lighter `not enough margin`).
/// Deliberately excludes generic `"margin"` config errors (e.g. `"invalid margin mode"`)
/// so permanent configuration failures still trip `max_consecutive_failures`.
pub fn is_margin_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("-2019")
        || lower.contains("insufficient margin")
        || lower.contains("insufficient balance")
        || lower.contains("insufficient available")
        || lower.contains("not enough margin")
        || lower.contains("insufficient collateral")
        || lower.contains("margin is insufficient")
        || lower.contains("exceeds available margin")
        || err.contains("保证金不足")
        || err.contains("余额不足")
        || err.contains("可用保证金不足")
}

/// True if an order error is a symbol-specific exchange restriction rather than
/// an account/system outage (Hyperliquid `Oracle` / `OpenInterestCap` /
/// `MinTradeNtl` / `PerpMaxPosition`, Lighter `21753` / `21638` /
/// `min_base_amount` / `min_quote_amount`, code `-4164`).
/// In Auto mode (when `cooldown_sec > 0`), isolates & cools down only that
/// symbol for `cooldown_sec` seconds instead of halting the entire strategy.
pub fn is_symbol_limit_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("order price too far from oracle")
        || lower.contains("open interest")
        || lower.contains("order must have minimum value")
        || lower.contains("exceed margin tier limit")
        || lower.contains("no liquidity available for market order")
        || lower.contains("21753")
        || lower.contains("21638")
        || lower.contains("too far from the index price")
        || lower.contains("min_base_amount")
        || lower.contains("min_quote_amount")
        || lower.contains("-4164")
        || lower.contains("notional must be no smaller than")
        || err.contains("订单名义价值低于")
}

#[derive(Debug, Default)]
pub struct SpreadGuard {
    /// Sliding 60s timestamps of orders sent per `exchange_id`.
    sends: HashMap<String, VecDeque<i64>>,
    /// Exchange-wide 429 pause expiry (`exchange_id -> until_ms`).
    rate_limit_until: HashMap<String, i64>,
    /// Account-scoped margin-rejection pause expiry (`account_id -> until_ms`).
    /// Blocks opening/adding only; never blocks `reduce_only` closes.
    margin_pause_until: HashMap<String, i64>,
    /// Consecutive zero-fill / single-leg-rescue strikes per `(inst_id, symbol)`.
    strikes: HashMap<(String, String), u32>,
    /// Per-symbol cooldown expiry after reaching `COOLDOWN_STRIKE_THRESHOLD`.
    symbol_cooldown_until: HashMap<(String, String), i64>,
    /// Last book frame timestamp (`max(book_a.ts, book_b.ts)`) when an order
    /// pair was sent for `(inst_id, pair_key)`, preventing stale-book refires
    /// without blocking other symbols in Auto mode.
    last_send_book_ts: HashMap<(String, String), i64>,
}

impl SpreadGuard {
    fn prune_window(q: &mut VecDeque<i64>, now_ms: i64) {
        while let Some(&front) = q.front() {
            if now_ms.saturating_sub(front) >= ORDER_BUDGET_WINDOW_MS {
                q.pop_front();
            } else {
                break;
            }
        }
    }

    /// Record one order send against `exchange_id`'s sliding 60s window.
    pub fn record_send(&mut self, exchange_id: &str, now_ms: i64) {
        let q = self.sends.entry(exchange_id.to_string()).or_default();
        Self::prune_window(q, now_ms);
        q.push_back(now_ms);
    }

    /// Current order count in the last 60s and configured limit for `exchange_id`.
    pub fn budget_usage(&mut self, exchange_id: &str, now_ms: i64) -> (usize, usize) {
        let limit = exchange_order_limit(exchange_id);
        let q = self.sends.entry(exchange_id.to_string()).or_default();
        Self::prune_window(q, now_ms);
        (q.len(), limit)
    }

    /// Pause `exchange_id` for 10s after an HTTP 429 rate-limit response.
    pub fn pause_rate_limit(&mut self, exchange_id: &str, now_ms: i64) {
        let until = now_ms + TRANSIENT_PAUSE_MS;
        let entry = self
            .rate_limit_until
            .entry(exchange_id.to_string())
            .or_insert(0);
        if until > *entry {
            *entry = until;
        }
    }

    /// Pause opening/adding on `account_id` for 10s after a margin rejection.
    pub fn pause_margin(&mut self, account_id: &str, now_ms: i64) {
        let until = now_ms + TRANSIENT_PAUSE_MS;
        let entry = self
            .margin_pause_until
            .entry(account_id.to_string())
            .or_insert(0);
        if until > *entry {
            *entry = until;
        }
    }

    /// Remaining ms if `exchange_id` is currently in a 429 pause.
    pub fn rate_limit_remaining_ms(&self, exchange_id: &str, now_ms: i64) -> Option<i64> {
        self.rate_limit_until
            .get(exchange_id)
            .copied()
            .filter(|&until| until > now_ms)
            .map(|until| until - now_ms)
    }

    /// Remaining ms if `account_id` is currently in a margin-shortfall pause.
    pub fn margin_pause_remaining_ms(&self, account_id: &str, now_ms: i64) -> Option<i64> {
        self.margin_pause_until
            .get(account_id)
            .copied()
            .filter(|&until| until > now_ms)
            .map(|until| until - now_ms)
    }

    /// Record a miss (zero-fill on both legs) or single-leg rescue strike for
    /// `(inst_id, symbol)`. When strikes reach `COOLDOWN_STRIKE_THRESHOLD` (3)
    /// and `cooldown_sec > 0`, sets cooldown for `cooldown_sec` seconds, resets
    /// the strike counter to 0, and returns `Some(cooldown_ms)`.
    pub fn record_miss_or_rescue(
        &mut self,
        inst_id: &str,
        symbol: &str,
        cooldown_sec: f64,
        now_ms: i64,
    ) -> Option<i64> {
        if !cooldown_sec.is_finite() || cooldown_sec <= 0.0 {
            return None;
        }
        let key = (inst_id.to_string(), symbol.to_string());
        let count = self.strikes.entry(key.clone()).or_insert(0);
        *count = count.saturating_add(1);
        if *count >= COOLDOWN_STRIKE_THRESHOLD {
            *count = 0;
            let duration_ms = (cooldown_sec * 1000.0).round() as i64;
            if duration_ms > 0 {
                self.symbol_cooldown_until
                    .insert(key, now_ms + duration_ms);
                return Some(duration_ms);
            }
        }
        None
    }

    /// Explicitly pause `(inst_id, symbol)` for `duration_ms` (e.g. Auto-mode
    /// `cooldown_sec` isolation on a symbol-level exchange restriction).
    pub fn pause_symbol(&mut self, inst_id: &str, symbol: &str, duration_ms: i64, now_ms: i64) {
        if duration_ms <= 0 {
            return;
        }
        let key = (inst_id.to_string(), symbol.to_string());
        let until = now_ms + duration_ms;
        let entry = self.symbol_cooldown_until.entry(key).or_insert(0);
        if until > *entry {
            *entry = until;
        }
    }

    /// Reset consecutive miss/rescue strikes after a clean two-leg fill.
    pub fn reset_strikes(&mut self, inst_id: &str, symbol: &str) {
        self.strikes
            .remove(&(inst_id.to_string(), symbol.to_string()));
    }

    /// Remaining ms if `(inst_id, symbol)` is currently in 3-strike cooldown.
    pub fn symbol_cooldown_remaining_ms(
        &self,
        inst_id: &str,
        symbol: &str,
        now_ms: i64,
    ) -> Option<i64> {
        self.symbol_cooldown_until
            .get(&(inst_id.to_string(), symbol.to_string()))
            .copied()
            .filter(|&until| until > now_ms)
            .map(|until| until - now_ms)
    }

    /// Record the book frame timestamp when an order pair is sent for `(inst_id, pair_key)`.
    pub fn record_send_book_ts(&mut self, inst_id: &str, pair_key: &str, book_ts: i64) {
        self.last_send_book_ts
            .insert((inst_id.to_string(), pair_key.to_string()), book_ts);
    }

    /// Last sent book frame timestamp for `(inst_id, pair_key)`.
    pub fn last_send_book_ts(&self, inst_id: &str, pair_key: &str) -> Option<i64> {
        self.last_send_book_ts
            .get(&(inst_id.to_string(), pair_key.to_string()))
            .copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliding_window_enforces_limit_and_expires_after_60s() {
        let mut g = SpreadGuard::default();
        let t0 = 100_000;
        for i in 0..30 {
            let (used, limit) = g.budget_usage("lighter", t0 + i);
            assert!(used < limit);
            g.record_send("lighter", t0 + i);
        }
        let (used, limit) = g.budget_usage("lighter", t0 + 1_000);
        assert_eq!(used, limit);
        // Hyperliquid has an independent 120/min budget.
        let (hl_used, hl_limit) = g.budget_usage("hyperliquid", t0 + 1_000);
        assert!(hl_used < hl_limit);
        // After 60s from the first send, budget re-opens.
        let (after_used, after_limit) = g.budget_usage("lighter", t0 + 60_000);
        assert!(after_used < after_limit);
    }

    #[test]
    fn three_strikes_trigger_cooldown_and_clean_fill_resets() {
        let mut g = SpreadGuard::default();
        let t0 = 10_000;
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, t0), None);
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, t0 + 100), None);
        // Clean fill resets strikes back to 0.
        g.reset_strikes("s1", "BTC");
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, t0 + 200), None);
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, t0 + 300), None);
        // Third consecutive strike triggers 10s cooldown.
        assert_eq!(
            g.record_miss_or_rescue("s1", "BTC", 10.0, t0 + 400),
            Some(10_000)
        );
        assert_eq!(
            g.symbol_cooldown_remaining_ms("s1", "BTC", t0 + 2_400),
            Some(8_000)
        );
        // Other symbol is unaffected (auto mode can immediately trade ETH).
        assert_eq!(g.symbol_cooldown_remaining_ms("s1", "ETH", t0 + 2_400), None);
        // Expires cleanly at +10s.
        assert_eq!(g.symbol_cooldown_remaining_ms("s1", "BTC", t0 + 10_400), None);
    }

    #[test]
    fn error_classifiers_detect_429_and_margin() {
        assert!(is_rate_limit_error("HTTP 429 Too Many Requests"));
        assert!(is_rate_limit_error("exchange rate_limit exceeded"));
        assert!(is_margin_error("Insufficient margin to open position"));
        assert!(is_margin_error("账户可用保证金不足"));
        assert!(!is_rate_limit_error("invalid signature"));
        assert!(!is_margin_error("invalid margin mode: cross not supported"));
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{
        exchange_order_limit, is_margin_error, is_symbol_limit_error, SpreadGuard,
        ORDER_BUDGET_WINDOW_MS,
    };

    proptest! {
        #[test]
        fn prop_spread_guard_60s_sliding_budget_and_recovery(
            ex in prop_oneof![
                Just("hyperliquid"),
                Just("entropy"),
                Just("lighter"),
                Just("lighter_robinhood"),
                Just("ondoperps"),
                Just("arcus"),
            ],
            offsets in proptest::collection::vec(0i64..59_999, 1..40),
        ) {
            let mut g = SpreadGuard::default();
            let base = 1_000_000i64;
            let mut sorted = offsets;
            sorted.sort_unstable();
            for &off in &sorted {
                g.record_send(ex, base + off);
            }
            let max_ts = base + *sorted.last().unwrap();
            let (used, limit) = g.budget_usage(ex, max_ts);
            prop_assert_eq!(used, sorted.len());
            prop_assert_eq!(limit, exchange_order_limit(ex));
            let other = if ex == "lighter" { "hyperliquid" } else { "lighter" };
            prop_assert_eq!(g.budget_usage(other, max_ts).0, 0);
            prop_assert_eq!(g.budget_usage(ex, max_ts + ORDER_BUDGET_WINDOW_MS).0, 0);
        }

        #[test]
        fn prop_spread_guard_three_strike_cooldown_and_symbol_isolation(
            cooldown_sec in 1.0f64..120.0,
            now in 100_000i64..10_000_000,
        ) {
            let mut g = SpreadGuard::default();
            for i in 0..5 {
                prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", 0.0, now + i), None);
            }
            prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now), None);
            prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 10), None);
            prop_assert_eq!(g.symbol_cooldown_remaining_ms("s1", "BTC", now + 20), None);
            g.reset_strikes("s1", "BTC");
            prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 30), None);
            prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 40), None);
            let expected_ms = (cooldown_sec * 1000.0).round() as i64;
            prop_assert_eq!(
                g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 50),
                Some(expected_ms)
            );
            prop_assert_eq!(
                g.symbol_cooldown_remaining_ms("s1", "BTC", now + 50),
                Some(expected_ms)
            );
            prop_assert_eq!(g.symbol_cooldown_remaining_ms("s1", "ETH", now + 50), None);
            prop_assert_eq!(
                g.symbol_cooldown_remaining_ms("s1", "BTC", now + 50 + expected_ms),
                None
            );
        }

        #[test]
        fn prop_spread_guard_margin_error_never_misclassifies_config_errors(
            config_err in prop_oneof![
                Just("invalid margin mode"),
                Just("cross margin not supported for this asset"),
                Just("failed to update isolated margin leverage"),
                Just("margin tier mismatch"),
            ],
            shortfall_err in prop_oneof![
                Just("Insufficient margin to open position"),
                Just("HTTP 400: insufficient balance"),
                Just("not enough margin available"),
                Just("账户保证金不足"),
                Just("余额不足"),
            ],
        ) {
            prop_assert!(!is_margin_error(config_err), "config error misclassified: {config_err}");
            prop_assert!(is_margin_error(shortfall_err), "real shortfall missed: {shortfall_err}");
        }

        #[test]
        fn prop_spread_guard_last_send_book_ts_isolated_across_pairs(
            ts_a in 1_000i64..10_000_000,
            ts_b in 1_000i64..10_000_000,
        ) {
            let mut g = SpreadGuard::default();
            g.record_send_book_ts("auto-1", "hl|BTC|ent|io:BTC", ts_a);
            prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|BTC|ent|io:BTC"), Some(ts_a));
            prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|ETH|ent|io:ETH"), None);
            g.record_send_book_ts("auto-1", "hl|ETH|ent|io:ETH", ts_b);
            prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|BTC|ent|io:BTC"), Some(ts_a));
            prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|ETH|ent|io:ETH"), Some(ts_b));
        }

        #[test]
        fn prop_symbol_limit_error_classifier(
            sym_err in prop_oneof![
                Just("Order price too far from oracle."),
                Just("Order would increase open interest while open interest is capped."),
                Just("Order must have minimum value of $10."),
                Just("21753: order price is too far from the index price"),
                Just("21638: order book is frozen"),
                Just("-4164: Order's notional must be no smaller than 5"),
            ],
            hard_err in prop_oneof![
                Just("Invalid signature"),
                Just("21108: invalid PublicKey"),
                Just("HTTP 502 Bad Gateway"),
                Just("AuthenticationError"),
            ],
        ) {
            prop_assert!(is_symbol_limit_error(sym_err), "missed symbol limit: {sym_err}");
            prop_assert!(!is_symbol_limit_error(hard_err), "misclassified hard err: {hard_err}");
        }
    }
}
