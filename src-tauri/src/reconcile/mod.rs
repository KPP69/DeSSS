//! Unified Reconciliation Center (`reconcile/`).
//!
//! Consolidates all 4 reconciliation tiers under a single module with strictly
//! unidirectional dependencies (`reconcile` -> `core` / `bus` / `store` / `market::sync` / `venues`):
//! 1. **Post-action immediate reconcile**: WS-notified short poll (`0.3s → 0.5s → 0.8s → 1.2s`)
//!    for single-order settlement + dual-leg authoritative REST position check (`NaN`-safe).
//! 2. **WS push reconcile**: post-fill 5s grace tracking & deduped fill accounting.
//! 3. **Healthy private-WS unified fallback (20s)**: reconciles balances + positions +
//!    open orders + unresolved orders (`> 3s`) in one cycle per connected account.
//! 4. **Degraded/disconnected private-WS takeover (1s; Lighter 1.05s)**: polls balances +
//!    positions every tick and reconciles open orders + unresolved orders every 5 ticks (~5s).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::bus::{AppEvent, EventBus};
use crate::core::error::{VenueError, UNKNOWN_OID};
use crate::core::types::{LivePosition, OrderInfo, OrderStatus, TradeInfo};
use crate::market::sync::SyncManager;
use crate::store::orders::OrderStore;
use crate::venues::ExchangeAdapter;

/// Post-fill reconciliation grace window, in milliseconds (5s).
pub const RECONCILE_GRACE_MS: i64 = 5_000;

/// Healthy private-WS periodic unified reconciliation cadence (20s):
/// reconciles balance + positions + open orders + unresolved orders together.
pub const HEALTHY_RECONCILE_INTERVAL: Duration = Duration::from_secs(20);

/// When private WS is degraded/disconnected (1s / Lighter 1.05s polling),
/// also reconcile open orders + unresolved orders every N ticks (~5s).
pub const DEGRADED_ORDERS_EVERY_N_TICKS: u32 = 5;

/// Per-account monotonic snapshot watermark tracker.
///
/// Rejects out-of-order / stale snapshots (`ts_ms < last_accepted_ts_ms`) while
/// accepting newer or equal timestamps (`ts_ms >= last_accepted_ts_ms`), and
/// resets cleanly when an account is removed.
pub struct SyncWatermark {
    watermarks: Mutex<HashMap<String, i64>>,
}

impl SyncWatermark {
    pub fn new() -> Self {
        Self {
            watermarks: Mutex::new(HashMap::new()),
        }
    }

    /// Record and validate an incoming snapshot timestamp for `account_id`.
    /// Returns `true` and advances the watermark when `ts_ms >= last_accepted`
    /// (or on the first snapshot for `account_id`); returns `false` without
    /// mutating state when `ts_ms < last_accepted`.
    pub fn accept_snapshot(&self, account_id: &str, ts_ms: i64) -> bool {
        let mut map = crate::core::util::lock_recover(&self.watermarks);
        if let Some(&last) = map.get(account_id) {
            if ts_ms < last {
                return false;
            }
        }
        map.insert(account_id.to_string(), ts_ms);
        true
    }

    /// Return the highest accepted snapshot timestamp for `account_id`, if any.
    pub fn last_accepted(&self, account_id: &str) -> Option<i64> {
        crate::core::util::lock_recover(&self.watermarks)
            .get(account_id)
            .copied()
    }

    /// Clear the watermark for `account_id` (e.g. on disconnect / account removal)
    /// so a future reconnect starts cleanly without stale watermark residue.
    pub fn remove_account(&self, account_id: &str) {
        crate::core::util::lock_recover(&self.watermarks).remove(account_id);
    }

    /// Clear all tracked account watermarks.
    pub fn clear(&self) {
        crate::core::util::lock_recover(&self.watermarks).clear();
    }
}

impl Default for SyncWatermark {
    fn default() -> Self {
        Self::new()
    }
}

/// Tracks per-account monotonic post-fill grace windows and snapshot watermarks
/// so stale REST/WS snapshots never overwrite newer account state.
pub struct ReconcileState {
    last_fill_at: Mutex<HashMap<String, Instant>>,
    watermark: SyncWatermark,
}

impl ReconcileState {
    pub fn new() -> Self {
        Self {
            last_fill_at: Mutex::new(HashMap::new()),
            watermark: SyncWatermark::new(),
        }
    }

    /// Accept a snapshot for `account_id` iff `ts_ms >= last_accepted_ts_ms`.
    pub fn accept_snapshot(&self, account_id: &str, ts_ms: i64) -> bool {
        self.watermark.accept_snapshot(account_id, ts_ms)
    }

    /// Return the latest accepted snapshot timestamp for `account_id`.
    pub fn last_snapshot_ts(&self, account_id: &str) -> Option<i64> {
        self.watermark.last_accepted(account_id)
    }

    /// Access the underlying `SyncWatermark` tracker.
    pub fn watermark(&self) -> &SyncWatermark {
        &self.watermark
    }

    /// Remove all reconciliation tracking (grace window + snapshot watermark)
    /// for `account_id` so re-connecting starts from a clean slate.
    pub fn remove_account(&self, account_id: &str) {
        crate::core::util::lock_recover(&self.last_fill_at).remove(account_id);
        self.watermark.remove_account(account_id);
    }

    pub fn note_fill(&self, account_id: &str) {
        self.note_fill_at(account_id, Instant::now());
    }

    pub fn note_fill_at(&self, account_id: &str, now: Instant) {
        crate::core::util::lock_recover(&self.last_fill_at).insert(account_id.to_string(), now);
    }

    pub fn in_grace(&self, account_id: &str) -> bool {
        self.in_grace_at(account_id, Instant::now())
    }

    pub fn in_grace_at(&self, account_id: &str, now: Instant) -> bool {
        self.grace_remaining_ms_at(account_id, now) > 0
    }

    pub fn grace_remaining_ms(&self, account_id: &str) -> i64 {
        self.grace_remaining_ms_at(account_id, Instant::now())
    }

    pub fn grace_remaining_ms_at(&self, account_id: &str, now: Instant) -> i64 {
        let last = self
            .last_fill_at
            .lock()
            .map(|m| m.get(account_id).copied())
            .unwrap_or(None);
        let grace = Duration::from_millis(RECONCILE_GRACE_MS as u64);
        match last {
            Some(t) => {
                let elapsed = now.saturating_duration_since(t);
                grace.saturating_sub(elapsed).as_millis() as i64
            }
            None => 0,
        }
    }
}

impl Default for ReconcileState {
    fn default() -> Self {
        Self::new()
    }
}

fn log_reconcile(bus: &EventBus, level: &str, message: String) {
    bus.log(level, "委托", message);
}

/// Pure settlement predicate for post-submit confirmation:
/// - `ioc` / `market` orders settle only on a terminal status.
/// - `post_only` / `limit` orders settle on `Open` OR any terminal status.
pub fn order_is_settled(status: &OrderStatus, is_resting_order: bool) -> bool {
    status.is_terminal() || (is_resting_order && *status == OrderStatus::Open)
}

/// Authoritative order state query by `0x…` cloid, numeric oid, or string id.
pub async fn query_order_latest(
    adapter: &dyn ExchangeAdapter,
    info: &OrderInfo,
) -> Result<OrderInfo, VenueError> {
    if !info.client_order_id.is_empty() && info.client_order_id.starts_with("0x") {
        adapter
            .query_order_by_cloid(&info.account_id, &info.client_order_id)
            .await
    } else if let Ok(oid) = info.order_id.parse::<u64>() {
        adapter.query_order_by_oid(&info.account_id, oid).await
    } else if let Ok(oid) = info.client_order_id.parse::<u64>() {
        adapter.query_order_by_oid(&info.account_id, oid).await
    } else if !info.client_order_id.is_empty() {
        adapter
            .query_order_by_cloid(&info.account_id, &info.client_order_id)
            .await
    } else if !info.order_id.is_empty() {
        adapter
            .query_order_by_cloid(&info.account_id, &info.order_id)
            .await
    } else {
        Err(VenueError::rejected(
            "该订单没有可用的订单号，无法查询最新状态".to_string(),
        ))
    }
}

/// Single deduped fill-accounting entry point: applies only positive fill deltas
/// to `SyncManager` and publishes the updated `AccountLive`.
#[allow(clippy::too_many_arguments)]
pub fn apply_cum_fill_deduped(
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    account_id: &str,
    order_key: &str,
    symbol: &str,
    side: &str,
    cum_qty: f64,
    fill_price: f64,
    fill_ts: Instant,
) {
    let delta = orders.note_applied_cum_fill(account_id, order_key, cum_qty);
    if delta > 0.0 {
        if let Ok(oid_num) = order_key.parse::<u64>() {
            orders.note_applied_fill(account_id, oid_num, delta, 0);
        }
        if orders.fill_fresh(account_id, fill_ts) {
            if let Some(sync_mgr) = sync {
                if let Some(live) =
                    sync_mgr.apply_fill(account_id, symbol, side, delta, fill_price)
                {
                    bus.publish(AppEvent::AccountLive(live));
                }
            }
        }
    }
}

/// Persist a deterministic synthetic fill (`local:{order_key}`) when an exchange
/// confirms a fill synchronously or without returning real trade fills.
pub(crate) fn record_synthetic_fill_for(
    orders: &OrderStore,
    info: &OrderInfo,
    order_key: &str,
    side: &str,
    filled_qty: f64,
    fill_px: f64,
    ts: i64,
) {
    if filled_qty <= 0.0 {
        return;
    }
    orders.record_synthetic_fill(
        &info.client_order_id,
        TradeInfo {
            trade_id: format!("local:{order_key}"),
            exchange_id: info.exchange_id.clone(),
            order_id: info.order_id.clone(),
            client_order_id: info.client_order_id.clone(),
            account_id: info.account_id.clone(),
            symbol: info.symbol.clone(),
            side: side.to_string(),
            price: fill_px,
            quantity: filled_qty,
            fee: None,
            fee_currency: None,
            timestamp: ts,
        },
    );
}

/// Record a newly discovered positive fill delta (`delta > 0.0`) once:
/// tries authoritative `query_fills`, falls back to a deterministic synthetic
/// fill (`local:{order_key}`), applies deduped position delta, and wakes
/// post-grace REST sync once.
#[allow(clippy::too_many_arguments)]
async fn record_fill_delta_and_wake(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    info: &OrderInfo,
    merged: &OrderInfo,
    query_at: Instant,
) {
    let mut recorded_real = false;
    if let Ok(fills) = adapter
        .query_fills(&info.account_id, &info.client_order_id)
        .await
    {
        if !fills.is_empty() {
            orders.record_fills(&info.client_order_id, fills);
            recorded_real = true;
        }
    }
    let fill_side = if !merged.side.is_empty() {
        merged.side.as_str()
    } else {
        info.side.as_str()
    };
    let order_key = if !merged.order_id.is_empty() {
        merged.order_id.as_str()
    } else {
        info.client_order_id.as_str()
    };
    let fill_px = merged.average_fill_price.or(merged.price).unwrap_or(0.0);
    if !recorded_real {
        record_synthetic_fill_for(
            orders,
            merged,
            order_key,
            fill_side,
            merged.filled_quantity,
            fill_px,
            crate::core::util::now_ms(),
        );
    }
    apply_cum_fill_deduped(
        orders,
        sync,
        bus,
        &info.account_id,
        order_key,
        &info.symbol,
        fill_side,
        merged.filled_quantity,
        fill_px,
        query_at,
    );
    adapter.wake_sync();
}

/// Reconcile a single order against the exchange, recording real or synthetic
/// fills, applying deduped position delta, and waking post-grace REST sync.
/// Unified closed-loop order outcome log for all 6 venues (sync, WS-confirmed,
/// short-poll-confirmed, or background-reconciled). Uses `Decimal` normalization
/// so fill quantities and prices never show IEEE 754 float tails.
pub(crate) fn log_order_outcome(bus: &EventBus, transport: &str, info: &OrderInfo) {
    let tag = bus.account_tag_with_exchange(&info.account_id, &info.exchange_id);
    let side = if info.side == "buy" { "买入" } else { "卖出" };
    let order_key = if !info.order_id.is_empty() {
        info.order_id.as_str()
    } else {
        info.client_order_id.as_str()
    };
    let sid = crate::core::util::short_id(order_key);
    let fmt_dec = |v: f64| crate::core::precision::to_decimal(v).normalize();
    let px = info.average_fill_price.or(info.price).unwrap_or(0.0);
    match info.status {
        OrderStatus::Filled => {
            let filled = if info.filled_quantity > 0.0 {
                info.filled_quantity
            } else {
                info.quantity
            };
            log_reconcile(
                bus,
                "info",
                format!(
                    "{transport} {tag} {} [已成交] {side} {} @ {}（{sid}）",
                    info.symbol,
                    fmt_dec(filled),
                    fmt_dec(px),
                ),
            );
        }
        OrderStatus::Canceled | OrderStatus::Expired if info.filled_quantity > 0.0 => {
            log_reconcile(
                bus,
                "info",
                format!(
                    "{transport} {tag} {} [部分成交已撤余量] {side} {}/{} @ {}（{sid}）",
                    info.symbol,
                    fmt_dec(info.filled_quantity),
                    fmt_dec(info.quantity),
                    fmt_dec(px),
                ),
            );
        }
        OrderStatus::Canceled | OrderStatus::Expired => {
            log_reconcile(
                bus,
                "info",
                format!(
                    "{transport} {tag} {} [未成交已撤] {side} {}（{sid}）",
                    info.symbol,
                    fmt_dec(info.quantity),
                ),
            );
        }
        OrderStatus::PartiallyFilled => {
            log_reconcile(
                bus,
                "info",
                format!(
                    "{transport} {tag} {} [部分成交] {side} {}/{} @ {}（{sid}）",
                    info.symbol,
                    fmt_dec(info.filled_quantity),
                    fmt_dec(info.quantity),
                    fmt_dec(px),
                ),
            );
        }
        OrderStatus::Open => {
            log_reconcile(
                bus,
                "info",
                format!(
                    "{transport} {tag} {} [已挂单] {side} {} @ {}（{sid}）",
                    info.symbol,
                    fmt_dec(info.quantity),
                    fmt_dec(px),
                ),
            );
        }
        OrderStatus::Rejected => {
            let reason = info.error.as_deref().unwrap_or("交易所拒单");
            log_reconcile(
                bus,
                "warn",
                format!(
                    "{transport} {tag} {} [被拒] {side} {}：{reason}（{sid}）",
                    info.symbol,
                    fmt_dec(info.quantity),
                ),
            );
        }
        OrderStatus::Failed => {
            let reason = info.error.as_deref().unwrap_or("委托失败");
            log_reconcile(
                bus,
                "warn",
                format!(
                    "{transport} {tag} {} [失败] {side} {}：{reason}（{sid}）",
                    info.symbol,
                    fmt_dec(info.quantity),
                ),
            );
        }
        OrderStatus::Submitted | OrderStatus::Unresolved | OrderStatus::Pending => {
            log_reconcile(
                bus,
                "warn",
                format!(
                    "{transport} {tag} {} [待对账] {side} {}（{sid}，已交后台持续核对）",
                    info.symbol,
                    fmt_dec(info.quantity),
                ),
            );
        }
    }
}

pub async fn reconcile_order(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    info: &OrderInfo,
) -> OrderInfo {
    reconcile_order_inner(adapter, orders, sync, bus, info, true).await
}

async fn reconcile_order_inner(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    info: &OrderInfo,
    emit_log: bool,
) -> OrderInfo {
    let prev_filled = orders
        .get(&info.client_order_id)
        .map(|o| o.filled_quantity)
        .unwrap_or(0.0);
    let query_at = Instant::now();
    match query_order_latest(adapter, info).await {
        Ok(queried) => {
            let merged = orders.apply_query(&queried);
            let delta = (merged.filled_quantity - prev_filled).max(0.0);
            if delta > 0.0 {
                record_fill_delta_and_wake(adapter, orders, sync, bus, info, &merged, query_at)
                    .await;
                if emit_log {
                    log_order_outcome(bus, "[REST]", &merged);
                }
            } else if emit_log && merged.status.is_terminal() && merged.status != info.status {
                log_order_outcome(bus, "[REST]", &merged);
            }
            merged
        }
        Err(VenueError::Rejected { msg, .. }) if msg == UNKNOWN_OID => {
            log_reconcile(
                bus,
                "warn",
                format!(
                    "[REST] {} {} 订单 {} 在交易所暂无记录，保持{}",
                    bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    crate::core::util::short_id(&info.client_order_id),
                    info.status.label_zh()
                ),
            );
            orders
                .get(&info.client_order_id)
                .unwrap_or_else(|| info.clone())
        }
        Err(e) => {
            log_reconcile(
                bus,
                "warn",
                format!(
                    "[REST] {} {} 订单 {} 对账查询失败（{e}），保持{}",
                    bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    crate::core::util::short_id(&info.client_order_id),
                    info.status.label_zh()
                ),
            );
            orders
                .get(&info.client_order_id)
                .unwrap_or_else(|| info.clone())
        }
    }
}

/// Immediate post-submit active confirmation (`0.3s → 0.5s → 0.8s → 1.2s`),
/// woken instantly on private-WS order updates via `OrderStore::notifier_for`.
pub async fn confirm_order_after_submit(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    initial: OrderInfo,
    is_resting_order: bool,
) -> OrderInfo {
    let cloid = initial.client_order_id.clone();
    let is_settled = |st: &OrderStatus| order_is_settled(st, is_resting_order);
    if is_settled(&initial.status) {
        return initial;
    }

    #[cfg(test)]
    const DELAYS_MS: [u64; 4] = [20, 30, 40, 50];
    #[cfg(not(test))]
    const DELAYS_MS: [u64; 4] = [300, 500, 800, 1200];

    let notifier = orders.notifier_for(&cloid);
    let mut latest = initial;

    for delay_ms in DELAYS_MS {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(delay_ms);
        loop {
            let notified = notifier.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if let Some(cur) = orders.get(&cloid) {
                latest = cur;
                if is_settled(&latest.status) {
                    adapter.wake_sync();
                    log_order_outcome(bus, "[私有 WS]", &latest);
                    return latest;
                }
            }

            let woke_by_ws = tokio::select! {
                _ = notified => true,
                _ = tokio::time::sleep_until(deadline) => false,
            };

            if let Some(cur) = orders.get(&cloid) {
                latest = cur;
                if is_settled(&latest.status) {
                    adapter.wake_sync();
                    log_order_outcome(bus, "[私有 WS]", &latest);
                    return latest;
                }
            }

            if !woke_by_ws {
                break;
            }
        }

        latest = reconcile_order_inner(adapter, orders, sync, bus, &latest, false).await;
        if is_settled(&latest.status) {
            adapter.wake_sync();
            log_order_outcome(bus, "[REST]", &latest);
            return latest;
        }
    }
    adapter.wake_sync();
    log_order_outcome(bus, "[REST]", &latest);
    latest
}

/// Dual-leg authoritative REST position fetch (`0ms` + `400ms` retry, 3s timeout per leg).
/// Returns `None` (`NaN` sentinel) whenever either leg fails or times out — NEVER treats
/// a failed query as a zero position.
pub async fn fetch_pair_positions_authoritative(
    adapter_a: &Arc<dyn ExchangeAdapter>,
    adapter_b: &Arc<dyn ExchangeAdapter>,
) -> Option<(Vec<LivePosition>, Vec<LivePosition>)> {
    match fetch_pair_positions_authoritative_opt(adapter_a, adapter_b).await {
        Ok((Some(va), Some(vb))) => Some((va, vb)),
        _ => None,
    }
}

/// Dual-leg authoritative REST position fetch preserving `Ok(None)` for unit-test
/// stubs while still returning `Err(reason)` (`NaN` sentinel) on any REST error
/// or timeout (`0ms` + `400ms` retry, 3s timeout per leg).
pub async fn fetch_pair_positions_authoritative_opt(
    adapter_a: &Arc<dyn ExchangeAdapter>,
    adapter_b: &Arc<dyn ExchangeAdapter>,
) -> Result<(Option<Vec<LivePosition>>, Option<Vec<LivePosition>>), String> {
    let mut last_err = String::new();
    for delay in [0u64, 400] {
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        let (pa, pb) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(3), adapter_a.fetch_positions_rest()),
            tokio::time::timeout(Duration::from_secs(3), adapter_b.fetch_positions_rest()),
        );
        match (pa, pb) {
            (Ok(Ok(va)), Ok(Ok(vb))) => return Ok((va, vb)),
            (Ok(Err(e)), _) => last_err = format!("A 腿 REST 查仓失败：{e}"),
            (Err(_), _) => last_err = "A 腿 REST 查仓超时".to_string(),
            (_, Ok(Err(e))) => last_err = format!("B 腿 REST 查仓失败：{e}"),
            (_, Err(_)) => last_err = "B 腿 REST 查仓超时".to_string(),
        }
    }
    Err(last_err)
}

/// Re-query `Unresolved` / `Submitted` orders older than 3s for `account_id`.
/// 5 consecutive `UNKNOWN_OID` responses mark the record `Failed` so the
/// duplicate guard releases cleanly.
pub async fn reconcile_unresolved_for_adapter(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    account_id: &str,
) {
    let now = crate::core::util::now_ms();
    orders.prune_unknown_oid_strikes(now);
    let stale: Vec<OrderInfo> = orders
        .list()
        .into_iter()
        .filter(|o| {
            o.account_id == account_id
                && matches!(o.status, OrderStatus::Unresolved | OrderStatus::Submitted)
                && now - o.updated_at > 3_000
        })
        .collect();
    for record in stale {
        let prev_filled = record.filled_quantity;
        let query_at = Instant::now();
        match query_order_latest(adapter, &record).await {
            Ok(queried)
                if queried.status.is_terminal()
                    || matches!(
                        queried.status,
                        OrderStatus::Open | OrderStatus::PartiallyFilled
                    ) =>
            {
                let merged = orders.apply_query(&queried);
                if queried.status.is_terminal() || queried.status == OrderStatus::Open {
                    orders.clear_unknown_oid(&record.client_order_id);
                }
                let delta = (merged.filled_quantity - prev_filled).max(0.0);
                if delta > 0.0 {
                    record_fill_delta_and_wake(
                        adapter, orders, sync, bus, &record, &merged, query_at,
                    )
                    .await;
                }
                log_order_outcome(bus, "[REST]", &merged);
            }
            Ok(_) => {}
            Err(VenueError::Rejected { msg, .. }) if msg == UNKNOWN_OID => {
                if orders.unknown_oid_strike(&record.client_order_id, now) >= 5 {
                    let mut failed = record.clone();
                    failed.transition(OrderStatus::Failed, now).ok();
                    failed.error = Some("多次查询仍无此单，请人工核对".to_string());
                    orders.insert(failed);
                    orders.clear_unknown_oid(&record.client_order_id);
                    log_reconcile(
                        bus,
                        "warn",
                        format!(
                            "[REST] {} {} [对账失败] 多次查询仍无记录，已标失败（{}）",
                            bus.account_tag_with_exchange(&record.account_id, &record.exchange_id),
                            record.symbol,
                            crate::core::util::short_id(&record.client_order_id),
                        ),
                    );
                }
            }
            Err(_) => {}
        }
    }
}

/// Sync one account's live open orders + unresolved orders against the exchange.
pub async fn sync_open_orders_for_adapter(
    adapter: &dyn ExchangeAdapter,
    orders: &OrderStore,
    sync: Option<&SyncManager>,
    bus: &EventBus,
    account_id: &str,
) -> Result<Vec<OrderInfo>, String> {
    let exchange = adapter
        .get_open_orders(account_id)
        .await
        .map_err(|e| e.to_string())?;
    let (live, missing) = orders.merge_open_orders(account_id, &exchange);
    for record in missing {
        let updated = reconcile_order(adapter, orders, sync, bus, &record).await;
        if updated.status != record.status {
            log_reconcile(
                bus,
                "info",
                format!(
                    "[REST] {} {} 订单 {} 已不在挂单中，状态更新为 {}",
                    bus.account_tag_with_exchange(&record.account_id, &record.exchange_id),
                    record.symbol,
                    crate::core::util::short_id(&record.client_order_id),
                    updated.status.label_zh()
                ),
            );
        }
    }
    reconcile_unresolved_for_adapter(adapter, orders, sync, bus, account_id).await;
    Ok(live)
}

/// Unified per-account REST reconciliation loop (replaces separate 30s/1s account
/// polling + 60s/10s `lib.rs` open-orders loop):
/// - Startup: runs initial `poll_account(false)` + `sync_orders()`.
/// - Healthy private WS: every `HEALTHY_RECONCILE_INTERVAL` (20s), reconciles
///   balance + positions + open orders + unresolved orders in one cycle.
///   Tracks `last_orders_sync` independently so frequent `wake_sync` fills never
///   starve periodic open-order/unresolved reconciliation.
/// - Degraded / disconnected private WS: polls balance + positions every `poll_interval`
///   (`1s`; Lighter `1.05s`), and reconciles open orders + unresolved orders every
///   `DEGRADED_ORDERS_EVERY_N_TICKS` (5 ticks ≈ 5s).
/// - `wake_sync` during 5s post-fill grace: coalesces N fills into 1 post-grace
///   authoritative sync with `force = true` (bypasses short shared wallet caches).
#[allow(clippy::too_many_arguments)]
pub async fn run_account_reconcile_loop<FA, FutA, FO, FutO, H>(
    account_id: &str,
    poll_interval: Duration,
    running: &AtomicBool,
    wake: &tokio::sync::Notify,
    stop: &tokio::sync::Notify,
    last_poll: &Mutex<Option<Instant>>,
    reconcile: &ReconcileState,
    ws_healthy: H,
    mut poll_account: FA,
    mut sync_orders: FO,
) where
    H: Fn() -> bool,
    FA: FnMut(bool) -> FutA,
    FutA: std::future::Future<Output = ()>,
    FO: FnMut() -> FutO,
    FutO: std::future::Future<Output = ()>,
{
    poll_account(false).await;
    sync_orders().await;
    let mut last_orders_sync = Instant::now();
    let mut tick = tokio::time::interval(poll_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    let mut degraded_ticks: u32 = 0;

    while running.load(Ordering::SeqCst) {
        let woken = tokio::select! {
            _ = tick.tick() => false,
            _ = wake.notified() => true,
            _ = stop.notified() => break,
        };
        if !running.load(Ordering::SeqCst) {
            break;
        }
        let healthy = ws_healthy();
        let acct_due = last_poll
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .map(|t| t.elapsed() >= HEALTHY_RECONCILE_INTERVAL)
            .unwrap_or(true);
        let orders_due = last_orders_sync.elapsed() >= HEALTHY_RECONCILE_INTERVAL;
        if !woken && healthy && !acct_due && !orders_due {
            continue;
        }
        if woken {
            loop {
                let grace_ms = reconcile.grace_remaining_ms(account_id);
                if grace_ms <= 0 {
                    break;
                }
                let sleep_dur = Duration::from_millis(grace_ms as u64 + 5);
                tokio::select! {
                    _ = tokio::time::sleep(sleep_dur) => {}
                    _ = stop.notified() => return,
                }
                if !running.load(Ordering::SeqCst) {
                    return;
                }
            }
            let wait = last_poll
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .and_then(|t| poll_interval.checked_sub(t.elapsed()));
            if let Some(d) = wait {
                tokio::select! {
                    _ = tokio::time::sleep(d) => {}
                    _ = stop.notified() => return,
                }
            }
            tokio::select! {
                biased;
                _ = wake.notified() => {}
                _ = std::future::ready(()) => {}
            }
        }
        if !running.load(Ordering::SeqCst) {
            break;
        }
        if woken || !healthy || acct_due {
            poll_account(woken).await;
        }
        if healthy {
            degraded_ticks = 0;
            if orders_due || (!woken && acct_due) {
                sync_orders().await;
                last_orders_sync = Instant::now();
            }
        } else if !woken {
            degraded_ticks = degraded_ticks.wrapping_add(1);
            if degraded_ticks >= DEGRADED_ORDERS_EVERY_N_TICKS {
                degraded_ticks = 0;
                sync_orders().await;
                last_orders_sync = Instant::now();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn grace_window_opens_and_closes() {
        let s = ReconcileState::new();
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        assert!(!s.in_grace_at("a", at(1000)));
        assert_eq!(s.grace_remaining_ms_at("a", at(1000)), 0);
        s.note_fill_at("a", at(1000));
        assert!(s.in_grace_at("a", at(1000)));
        assert!(s.in_grace_at("a", at(5999)));
        assert_eq!(s.grace_remaining_ms_at("a", at(3000)), 3000);
        assert!(!s.in_grace_at("a", at(6000)));
        assert_eq!(s.grace_remaining_ms_at("a", at(6000)), 0);
        s.note_fill_at("a", at(7000));
        assert!(s.in_grace_at("a", at(11000)));
        assert!(!s.in_grace_at("b", at(8000)));
    }

    #[tokio::test(start_paused = true)]
    async fn degraded_loop_polls_account_every_tick_and_orders_every_5_ticks() {
        let running = Arc::new(AtomicBool::new(true));
        let wake = Arc::new(tokio::sync::Notify::new());
        let stop = Arc::new(tokio::sync::Notify::new());
        let last_poll = Arc::new(Mutex::new(None));
        let reconcile = Arc::new(ReconcileState::new());
        let acct_polls = Arc::new(AtomicUsize::new(0));
        let order_syncs = Arc::new(AtomicUsize::new(0));

        let r2 = Arc::clone(&running);
        let w2 = Arc::clone(&wake);
        let s2 = Arc::clone(&stop);
        let lp2 = Arc::clone(&last_poll);
        let rec2 = Arc::clone(&reconcile);
        let ap2 = Arc::clone(&acct_polls);
        let os2 = Arc::clone(&order_syncs);
        let handle = tokio::spawn(async move {
            run_account_reconcile_loop(
                "acc-1",
                Duration::from_millis(12),
                &r2,
                &w2,
                &s2,
                &lp2,
                &rec2,
                || false, // degraded WS
                |force| {
                    let lp = Arc::clone(&lp2);
                    let p = Arc::clone(&ap2);
                    async move {
                        assert!(!force, "periodic degraded tick must pass force=false");
                        *lp.lock().unwrap() = Some(Instant::now());
                        p.fetch_add(1, Ordering::SeqCst);
                    }
                },
                || {
                    let o = Arc::clone(&os2);
                    async move {
                        o.fetch_add(1, Ordering::SeqCst);
                    }
                },
            )
            .await;
        });

        // Allow ~6 ticks (initial + 5 degraded ticks) so orders sync runs twice (initial + 5th tick).
        tokio::task::yield_now().await;
        for _ in 0..6 {
            tokio::time::advance(Duration::from_millis(12)).await;
            tokio::task::yield_now().await;
        }
        running.store(false, Ordering::SeqCst);
        stop.notify_waiters();
        let _ = tokio::time::timeout(Duration::from_millis(200), handle).await;
        let a = acct_polls.load(Ordering::SeqCst);
        let o = order_syncs.load(Ordering::SeqCst);
        assert!(a >= 6, "expected >=6 degraded account polls, got {a}");
        assert!(
            o >= 2 && o < a,
            "expected orders synced on startup + every 5 degraded ticks (got orders={o}, acct={a})"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn wake_sync_passes_force_true_while_regular_ticks_pass_false() {
        let running = Arc::new(AtomicBool::new(true));
        let wake = Arc::new(tokio::sync::Notify::new());
        let stop = Arc::new(tokio::sync::Notify::new());
        let last_poll = Arc::new(Mutex::new(None));
        let reconcile = Arc::new(ReconcileState::new());
        let flags = Arc::new(Mutex::new(Vec::<bool>::new()));

        let r2 = Arc::clone(&running);
        let w2 = Arc::clone(&wake);
        let s2 = Arc::clone(&stop);
        let lp2 = Arc::clone(&last_poll);
        let rec2 = Arc::clone(&reconcile);
        let f2 = Arc::clone(&flags);
        let handle = tokio::spawn(async move {
            run_account_reconcile_loop(
                "acc-force",
                Duration::from_millis(15),
                &r2,
                &w2,
                &s2,
                &lp2,
                &rec2,
                || true, // healthy WS
                |force| {
                    let lp = Arc::clone(&lp2);
                    let fl = Arc::clone(&f2);
                    async move {
                        *lp.lock().unwrap() = Some(Instant::now());
                        fl.lock().unwrap().push(force);
                    }
                },
                || async {},
            )
            .await;
        });

        tokio::task::yield_now().await;
        wake.notify_one();
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(25)).await;
        tokio::task::yield_now().await;
        running.store(false, Ordering::SeqCst);
        stop.notify_waiters();
        let _ = tokio::time::timeout(Duration::from_millis(200), handle).await;
        let seen = flags.lock().unwrap().clone();
        assert_eq!(seen.first().copied(), Some(false), "initial poll must pass force=false");
        assert!(seen.contains(&true), "woken poll must pass force=true, got {seen:?}");
    }

    /// P1-B regression: 6 rapid non-terminal WS frames must NOT burn through
    /// `confirm_order_after_submit`'s 4 delay slots — the REST fallback poll
    /// must still run and observe the terminal `Filled` state.
    #[tokio::test(start_paused = true)]
    async fn confirm_order_survives_rapid_non_terminal_ws_frames() {
        use crate::core::error::{VenueError, VenueResult};
        use crate::venues::ExchangeAdapter;
        use async_trait::async_trait;
        use std::sync::atomic::AtomicUsize;

        struct PollOnceFilled {
            queries: AtomicUsize,
        }
        #[async_trait]
        impl ExchangeAdapter for PollOnceFilled {
            fn id(&self) -> &str { "mock" }
            fn name(&self) -> &str { "Mock" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<crate::core::types::Order>> { Ok(vec![]) }
            async fn place_order(&self, _req: crate::core::types::OrderRequest) -> VenueResult<crate::core::types::Order> {
                Err(VenueError::unsupported("place"))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
            async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
                self.queries.fetch_add(1, Ordering::SeqCst);
                let mut o = OrderInfo {
                    order_id: "oid-1".into(),
                    client_order_id: cloid.into(),
                    exchange_id: "mock".into(),
                    account_id: "acc-1".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    order_type: "ioc".into(),
                    status: OrderStatus::Filled,
                    price: Some(100.0),
                    quantity: 1.0,
                    filled_quantity: 1.0,
                    remaining_quantity: 0.0,
                    average_fill_price: Some(100.0),
                    error: None,
                    trigger_px: None,
                    tpsl: None,
                    origin: "test".into(),
                    created_at: 1000,
                    updated_at: 1001,
                    reduce_only: false,
                    is_position_tpsl: false,
                };
                o.status = OrderStatus::Filled;
                Ok(o)
            }
        }

        let orders = Arc::new(OrderStore::new());
        let sync = Arc::new(SyncManager::new());
        let bus = EventBus::new(16);
        let adapter = Arc::new(PollOnceFilled { queries: AtomicUsize::new(0) });
        let initial = OrderInfo {
            order_id: "".into(),
            client_order_id: "cloid-ws-burst".into(),
            exchange_id: "mock".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status: OrderStatus::Submitted,
            price: Some(100.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "test".into(),
            created_at: 1000,
            updated_at: 1000,
            reduce_only: false,
            is_position_tpsl: false,
        };
        orders.insert(initial.clone());

        // Fire 6 rapid non-terminal updates via OrderStore notifier while confirm_order_after_submit runs.
        let orders_bg = Arc::clone(&orders);
        let init_bg = initial.clone();
        let bg = tokio::spawn(async move {
            for i in 1..=6 {
                tokio::time::sleep(Duration::from_millis(2)).await;
                let mut u = init_bg.clone();
                u.status = OrderStatus::Open;
                u.updated_at = 1000 + i;
                orders_bg.apply_query(&u);
            }
        });

        let final_order = confirm_order_after_submit(
            adapter.as_ref(),
            &orders,
            Some(sync.as_ref()),
            &bus,
            initial,
            false,
        )
        .await;
        let _ = bg.await;
        assert_eq!(final_order.status, OrderStatus::Filled);
        assert!(adapter.queries.load(Ordering::SeqCst) >= 1);
    }

    #[test]
    fn sync_watermark_monotonic_equal_stale_and_reset() {
        let state = ReconcileState::new();
        assert_eq!(state.last_snapshot_ts("acc-a"), None);

        // First snapshot accepted
        assert!(state.accept_snapshot("acc-a", 1_000));
        assert_eq!(state.last_snapshot_ts("acc-a"), Some(1_000));

        // Equal timestamp accepted
        assert!(state.accept_snapshot("acc-a", 1_000));
        assert_eq!(state.last_snapshot_ts("acc-a"), Some(1_000));

        // Newer timestamp accepted
        assert!(state.accept_snapshot("acc-a", 1_500));
        assert_eq!(state.last_snapshot_ts("acc-a"), Some(1_500));

        // Out-of-order / stale timestamp rejected without moving watermark
        assert!(!state.accept_snapshot("acc-a", 1_499));
        assert!(!state.accept_snapshot("acc-a", 0));
        assert_eq!(state.last_snapshot_ts("acc-a"), Some(1_500));

        // Account isolation: acc-b is unaffected by acc-a's watermark
        assert!(state.accept_snapshot("acc-b", 500));
        assert_eq!(state.last_snapshot_ts("acc-b"), Some(500));
        assert_eq!(state.last_snapshot_ts("acc-a"), Some(1_500));

        // Removing acc-a resets its watermark cleanly without affecting acc-b
        state.remove_account("acc-a");
        assert_eq!(state.last_snapshot_ts("acc-a"), None);
        assert!(state.accept_snapshot("acc-a", 200));
        assert_eq!(state.last_snapshot_ts("acc-a"), Some(200));
        assert_eq!(state.last_snapshot_ts("acc-b"), Some(500));
        assert!(!state.accept_snapshot("acc-b", 499));
    }

    mod watermark_props {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn prop_watermark_monotonic_across_arbitrary_sequences(
                seq in proptest::collection::vec(i64::MIN / 2..=i64::MAX / 2, 1..64),
            ) {
                let wm = SyncWatermark::new();
                let mut high_water: Option<i64> = None;
                let mut accepted_history = Vec::new();

                for ts in seq {
                    let expected_accept = match high_water {
                        None => true,
                        Some(last) => ts >= last,
                    };
                    let accepted = wm.accept_snapshot("acc-prop", ts);
                    prop_assert_eq!(accepted, expected_accept);
                    if accepted {
                        if let Some(prev) = accepted_history.last().copied() {
                            prop_assert!(ts >= prev, "accepted timestamps must be non-decreasing");
                        }
                        high_water = Some(ts);
                        accepted_history.push(ts);
                    }
                    prop_assert_eq!(wm.last_accepted("acc-prop"), high_water);
                }
            }

            #[test]
            fn prop_watermark_multi_account_isolation_and_removal(
                ops in proptest::collection::vec(
                    (0u8..4, prop_oneof![Just(true), Just(false)], -1_000_000i64..=1_000_000i64),
                    1..80
                )
            ) {
                let state = ReconcileState::new();
                let mut model: HashMap<String, i64> = HashMap::new();

                for (acct_idx, is_remove, ts) in ops {
                    let acct = format!("acct-{acct_idx}");
                    if is_remove {
                        state.remove_account(&acct);
                        model.remove(&acct);
                        prop_assert_eq!(state.last_snapshot_ts(&acct), None);
                    } else {
                        let expected = model.get(&acct).map(|&last| ts >= last).unwrap_or(true);
                        let actual = state.accept_snapshot(&acct, ts);
                        prop_assert_eq!(actual, expected);
                        if expected {
                            model.insert(acct.clone(), ts);
                        }
                        prop_assert_eq!(state.last_snapshot_ts(&acct), model.get(&acct).copied());
                    }
                }
            }
        }
    }
}
