//! Shared pre-trade readiness gate for both `spread` and `spread_instant`.
//!
//! Ensures streams are subscribed, both books and position snapshots are
//! fresh, both accounts are connected and non-degraded, catalog specs exist,
//! and no in-flight or fresh-unresolved strategy order is pending.

use std::sync::Arc;

use crate::core::types::{AccountLive, OrderBook};
use crate::execution::ExecDeps;

use super::spread::MarketSpec;
use super::{LegRef, StrategyInstance};

/// A book older than this (when connection has no heartbeat) is stale (spec §2.8: 10s).
pub const BOOK_STALE_MS: i64 = 10_000;
/// Maximum allowed timestamp skew between leg A and leg B order books when
/// evaluating a live signal (I-2: prevents chasing stale quotes on a slower venue).
pub const BOOK_SKEW_MAX_MS: i64 = 1_500;

/// Returns `true` when both books are synchronized within `BOOK_SKEW_MAX_MS`
/// (or if either synthetic/test book omits a positive timestamp).
pub(crate) fn books_in_sync(ts_a: i64, ts_b: i64) -> bool {
    ts_a <= 0 || ts_b <= 0 || (ts_a - ts_b).abs() <= BOOK_SKEW_MAX_MS
}
/// A WS-backed position snapshot older than this is stale (HL/Entropy WS).
pub const POSITION_STALE_MS: i64 = 5_000;
/// A REST-polled position snapshot older than this is stale (Arcus/Lighter/AsterDEX 10s poll).
pub const REST_POSITION_STALE_MS: i64 = 25_000;
/// Fresh Unresolved orders younger than this block new strategy fires.
pub const UNRESOLVED_GATE_MS: i64 = 60_000;

pub fn position_stale_ms(exchange_id: &str) -> i64 {
    let has_ws = crate::venues::all()
        .iter()
        .find(|v| v.id() == exchange_id)
        .map(|v| v.capabilities().account_ws)
        .unwrap_or(false);
    if has_ws {
        POSITION_STALE_MS
    } else {
        REST_POSITION_STALE_MS
    }
}

fn book_is_fresh(exec: &ExecDeps, leg: &LegRef, book: &OrderBook, now: i64) -> bool {
    if now - book.ts <= BOOK_STALE_MS {
        return true;
    }
    exec.streams
        .last_update_at(&(leg.exchange_id.clone(), leg.symbol.clone()))
        .map(|alive| now - alive <= BOOK_STALE_MS)
        .unwrap_or(false)
}

/// Verified inputs for one strategy evaluation round.
pub struct ReadyContext {
    pub book_a: Arc<OrderBook>,
    pub book_b: Arc<OrderBook>,
    pub live_a: AccountLive,
    pub live_b: AccountLive,
    pub spec_a: MarketSpec,
    pub spec_b: MarketSpec,
}

/// Outcome of the shared readiness check.
pub enum ReadyResult {
    Ready(Box<ReadyContext>),
    RecordOnly {
        book_a: Arc<OrderBook>,
        book_b: Arc<OrderBook>,
    },
    Skip(String),
}

pub fn find_book(exec: &ExecDeps, leg: &LegRef) -> Option<Arc<OrderBook>> {
    exec.bus.get_book(&leg.exchange_id, &leg.symbol)
}

pub fn live_of(exec: &ExecDeps, account_id: &str) -> Option<AccountLive> {
    exec.sync.get_live(account_id)
}

/// Signed net position of one symbol in a live snapshot (long +, short -).
pub fn net_qty(live: &AccountLive, symbol: &str) -> f64 {
    live.positions
        .iter()
        .find(|p| p.symbol == symbol)
        .map(|p| if p.side == "short" { -p.qty } else { p.qty })
        .unwrap_or(0.0)
}

pub fn spec_for(exec: &ExecDeps, leg: &LegRef) -> Option<MarketSpec> {
    let ins = exec.catalog.get_exact(&leg.exchange_id, &leg.symbol)?;
    let step = ins.step_size.filter(|s| *s > 0.0)?;
    Some(MarketSpec {
        tick_size: ins.tick_size.unwrap_or(0.0),
        step_size: step,
        min_notional: ins.min_notional,
    })
}

/// True while this instance has a non-terminal, non-trigger order in flight (O(1) scan).
pub fn has_inflight_order(exec: &ExecDeps, inst_id: &str) -> bool {
    let origin = format!("strategy:{inst_id}");
    exec.orders.has_active_for_origin(&origin)
}

/// First Unresolved strategy order younger than 60s, with its age in seconds.
pub fn fresh_unresolved(exec: &ExecDeps, inst_id: &str, now: i64) -> Option<(String, u64)> {
    let origin = format!("strategy:{inst_id}");
    exec.orders
        .fresh_unresolved_for_origin(&origin, now, UNRESOLVED_GATE_MS)
}

/// Unified readiness gate used by both `spread` and `spread_instant`.
/// When `last_trade_ts` is `Some(ts)`, both books must have a strictly
/// newer timestamp (`book.ts > ts`) to prevent double-firing on the
/// same pre-trade book frame.
pub fn check_ready(
    exec: &ExecDeps,
    inst: &StrategyInstance,
    now: i64,
    last_trade_ts: Option<i64>,
) -> ReadyResult {
    let owner = format!("strategy:{}", inst.id);
    let book_a_opt = find_book(exec, &inst.leg_a);
    let book_b_opt = find_book(exec, &inst.leg_b);
    let mut missing = Vec::new();
    if book_a_opt
        .as_ref()
        .map(|b| book_is_fresh(exec, &inst.leg_a, b, now))
        != Some(true)
    {
        missing.push((inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone()));
    }
    if book_b_opt
        .as_ref()
        .map(|b| book_is_fresh(exec, &inst.leg_b, b, now))
        != Some(true)
    {
        missing.push((inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone()));
    }
    if !missing.is_empty() {
        exec.streams.ensure_wanted_for(&owner, missing);
    }
    let Some(book_a) = book_a_opt else {
        return ReadyResult::Skip("A 腿盘口尚未就绪".to_string());
    };
    let Some(book_b) = book_b_opt else {
        return ReadyResult::Skip("B 腿盘口尚未就绪".to_string());
    };
    if !book_is_fresh(exec, &inst.leg_a, &book_a, now) {
        return ReadyResult::Skip("A 腿盘口陈旧".to_string());
    }
    if !book_is_fresh(exec, &inst.leg_b, &book_b, now) {
        return ReadyResult::Skip("B 腿盘口陈旧".to_string());
    }
    if inst.record_only {
        return ReadyResult::RecordOnly { book_a, book_b };
    }
    if !books_in_sync(book_a.ts, book_b.ts) {
        return ReadyResult::Skip("双腿盘口时间差过大".to_string());
    }
    if let Some(ts) = last_trade_ts {
        if book_a.ts <= ts || book_b.ts <= ts {
            return ReadyResult::Skip("等待成交后的新盘口帧".to_string());
        }
    }

    let Some(live_a) = live_of(exec, &inst.leg_a.account_id) else {
        return ReadyResult::Skip("无法获取 A 腿可用保证金，请确认账户已连接".to_string());
    };
    let Some(live_b) = live_of(exec, &inst.leg_b.account_id) else {
        return ReadyResult::Skip("无法获取 B 腿可用保证金，请确认账户已连接".to_string());
    };
    if live_a.status != "connected" {
        return ReadyResult::Skip(format!("A 腿账户状态 {}", live_a.status));
    }
    if live_b.status != "connected" {
        return ReadyResult::Skip(format!("B 腿账户状态 {}", live_b.status));
    }
    if live_a.degraded {
        return ReadyResult::Skip("A 腿账户数据降级，不开新仓".to_string());
    }
    if live_b.degraded {
        return ReadyResult::Skip("B 腿账户数据降级，不开新仓".to_string());
    }
    if now - live_a.ts > position_stale_ms(&inst.leg_a.exchange_id) {
        return ReadyResult::Skip("A 腿持仓快照陈旧".to_string());
    }
    if now - live_b.ts > position_stale_ms(&inst.leg_b.exchange_id) {
        return ReadyResult::Skip("B 腿持仓快照陈旧".to_string());
    }

    let Some(spec_a) = spec_for(exec, &inst.leg_a) else {
        return ReadyResult::Skip("A 腿品种不在目录中".to_string());
    };
    let Some(spec_b) = spec_for(exec, &inst.leg_b) else {
        return ReadyResult::Skip("B 腿品种不在目录中".to_string());
    };

    if has_inflight_order(exec, &inst.id) {
        return ReadyResult::Skip("有在途策略单，等待成交或撤销".to_string());
    }
    if let Some((cloid, age)) = fresh_unresolved(exec, &inst.id, now) {
        return ReadyResult::Skip(format!("等待未确认订单 {cloid}（已 {age} 秒）"));
    }

    ReadyResult::Ready(Box::new(ReadyContext {
        book_a,
        book_b,
        live_a,
        live_b,
        spec_a,
        spec_b,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::util::now_ms;
    use crate::strategy::testkit;

    fn setup(now: i64) -> (ExecDeps, StrategyInstance) {
        let env = testkit::pair_env(now, testkit::instant_input());
        (env.exec, env.instance)
    }

    #[test]
    fn check_ready_blocks_degraded_and_stale_position_and_record_only() {
        let now = now_ms();
        let (exec, mut inst) = setup(now);
        assert!(matches!(
            check_ready(&exec, &inst, now, None),
            ReadyResult::Ready(_)
        ));
        // Anti-stale-book-after-trade gate: book.ts == last_trade_ts must skip.
        assert!(matches!(
            check_ready(&exec, &inst, now, Some(now)),
            ReadyResult::Skip(_)
        ));
        assert!(matches!(
            check_ready(&exec, &inst, now, Some(now - 1)),
            ReadyResult::Ready(_)
        ));

        // Degraded leg skips.
        exec.sync.live_map().write().unwrap().get_mut("acc-a").unwrap().degraded = true;
        assert!(matches!(
            check_ready(&exec, &inst, now, None),
            ReadyResult::Skip(_)
        ));
        exec.sync.live_map().write().unwrap().get_mut("acc-a").unwrap().degraded = false;

        // Stale position (>3s) skips.
        assert!(matches!(
            check_ready(&exec, &inst, now + POSITION_STALE_MS + 1, None),
            ReadyResult::Skip(_)
        ));

        // Record-only returns RecordOnly even if position is degraded.
        inst.record_only = true;
        assert!(matches!(
            check_ready(&exec, &inst, now, None),
            ReadyResult::RecordOnly { .. }
        ));
    }
}
