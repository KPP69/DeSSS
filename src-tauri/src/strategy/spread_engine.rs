//! Independent pre-trade readiness & exposure policy for Strategy 1
//! (`spread` — mean reversion).
//!
//! Kept strictly decoupled from `spread_instant` so modifying Strategy 1's
//! readiness gates, staleness windows, or exposure-flattening policy can
//! never affect any other strategy.

use crate::execution::ExecDeps;

use super::guard::{
    book_is_fresh, find_book, fresh_unresolved, has_inflight_order, live_of, spec_for,
    ReadyContext, ReadyResult,
};
use super::StrategyInstance;

/// Strategy 1 (`spread`) independent readiness check:
/// - Both legs' books must be fresh within 10s (`max(book.ts, alive_ts)`).
/// - No inter-leg book-skew gate (removed per architecture spec).
/// - Both accounts must be connected, non-degraded (`!degraded`), and have
///   completed at least one authoritative REST snapshot (`ts > 0`); no
///   redundant 5s position-staleness gate in the strategy layer.
/// - No in-flight or fresh-unresolved orders belonging to this instance.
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
    if live_a.ts <= 0 {
        return ReadyResult::Skip("A 腿等待首次权威持仓同步".to_string());
    }
    if live_b.ts <= 0 {
        return ReadyResult::Skip("B 腿等待首次权威持仓同步".to_string());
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
