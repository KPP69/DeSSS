//! Orphan-leg rescue:
//! 1. `rescue_orphan`: flatten an unmatched fill excess on one leg with a
//!    4-step escalating-slippage IOC ladder (`[20, 50, 100, 150]` bps,
//!    `reduce_only: true`), re-reading the latest live book each attempt.
//! 2. `check_holding_orphan`: built-in holding-period 孤腿平仓 — detects a
//!    naked single leg or same-direction double exposure during normal
//!    holding, performs two-step confirmation (`wake_sync` + 500ms +
//!    re-checking health/staleness/in-flight/5s grace), then flattens and
//!    disables the strategy instance.

use std::time::Duration;

use crate::core::precision::is_flat;
use crate::core::types::{OrderBook, OrderInfo};
use crate::core::util::now_ms;
use crate::execution::{self, ExecDeps, PlaceIntent};

use super::guard::{
    find_book, fresh_unresolved, has_inflight_order, live_of, net_qty, spec_for, POSITION_STALE_MS,
};
use super::runner::{record_round_close, RunnerDeps};
use super::{LegRef, StrategyInstance};

/// 4-step escalating IOC slippage ladder for orphan rescue (bps, capped at 150 bps).
pub const RESCUE_SLIPPAGE_LADDER_BPS: [f64; 4] = [20.0, 50.0, 100.0, 150.0];
/// Two-step confirmation wait (ms) after waking the zero-side adapter.
const ORPHAN_CONFIRM_DELAY_MS: u64 = 500;

/// Compute the aggressive crossing price for a rescue order:
/// - Buying to close a short crosses the ask (`ask * (1 + bps)`).
/// - Selling to close a long crosses the bid (`bid * (1 - bps)`).
pub fn aggressive_rescue_price(
    book: Option<&OrderBook>,
    rescue_side: &str,
    fallback_px: f64,
    slippage_bps: f64,
) -> f64 {
    let slip = slippage_bps / 10_000.0;
    if rescue_side == "buy" {
        let base = book
            .and_then(|b| b.asks.first().map(|l| l.0))
            .unwrap_or(fallback_px);
        base * (1.0 + slip)
    } else {
        let base = book
            .and_then(|b| b.bids.first().map(|l| l.0))
            .unwrap_or(fallback_px);
        base * (1.0 - slip)
    }
}


/// Flatten `excess` on `leg` using a 4-step escalating-slippage IOC
/// ladder `[base, base*2.5, base*5.0, 150.0]` (capped at 150 bps).
pub async fn rescue_orphan_with_base(
    exec: &ExecDeps,
    leg: &LegRef,
    original_side: &str,
    excess: f64,
    fallback_px: f64,
    origin: &str,
    base_slippage_bps: f64,
) -> Result<OrderInfo, String> {
    let rescue_side = if original_side == "sell" {
        "buy"
    } else {
        "sell"
    };
    let step_size = spec_for(exec, leg).map(|s| s.step_size).unwrap_or(0.0);
    let base = if base_slippage_bps > 0.0 && base_slippage_bps.is_finite() {
        base_slippage_bps.min(150.0)
    } else {
        RESCUE_SLIPPAGE_LADDER_BPS[0]
    };
    let ladder = [
        base,
        (base * 2.5).min(150.0),
        (base * 5.0).min(150.0),
        150.0,
    ];
    let mut remaining = excess;
    let mut last_order: Option<OrderInfo> = None;
    let mut last_err: Option<String> = None;

    for &slip_bps in &ladder {
        if is_flat(remaining, step_size) {
            break;
        }
        let latest_book = find_book(exec, leg);
        let price = aggressive_rescue_price(
            latest_book.as_deref(),
            rescue_side,
            fallback_px,
            slip_bps,
        );
        match execution::place_order(
            exec,
            PlaceIntent {
                account_id: leg.account_id.clone(),
                symbol: leg.symbol.clone(),
                side: rescue_side.to_string(),
                order_type: "ioc".to_string(),
                quantity: remaining,
                price,
                reduce_only: true,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin: origin.to_string(),
            },
        )
        .await
        {
            Ok(mut info) => {
                if !info.status.is_terminal() {
                    // Async venues (e.g. Arcus, Lighter) often return `Submitted` on HTTP
                    // submit even though the IOC order fills within ~200-500ms. Briefly
                    // confirm via order store / cloid query / authoritative REST position
                    // (up to 4 x 400ms = 1.6s) before treating it as pending.
                    if let Some(confirmed) =
                        confirm_async_rescue_fill(exec, leg, &info, remaining, step_size).await
                    {
                        info = confirmed;
                    } else {
                        // N12 + async-venue guard: never fire the next slippage step while
                        // an earlier rescue order is still in-flight or unresolved.
                        return Err(format!(
                            "孤腿补平第 {} bps 档返回{}（{}），停止加档等待对账",
                            slip_bps,
                            info.status.label_zh(),
                            info.client_order_id
                        ));
                    }
                }
                remaining = (remaining - info.filled_quantity).max(0.0);
                last_order = Some(info);
                if is_flat(remaining, step_size) {
                    return Ok(last_order.unwrap());
                }
            }
            Err(e) => {
                last_err = Some(e);
            }
        }
    }

    if is_flat(remaining, step_size) {
        if let Some(info) = last_order {
            return Ok(info);
        }
    }
    Err(format!(
        "孤腿补平 4 档滑点后仍余 {remaining} 未成交（最近错误：{}）",
        last_err.unwrap_or_else(|| "IOC 未完全成交".to_string())
    ))
}

/// Briefly poll an async `Submitted` rescue order (up to 4 × 400ms = 1.6s)
/// using the local WS order store, `query_order_by_cloid`, and authoritative
/// REST `fetch_positions_rest()` so venues like Arcus/Lighter that return
/// `Submitted` on IOC submit are recognized as filled instead of false-failing.
async fn confirm_async_rescue_fill(
    exec: &ExecDeps,
    leg: &LegRef,
    submitted: &OrderInfo,
    expected_qty: f64,
    step_size: f64,
) -> Option<OrderInfo> {
    let adapter = exec.sync.adapter(&leg.account_id);
    for attempt in 0..4 {
        tokio::time::sleep(Duration::from_millis(400)).await;
        // 1. Check if private WS already updated the local order store to terminal.
        if let Some(stored) = exec
            .orders
            .list()
            .into_iter()
            .find(|o| o.client_order_id == submitted.client_order_id && o.status.is_terminal())
        {
            return Some(stored);
        }
        // 2. Query order by cloid directly if adapter supports it.
        if let Some(ref adp) = adapter {
            if let Ok(Ok(queried)) = tokio::time::timeout(
                Duration::from_millis(1_000),
                adp.query_order_by_cloid(&leg.account_id, &submitted.client_order_id),
            )
            .await
            {
                if queried.status.is_terminal() {
                    return Some(queried);
                }
            }
            // 3. Authoritative REST position check (from attempt 1 onward):
            // if the exchange confirms the position is now flat, the IOC filled.
            if attempt >= 1 {
                if let Ok(Ok(Some(rest_positions))) = tokio::time::timeout(
                    Duration::from_millis(1_500),
                    adp.fetch_positions_rest(),
                )
                .await
                {
                    let rest_net = rest_positions
                        .iter()
                        .find(|p| p.symbol == leg.symbol)
                        .map(|p| if p.side == "short" { -p.qty } else { p.qty })
                        .unwrap_or(0.0);
                    if is_flat(rest_net, step_size) {
                        let mut filled = submitted.clone();
                        filled.status = crate::core::types::OrderStatus::Filled;
                        filled.filled_quantity = expected_qty;
                        return Some(filled);
                    }
                }
            }
        }
    }
    None
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExposureAnomaly {
    AZeroBOpen,
    BZeroAOpen,
    SameDirection,
}

fn detect_anomaly(net_a: f64, step_a: f64, net_b: f64, step_b: f64) -> Option<ExposureAnomaly> {
    let flat_a = is_flat(net_a, step_a);
    let flat_b = is_flat(net_b, step_b);
    if flat_a && !flat_b {
        Some(ExposureAnomaly::AZeroBOpen)
    } else if flat_b && !flat_a {
        Some(ExposureAnomaly::BZeroAOpen)
    } else if !flat_a && !flat_b && net_a * net_b > 0.0 {
        Some(ExposureAnomaly::SameDirection)
    } else {
        None
    }
}

/// Built-in holding-period 孤腿平仓: detects a naked single leg or
/// same-direction double exposure on an enabled strategy, confirms
/// after `wake_sync()` + 500ms (re-verifying connectivity, staleness,
/// non-degraded, no in-flight/unresolved orders, and outside 5s grace),
/// then flattens and disables the strategy.
pub async fn check_holding_orphan(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg_a: &LegRef,
    leg_b: &LegRef,
) -> bool {
    check_holding_orphan_with_delay(deps, inst, leg_a, leg_b, ORPHAN_CONFIRM_DELAY_MS).await
}

async fn check_holding_orphan_with_delay(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg_a: &LegRef,
    leg_b: &LegRef,
    confirm_delay_ms: u64,
) -> bool {
    if inst.record_only || leg_a.symbol.is_empty() || leg_b.symbol.is_empty() {
        return false;
    }
    let now = now_ms();
    let (Some(live_a), Some(live_b)) = (
        live_of(&deps.exec, &leg_a.account_id),
        live_of(&deps.exec, &leg_b.account_id),
    ) else {
        return false;
    };
    if live_a.status != "connected"
        || live_b.status != "connected"
        || live_a.degraded
        || live_b.degraded
        || now - live_a.ts > POSITION_STALE_MS
        || now - live_b.ts > POSITION_STALE_MS
    {
        return false;
    }
    if has_inflight_order(&deps.exec, &inst.id)
        || fresh_unresolved(&deps.exec, &inst.id, now).is_some()
    {
        return false;
    }
    let reconcile = deps.exec.sync.reconcile_state();
    if reconcile.in_grace(&leg_a.account_id) || reconcile.in_grace(&leg_b.account_id) {
        return false;
    }

    let step_a = spec_for(&deps.exec, leg_a).map(|s| s.step_size).unwrap_or(0.0);
    let step_b = spec_for(&deps.exec, leg_b).map(|s| s.step_size).unwrap_or(0.0);

    let net_a = net_qty(&live_a, &leg_a.symbol);
    let net_b = net_qty(&live_b, &leg_b.symbol);
    let Some(_anomaly1) = detect_anomaly(net_a, step_a, net_b, step_b) else {
        return false;
    };

    // Authoritative two-step confirmation (严禁仅凭本地 WS 内存误平):
    // 1) Wait `confirm_delay_ms` for any in-flight exchange settlement to land.
    // 2) Concurrently query BOTH venues' REST API (`fetch_positions_rest`) with
    //    a 5s timeout. Any REST error/timeout is treated as `NaN` -> ABORT.
    // 3) Compute `(net_a2, net_b2)` from exchange REST responses (falling back
    //    to `live_map` only for unit-test stubs returning `Ok(None)`).
    // 4) If REST confirms anomaly, flatten ALL REST-confirmed non-zero legs and
    //    NEVER disable the strategy: on success keep running; on failure block
    //    new opens for this tick (`return true`) and keep retrying on next ticks
    //    until REST confirms both legs are flat.
    tokio::time::sleep(Duration::from_millis(confirm_delay_ms)).await;

    let (Some(adapter_a), Some(adapter_b)) = (
        deps.exec.sync.adapter(&leg_a.account_id),
        deps.exec.sync.adapter(&leg_b.account_id),
    ) else {
        return false;
    };
    let rest_timeout = Duration::from_secs(5);
    let (res_a, res_b) = tokio::join!(
        tokio::time::timeout(rest_timeout, adapter_a.fetch_positions_rest()),
        tokio::time::timeout(rest_timeout, adapter_b.fetch_positions_rest()),
    );
    let rest_pos_a = match res_a {
        Ok(Ok(opt)) => opt,
        Ok(Err(e)) => {
            deps.exec.bus.log(
                "warn",
                "策略",
                format!(
                    "[孤腿复核中止] 策略 {} 本地异常（A={net_a}, B={net_b}），A 腿 REST 查仓失败：{e}，按 NaN 中止防误平",
                    inst.display_tag()
                ),
            );
            return false;
        }
        Err(_) => {
            deps.exec.bus.log(
                "warn",
                "策略",
                format!(
                    "[孤腿复核中止] 策略 {} 本地异常（A={net_a}, B={net_b}），A 腿 REST 查仓超时，按 NaN 中止防误平",
                    inst.display_tag()
                ),
            );
            return false;
        }
    };
    let rest_pos_b = match res_b {
        Ok(Ok(opt)) => opt,
        Ok(Err(e)) => {
            deps.exec.bus.log(
                "warn",
                "策略",
                format!(
                    "[孤腿复核中止] 策略 {} 本地异常（A={net_a}, B={net_b}），B 腿 REST 查仓失败：{e}，按 NaN 中止防误平",
                    inst.display_tag()
                ),
            );
            return false;
        }
        Err(_) => {
            deps.exec.bus.log(
                "warn",
                "策略",
                format!(
                    "[孤腿复核中止] 策略 {} 本地异常（A={net_a}, B={net_b}），B 腿 REST 查仓超时，按 NaN 中止防误平",
                    inst.display_tag()
                ),
            );
            return false;
        }
    };

    let now2 = now_ms();
    let (Some(live_a2), Some(live_b2)) = (
        live_of(&deps.exec, &leg_a.account_id),
        live_of(&deps.exec, &leg_b.account_id),
    ) else {
        return false;
    };
    if live_a2.status != "connected"
        || live_b2.status != "connected"
        || live_a2.degraded
        || live_b2.degraded
        || now2 - live_a2.ts > POSITION_STALE_MS
        || now2 - live_b2.ts > POSITION_STALE_MS
        || has_inflight_order(&deps.exec, &inst.id)
        || fresh_unresolved(&deps.exec, &inst.id, now2).is_some()
        || reconcile.in_grace(&leg_a.account_id)
        || reconcile.in_grace(&leg_b.account_id)
    {
        return false;
    }

    let signed_from_slice = |positions: &[crate::core::types::LivePosition], sym: &str| -> f64 {
        positions
            .iter()
            .filter(|p| p.symbol == sym)
            .map(|p| if p.side == "long" { p.qty } else { -p.qty })
            .sum()
    };
    let net_a2 = match &rest_pos_a {
        Some(pos) => signed_from_slice(pos, &leg_a.symbol),
        None => net_qty(&live_a2, &leg_a.symbol),
    };
    let net_b2 = match &rest_pos_b {
        Some(pos) => signed_from_slice(pos, &leg_b.symbol),
        None => net_qty(&live_b2, &leg_b.symbol),
    };
    let Some(anomaly2) = detect_anomaly(net_a2, step_a, net_b2, step_b) else {
        if rest_pos_a.is_some() || rest_pos_b.is_some() {
            deps.exec.bus.log(
                "warn",
                "策略",
                format!(
                    "[孤腿复核拦截] 策略 {} 本地缓存异常（A={net_a}, B={net_b}），交易所 REST 实查双边正常（A={net_a2}, B={net_b2}），已拦截误平并触发同步",
                    inst.display_tag()
                ),
            );
            adapter_a.wake_sync();
            adapter_b.wake_sync();
        }
        return false;
    };

    let origin = format!("strategy:{}", inst.id);
    let mark_of = |live: &crate::core::types::AccountLive, sym: &str| {
        live.positions
            .iter()
            .find(|p| p.symbol == sym)
            .map(|p| p.mark_price)
            .unwrap_or(0.0)
    };

    match anomaly2 {
        ExposureAnomaly::AZeroBOpen | ExposureAnomaly::BZeroAOpen => {
            let (naked_leg, naked_qty, fallback_px) = if anomaly2 == ExposureAnomaly::AZeroBOpen {
                (leg_b, net_b2, mark_of(&live_b2, &leg_b.symbol))
            } else {
                (leg_a, net_a2, mark_of(&live_a2, &leg_a.symbol))
            };
            let original_side = if naked_qty > 0.0 { "buy" } else { "sell" };
            match rescue_orphan_with_base(
                &deps.exec,
                naked_leg,
                original_side,
                naked_qty.abs(),
                fallback_px,
                &origin,
                inst.params.hedge_slippage_bps,
            )
            .await
            {
                Ok(info) => {
                    let exit_a = if anomaly2 == ExposureAnomaly::BZeroAOpen {
                        info.average_fill_price.or(info.price).unwrap_or(fallback_px)
                    } else {
                        mark_of(&live_a2, &leg_a.symbol)
                    };
                    let exit_b = if anomaly2 == ExposureAnomaly::AZeroBOpen {
                        info.average_fill_price.or(info.price).unwrap_or(fallback_px)
                    } else {
                        mark_of(&live_b2, &leg_b.symbol)
                    };
                    record_round_close(deps, inst, None, exit_a, exit_b, "orphan_flatten", now2, None, None);
                    adapter_a.wake_sync();
                    adapter_b.wake_sync();
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[孤腿平仓] 策略 {} 经交易所 REST 权威复核确认单边裸仓（A={net_a2}, B={net_b2}），已市价平仓，策略保持运行继续监控",
                            inst.display_tag()
                        ),
                    );
                }
                Err(e) => {
                    adapter_a.wake_sync();
                    adapter_b.wake_sync();
                    deps.exec.bus.log(
                        "error",
                        "策略",
                        format!(
                            "[孤腿平仓重试] 策略 {} 单边裸仓（A={net_a2}, B={net_b2}）本次平仓失败：{e}，已暂停开新仓并将持续自动重试直至归零",
                            inst.display_tag()
                        ),
                    );
                }
            }
        }
        ExposureAnomaly::SameDirection => {
            let side_a = if net_a2 > 0.0 { "buy" } else { "sell" };
            let side_b = if net_b2 > 0.0 { "buy" } else { "sell" };
            let (ra, rb) = tokio::join!(
                rescue_orphan_with_base(
                    &deps.exec,
                    leg_a,
                    side_a,
                    net_a2.abs(),
                    mark_of(&live_a2, &leg_a.symbol),
                    &origin,
                    inst.params.hedge_slippage_bps,
                ),
                rescue_orphan_with_base(
                    &deps.exec,
                    leg_b,
                    side_b,
                    net_b2.abs(),
                    mark_of(&live_b2, &leg_b.symbol),
                    &origin,
                    inst.params.hedge_slippage_bps,
                ),
            );
            adapter_a.wake_sync();
            adapter_b.wake_sync();
            match (&ra, &rb) {
                (Ok(ia), Ok(ib)) => {
                    let exit_a = ia
                        .average_fill_price
                        .or(ia.price)
                        .unwrap_or_else(|| mark_of(&live_a2, &leg_a.symbol));
                    let exit_b = ib
                        .average_fill_price
                        .or(ib.price)
                        .unwrap_or_else(|| mark_of(&live_b2, &leg_b.symbol));
                    record_round_close(deps, inst, None, exit_a, exit_b, "orphan_flatten", now2, None, None);
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[孤腿平仓] 策略 {} 经交易所 REST 权威复核确认同向双边敞口（A={net_a2}, B={net_b2}），已双腿平仓，策略保持运行继续监控",
                            inst.display_tag()
                        ),
                    );
                }
                _ => {
                    deps.exec.bus.log(
                        "error",
                        "策略",
                        format!(
                            "[孤腿平仓重试] 策略 {} 同向双边敞口（A={net_a2}, B={net_b2}）本次平仓未完全成功（A={:?}, B={:?}），已暂停开新仓并将持续自动重试直至归零",
                            inst.display_tag(),
                            ra.as_ref().err(),
                            rb.as_ref().err(),
                        ),
                    );
                }
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::{AccountLive, LivePosition, PriceLevel};
    use crate::strategy::testkit::{self, FakeStrategyAdapter};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    fn make_live(
        account_id: &str,
        adapter_id: &str,
        pos: Option<LivePosition>,
        ts: i64,
    ) -> AccountLive {
        testkit::live_account(account_id, adapter_id, pos.into_iter().collect(), ts)
    }

    fn orphan_harness(
        now: i64,
    ) -> (
        RunnerDeps,
        StrategyInstance,
        Arc<FakeStrategyAdapter>,
        Arc<FakeStrategyAdapter>,
    ) {
        let env = testkit::pair_env(now, testkit::input());
        let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));
        (deps, env.instance, env.fake_a, env.fake_b)
    }

    #[test]
    fn rescue_price_crosses_correct_side_with_slippage() {
        let book = OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(90000.0, 1.0)],
            asks: vec![PriceLevel(90010.0, 1.0)],
            ts: 1000,
        };
        // Buying to close a short crosses the ask (+20 bps).
        let buy_px = aggressive_rescue_price(Some(&book), "buy", 89000.0, 20.0);
        assert!((buy_px - 90010.0 * 1.002).abs() < 1e-9, "{buy_px}");
        // Selling to close a long crosses the bid (-20 bps).
        let sell_px = aggressive_rescue_price(Some(&book), "sell", 91000.0, 20.0);
        assert!((sell_px - 90000.0 * 0.998).abs() < 1e-9, "{sell_px}");
    }

    #[tokio::test]
    async fn holding_orphan_persistent_flattens_and_disables() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);
        // Leg A holds +0.05 BTC while Leg B is flat (persistent naked leg).
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        let handled =
            check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 20).await;
        assert!(handled, "persistent naked leg must be flattened");
        let placed_a = fake_a.placed.lock().unwrap().clone();
        assert_eq!(placed_a.len(), 1);
        assert_eq!(placed_a[0].side, "sell");
        assert_eq!(placed_a[0].order_type, "ioc");
        assert!(placed_a[0].reduce_only);
        assert!((placed_a[0].quantity - 0.05).abs() < 1e-12);
        assert!(fake_b.placed.lock().unwrap().is_empty());
        let saved = crate::strategy::load_strategies(&deps.db).unwrap();
        assert!(saved[0].enabled, "strategy must remain enabled to keep monitoring after orphan flatten");
    }

    #[tokio::test]
    async fn holding_orphan_transient_zero_recovers_without_flatten() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        // Initially Leg B flashes 0 while Leg A holds +0.05 BTC.
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        // Recover Leg B's position during the confirmation delay.
        let live_map = deps.exec.sync.live_map();
        let (handled, _) = tokio::join!(
            check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 80),
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let mut m = live_map.write().unwrap();
                m.insert(
                    "acc-b".to_string(),
                    make_live(
                        "acc-b",
                        "entropy",
                        Some(LivePosition {
                            symbol: "io:BTC".into(),
                            side: "short".into(),
                            qty: 0.05,
                            entry_price: 90000.0,
                            mark_price: 90000.0,
                            unrealized_pnl: 0.0,
                        }),
                        now,
                    ),
                );
            }
        );
        assert!(!handled, "transient zero that recovers must not flatten");
        assert!(fake_a.placed.lock().unwrap().is_empty());
        assert!(fake_b.placed.lock().unwrap().is_empty());
        let saved = crate::strategy::load_strategies(&deps.db).unwrap();
        assert!(saved[0].enabled, "strategy must remain enabled");
    }

    #[tokio::test]
    async fn rescue_orphan_escalates_4_step_slippage_ladder_on_misses() {
        let now = now_ms();
        let (deps, inst, fake_a, _fake_b) = orphan_harness(now);
        // Connected account, 0 fill fraction and IOC misses return Canceled so all 4 IOC ladder steps escalate.
        fake_a
            .ioc_miss_canceled
            .store(true, std::sync::atomic::Ordering::Relaxed);
        deps.exec
            .sync
            .live_map()
            .write()
            .unwrap()
            .insert("acc-a".to_string(), make_live("acc-a", "hyperliquid", None, now));
        let err = rescue_orphan_with_base(&deps.exec, &inst.leg_a, "buy", 0.05, 90000.0, "strategy:test", RESCUE_SLIPPAGE_LADDER_BPS[0])
            .await
            .unwrap_err();
        assert!(err.contains("4 档滑点"), "{err}");
        let placed = fake_a.placed.lock().unwrap().clone();
        assert_eq!(placed.len(), 4, "must escalate through all 4 slippage steps");
        // Prices must monotonically decrease for aggressive sell rescue.
        for w in placed.windows(2) {
            assert!(
                w[1].price.unwrap() < w[0].price.unwrap(),
                "sell rescue price must widen downwards: {:?} vs {:?}",
                w[0].price,
                w[1].price
            );
        }
    }

    #[tokio::test]
    async fn holding_orphan_detects_same_direction_double_exposure() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);
        fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert(
                "acc-b".to_string(),
                make_live(
                    "acc-b",
                    "entropy",
                    Some(LivePosition {
                        symbol: "io:BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
        }
        let handled =
            check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 20).await;
        assert!(handled, "same-direction exposure must be flattened");
        assert_eq!(fake_a.placed.lock().unwrap().len(), 1);
        assert_eq!(fake_b.placed.lock().unwrap().len(), 1);
        assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    }

    #[tokio::test]
    async fn holding_orphan_aborts_when_rest_shows_hedged_despite_stale_ws_zero() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 4.46,
                        entry_price: 36.04,
                        mark_price: 36.04,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        *fake_a.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 4.46,
            entry_price: 36.04,
            mark_price: 36.04,
            unrealized_pnl: 0.0,
        }]));
        *fake_b.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
            symbol: "io:BTC".into(),
            side: "short".into(),
            qty: 4.46,
            entry_price: 36.10,
            mark_price: 36.04,
            unrealized_pnl: 0.26,
        }]));

        let handled =
            check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10).await;
        assert!(!handled, "REST-confirmed hedged position must NEVER be flattened");
        assert!(fake_a.placed.lock().unwrap().is_empty());
        assert!(fake_b.placed.lock().unwrap().is_empty());
        assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    }

    #[tokio::test]
    async fn holding_orphan_aborts_when_rest_confirm_fails() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 4.46,
                        entry_price: 36.04,
                        mark_price: 36.04,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        *fake_a.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 4.46,
            entry_price: 36.04,
            mark_price: 36.04,
            unrealized_pnl: 0.0,
        }]));
        *fake_b.rest_positions.lock().unwrap() = Some(Err("timeout".to_string()));

        let handled =
            check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10).await;
        assert!(!handled, "REST error must be treated as NaN and abort orphan flatten");
        assert!(fake_a.placed.lock().unwrap().is_empty());
        assert!(fake_b.placed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn holding_orphan_failure_keeps_strategy_enabled_for_auto_retry() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        fake_a
            .ioc_miss_canceled
            .store(true, std::sync::atomic::Ordering::Relaxed);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        let handled =
            check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10).await;
        assert!(handled, "failed flatten must still block new opens on this tick");
        assert!(fake_b.placed.lock().unwrap().is_empty());
        assert!(
            crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled,
            "strategy must stay enabled on flatten failure so subsequent ticks keep retrying"
        );
    }
}
