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
use super::runner::{disable_instance, record_round_close, RunnerDeps};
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

/// Flatten `excess` on `leg` (opposite of `original_side`) using the
/// default 4-step escalating-slippage reduce-only IOC ladder (`20 → 50 → 100 → 150` bps).
pub async fn rescue_orphan(
    exec: &ExecDeps,
    leg: &LegRef,
    original_side: &str,
    excess: f64,
    fallback_px: f64,
    origin: &str,
) -> Result<OrderInfo, String> {
    rescue_orphan_with_base(exec, leg, original_side, excess, fallback_px, origin, 20.0).await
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
            Ok(info) => {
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
    let Some(anomaly1) = detect_anomaly(net_a, step_a, net_b, step_b) else {
        return false;
    };

    // Two-step confirmation (防闪 0 误判): wake the affected adapter(s),
    // wait 500ms, and re-verify ALL safety guards + both legs' positions.
    match anomaly1 {
        ExposureAnomaly::AZeroBOpen => {
            if let Some(adapter) = deps.exec.sync.adapter(&leg_a.account_id) {
                adapter.wake_sync();
            }
        }
        ExposureAnomaly::BZeroAOpen => {
            if let Some(adapter) = deps.exec.sync.adapter(&leg_b.account_id) {
                adapter.wake_sync();
            }
        }
        ExposureAnomaly::SameDirection => {
            for acc in [&leg_a.account_id, &leg_b.account_id] {
                if let Some(adapter) = deps.exec.sync.adapter(acc) {
                    adapter.wake_sync();
                }
            }
        }
    }
    tokio::time::sleep(Duration::from_millis(confirm_delay_ms)).await;

    let now2 = now_ms();
    let (Some(live_a2), Some(live_b2)) = (
        live_of(&deps.exec, &leg_a.account_id),
        live_of(&deps.exec, &leg_b.account_id),
    ) else {
        return false;
    };
    // Re-check health, staleness, in-flight, unresolved, and 5s grace
    // AFTER waking up — never treat an unreadable/stale leg as 0.0.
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

    let net_a2 = net_qty(&live_a2, &leg_a.symbol);
    let net_b2 = net_qty(&live_b2, &leg_b.symbol);
    let Some(anomaly2) = detect_anomaly(net_a2, step_a, net_b2, step_b) else {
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
                    record_round_close(deps, inst, exit_a, exit_b, "orphan_flatten", now2);
                    let msg = format!(
                        "[孤腿平仓] 策略 {} 检测到单边裸仓（A={net_a2}, B={net_b2}），二次确认后已市价平仓并停用",
                        inst.id
                    );
                    deps.exec.bus.log("warn", "strategy", msg.clone());
                    disable_instance(deps, inst, &msg);
                }
                Err(e) => {
                    let msg = format!(
                        "[孤腿平仓失败] 策略 {} 单边裸仓（A={net_a2}, B={net_b2}）平仓失败：{e}，已停用策略请立即人工处理",
                        inst.id
                    );
                    deps.exec.bus.log("error", "strategy", msg.clone());
                    disable_instance(deps, inst, &msg);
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
                    record_round_close(deps, inst, exit_a, exit_b, "orphan_flatten", now2);
                    let msg = format!(
                        "[孤腿平仓] 策略 {} 检测到同向双边敞口（A={net_a2}, B={net_b2}），二次确认后已双腿平仓并停用",
                        inst.id
                    );
                    deps.exec.bus.log("warn", "strategy", msg.clone());
                    disable_instance(deps, inst, &msg);
                }
                _ => {
                    let msg = format!(
                        "[孤腿平仓失败] 策略 {} 同向双边敞口（A={net_a2}, B={net_b2}）平仓未完全成功（A={:?}, B={:?}），已停用策略请人工核对",
                        inst.id,
                        ra.as_ref().err(),
                        rb.as_ref().err(),
                    );
                    deps.exec.bus.log("error", "strategy", msg.clone());
                    disable_instance(deps, inst, &msg);
                }
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::core::market::Instrument;
    use crate::core::types::{AccountLive, LivePosition, PriceLevel};
    use crate::data_engine::realtime::RealtimeEngine;
    use crate::market::catalog::MarketCatalog;
    use crate::market::sync::SyncManager;
    use crate::store::orders::OrderStore;
    use crate::strategy::testkit::{self, FakeStrategyAdapter};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    fn make_live(
        account_id: &str,
        adapter_id: &str,
        pos: Option<LivePosition>,
        ts: i64,
    ) -> AccountLive {
        AccountLive {
            account_id: account_id.to_string(),
            adapter_id: adapter_id.to_string(),
            wallet_key: None,
            status: "connected".to_string(),
            latency_ms: Some(20),
            equity_usd: 10_000.0,
            available_usd: Some(10_000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".to_string(),
            positions: pos.into_iter().collect(),
            source: "ws".to_string(),
            degraded: false,
            error: None,
            ts,
        }
    }

    fn orphan_harness(
        now: i64,
    ) -> (
        RunnerDeps,
        StrategyInstance,
        Arc<FakeStrategyAdapter>,
        Arc<FakeStrategyAdapter>,
    ) {
        let (db, _dir) = testkit::temp_db();
        let sync = Arc::new(SyncManager::new());
        let fake_a = Arc::new(FakeStrategyAdapter::new("hyperliquid"));
        let fake_b = Arc::new(FakeStrategyAdapter::new("entropy"));
        for (id, ex, sym, fake) in [
            ("acc-a", "hyperliquid", "BTC", fake_a.clone()),
            ("acc-b", "entropy", "io:BTC", fake_b.clone()),
        ] {
            db.insert_account(&testkit::account_row(id, ex)).unwrap();
            sync.insert(id.to_string(), fake);
            db.replace_instruments(
                ex,
                &[Instrument {
                    exchange_id: ex.to_string(),
                    symbol: sym.to_string(),
                    tick_size: Some(1.0),
                    step_size: Some(0.001),
                    min_notional: Some(10.0),
                    max_leverage: Some(40.0),
                    funding_interval_h: Some(1.0),
                    settlement_currency: "USDC".to_string(),
                    market_id: None,
                    status: "trading".to_string(),
                    updated_at: now,
                }],
            )
            .unwrap();
        }
        let saved = crate::strategy::save_strategy(&db, &sync, testkit::input()).unwrap();
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        for (ex, sym) in [("hyperliquid", "BTC"), ("entropy", "io:BTC")] {
            streams.inject_book(
                &(ex.to_string(), sym.to_string()),
                OrderBook {
                    adapter_id: ex.to_string(),
                    symbol: sym.to_string(),
                    bids: vec![PriceLevel(90000.0, 1.0)],
                    asks: vec![PriceLevel(90010.0, 1.0)],
                    ts: now,
                },
            );
        }
        let deps = RunnerDeps::new(
            ExecDeps {
                orders: Arc::new(OrderStore::new()),
                sync,
                streams,
                catalog,
                bus,
            },
            db,
            Arc::new(Mutex::new(HashMap::new())),
        );
        (deps, saved.instance, fake_a, fake_b)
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
        assert!(!saved[0].enabled, "strategy must be disabled after orphan flatten");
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
        // Connected account, 0 fill fraction so all 4 IOC ladder steps miss.
        deps.exec
            .sync
            .live_map()
            .write()
            .unwrap()
            .insert("acc-a".to_string(), make_live("acc-a", "hyperliquid", None, now));
        let err = rescue_orphan(&deps.exec, &inst.leg_a, "buy", 0.05, 90000.0, "strategy:test")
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
        assert!(!crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    }
}
