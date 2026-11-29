//! Orphan-leg rescue:
//! 1. `rescue_orphan`: flatten an unmatched fill excess on one leg with a
//!    reduce-only IOC order priced aggressively off the latest live book.
//! 2. `check_holding_orphan`: built-in holding-period 孤腿平仓 — detects a
//!    naked single leg during normal holding, performs two-step confirmation
//!    (wake_sync + 500ms re-check) to prevent transient-zero false positives,
//!    then flattens the naked leg and disables the strategy instance.

use std::time::Duration;

use crate::core::types::{OrderBook, OrderInfo};
use crate::core::util::now_ms;
use crate::execution::{self, ExecDeps, PlaceIntent};

use super::guard::{
    find_book, fresh_unresolved, has_inflight_order, live_of, net_qty, spec_for, POSITION_STALE_MS,
};
use super::runner::{disable_instance, RunnerDeps};
use super::{LegRef, StrategyInstance};

/// Aggressive IOC slippage buffer for orphan rescue (20 bps).
pub const RESCUE_SLIPPAGE_BPS: f64 = 20.0;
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

/// Flatten `excess` on `leg` (opposite of `original_side`) using a
/// reduce-only IOC priced from the freshest live book snapshot.
pub async fn rescue_orphan(
    exec: &ExecDeps,
    leg: &LegRef,
    original_side: &str,
    excess: f64,
    fallback_px: f64,
    origin: &str,
) -> Result<OrderInfo, String> {
    let rescue_side = if original_side == "sell" {
        "buy"
    } else {
        "sell"
    };
    let latest_books = exec.bus.snapshot_books();
    let latest_book = find_book(&latest_books, leg);
    let price = aggressive_rescue_price(
        latest_book.as_ref(),
        rescue_side,
        fallback_px,
        RESCUE_SLIPPAGE_BPS,
    );
    execution::place_order(
        exec,
        PlaceIntent {
            account_id: leg.account_id.clone(),
            symbol: leg.symbol.clone(),
            side: rescue_side.to_string(),
            order_type: "ioc".to_string(),
            quantity: excess,
            price,
            reduce_only: true,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            origin: origin.to_string(),
        },
    )
    .await
}

/// Built-in holding-period 孤腿平仓: detects a naked single leg on an
/// enabled strategy (one leg flat while the other holds a position),
/// confirms after `wake_sync()` + 500ms, then flattens the naked leg
/// with an aggressive reduce-only IOC and disables the strategy.
/// Returns `true` if an orphan was confirmed and handled so the caller
/// skips normal trading for this round.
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
    let Some(live_a) = live_of(&deps.exec, &leg_a.account_id) else {
        return false;
    };
    let Some(live_b) = live_of(&deps.exec, &leg_b.account_id) else {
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

    let eps_a = spec_for(&deps.exec, leg_a)
        .map(|s| s.step_size)
        .unwrap_or(0.0)
        .max(1e-12);
    let eps_b = spec_for(&deps.exec, leg_b)
        .map(|s| s.step_size)
        .unwrap_or(0.0)
        .max(1e-12);

    let net_a = net_qty(&live_a, &leg_a.symbol);
    let net_b = net_qty(&live_b, &leg_b.symbol);
    let a_zero_b_open = net_a.abs() <= eps_a && net_b.abs() > eps_b;
    let b_zero_a_open = net_b.abs() <= eps_b && net_a.abs() > eps_a;
    if !a_zero_b_open && !b_zero_a_open {
        return false;
    }

    // Two-step confirmation (防闪 0 误判): wake the zero-side adapter,
    // wait 500ms, and re-read both legs' positions before flattening.
    let zero_account = if a_zero_b_open {
        &leg_a.account_id
    } else {
        &leg_b.account_id
    };
    if let Some(adapter) = deps.exec.sync.adapter(zero_account) {
        adapter.wake_sync();
    }
    tokio::time::sleep(Duration::from_millis(confirm_delay_ms)).await;

    let (Some(live_a2), Some(live_b2)) = (
        live_of(&deps.exec, &leg_a.account_id),
        live_of(&deps.exec, &leg_b.account_id),
    ) else {
        return false;
    };
    let net_a2 = net_qty(&live_a2, &leg_a.symbol);
    let net_b2 = net_qty(&live_b2, &leg_b.symbol);
    let still_a_zero_b_open = net_a2.abs() <= eps_a && net_b2.abs() > eps_b;
    let still_b_zero_a_open = net_b2.abs() <= eps_b && net_a2.abs() > eps_a;
    if !still_a_zero_b_open && !still_b_zero_a_open {
        return false;
    }

    let (naked_leg, naked_qty, fallback_px) = if still_a_zero_b_open {
        let px = live_b2
            .positions
            .iter()
            .find(|p| p.symbol == leg_b.symbol)
            .map(|p| p.mark_price)
            .unwrap_or(0.0);
        (leg_b, net_b2, px)
    } else {
        let px = live_a2
            .positions
            .iter()
            .find(|p| p.symbol == leg_a.symbol)
            .map(|p| p.mark_price)
            .unwrap_or(0.0);
        (leg_a, net_a2, px)
    };
    let original_side = if naked_qty > 0.0 { "buy" } else { "sell" };
    let origin = format!("strategy:{}", inst.id);
    let _ = rescue_orphan(
        &deps.exec,
        naked_leg,
        original_side,
        naked_qty.abs(),
        fallback_px,
        &origin,
    )
    .await;

    let msg = format!(
        "[孤腿平仓] 策略 {} 检测到单边裸仓（A={net_a2}, B={net_b2}），二次确认后已市价平仓并停用",
        inst.id
    );
    deps.exec.bus.log("warn", "strategy", msg.clone());
    disable_instance(deps, inst, &msg);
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

    fn make_live(account_id: &str, adapter_id: &str, pos: Option<LivePosition>, ts: i64) -> AccountLive {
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
        let handled = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 20).await;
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
}
