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
    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        20,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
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
        check_holding_orphan_with_delay(
            &deps,
            &inst,
            &inst.leg_a,
            &inst.leg_b,
            80,
            RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
        ),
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
    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        20,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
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

    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        10,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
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

    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        10,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
    assert!(
        handled,
        "H11: REST error must block new opens while aborting blind flatten"
    );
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
    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        10,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
    assert!(handled, "failed flatten must still block new opens on this tick");
    assert!(fake_b.placed.lock().unwrap().is_empty());
    assert!(
        crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled,
        "strategy must stay enabled on flatten failure so subsequent ticks keep retrying"
    );
}

#[test]
fn detect_anomaly_catches_imbalanced_opposite_legs() {
    // Real incident: Arcus +2.2 vs Lighter -187.0 (184.8 naked exposure)
    assert_eq!(
        detect_anomaly(2.2, 0.1, -187.0, 0.1),
        Some(ExposureAnomaly::Imbalanced { a_heavier: false })
    );
    assert_eq!(
        detect_anomaly(187.0, 0.1, -2.2, 0.1),
        Some(ExposureAnomaly::Imbalanced { a_heavier: true })
    );
    // Matched opposite legs stay clean
    assert_eq!(detect_anomaly(187.0, 0.1, -187.0, 0.1), None);
    // Sub-step rounding dust (< step) is ignored
    assert_eq!(detect_anomaly(10.0, 0.1, -10.05, 0.1), None);
}

#[test]
fn min_notional_rejection_matches_all_venues_and_local() {
    for msg in [
        "Order must have minimum value of $10",
        "Filter failure: MIN_NOTIONAL",
        "code -4164: notional must be no smaller than 5",
        "min_quote_amount not met",
        "order value too low",
        "minOrderNotional violated",
        "below minimum size",
        "订单名义价值低于该标的最小值 $10",
    ] {
        assert!(execution::is_min_notional_rejection(msg), "should match: {msg}");
    }
    assert!(!execution::is_min_notional_rejection("request timed out"));
    assert!(!execution::is_min_notional_rejection("insufficient margin"));
}

#[tokio::test]
async fn dust_step_1_min_notional_falls_back_to_step_2_lighter_top_up() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    // Leg A has $10 min_notional; Leg B has $5 min_notional (e.g. AsterDEX/Arcus).
    // Excess 0.06 @ $100 = $6 -> rejected on Leg A (< $10), succeeds on Leg B (>= $5).
    *fake_a.min_notional_usd.lock().unwrap() = Some(10.0);
    fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
    let mut row_b = deps
        .exec
        .catalog
        .get_exact("entropy", "io:BTC")
        .expect("io:BTC row");
    row_b.min_notional = Some(5.0);
    deps.exec.catalog.store(
        "entropy",
        vec![crate::core::market::MarketInfo::assemble(
            &row_b,
            &crate::core::market::Quote::default(),
        )],
    );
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
                    side: "short".into(),
                    qty: 0.99,
                    entry_price: 100.0,
                    mark_price: 100.0,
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
                    qty: 0.93,
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                }),
                now,
            ),
        );
    }
    // Inject 100.0 books so IOC pricing is ~$100 (0.06 * 100 = $6).
    deps.exec.streams.inject_book(
        &("hyperliquid".into(), "BTC".into()),
        OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );
    deps.exec.streams.inject_book(
        &("entropy".into(), "io:BTC".into()),
        OrderBook {
            adapter_id: "entropy".into(),
            symbol: "io:BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );

    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        10,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
    assert!(!handled, "Step 2 lighter-leg top-up succeeded, should unblock strategy");
    // Leg A stopped at step 1 (1 attempt, NOT 4 ladder steps!).
    assert_eq!(fake_a.placed.lock().unwrap().len(), 1);
    // Leg B placed 1 same-direction buy (reduce_only = false) for 0.06.
    let pb = fake_b.placed.lock().unwrap().clone();
    assert_eq!(pb.len(), 1);
    assert_eq!(pb[0].side, "buy");
    assert!(!pb[0].reduce_only);
    assert!((pb[0].quantity - 0.06).abs() < 1e-9);
    assert!(deps.dust_exempt.lock().unwrap().is_empty());
}

#[tokio::test]
async fn dust_step_3_exempts_both_min_notional_and_retriggers_on_growth() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    *fake_a.min_notional_usd.lock().unwrap() = Some(10.0);
    *fake_b.min_notional_usd.lock().unwrap() = Some(10.0);
    deps.exec.streams.inject_book(
        &("hyperliquid".into(), "BTC".into()),
        OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );
    deps.exec.streams.inject_book(
        &("entropy".into(), "io:BTC".into()),
        OrderBook {
            adapter_id: "entropy".into(),
            symbol: "io:BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );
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
                    side: "short".into(),
                    qty: 0.99,
                    entry_price: 100.0,
                    mark_price: 100.0,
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
                    qty: 0.98,
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                }),
                now,
            ),
        );
    }
    let policy = RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 };
    // Round 1: Step 1 (leg A) fails min-notional -> Step 2 (leg B) fails min-notional -> Step 3 exempts & returns false.
    let h1 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(!h1, "Step 3 exemption must not block strategy");
    assert!(deps.dust_exempt.lock().unwrap().contains_key(&inst.id));
    let rest_calls_after_1 = fake_a
        .rest_position_calls
        .load(std::sync::atomic::Ordering::SeqCst);
    let placed_a_1 = fake_a.placed.lock().unwrap().len();

    // Round 2: Pre-REST fast path returns false with ZERO new REST calls and ZERO new orders!
    let h2 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(!h2);
    assert_eq!(
        fake_a.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst),
        rest_calls_after_1,
        "exempted dust must bypass REST fetch"
    );
    assert_eq!(fake_a.placed.lock().unwrap().len(), placed_a_1);

    // Round 3: Excess grows to 0.05 -> must re-trigger Step 1!
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.get_mut("acc-a").unwrap().positions[0].qty = 1.03;
    }
    let _ = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(
        fake_a.placed.lock().unwrap().len() > placed_a_1,
        "grown excess must re-trigger rescue"
    );
}

#[tokio::test]
async fn dust_step_5_bump_and_flatten_runs_once_and_guards_zero_fill() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    *fake_b.min_notional_usd.lock().unwrap() = Some(10.0);
    // Simulate 0-fill IOC on bump -> must NOT send enlarged flatten order, and must NOT loop!
    fake_b
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    deps.exec.streams.inject_book(
        &("entropy".into(), "io:BTC".into()),
        OrderBook {
            adapter_id: "entropy".into(),
            symbol: "io:BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert("acc-a".to_string(), make_live("acc-a", "hyperliquid", None, now));
        m.insert(
            "acc-b".to_string(),
            make_live(
                "acc-b",
                "entropy",
                Some(LivePosition {
                    symbol: "io:BTC".into(),
                    side: "long".into(),
                    qty: 0.01,
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                }),
                now,
            ),
        );
    }
    let policy = RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 };
    let _ = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    // Placed: 1 reduce_only attempt (rejected min-notional) + 1 bump attempt (0 fill) = 2 orders, NO enlarged flatten!
    let pb = fake_b.placed.lock().unwrap().clone();
    assert_eq!(pb.len(), 2, "must place Step 4 reduce_only + Step 5 bump only: {pb:?}");
    assert!(pb[0].reduce_only);
    assert!(!pb[1].reduce_only);
    assert!(deps.dust_bump_tried.lock().unwrap().contains_key(&inst.id));

    // Second tick: already tried AND still below min_notional -> ZERO additional orders!
    let _ = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert_eq!(fake_b.placed.lock().unwrap().len(), 2);
    assert!(fake_a.placed.lock().unwrap().is_empty());

    // P0-3 regression: if the naked position is now enlarged (>= min_notional, e.g.
    // after a filled Step-5 bump whose flatten failed transiently), `dust_bump_tried`
    // MUST NOT strand it — direct `reduce_only` flatten must still execute!
    fake_b.set_rest_positions(vec![LivePosition {
        symbol: "BTC".into(),
        side: "short".into(),
        qty: 0.15, // 0.15 * $100 = $15 >= $10 min_notional
        entry_price: 100.0,
        mark_price: 100.0,
        unrealized_pnl: 0.0,
    }]);
    let mut live_b2 = deps.exec.sync.live_map().read().unwrap().get("acc-b").unwrap().clone();
    live_b2.positions = vec![LivePosition {
        symbol: "BTC".into(),
        side: "short".into(),
        qty: 0.15,
        entry_price: 100.0,
        mark_price: 100.0,
        unrealized_pnl: 0.0,
    }];
    deps.exec.sync.live_map().write().unwrap().insert("acc-b".into(), live_b2);
    fake_b.min_notional_reject_reduce_only.store(false, std::sync::atomic::Ordering::SeqCst);
    let _ = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    let b_orders = fake_b.placed.lock().unwrap().clone();
    assert_eq!(
        b_orders.len(),
        3,
        "enlarged naked position (>= min_notional) must be flattened via reduce_only even when dust_bump_tried is set"
    );
    assert!(b_orders[2].reduce_only);
    assert!((b_orders[2].quantity - 0.15).abs() < 1e-9);
}

#[test]
fn detect_anomaly_catches_asymmetric_step_99pct_naked_exposure() {
    // P0-4 counterexample: step_a=0.01, step_b=1.0, net_a=+0.01, net_b=-1.00
    assert_eq!(
        detect_anomaly(0.01, 0.01, -1.00, 1.0),
        Some(ExposureAnomaly::Imbalanced { a_heavier: false })
    );
}
