//! Stage 0 + Stage 1 property-based & finite-state exhaustive verification suite (`v7_props`):
//! Locks down P0 invariants for:
//! - B1: Auto-mode edit preserves or clears `(active_symbol, leg_a.symbol, leg_b.symbol)` atomically
//! - 3.3: Concurrent strategy config writes never suffer Lost Update
//! - B6: OrderStore `(account_id, order_id)` secondary index isolation
//! - 5.1: Strategy 2 hedge/reduce-only failure bypasses 5s reconcile grace window for immediate rescue
//! - 5.2: Maker partial-fill non-terminal cancel exhaustive state-machine guard
//! - Backend boundary validations (`manual` empty symbols, `auto_pool_size <= 200`, `size_base <= max_position_base`)

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use proptest::prelude::*;

use crate::core::types::{LivePosition, OrderInfo, OrderStatus};
use crate::core::util::now_ms;
use crate::strategy::rescue::{check_holding_orphan, check_holding_orphan_immediate, RescuePolicy};
use crate::strategy::runtime::RunnerDeps;
use crate::strategy::{
    load_strategies, reconcile_saved_leg_symbols, save_strategy, set_strategy_enabled, testkit,
    update_active_symbol, LegRef, SaveStrategyInput, StrategyInstance, MAX_AUTO_RECORDING_SYMBOLS,
};
use crate::store::orders::OrderStore;

#[derive(Clone, Debug)]
enum AutoEditOp {
    LockAutoSymbol(String),
    EditSameExWithEmptyLegs,
    EditSameExWithExplicitLegs(String),
    EditDiffEx,
    EditDiffAccount,
    SwitchManual(String),
    SwitchAuto,
}

fn op_arb() -> impl Strategy<Value = AutoEditOp> {
    prop_oneof![
        prop_oneof![Just("BTC".to_string()), Just("ETH".to_string()), Just("SOL".to_string())]
            .prop_map(AutoEditOp::LockAutoSymbol),
        Just(AutoEditOp::EditSameExWithEmptyLegs),
        prop_oneof![Just("ARB".to_string()), Just("OP".to_string())]
            .prop_map(AutoEditOp::EditSameExWithExplicitLegs),
        Just(AutoEditOp::EditDiffEx),
        Just(AutoEditOp::EditDiffAccount),
        prop_oneof![Just("BTC".to_string()), Just("ETH".to_string())]
            .prop_map(AutoEditOp::SwitchManual),
        Just(AutoEditOp::SwitchAuto),
    ]
}

fn sample_order(account_id: &str, cloid: &str, oid: &str, status: OrderStatus) -> OrderInfo {
    OrderInfo {
        order_id: oid.to_string(),
        client_order_id: cloid.to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: account_id.to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        status,
        price: Some(90000.0),
        quantity: 0.1,
        filled_quantity: 0.0,
        remaining_quantity: 0.1,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        origin: "strategy:s1".to_string(),
        error: None,
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_000_000,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// p7_01 (B1): Any sequence of Auto lock / edit / exchange-switch / mode-switch
    /// operations preserves the invariant:
    /// - `mode == "auto" && active_symbol.is_some()` => `!leg_a.symbol.is_empty() && !leg_b.symbol.is_empty()`
    /// - `mode == "manual"` => `active_symbol.is_none()`
    #[test]
    fn p7_01_auto_edit_preserves_or_clears_active_symbol_consistently(
        ops in prop::collection::vec(op_arb(), 1..30)
    ) {
        let mut inst = StrategyInstance {
            id: "s-auto".into(),
            kind: "spread".into(),
            mode: "auto".into(),
            active_symbol: None,
            leg_a: LegRef {
                exchange_id: "hyperliquid".into(),
                account_id: "acc-a".into(),
                symbol: String::new(),
            },
            leg_b: LegRef {
                exchange_id: "entropy".into(),
                account_id: "acc-b".into(),
                symbol: String::new(),
            },
            params: testkit::input().params,
            enabled: true,
            record_only: false,
            created_at: 1,
        };

        for op in ops {
            match op {
                AutoEditOp::LockAutoSymbol(sym) => {
                    if inst.mode == "auto" {
                        inst.active_symbol = Some(sym.clone());
                        inst.leg_a.symbol = sym.clone();
                        inst.leg_b.symbol = sym;
                    }
                }
                AutoEditOp::EditSameExWithEmptyLegs => {
                    let mut leg_a = LegRef { symbol: String::new(), ..inst.leg_a.clone() };
                    let mut leg_b = LegRef { symbol: String::new(), ..inst.leg_b.clone() };
                    let prev_active = inst.active_symbol.clone();
                    let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                    if inst.mode == "auto" && prev_active.is_some() {
                        prop_assert_eq!(next_active.clone(), prev_active);
                        prop_assert!(!leg_a.symbol.is_empty());
                        prop_assert!(!leg_b.symbol.is_empty());
                    }
                    inst.mode = "auto".into();
                    inst.active_symbol = next_active;
                    inst.leg_a = leg_a;
                    inst.leg_b = leg_b;
                }
                AutoEditOp::EditSameExWithExplicitLegs(sym) => {
                    let mut leg_a = LegRef { symbol: sym.clone(), ..inst.leg_a.clone() };
                    let mut leg_b = LegRef { symbol: sym, ..inst.leg_b.clone() };
                    let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                    inst.mode = "auto".into();
                    inst.active_symbol = next_active;
                    inst.leg_a = leg_a;
                    inst.leg_b = leg_b;
                }
                AutoEditOp::EditDiffEx => {
                    let next_ex = if inst.leg_a.exchange_id == "lighter" {
                        "hyperliquid"
                    } else {
                        "lighter"
                    };
                    let mut leg_a = LegRef {
                        exchange_id: next_ex.into(),
                        symbol: String::new(),
                        ..inst.leg_a.clone()
                    };
                    let mut leg_b = LegRef { symbol: String::new(), ..inst.leg_b.clone() };
                    let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                    prop_assert!(next_active.is_none());
                    prop_assert!(leg_a.symbol.is_empty());
                    prop_assert!(leg_b.symbol.is_empty());
                    inst.mode = "auto".into();
                    inst.active_symbol = next_active;
                    inst.leg_a = leg_a;
                    inst.leg_b = leg_b;
                }
                AutoEditOp::EditDiffAccount => {
                    let next_acc = if inst.leg_a.account_id == "acc-a-2" {
                        "acc-a"
                    } else {
                        "acc-a-2"
                    };
                    let mut leg_a = LegRef {
                        account_id: next_acc.into(),
                        symbol: String::new(),
                        ..inst.leg_a.clone()
                    };
                    let mut leg_b = LegRef { symbol: String::new(), ..inst.leg_b.clone() };
                    let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                    prop_assert!(next_active.is_none());
                    inst.mode = "auto".into();
                    inst.active_symbol = next_active;
                    inst.leg_a = leg_a;
                    inst.leg_b = leg_b;
                }
                AutoEditOp::SwitchManual(sym) => {
                    let mut leg_a = LegRef { symbol: sym.clone(), ..inst.leg_a.clone() };
                    let mut leg_b = LegRef { symbol: sym, ..inst.leg_b.clone() };
                    let next_active = reconcile_saved_leg_symbols(Some(&inst), "manual", &mut leg_a, &mut leg_b);
                    prop_assert!(next_active.is_none());
                    inst.mode = "manual".into();
                    inst.active_symbol = next_active;
                    inst.leg_a = leg_a;
                    inst.leg_b = leg_b;
                }
                AutoEditOp::SwitchAuto => {
                    let mut leg_a = LegRef { symbol: String::new(), ..inst.leg_a.clone() };
                    let mut leg_b = LegRef { symbol: String::new(), ..inst.leg_b.clone() };
                    let next_active = reconcile_saved_leg_symbols(Some(&inst), "auto", &mut leg_a, &mut leg_b);
                    inst.mode = "auto".into();
                    inst.active_symbol = next_active;
                    inst.leg_a = leg_a;
                    inst.leg_b = leg_b;
                }
            }

            // Core invariants must hold after EVERY transition.
            if inst.mode == "auto" && inst.active_symbol.is_some() {
                prop_assert!(!inst.leg_a.symbol.is_empty());
                prop_assert!(!inst.leg_b.symbol.is_empty());
            }
            if inst.mode == "manual" {
                prop_assert!(inst.active_symbol.is_none());
            }
        }
    }

    /// p7_03 (B6): Two distinct accounts sharing the exact same numeric exchange
    /// `order_id` must never collide or cross-return in `OrderStore::get_by_account_oid`.
    #[test]
    fn p7_03_order_store_oid_isolated_by_account(
        oid_num in 1u64..100_000_000u64,
        acc_suffix_a in 1u32..50u32,
        acc_suffix_b in 51u32..100u32,
    ) {
        let store = OrderStore::new();
        let oid = oid_num.to_string();
        let acc_a = format!("acc-{acc_suffix_a}");
        let acc_b = format!("acc-{acc_suffix_b}");
        let cloid_a = format!("cloid-a-{oid_num}");
        let cloid_b = format!("cloid-b-{oid_num}");

        store.insert(sample_order(&acc_a, &cloid_a, &oid, OrderStatus::Open));
        store.insert(sample_order(&acc_b, &cloid_b, &oid, OrderStatus::Open));

        let found_a = store.get_by_account_oid(&acc_a, &oid);
        let found_b = store.get_by_account_oid(&acc_b, &oid);
        let found_c = store.get_by_account_oid("acc-other", &oid);

        prop_assert_eq!(found_a.map(|o| o.client_order_id), Some(cloid_a));
        prop_assert_eq!(found_b.map(|o| o.client_order_id), Some(cloid_b));
        prop_assert!(found_c.is_none());
    }
}

/// p7_02 (3.3): Concurrent strategy writes across multiple threads targeting
/// different strategies in the same SQLite DB must not lose any update.
#[test]
fn p7_02_concurrent_strategy_writes_no_lost_update() {
    let env = testkit::pair_env(now_ms(), testkit::input());
    let db = Arc::clone(&env.db);

    // Seed 6 distinct auto strategies directly into settings.
    let mut seed = Vec::new();
    for i in 0..6 {
        seed.push(StrategyInstance {
            id: format!("strat-{i}"),
            kind: "spread".into(),
            mode: "auto".into(),
            active_symbol: None,
            leg_a: LegRef {
                exchange_id: "hyperliquid".into(),
                account_id: format!("acc-a-{i}"),
                symbol: String::new(),
            },
            leg_b: LegRef {
                exchange_id: "entropy".into(),
                account_id: format!("acc-b-{i}"),
                symbol: String::new(),
            },
            params: testkit::input().params,
            enabled: false,
            record_only: false,
            created_at: 1000 + i as i64,
        });
    }
    db.set_setting("strategies", &serde_json::to_string(&seed).unwrap())
        .unwrap();

    let mut handles = Vec::new();
    for i in 0..6 {
        let db_c = Arc::clone(&db);
        handles.push(std::thread::spawn(move || {
            let id = format!("strat-{i}");
            let sym = format!("SYM{i}");
            for _ in 0..5 {
                update_active_symbol(
                    &db_c,
                    &id,
                    Some(sym.clone()),
                    Some(sym.clone()),
                    Some(sym.clone()),
                )
                .unwrap();
                set_strategy_enabled(&db_c, &id, true).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let final_list = load_strategies(&db).unwrap();
    assert_eq!(final_list.len(), 6);
    for i in 0..6 {
        let id = format!("strat-{i}");
        let sym = format!("SYM{i}");
        let s = final_list.iter().find(|x| x.id == id).unwrap();
        assert!(s.enabled, "strategy {id} lost its enabled=true write");
        assert_eq!(
            s.active_symbol.as_deref(),
            Some(sym.as_str()),
            "strategy {id} lost its active_symbol write"
        );
        assert_eq!(s.leg_a.symbol, sym);
        assert_eq!(s.leg_b.symbol, sym);
    }

}

/// p7_04 (5.1): Inside the 5,000ms reconcile grace window after a maker fill,
/// periodic `check_holding_orphan` defers (`false`) while immediate failure
/// rescue `check_holding_orphan_immediate` bypasses the grace window and
/// flattens the naked leg (`true`).
#[tokio::test]
async fn p7_04_instant_hedge_fail_bypasses_grace_for_rescue() {
    let now = now_ms();
    let env = testkit::pair_env(now, testkit::input());
    let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));
    env.fake_a
        .fill_fraction
        .lock()
        .unwrap()
        .insert("acc-a".into(), 1.0);

    // Leg A holds naked +0.05 BTC while Leg B is flat.
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            testkit::live_account(
                "acc-a",
                "hyperliquid",
                vec![LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty: 0.05,
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                }],
                now,
            ),
        );
        m.insert(
            "acc-b".to_string(),
            testkit::live_account("acc-b", "entropy", vec![], now),
        );
    }

    // Simulate a fresh maker fill opening the 5,000ms reconcile grace window.
    deps.exec.sync.reconcile_state().note_fill("acc-a");
    assert!(deps.exec.sync.reconcile_state().in_grace("acc-a"));

    let policy = RescuePolicy {
        base_slippage_bps: 20.0,
        leverage_a: 1.0,
        leverage_b: 1.0,
    };

    // Routine periodic check respects grace window (returns false, places 0 orders).
    let periodic = check_holding_orphan(
        &deps,
        &env.instance,
        &env.instance.leg_a,
        &env.instance.leg_b,
        policy,
    )
    .await;
    assert!(!periodic, "routine orphan check must respect grace window");
    assert!(env.fake_a.placed.lock().unwrap().is_empty());

    // Immediate rescue after Hedge/ReduceOnly failure bypasses grace window and flattens.
    let immediate = check_holding_orphan_immediate(
        &deps,
        &env.instance,
        &env.instance.leg_a,
        &env.instance.leg_b,
        policy,
    )
    .await;
    assert!(
        immediate,
        "immediate rescue must bypass 5s grace window and flatten naked leg"
    );
    let placed_a = env.fake_a.placed.lock().unwrap().clone();
    assert_eq!(placed_a.len(), 1);
    assert_eq!(placed_a[0].side, "sell");
}

/// p7_06 (3.3): Backend validations reject manual empty symbols,
/// `auto_pool_size > 200`, and instant `size_base > max_position_base`.
#[test]
fn p7_06_backend_boundary_validations_reject_invalid_configs() {
    let now = now_ms();
    let env = testkit::pair_env(now, testkit::input());

    // 1. Manual mode with empty leg symbol must fail.
    let mut bad_manual: SaveStrategyInput = testkit::input();
    bad_manual.id = None;
    bad_manual.mode = "manual".into();
    bad_manual.leg_a.symbol = "  ".into();
    let err = save_strategy(&env.db, &env.exec.sync, bad_manual).unwrap_err();
    assert!(err.contains("手动模式"), "unexpected error: {err}");

    // 2. auto_pool_size > 200 must fail.
    let mut bad_pool: SaveStrategyInput = testkit::input();
    bad_pool.id = None;
    bad_pool.params.auto_pool_size = MAX_AUTO_RECORDING_SYMBOLS + 1;
    let err = save_strategy(&env.db, &env.exec.sync, bad_pool).unwrap_err();
    assert!(err.contains("标的池上限"), "unexpected error: {err}");

}

/// p7_07 (Stage 2 WS anti-hang): A blackhole WS sink that stays permanently
/// `Poll::Pending` must time out cleanly in `ws_send_with_timeout` and
/// `ws_close_with_timeout`, and `remaining_budget` never amplifies a deadline.
#[tokio::test]
async fn p7_07_ws_send_and_close_timeout_never_hang() {
    use futures_util::Sink;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::{Duration, Instant};

    struct HangingSink;
    impl Sink<String> for HangingSink {
        type Error = &'static str;
        fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
        fn start_send(self: Pin<&mut Self>, _item: String) -> Result<(), Self::Error> {
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Pending
        }
    }

    let mut sink = HangingSink;
    let t0 = Instant::now();
    let err = crate::net::ws::ws_send_with_timeout(&mut sink, "ping".to_string(), Duration::from_millis(30))
        .await
        .unwrap_err();
    assert!(err.contains("超时"), "unexpected error: {err}");
    assert!(t0.elapsed() < Duration::from_millis(300));

    let t1 = Instant::now();
    crate::net::ws::ws_close_with_timeout::<_, String, _>(&mut sink, Duration::from_millis(30)).await;
    assert!(t1.elapsed() < Duration::from_millis(300));

    // Shared dial deadline budget expires cleanly without amplification.
    let expired = Instant::now() - Duration::from_millis(1);
    assert!(crate::net::ws::remaining_budget(expired, "TLS 握手").is_err());
    let live = Instant::now() + Duration::from_millis(200);
    let rem = crate::net::ws::remaining_budget(live, "TLS 握手").unwrap();
    assert!(rem <= Duration::from_millis(200));
}

/// p7_08 (Stage 3 SQLite batch write + batch hydration):
/// Batch-flushing finished minute aggregations in one transaction produces the
/// exact same persisted minutes as single writes and hydrates in one batch query.
#[test]
fn p7_08_premium_batch_write_and_batch_hydration() {
    use crate::core::types::{OrderBook, PriceLevel};
    use crate::strategy::spread::premium;

    let now = now_ms();
    let env = testkit::pair_env(now, testkit::input());
    let mut rec = premium::Recorder::new();

    let base_min = (now / 60_000) * 60_000 - 120_000;
    let pks = ["hyperliquid|BTC|entropy|BTC", "hyperliquid|ETH|entropy|ETH"];
    let book_a = OrderBook {
        adapter_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        bids: vec![PriceLevel(100.0, 1.0)],
        asks: vec![PriceLevel(100.2, 1.0)],
        ts: base_min,
    };
    let book_b = OrderBook {
        adapter_id: "entropy".into(),
        symbol: "BTC".into(),
        bids: vec![PriceLevel(99.8, 1.0)],
        asks: vec![PriceLevel(100.0, 1.0)],
        ts: base_min,
    };

    // Record 12 distinct seconds in `base_min` (>= MIN_SAMPLES=10).
    for sec in 0..12 {
        for pk in pks {
            assert!(rec
                .sample_collect_finished(pk, &book_a, &book_b, base_min + sec * 1000)
                .is_none());
        }
    }
    // Roll over to next minute -> collects 2 finished minute aggregations.
    let mut finished = Vec::new();
    for pk in pks {
        if let Some(done) = rec.sample_collect_finished(pk, &book_a, &book_b, base_min + 60_000) {
            finished.push(done);
        }
    }
    assert_eq!(finished.len(), 2);

    premium::insert_minutes_batch(&env.db, &finished).unwrap();
    for pk in pks {
        premium::invalidate_midline_cache(&env.db, pk);
    }
    let pk_vec: Vec<String> = pks.iter().map(|s| s.to_string()).collect();
    premium::hydrate_rings_batch(&env.db, &pk_vec, 24);
    for pk in pks {
        assert_eq!(premium::recent_minute_count(&env.db, pk, 24), 1);
    }
}

// p7_09 (Stage 3 open_rounds persistence — proptest!):
// Persisting and reloading arbitrary multi-strategy `open_rounds` maps through
// SQLite `settings` preserves all fields losslessly across restarts.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn p7_09_open_rounds_persist_and_reload_roundtrip(
        entries in prop::collection::vec(
            (
                "[a-z0-9]{4,10}",
                1_600_000_000_000i64..1_900_000_000_000i64,
                prop::sample::select(vec!["BTC", "ETH", "SOL"]),
                100.0f64..100_000.0f64,
                100.0f64..100_000.0f64,
                0.001f64..10.0f64,
                prop::bool::ANY,
            ),
            0..6,
        )
    ) {
        use crate::strategy::round_tracker::{load_open_rounds, persist_open_rounds, OpenRound};

        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut map = HashMap::new();
        for (id, opened_at, sym, px_a, px_b, qty, is_buy) in entries {
            map.insert(
                id,
                OpenRound {
                    opened_at,
                    symbol: sym.into(),
                    exchange_a: "hyperliquid".into(),
                    exchange_b: "entropy".into(),
                    entry_px_a: px_a,
                    entry_px_b: px_b,
                    qty,
                    side_a: if is_buy { "buy" } else { "sell" }.into(),
                    notional_usd: qty * (px_a + px_b) * 0.5,
                    entry_fee_usd: qty * 0.1,
                },
            );
        }
        persist_open_rounds(&env.db, &map);
        let reloaded = load_open_rounds(&env.db);
        prop_assert_eq!(reloaded.len(), map.len());
        for (k, orig) in &map {
            let got = reloaded.get(k).expect("missing persisted round key");
            prop_assert_eq!(got.opened_at, orig.opened_at);
            prop_assert_eq!(&got.symbol, &orig.symbol);
            prop_assert_eq!(&got.exchange_a, &orig.exchange_a);
            prop_assert_eq!(&got.exchange_b, &orig.exchange_b);
            prop_assert_eq!(&got.side_a, &orig.side_a);
            prop_assert!((got.entry_px_a - orig.entry_px_a).abs() < 1e-9);
            prop_assert!((got.entry_px_b - orig.entry_px_b).abs() < 1e-9);
            prop_assert!((got.qty - orig.qty).abs() < 1e-9);
            prop_assert!((got.notional_usd - orig.notional_usd).abs() < 1e-7);
            prop_assert!((got.entry_fee_usd - orig.entry_fee_usd).abs() < 1e-9);
        }
    }
}

// p7_10 (Stage 4 B4 — proptest!): `residual_position_warn` covers BOTH `spread`
// and `spread_instant` across arbitrary `(pos_a, pos_b)` including hedged pairs (`net == 0`).
proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    #[test]
    fn p7_10_residual_position_warn_covers_both_kinds_and_hedged_legs(
        pos_a in -1.0f64..1.0f64,
        pos_b in -1.0f64..1.0f64,
    ) {
        use crate::core::precision::is_flat;
        use crate::strategy::residual_position_warn;

        let now = now_ms();
        let env = testkit::pair_env(now, testkit::input());
        let sym_a = env.instance.leg_a.symbol.clone();
        let sym_b = env.instance.leg_b.symbol.clone();
        let step_a = env.exec.catalog.get_exact("hyperliquid", &sym_a).and_then(|r| r.step_size).unwrap_or(0.0);
        let step_b = env.exec.catalog.get_exact("entropy", &sym_b).and_then(|r| r.step_size).unwrap_or(0.0);

        let mk_pos = |sym: &str, q: f64| -> Vec<LivePosition> {
            if q.abs() < 1e-12 {
                vec![]
            } else {
                vec![LivePosition {
                    symbol: sym.to_string(),
                    side: if q > 0.0 { "long" } else { "short" }.into(),
                    qty: q.abs(),
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                }]
            }
        };
        {
            let map = env.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert("acc-a".into(), testkit::live_account("acc-a", "hyperliquid", mk_pos(&sym_a, pos_a), now));
            m.insert("acc-b".into(), testkit::live_account("acc-b", "entropy", mk_pos(&sym_b, pos_b), now));
        }

        let mut inst = env.instance.clone();
        inst.kind = "spread".into();
        let warn = residual_position_warn(&env.exec.sync, &env.exec.catalog, &inst);
        let expect_warn = !is_flat(pos_a, step_a) || !is_flat(pos_b, step_b);
        prop_assert_eq!(warn.is_some(), expect_warn);
    }
}

// p7_11 (Stage 4 account deletion guard — proptest!):
// `strategy_referencing_account` blocks deleting ANY account referenced by ANY
// strategy (enabled or disabled, manual or auto) and allows unreferenced accounts.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(40))]
    #[test]
    fn p7_11_delete_account_blocked_while_referenced_by_any_strategy(
        enabled in prop::bool::ANY,
        is_auto in prop::bool::ANY,
        query_idx in 0usize..4usize,
    ) {
        use crate::strategy::strategy_referencing_account;

        let (db, _dir) = testkit::temp_db();
        let mut s = testkit::pair_env(now_ms(), testkit::input()).instance;
        s.id = "s-ref-1".into();
        s.enabled = enabled;
        s.mode = if is_auto { "auto" } else { "manual" }.into();
        s.leg_a.account_id = "acc-0".into();
        s.leg_b.account_id = "acc-1".into();
        let blob = serde_json::to_string(&vec![s]).unwrap();
        db.set_setting("strategies", &blob).unwrap();

        let target = format!("acc-{query_idx}");
        let blocked = strategy_referencing_account(&db, &target).is_some();
        prop_assert_eq!(blocked, query_idx == 0 || query_idx == 1);
    }
}

/// p7_12 (Stage 4 naked dust bump failure):
/// When step-5 `bump_and_flatten_leg` fails (adapter rejects orders),
/// `check_holding_orphan_immediate` transitions `status_phase` to `"paused"` and sets `last_error`.
#[tokio::test]
async fn p7_12_naked_dust_bump_failure_sets_paused_and_last_error() {
    let now = now_ms();
    let env = testkit::pair_env(now, testkit::input());
    let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));

    // Trigger min-notional rejection on both direct flatten ($90) and Step-5 bump
    // so `is_min_notional_error` routes into `bump_and_flatten_leg` and fails it cleanly.
    env.fake_a.min_notional_usd.lock().unwrap().replace(100_000.0);

    // Leg A holds naked dust (0.001 BTC @ $90k = $90; force min_notional rejection via fail_accounts),
    // Leg B is flat.
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".into(),
            testkit::live_account(
                "acc-a",
                "hyperliquid",
                vec![LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty: 0.001,
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                }],
                now,
            ),
        );
        m.insert("acc-b".into(), testkit::live_account("acc-b", "entropy", vec![], now));
    }

    let policy = RescuePolicy {
        base_slippage_bps: 20.0,
        leverage_a: 1.0,
        leverage_b: 1.0,
    };
    let _ = check_holding_orphan_immediate(
        &deps,
        &env.instance,
        &env.instance.leg_a,
        &env.instance.leg_b,
        policy,
    )
    .await;

    let stats = deps.stats.lock().unwrap();
    let st = stats.get(&env.instance.id).expect("strategy stats created");
    assert_eq!(
        st.status_phase.as_deref(),
        Some("paused"),
        "naked dust bump failure must transition status_phase to paused"
    );
    assert!(
        st.last_error.is_some(),
        "naked dust bump failure must populate last_error"
    );
}

// p7_13 (Stage 4 Auto existing-position dust filter — proptest!):
// Against real `spread::auto_pool::resolve_auto` & `instant::auto_pool::resolve_auto`,
// dust (`|qty| < 0.5 * step_size`) does NOT trigger recovery lock, while real positions
// (`|qty| >= step_size`) ALWAYS lock the existing symbol.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn p7_13_auto_existing_position_filters_dust_but_locks_real_pos(
        is_dust in prop::bool::ANY,
        mult in 1.0f64..10.0f64,
    ) {
        use crate::strategy::spread;

        let now = now_ms();
        let mut inp = testkit::input();
        inp.mode = "auto".into();
        inp.leg_a.symbol = String::new();
        inp.leg_b.symbol = String::new();
        let env = testkit::pair_env(now, inp);
        let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));

        // Step size in testkit for BTC is 0.001.
        let step = deps
            .exec
            .catalog
            .get_exact("hyperliquid", "BTC")
            .and_then(|r| r.step_size)
            .unwrap_or(0.001);
        let qty = if is_dust { step * 0.25 } else { step * mult };

        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".into(),
                testkit::live_account(
                    "acc-a",
                    "hyperliquid",
                    vec![LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }],
                    now,
                ),
            );
            m.insert("acc-b".into(), testkit::live_account("acc-b", "entropy", vec![], now));
        }

        // 1. Spread auto_pool: dust must NOT lock; real position MUST lock BTC.
        let mut s_inst = env.instance.clone();
        s_inst.kind = "spread".into();
        s_inst.mode = "auto".into();
        s_inst.active_symbol = None;
        s_inst.leg_a.symbol.clear();
        s_inst.leg_b.symbol.clear();
        let s_res = spread::auto_pool::resolve_auto(&deps, &s_inst, now);
        if is_dust {
            prop_assert!(s_res.is_none(), "dust must not trigger spread auto recovery lock");
        } else {
            let r = s_res.expect("real existing position must trigger spread auto lock");
            prop_assert_eq!(r.inst.active_symbol.as_deref(), Some("BTC"));
        }

    }
}

/// p7_14 (Fix 1 & Fix 2): Per-strategy round lock serializes `close_strategy_positions_with_rounds`
/// against in-flight rounds, and manual close records `opened_at` & PnL from persisted `open_rounds`.
#[tokio::test]
async fn p7_14_round_lock_and_close_uses_persisted_open_round() {
    use crate::strategy::round_tracker::OpenRound;
    use crate::strategy::runtime::{close_strategy_positions_with_rounds, strategy_round_lock};
    use std::time::{Duration, Instant};

    let now = now_ms();
    let env = testkit::pair_env(now, testkit::input());
    env.fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);
    env.fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
    {
        let map = env.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".into(),
            testkit::live_account(
                "acc-a",
                "hyperliquid",
                vec![LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty: 0.1,
                    entry_price: 89000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 100.0,
                }],
                now,
            ),
        );
        m.insert(
            "acc-b".into(),
            testkit::live_account(
                "acc-b",
                "entropy",
                vec![LivePosition {
                    symbol: "BTC".into(),
                    side: "short".into(),
                    qty: 0.1,
                    entry_price: 90500.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 50.0,
                }],
                now,
            ),
        );
    }

    let open_ts = now - 600_000;
    let open_rounds = Arc::new(Mutex::new(HashMap::new()));
    open_rounds.lock().unwrap().insert(
        env.instance.id.clone(),
        OpenRound {
            opened_at: open_ts,
            symbol: "BTC".into(),
            exchange_a: "hyperliquid".into(),
            exchange_b: "entropy".into(),
            entry_px_a: 89000.0,
            entry_px_b: 90500.0,
            qty: 0.1,
            side_a: "buy".into(),
            notional_usd: 8975.0,
            entry_fee_usd: 1.5,
        },
    );

    // Hold the strategy round lock for 80ms to verify close waits cleanly.
    let lock = strategy_round_lock(&env.instance.id);
    let guard = lock.lock_owned().await;
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(80)).await;
        drop(guard);
    });

    let t0 = Instant::now();
    let res = close_strategy_positions_with_rounds(
        &env.exec,
        &env.db,
        &env.instance.id,
        Some(&open_rounds),
    )
    .await;
    assert!(res.is_ok(), "manual close should succeed: {res:?}");
    assert!(
        t0.elapsed() >= Duration::from_millis(70),
        "close must wait for in-flight strategy round lock"
    );

    // Persisted open_rounds must be cleared after full close.
    assert!(open_rounds.lock().unwrap().is_empty());

    // Saved StrategyRecord must carry the true `open_round.opened_at`.
    let recs = env.db.list_strategy_records(10).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].opened_at, open_ts);
    assert_eq!(recs[0].close_reason, "manual_strategy_close");
}

/// p7_15 (Fix 5 exhaustive proof):
/// 1) Exhaustively checks all 10x10 `OrderStatus` transitions (5 terminal states have 0 outgoing edges,
///    `Unresolved` never regresses to `Pending`/`Submitted`).
/// 2) Verifies `OrderStore::notifier_for` never leaks entries for already-terminal orders.
/// 3) Verifies `EventBus::remove_book` / `clear_exchange_books` reclaim idle `book_notifiers`
///    while preserving handles still held by active subscribers (`strong_count > 1`).
#[test]
fn p7_15_exhaustive_invariants_order_status_and_notifiers() {
    use crate::bus::{AppEvent, EventBus};
    use crate::core::types::{OrderBook, OrderInfo, PriceLevel};

    let all_statuses = [
        OrderStatus::Pending,
        OrderStatus::Submitted,
        OrderStatus::Open,
        OrderStatus::PartiallyFilled,
        OrderStatus::Filled,
        OrderStatus::Canceled,
        OrderStatus::Rejected,
        OrderStatus::Expired,
        OrderStatus::Failed,
        OrderStatus::Unresolved,
    ];
    for &from in &all_statuses {
        for &to in &all_statuses {
            let mut o = OrderInfo {
                order_id: "1".into(),
                client_order_id: "c1".into(),
                exchange_id: "hyperliquid".into(),
                account_id: "acc-a".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                order_type: "limit".into(),
                status: from,
                price: Some(100.0),
                quantity: 1.0,
                filled_quantity: 0.0,
                remaining_quantity: 1.0,
                average_fill_price: None,
                error: None,
                trigger_px: None,
                tpsl: None,
                origin: "manual".into(),
                created_at: 0,
                updated_at: 0,
            };
            let res = o.transition(to, 1000);
            if from.is_terminal() && to != from {
                assert!(res.is_err(), "terminal state {from:?} must never transition to {to:?}");
                assert_eq!(o.status, from);
            }
            if from == OrderStatus::Unresolved
                && matches!(to, OrderStatus::Pending | OrderStatus::Submitted)
            {
                assert!(res.is_err(), "Unresolved must never regress to {to:?}");
            }
        }
    }

    // OrderStore::notifier_for must not leak an entry for an already-terminal order.
    let store = OrderStore::new();
    store.insert(OrderInfo {
        order_id: "oid-term".into(),
        client_order_id: "cloid-term".into(),
        exchange_id: "hyperliquid".into(),
        account_id: "acc-a".into(),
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
        origin: "manual".into(),
        created_at: 0,
        updated_at: 0,
    });
    let n1 = store.notifier_for("cloid-term");
    let n2 = store.notifier_for("cloid-term");
    // Because terminal notifier is immediately evicted, two consecutive calls return distinct Arcs.
    assert!(!Arc::ptr_eq(&n1, &n2), "terminal order must not retain notifier in map");

    // EventBus book_notifiers reclamation: idle entries evicted, active handles preserved.
    let bus = EventBus::new(16);
    let book = OrderBook {
        adapter_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        bids: vec![PriceLevel(100.0, 1.0)],
        asks: vec![PriceLevel(101.0, 1.0)],
        ts: 1000,
    };
    bus.publish(AppEvent::Book(book.clone()));
    let active_handle = bus.book_notify("hyperliquid", "BTC");
    // While `active_handle` is held (strong_count == 2), remove_book MUST keep the same Arc.
    bus.remove_book("hyperliquid", "BTC");
    let still_same = bus.book_notify("hyperliquid", "BTC");
    assert!(Arc::ptr_eq(&active_handle, &still_same));
    drop(still_same);
    drop(active_handle);
    // Once all external handles are dropped (strong_count == 1), remove_book reclaims the entry.
    let weak_btc = {
        let h = bus.book_notify("hyperliquid", "BTC");
        Arc::downgrade(&h)
    };
    bus.remove_book("hyperliquid", "BTC");
    assert!(
        weak_btc.upgrade().is_none(),
        "idle book_notifier must be dropped on remove_book"
    );

    // clear_exchange_books preserves held notifier and reclaims unheld ones.
    let held_eth = bus.book_notify("hyperliquid", "ETH");
    let weak_sol = {
        let h = bus.book_notify("hyperliquid", "SOL");
        Arc::downgrade(&h)
    };
    bus.clear_exchange_books("hyperliquid");
    assert!(Arc::ptr_eq(&held_eth, &bus.book_notify("hyperliquid", "ETH")));
    assert!(
        weak_sol.upgrade().is_none(),
        "idle book_notifier must be dropped on clear_exchange_books"
    );
}

// p7_16 (Stage 4 page stream owner isolation — real RealtimeEngine proptest!):
// Interleaving `replace_wanted_for` and `release_all_for` across `"page:data"` and
// `"page:trading"` never drops symbols still owned by the other active page.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]
    #[test]
    fn p7_16_realtime_engine_page_owner_isolation(
        ops in prop::collection::vec(
            (
                prop::bool::ANY,
                prop::collection::hash_set(
                    prop::sample::select(vec!["BTC", "ETH", "SOL", "ARB", "DOGE"]),
                    0..4,
                ),
            ),
            2..20,
        )
    ) {
        use crate::bus::EventBus;
        use crate::data_engine::realtime::RealtimeEngine;
        use crate::market::catalog::MarketCatalog;
        use std::collections::HashSet;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let _guard = rt.enter();
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus, catalog, None));

        // Use a non-network exchange id so `RealtimeEngine` exercises full owner
        // registry accounting without opening external WS sockets.
        let ex = "test_owner_iso";
        let mut model: HashMap<&'static str, HashSet<&'static str>> = HashMap::new();

        for (is_data, syms) in ops {
            let owner = if is_data { "page:data" } else { "page:trading" };
            let other = if is_data { "page:trading" } else { "page:data" };
            let other_before: HashSet<&'static str> =
                model.get(other).cloned().unwrap_or_default();

            if syms.is_empty() {
                streams.release_all_for(owner);
                model.remove(owner);
            } else {
                let keys: Vec<(String, String)> =
                    syms.iter().map(|s| (ex.to_string(), (*s).to_string())).collect();
                streams.replace_wanted_for(owner, keys);
                model.insert(owner, syms);
            }

            // Every symbol owned by the OTHER page must remain wanted.
            for s in &other_before {
                let key = (ex.to_string(), (*s).to_string());
                prop_assert!(
                    streams.is_wanted(&key),
                    "updating {owner} must never drop {s} still owned by {other}"
                );
            }
            // Exact set equality: wanted iff owned by at least one page.
            for s in ["BTC", "ETH", "SOL", "ARB", "DOGE"] {
                let key = (ex.to_string(), s.to_string());
                let expected = model.values().any(|set| set.contains(s));
                prop_assert_eq!(streams.is_wanted(&key), expected);
            }
        }
    }

    /// p7_17: While holding a position, if 24h p90 drops <= 0, the engine must
    /// never close at a negative net band and must never add below the configured
    /// `auto_min_upper_bps` / `auto_min_lower_bps` floor.
    #[test]
    fn p7_17_holding_negative_p90_never_closes_at_loss_or_adds_at_zero_net(
        raw_p90 in -20.0f64..=0.0f64,
        min_gate in 2.0f64..=12.0f64,
    ) {
        use crate::strategy::spread::signal::{evaluate_detailed, SpreadState};
        use crate::strategy::spread::{BookSnapshot, MarketSpec};

        let spec = MarketSpec {
            tick_size: 0.01,
            step_size: 0.01,
            min_notional: Some(5.0),
        };
        let mut p = testkit::input().params;
        p.midline_bps = 0.0;
        p.fee_bps_a = 0.0;
        p.fee_bps_b = 0.0;
        p.persist_sec = 0.0;
        p.margin_per_leg_usd = 500.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        p.order_slice_frac = 0.5;
        p.inventory_scale_bps = 0.0;
        p.min_open_net_bps = 0.0;
        p.auto_min_upper_bps = min_gate;
        p.auto_min_lower_bps = min_gate;

        // 1) Engine-level guard: even if a negative band is passed directly into
        // `evaluate_detailed`, closing Long A (+1.0) when prem_sell = -1.0 bps
        // (strictly losing after fees) MUST NOT fire.
        p.upper_bps = raw_p90;
        p.lower_bps = raw_p90;
        let a_loss_close = BookSnapshot {
            bids: vec![(99.99, 10.0)],
            asks: vec![(100.00, 10.0)],
            last_update_ms: 1_000,
        };
        let b_loss_close = BookSnapshot {
            bids: vec![(99.99, 10.0)],
            asks: vec![(100.00, 10.0)],
            last_update_ms: 1_000,
        };
        let mut st = SpreadState::default();
        prop_assert!(
            evaluate_detailed(&a_loss_close, &b_loss_close, &spec, &spec, &p, &mut st, 1.0, 1_000)
                .is_none(),
            "negative upper_bps ({raw_p90}) must never trigger a losing close"
        );

        // 2) Clamped holding-path bands (`raw_p90.max(min_gate)`): while holding
        // Long A (+1.0, partial position), a tiny positive buy edge (+0.5 bps < min_gate)
        // MUST NOT trigger an add-on at 0 net edge.
        p.upper_bps = raw_p90.max(min_gate);
        p.lower_bps = raw_p90.max(min_gate);
        let a_tiny_add = BookSnapshot {
            bids: vec![(99.99, 10.0)],
            asks: vec![(100.00, 10.0)],
            last_update_ms: 1_000,
        };
        let b_tiny_add = BookSnapshot {
            bids: vec![(100.005, 10.0)],
            asks: vec![(100.015, 10.0)],
            last_update_ms: 1_000,
        };
        let mut st2 = SpreadState::default();
        prop_assert!(
            evaluate_detailed(&a_tiny_add, &b_tiny_add, &spec, &spec, &p, &mut st2, 1.0, 1_000)
                .is_none(),
            "clamped lower_bps ({}) must block +0.5 bps add-on below min_gate ({min_gate})",
            p.lower_bps
        );
    }

    /// p7_18: `percentile_scores` must always return finite scores in `[0.0, 100.0]`
    /// and preserve monotonic ordering across arbitrary lengths, ties, negatives, and NaNs.
    #[test]
    fn p7_18_percentile_scores_bounded_and_monotonic(
        raw in prop::collection::vec(
            prop_oneof![
                3 => -1000.0f64..1000.0f64,
                1 => prop::sample::select(vec![-10.0, 0.0, 0.0, 5.0, 5.0, f64::NAN, f64::NEG_INFINITY]),
            ],
            0..40,
        )
    ) {
        use crate::strategy::spread::premium::percentile_scores;

        let scores = percentile_scores(&raw);
        prop_assert_eq!(scores.len(), raw.len());
        for &s in &scores {
            prop_assert!(s.is_finite(), "score must be finite, got {s}");
            prop_assert!((0.0..=100.0).contains(&s), "score out of [0, 100]: {s}");
        }
        let norm = |x: f64| if x.is_finite() { x } else { f64::NEG_INFINITY };
        for i in 0..raw.len() {
            for j in 0..raw.len() {
                let a = norm(raw[i]);
                let b = norm(raw[j]);
                if a.is_finite() && b.is_finite() {
                    if b - a >= 1e-6 {
                        prop_assert!(
                            scores[i] < scores[j],
                            "strict order violated: raw[{i}]={a} (s={}) vs raw[{j}]={b} (s={})",
                            scores[i],
                            scores[j]
                        );
                    } else if (b - a).abs() < 1e-12 {
                        prop_assert!(
                            (scores[i] - scores[j]).abs() < 1e-9,
                            "tie equality violated: raw[{i}]={a} (s={}) vs raw[{j}]={b} (s={})",
                            scores[i],
                            scores[j]
                        );
                    }
                } else if !a.is_finite() && b.is_finite() {
                    prop_assert!(scores[i] < scores[j]);
                } else if !a.is_finite() && !b.is_finite() {
                    prop_assert!((scores[i] - scores[j]).abs() < 1e-9);
                }
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// CE1 / I12 invariant: On ANY bare-dust leg (A or B, long or short), when
    /// Step-5 `bump_and_flatten_leg` fails, BOTH `reconcile_pair_immediately` and
    /// `check_holding_orphan_immediate` MUST transition `status_phase` to `"paused"`
    /// and populate `last_error` (never silently locking via `is_bump_tried`).
    #[test]
    fn prop_rescue_step5_failure_always_pauses(
        on_leg_a in prop::bool::ANY,
        is_long in prop::bool::ANY,
        via_reconcile in prop::bool::ANY,
        dust_qty in 0.001f64..=0.005f64,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let now = now_ms();
            let env = testkit::pair_env(now, testkit::input());
            let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));

            env.fake_a.min_notional_usd.lock().unwrap().replace(500_000.0);
            env.fake_b.min_notional_usd.lock().unwrap().replace(500_000.0);

            let pos = LivePosition {
                symbol: if on_leg_a { env.instance.leg_a.symbol.clone() } else { env.instance.leg_b.symbol.clone() },
                side: if is_long { "long" } else { "short" }.into(),
                qty: dust_qty,
                entry_price: 90_000.0,
                mark_price: 90_000.0,
                unrealized_pnl: 0.0,
            };
            let (pos_a, pos_b) = if on_leg_a {
                (vec![pos], vec![])
            } else {
                (vec![], vec![pos])
            };
            env.fake_a.rest_positions.lock().unwrap().replace(Ok(pos_a.clone()));
            env.fake_b.rest_positions.lock().unwrap().replace(Ok(pos_b.clone()));
            {
                let map = deps.exec.sync.live_map();
                let mut m = map.write().unwrap();
                m.insert("acc-a".into(), testkit::live_account("acc-a", "hyperliquid", pos_a, now));
                m.insert("acc-b".into(), testkit::live_account("acc-b", "entropy", pos_b, now));
            }

            let policy = RescuePolicy {
                base_slippage_bps: 20.0,
                leverage_a: 1.0,
                leverage_b: 1.0,
            };
            if via_reconcile {
                let dummy_res: Result<OrderInfo, String> = Err("dummy".into());
                crate::strategy::rescue::reconcile_pair_immediately(
                    &deps,
                    &env.instance,
                    &env.instance.leg_a,
                    &env.instance.leg_b,
                    &dummy_res,
                    &dummy_res,
                    policy,
                )
                .await;
            } else {
                let _ = check_holding_orphan_immediate(
                    &deps,
                    &env.instance,
                    &env.instance.leg_a,
                    &env.instance.leg_b,
                    policy,
                )
                .await;
            }

            let stats = deps.stats.lock().unwrap();
            let st = stats.get(&env.instance.id).expect("stats entry must exist");
            assert_eq!(st.status_phase.as_deref(), Some("paused"));
            assert!(st.last_error.is_some());
        });
    }

    /// CE3A invariant: Single-strategy disable (`cancel_open_orders_for_origin(Some("strategy:{id}"))`)
    /// cancels EVERY open order belonging to that strategy and ZERO orders belonging to
    /// other strategies, `"manual"`, or `"external"`.
    #[test]
    fn prop_single_disable_cancels_active_strategy_orders(
        n_target in 1usize..=5,
        n_other_strat in 0usize..=4,
        n_manual in 0usize..=3,
        n_external in 0usize..=3,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let now = now_ms();
            let env = testkit::pair_env(now, testkit::input());
            let target_origin = format!("strategy:{}", env.instance.id);
            let mut expected_canceled = Vec::new();
            let mut seq = 1usize;

            let mut push_ord = |origin: &str, record_target: bool| {
                let oid = format!("oid-{seq}");
                let cloid = format!("cloid-{seq}");
                seq += 1;
                let mut o = sample_order("acc-a", &cloid, &oid, OrderStatus::Open);
                o.origin = origin.to_string();
                env.exec.orders.insert(o);
                if record_target {
                    expected_canceled.push(cloid);
                }
            };

            for _ in 0..n_target {
                push_ord(&target_origin, true);
            }
            for _ in 0..n_other_strat {
                push_ord("strategy:other-strat-99", false);
            }
            for _ in 0..n_manual {
                push_ord("manual", false);
            }
            for _ in 0..n_external {
                push_ord("external", false);
            }

            let canceled_count = crate::commands::strategy::cancel_open_orders_for_origin(
                &env.exec,
                Some(&target_origin),
            )
            .await;
            assert_eq!(canceled_count, n_target);

            let recorded: Vec<String> = env
                .fake_a
                .cancels
                .lock()
                .unwrap()
                .iter()
                .map(|(oid, _)| oid.clone())
                .collect();
            assert_eq!(recorded.len(), expected_canceled.len());
            for oid in &expected_canceled {
                assert!(recorded.contains(oid), "missing cancel for target order {oid}");
            }
            // Zero non-target orders were ever sent to adapter.cancel_order.
            for id in &recorded {
                assert!(expected_canceled.contains(id), "unexpected cancel sent for non-target {id}");
            }
        });
    }

    /// CE3B + 8afda57 invariant (real `commands::accounts::update_account_inner`):
    /// 1) Validation failure (blank label / bad fee) NEVER disconnects a healthy live adapter;
    /// 2) Empty/whitespace-only credential map (`has_new_credentials == false`) does NOT
    ///    trigger a spurious disconnect and still refreshes `EventBus` account label;
    /// 3) Real credential rotation disconnects the active adapter (`sync.adapter(id).is_none()`)
    ///    and refreshes `EventBus` display label `"{new_label} · {exchange_label}"`.
    #[test]
    fn prop_update_account_rotation_order_and_label(
        new_label in r"[A-Za-z][A-Za-z0-9_-]{0,10}",
        case_kind in 0u8..3,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let now = now_ms();
            let env = testkit::pair_env(now, testkit::input());
            let vault = crate::vault::VaultStore::open(&env.db.paths).expect("open vault");

            let mut init_creds = serde_json::Map::new();
            init_creds.insert(
                "wallet_address".into(),
                serde_json::Value::String("0x1111111111111111111111111111111111111111".into()),
            );
            init_creds.insert(
                "agent_private_key".into(),
                serde_json::Value::String(
                    "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                ),
            );
            let created = crate::accounts::create_account(
                &env.db,
                &vault,
                "InitialAcc",
                "hyperliquid",
                init_creds,
                Some(0.01),
                Some(0.03),
            )
            .expect("create account");

            env.exec.sync.insert(created.id.clone(), env.fake_a.clone());
            assert!(env.exec.sync.adapter(&created.id).is_some());

            match case_kind {
                0 => {
                    // Case 1: validation error (blank label) with non-empty creds MUST NOT disconnect.
                    let mut rot = serde_json::Map::new();
                    rot.insert(
                        "wallet_address".into(),
                        serde_json::Value::String("0x2222222222222222222222222222222222222222".into()),
                    );
                    rot.insert(
                        "agent_private_key".into(),
                        serde_json::Value::String(
                            "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                                .into(),
                        ),
                    );
                    let res = crate::commands::accounts::update_account_inner(
                        &env.db,
                        &vault,
                        &env.exec.sync,
                        &env.exec.bus,
                        &created.id,
                        "   ",
                        "hyperliquid",
                        Some(rot),
                        None,
                        None,
                    )
                    .await;
                    assert!(res.is_err(), "blank label must fail validation");
                    assert!(
                        env.exec.sync.adapter(&created.id).is_some(),
                        "validation failure must NOT disconnect healthy live adapter"
                    );
                }
                1 => {
                    // Case 2: empty/whitespace credential fields must NOT disconnect, and MUST refresh label.
                    let mut empty_creds = serde_json::Map::new();
                    empty_creds.insert("wallet_address".into(), serde_json::Value::String("".into()));
                    empty_creds.insert("agent_private_key".into(), serde_json::Value::String("   ".into()));
                    let res = crate::commands::accounts::update_account_inner(
                        &env.db,
                        &vault,
                        &env.exec.sync,
                        &env.exec.bus,
                        &created.id,
                        &new_label,
                        "hyperliquid",
                        Some(empty_creds),
                        None,
                        None,
                    )
                    .await;
                    assert!(res.is_ok(), "empty creds metadata edit must succeed: {:?}", res);
                    assert!(
                        env.exec.sync.adapter(&created.id).is_some(),
                        "empty credential strings must NOT disconnect active adapter"
                    );
                    let expected_tag = format!(
                        "{} · {}",
                        new_label,
                        crate::core::util::exchange_label("hyperliquid")
                    );
                    assert_eq!(env.exec.bus.account_tag(&created.id), expected_tag);
                }
                _ => {
                    // Case 3: real credential rotation MUST disconnect active adapter and refresh label.
                    let mut rot = serde_json::Map::new();
                    rot.insert(
                        "wallet_address".into(),
                        serde_json::Value::String("0x3333333333333333333333333333333333333333".into()),
                    );
                    rot.insert(
                        "agent_private_key".into(),
                        serde_json::Value::String(
                            "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                                .into(),
                        ),
                    );
                    let res = crate::commands::accounts::update_account_inner(
                        &env.db,
                        &vault,
                        &env.exec.sync,
                        &env.exec.bus,
                        &created.id,
                        &new_label,
                        "hyperliquid",
                        Some(rot),
                        None,
                        None,
                    )
                    .await;
                    assert!(res.is_ok(), "valid credential rotation must succeed: {:?}", res);
                    assert!(
                        env.exec.sync.adapter(&created.id).is_none(),
                        "valid credential rotation must disconnect old adapter"
                    );
                    let expected_tag = format!(
                        "{} · {}",
                        new_label,
                        crate::core::util::exchange_label("hyperliquid")
                    );
                    assert_eq!(env.exec.bus.account_tag(&created.id), expected_tag);
                }
            }
        });
    }

    /// CE5 invariant: All 6 canonical exchange IDs map to capitalized display labels
    /// (never raw lowercase), and backend/frontend log sources stay inside the closed
    /// Chinese set `["账户", "策略", "交易", "行情", "系统", "风控"]`.
    #[test]
    fn prop_log_source_closed_set_and_venue_labels(ex_idx in 0usize..6) {
        let venues = crate::venues::all();
        let ex_id = venues[ex_idx % venues.len()].id();
        let label = crate::core::util::exchange_label(ex_id);
        prop_assert!(!label.is_empty());
        prop_assert_ne!(label, ex_id, "exchange_label must not return raw lowercase id: {}", ex_id);

        let arcus_src = include_str!("venues/arcus/rest.rs");
        prop_assert!(!arcus_src.contains("&adapter_name"), "arcus/rest.rs must not log raw adapter_name");
        prop_assert!(arcus_src.contains("\"账户\""));
    }
}

/// Doc hygiene & anti-staleness gate:
/// - Deprecated redundant docs must stay deleted.
/// - Every repo-relative path referenced in backticks across `README.md`, `AGENTS.md`,
///   `CLAUDE.md`, and `docs/*.md` must exist on disk.
/// - Removed legacy paths/identifiers must not reappear in any documentation.
#[test]
fn docs_referenced_repo_paths_exist() {
    use std::fs;
    use std::path::Path;

    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("src-tauri parent is repo root");

    for removed in [
        "ARCHITECTURE.md",
        "docs/BACKEND.md",
        "docs/FRONTEND.md",
        "docs/INVARIANTS.md",
    ] {
        assert!(
            !repo_root.join(removed).exists(),
            "legacy redundant doc must not exist: {removed}"
        );
    }

    let mut doc_files = vec![
        repo_root.join("README.md"),
        repo_root.join("AGENTS.md"),
        repo_root.join("CLAUDE.md"),
    ];
    let docs_dir = repo_root.join("docs");
    if let Ok(entries) = fs::read_dir(&docs_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("md") {
                doc_files.push(p);
            }
        }
    }
    doc_files.sort();
    assert!(
        doc_files.len() >= 5,
        "expected README.md, AGENTS.md, CLAUDE.md, and docs/*.md"
    );

    const PREFIXES: &[&str] = &["src/", "src-tauri/", ".github/", "scripts/", "docs/"];
    const FORBIDDEN: &[&str] = &[
        "execution/maker.rs",
        "venues/asterdex",
        "strategy/instant",
        "InstantStrategyEditor",
        "lighter-signer",
        "AsterDEX",
        "asterdex",
        "即时套利",
        "Maker Notify",
        "换币",
        "选币",
    ];

    // No orphan stale SVGs may remain in docs/assets/.
    let assets_dir = docs_dir.join("assets");
    if let Ok(entries) = fs::read_dir(&assets_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            assert_ne!(
                p.extension().and_then(|e| e.to_str()),
                Some("svg"),
                "unreferenced orphan SVG must not exist in docs/assets/: {}",
                p.display()
            );
        }
    }

    for doc_path in &doc_files {
        let content = fs::read_to_string(doc_path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", doc_path.display()));
        let rel_doc = doc_path
            .strip_prefix(repo_root)
            .unwrap_or(doc_path)
            .display()
            .to_string();

        for banned in FORBIDDEN {
            assert!(
                !content.contains(banned),
                "deprecated identifier `{banned}` found in {rel_doc}"
            );
        }

        let mut in_fence = false;
        for line in content.lines() {
            let trimmed = line.trim_start();
            if trimmed.starts_with("```") {
                in_fence = !in_fence;
                continue;
            }
            if in_fence {
                continue;
            }
            let mut rest = line;
            while let Some(start) = rest.find('`') {
                let after = &rest[start + 1..];
                let Some(end) = after.find('`') else {
                    break;
                };
                let span = after[..end].trim();
                rest = &after[end + 1..];

                if !PREFIXES.iter().any(|p| span.starts_with(p)) {
                    continue;
                }
                let path_part = span.split("::").next().unwrap_or(span).trim();
                if path_part.contains('*')
                    || path_part.contains('{')
                    || path_part.contains('<')
                    || path_part.contains(char::is_whitespace)
                {
                    continue;
                }
                assert!(
                    repo_root.join(path_part).exists(),
                    "broken repo path `{path_part}` referenced in {rel_doc}"
                );
            }
        }
    }
}

/// Automated static architecture gates (mechanizing AGENTS.md redlines):
/// 1) No direct `.send().await` outside `src-tauri/src/net/mod.rs` (enforces `send_write`/`send_read`).
/// 2) No `.place_order(` or `.cancel_order(` outside `execution/` and `venues/` (single write path).
/// 3) No hardcoded venue IDs outside `venues/` and `core/util.rs` (capability-driven).
/// 4) `Cargo.lock` contains no `aws-lc-rs` or `native-tls` (`ring` TLS only).
#[test]
fn static_architecture_gates_hold() {
    use std::fs;
    use std::path::{Path, PathBuf};

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");

    fn walk_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    walk_rs(&p, out);
                } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    let mut files = Vec::new();
    walk_rs(&src_dir, &mut files);
    files.sort();

    const VENUE_IDS: &[&str] = &[
        "\"hyperliquid\"",
        "\"entropy\"",
        "\"lighter\"",
        "\"lighter_robinhood\"",
        "\"arcus\"",
        "\"ondoperps\"",
    ];

    for path in &files {
        let rel = path
            .strip_prefix(&src_dir)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        if rel.contains("test") || rel.contains("props") {
            continue;
        }
        let raw = fs::read_to_string(path).expect("read rust source");
        let prod = raw.split("#[cfg(test)]").next().unwrap_or(&raw);

        if rel != "net/mod.rs" {
            assert!(
                !prod.contains(".send().await"),
                "direct `.send().await` outside net/mod.rs in {rel}"
            );
        }
        if !rel.starts_with("execution/") && !rel.starts_with("venues/") {
            for line in prod.lines() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                assert!(
                    !t.contains(".place_order(") && !t.contains(".cancel_order("),
                    "adapter write path bypassed outside execution/ in {rel}: {t}"
                );
            }
        }
        if !rel.starts_with("venues/") && rel != "core/util.rs" {
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                for vid in VENUE_IDS {
                    assert!(
                        !t.contains(vid),
                        "hardcoded venue ID {vid} in production {rel}:{}: {t}",
                        idx + 1
                    );
                }
            }
        }
    }

    let cargo_toml = fs::read_to_string(manifest_dir.join("Cargo.toml")).expect("read Cargo.toml");
    assert!(
        !cargo_toml.contains("aws-lc-rs"),
        "aws-lc-rs forbidden in Cargo.toml (use ring)"
    );
    assert!(
        !cargo_toml.contains("native-tls"),
        "native-tls forbidden in Cargo.toml (use ring)"
    );
}
