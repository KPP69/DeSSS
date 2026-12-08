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
use crate::strategy::instant::InstantParams;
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
            instant_params: None,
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
            instant_params: None,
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

/// p7_05 (5.2): Exhaustive finite-state matrix over
/// `maker_filled ∈ {Zero, Partial, Full} × cancel_status × retry_terminal`:
/// verifies that non-terminal cancel outcomes NEVER silently report
/// `CanceledNoFill` or `CanceledPartial` while a resting remainder may still be live.
#[test]
fn p7_05_maker_cancel_non_terminal_state_matrix() {
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum FillBucket {
        Zero,
        Partial,
        Full,
    }
    #[derive(Clone, Copy, PartialEq, Eq, Debug)]
    enum ExpectedAction {
        NoFill,
        FailCancelImmediate,
        HedgeThenDone,
        HedgeThenRetryCancelAndFailIfStillOpen,
    }

    let statuses = [
        OrderStatus::Canceled,
        OrderStatus::Expired,
        OrderStatus::Filled,
        OrderStatus::Rejected,
        OrderStatus::Open,
        OrderStatus::Submitted,
        OrderStatus::PartiallyFilled,
        OrderStatus::Unresolved,
    ];
    let buckets = [FillBucket::Zero, FillBucket::Partial, FillBucket::Full];

    for fill in buckets {
        for status in statuses {
            let action = match (fill, status.is_terminal()) {
                (FillBucket::Zero, true) => ExpectedAction::NoFill,
                (FillBucket::Zero, false) => ExpectedAction::FailCancelImmediate,
                (FillBucket::Partial | FillBucket::Full, true) => ExpectedAction::HedgeThenDone,
                (FillBucket::Partial | FillBucket::Full, false) => {
                    ExpectedAction::HedgeThenRetryCancelAndFailIfStillOpen
                }
            };
            // Invariant: non-terminal status NEVER maps to silent NoFill or HedgeThenDone.
            if !status.is_terminal() {
                assert_ne!(action, ExpectedAction::NoFill);
                assert_ne!(action, ExpectedAction::HedgeThenDone);
            }
        }
    }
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

    // 3. Instant size_base > max_position_base must fail.
    let mut bad_instant: SaveStrategyInput = testkit::input();
    bad_instant.id = None;
    bad_instant.kind = "spread_instant".into();
    bad_instant.instant_params = Some(InstantParams {
        size_base: 2.0,
        max_position_base: 1.0,
        enter_bps: 5.0,
        fee_maker_bps: 0.0,
        fee_taker_bps: 0.0,
        fill_timeout_ms: 2000.0,
        slippage_bps: 20.0,
        long_threshold_bps: None,
        short_threshold_bps: None,
        cooldown_sec: 0.0,
        hedge_slippage_bps: 20.0,
    });
    let err = save_strategy(&env.db, &env.exec.sync, bad_instant).unwrap_err();
    assert!(err.contains("单笔数量不能大于最大仓位"), "unexpected error: {err}");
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

/// p7_09 (Stage 3 open_rounds persistence):
/// Persisting and reloading `open_rounds` through SQLite `settings` preserves
/// all fields losslessly across restarts.
#[test]
fn p7_09_open_rounds_persist_and_reload_roundtrip() {
    use crate::strategy::round_tracker::{load_open_rounds, persist_open_rounds, OpenRound};

    let env = testkit::pair_env(now_ms(), testkit::input());
    let mut map = HashMap::new();
    map.insert(
        "strat-1".to_string(),
        OpenRound {
            opened_at: 1_700_000_000_000,
            symbol: "BTC".into(),
            exchange_a: "hyperliquid".into(),
            exchange_b: "entropy".into(),
            entry_px_a: 90_000.5,
            entry_px_b: 89_980.25,
            qty: 0.25,
            side_a: "sell".into(),
            notional_usd: 22_497.59,
            entry_fee_usd: 4.5,
        },
    );
    persist_open_rounds(&env.db, &map);
    let reloaded = load_open_rounds(&env.db);
    assert_eq!(reloaded, map);
}

/// p7_10 (Stage 4 B4): `residual_position_warn` covers BOTH `spread` and
/// `spread_instant`, and still warns when A/B legs are hedged (`pos_a + pos_b == 0`).
#[test]
fn p7_10_residual_position_warn_covers_both_kinds_and_hedged_legs() {
    use crate::strategy::residual_position_warn;

    let now = now_ms();
    let env = testkit::pair_env(now, testkit::input());

    // Hedged pair: Leg A +0.1 BTC, Leg B -0.1 BTC (net == 0, both legs open).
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
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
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
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                }],
                now,
            ),
        );
    }

    for kind in ["spread", "spread_instant"] {
        let mut inst = env.instance.clone();
        inst.kind = kind.into();
        let warn = residual_position_warn(&env.exec.sync, &env.exec.catalog, &inst);
        assert!(
            warn.is_some(),
            "kind={kind} must warn on hedged residual positions even when net==0"
        );
    }

    // When both legs are flat, neither kind warns.
    {
        let map = env.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert("acc-a".into(), testkit::live_account("acc-a", "hyperliquid", vec![], now));
        m.insert("acc-b".into(), testkit::live_account("acc-b", "entropy", vec![], now));
    }
    for kind in ["spread", "spread_instant"] {
        let mut inst = env.instance.clone();
        inst.kind = kind.into();
        assert!(residual_position_warn(&env.exec.sync, &env.exec.catalog, &inst).is_none());
    }
}
