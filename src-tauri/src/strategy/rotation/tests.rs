//! End-to-end simulation tests for `strategy::rotation` using `testkit`.

use std::sync::{Arc, Mutex};

use crate::core::market::MarketInfo;
use crate::core::types::{LivePosition, Order, OrderStatus};
use crate::strategy::rotation::engine::{analyze_pool_for_strategy, run_tick_with_maker_wait};
use crate::strategy::rotation::maker::{choose_execution_legs, execute_rotation_open, ExecutionLegChoice};
use crate::strategy::rotation::state::{delete_state, load_state, save_state, RotationState};
use crate::strategy::rotation::{HedgeDirection, RotationParams};
use crate::strategy::runtime::RunnerDeps;
use crate::strategy::testkit::{live_account, order_book, pair_env, PairTestEnv};
use crate::strategy::{delete_strategy_with_canceled, LegRef, SaveStrategyInput, SpreadParams};

fn rotation_input(record_only: bool) -> SaveStrategyInput {
    SaveStrategyInput {
        id: None,
        kind: "rotation".to_string(),
        mode: "auto".to_string(),
        leg_a: LegRef {
            account_id: "acc-a".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: String::new(),
        },
        leg_b: LegRef {
            account_id: "acc-b".to_string(),
            exchange_id: "entropy".to_string(),
            symbol: String::new(),
        },
        params: SpreadParams::default(),
        rotation_params: Some(RotationParams {
            margin_per_leg_usd: 200.0,
            min_funding_apr_pct: 15.0,
            max_round_trip_cost_bps: 10.0,
            min_liq_distance_pct: 3.0,
            take_profit_bps: 6.0,
            exit_negative_funding_hours: 0.0,
            cooldown_sec: 60.0,
            auto_protect_enabled: true,
            ..Default::default()
        }),
        enabled: true,
        record_only,
    }
}

fn set_live(env: &PairTestEnv, acct: crate::core::types::AccountLive) {
    let id = acct.account_id.clone();
    env.exec
        .sync
        .live_map()
        .write()
        .unwrap()
        .insert(id, acct);
}

fn seed_market(env: &PairTestEnv, ex: &str, sym: &str, mid: f64, funding_1h: f64, now: i64) {
    let base_symbol = crate::core::symbol::normalize_base_symbol(sym);
    let info = MarketInfo {
        exchange_id: ex.to_string(),
        symbol: sym.to_string(),
        base_symbol,
        market_id: None,
        settlement_currency: "USDC".to_string(),
        max_leverage: Some(10.0),
        maintenance_margin_fraction: Some(0.05),
        tick_size: Some(0.5),
        step_size: Some(0.001),
        min_notional: Some(10.0),
        bid_px: Some(mid - 0.5),
        ask_px: Some(mid + 0.5),
        mid_px: Some(mid),
        mark_px: Some(mid),
        index_px: Some(mid),
        funding_rate_raw: Some(funding_1h),
        funding_interval_hours: Some(1.0),
        funding_1h: Some(funding_1h),
        funding_apr: Some(funding_1h * 24.0 * 365.0 * 100.0),
        next_funding_time: Some(now + 3_600_000),
        volume_24h_usd: Some(50_000_000.0),
        open_interest_usd: Some(10_000_000.0),
        change_24h: Some(0.0),
        quote_at: Some(now),
        updated_at: now,
    };
    env.exec.catalog.upsert_for_test(info);
    let book = order_book(
        ex,
        sym,
        &[(mid - 0.5, 50.0), (mid - 1.0, 50.0)],
        &[(mid + 0.5, 50.0), (mid + 1.0, 50.0)],
        now,
    );
    env.exec
        .streams
        .inject_book(&(ex.to_string(), sym.to_string()), book.clone());
    env.exec.bus.publish(crate::bus::AppEvent::Book(book));
}

fn make_deps(env: &PairTestEnv) -> RunnerDeps {
    RunnerDeps::new(
        env.exec.clone(),
        env.db.clone(),
        Arc::new(Mutex::new(std::collections::HashMap::new())),
    )
}

#[tokio::test]
async fn scenario_1_full_lifecycle_open_protect_close_record_cooldown() {
    let now = crate::core::util::now_ms();
    let env = pair_env(now, rotation_input(false));
    assert_eq!(env.instance.mode, "auto");
    assert_eq!(env.instance.kind, "rotation");

    // Seed BTC with strong positive carry for Long A / Short B (~438% APR).
    seed_market(&env, "hyperliquid", "BTC", 100_000.0, 0.0001, now);
    seed_market(&env, "entropy", "io:BTC", 100_000.0, 0.0006, now);

    env.fake_a
        .fill_fraction
        .lock()
        .unwrap()
        .insert("acc-a".to_string(), 1.0);
    env.fake_b
        .fill_fraction
        .lock()
        .unwrap()
        .insert("acc-b".to_string(), 1.0);

    let deps = make_deps(&env);

    // 1. Tick 1: scan pool -> open #1 symbol (BTC) -> auto place 4 protection orders.
    run_tick_with_maker_wait(&deps, &env.instance, now, 10).await;

    let st1 = load_state(&env.db, &env.instance.id, now);
    assert_eq!(st1.active_symbol.as_deref(), Some("BTC"));
    assert_eq!(st1.direction, Some(HedgeDirection::LongAShortB));
    assert_eq!(st1.protection_oids_a.len(), 2, "expected SL + TP on leg A");
    assert_eq!(st1.protection_oids_b.len(), 2, "expected SL + TP on leg B");
    assert!(st1.protection_plan.is_some());

    // 2. Simulate live hedged position with net unrealized profit exceeding take-profit threshold.
    let qty = env
        .fake_a
        .placed
        .lock()
        .unwrap()
        .iter()
        .find(|r| r.trigger_px.is_none())
        .map(|r| r.quantity)
        .expect("entry order on A");
    set_live(&env, live_account(
        "acc-a",
        "hyperliquid",
        vec![LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty,
            entry_price: 100_000.0,
            mark_price: 100_000.0,
            unrealized_pnl: 25.0, // > 6 bps on ~$2000 notional
            liquidation_px: Some(90_000.0),
            margin_used_usd: Some(200.0),
            is_isolated: Some(false),
        }],
        now + 5_000,
    ));
    set_live(&env, live_account(
        "acc-b",
        "entropy",
        vec![LivePosition {
            symbol: "io:BTC".to_string(),
            side: "short".to_string(),
            qty,
            entry_price: 100_000.0,
            mark_price: 100_000.0,
            unrealized_pnl: 0.0,
            liquidation_px: Some(110_000.0),
            margin_used_usd: Some(200.0),
            is_isolated: Some(false),
        }],
        now + 5_000,
    ));

    // Tick 2: triggers take-profit close -> cancels protection orders -> records strategy_records -> cooldown.
    let close_ts = now + 10_000;
    run_tick_with_maker_wait(&deps, &env.instance, close_ts, 10).await;

    let st2 = load_state(&env.db, &env.instance.id, close_ts);
    assert!(st2.active_symbol.is_none());
    assert_eq!(st2.last_exit_ms, Some(close_ts));
    assert!(st2.protection_oids_a.is_empty());
    assert!(st2.protection_oids_b.is_empty());

    let records = env.db.list_strategy_records(10).expect("list records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].close_reason, "rotation_take_profit");

    // 3. Simulate flat accounts and tick during cooldown (10s after exit, cooldown=60s) -> no new open.
    set_live(
        &env,
        live_account("acc-a", "hyperliquid", vec![], close_ts + 10_000));
    set_live(
        &env,
        live_account("acc-b", "entropy", vec![], close_ts + 10_000));
    let placed_before_cd = env.fake_a.placed.lock().unwrap().len();
    run_tick_with_maker_wait(&deps, &env.instance, close_ts + 10_000, 10).await;
    assert_eq!(env.fake_a.placed.lock().unwrap().len(), placed_before_cd);
    let stats = deps.stats.lock().unwrap();
    let note = stats
        .get(&env.instance.id)
        .and_then(|s| s.status_note.clone())
        .unwrap_or_default();
    assert!(note.contains("冷却中"), "expected cooldown status note, got: {note}");
}

#[tokio::test]
async fn scenario_2_record_only_places_zero_orders() {
    let now = crate::core::util::now_ms();
    let env = pair_env(now, rotation_input(true));
    seed_market(&env, "hyperliquid", "BTC", 100_000.0, 0.0001, now);
    seed_market(&env, "entropy", "io:BTC", 100_000.0, 0.0008, now);

    let deps = make_deps(&env);
    run_tick_with_maker_wait(&deps, &env.instance, now, 10).await;

    assert!(env.fake_a.placed.lock().unwrap().is_empty());
    assert!(env.fake_b.placed.lock().unwrap().is_empty());

    let stats = deps.stats.lock().unwrap();
    let entry = stats.get(&env.instance.id).expect("stats entry");
    assert_eq!(entry.status_phase.as_deref(), Some("recording"));
    assert!(entry
        .status_note
        .as_deref()
        .unwrap_or("")
        .contains("演练监控"));
}

#[tokio::test]
async fn scenario_3_stale_protection_orders_block_new_open_and_cancel_first() {
    let now = crate::core::util::now_ms();
    let env = pair_env(now, rotation_input(false));
    seed_market(&env, "hyperliquid", "BTC", 100_000.0, 0.0001, now);
    seed_market(&env, "entropy", "io:BTC", 100_000.0, 0.0008, now);

    // Seed a leftover trigger order on leg A while accounts are flat.
    env.fake_a.extra_open_orders.lock().unwrap().push(Order {
        order_id: "stale-sl-1".to_string(),
        client_order_id: "stale-cloid-1".to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-a".to_string(),
        symbol: "BTC".to_string(),
        side: "sell".to_string(),
        order_type: "trigger".to_string(),
        quantity: 0.01,
        price: Some(95_000.0),
        status: OrderStatus::Open,
        ts: now - 10_000,
        trigger_px: Some(95_000.0),
        tpsl: Some("sl".to_string()),
        filled_quantity: 0.0,
        average_fill_price: None,
    });

    let deps = make_deps(&env);
    run_tick_with_maker_wait(&deps, &env.instance, now, 10).await;

    // Must have canceled the stale trigger order and placed ZERO new entry orders!
    let cancels = env.fake_a.cancels.lock().unwrap();
    assert!(
        cancels.iter().any(|(id, _)| id == "stale-sl-1"),
        "expected stale trigger order to be canceled"
    );
    assert!(
        env.fake_a.placed.lock().unwrap().is_empty(),
        "must NOT open new position on a tick with stale protection orders"
    );
    assert!(env.fake_b.placed.lock().unwrap().is_empty());
}

#[tokio::test]
async fn scenario_4_price_band_close_failure_rolls_back_closed_leg_and_pauses_30m() {
    let now = crate::core::util::now_ms();
    let env = pair_env(now, rotation_input(false));
    seed_market(&env, "hyperliquid", "BTC", 100_000.0, 0.0006, now); // flipped negative for LongA/ShortB!
    seed_market(&env, "entropy", "io:BTC", 100_000.0, 0.0001, now);

    // Pre-populate active hedged state on BTC (Long A / Short B).
    let mut st = RotationState {
        active_symbol: Some("BTC".to_string()),
        symbol_a: "BTC".to_string(),
        symbol_b: "io:BTC".to_string(),
        direction: Some(HedgeDirection::LongAShortB),
        opened_at_ms: Some(now - 60_000),
        ..Default::default()
    };
    save_state(&env.db, &env.instance.id, &st).expect("save state");

    set_live(&env, live_account(
        "acc-a",
        "hyperliquid",
        vec![LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty: 0.02,
            entry_price: 100_000.0,
            mark_price: 100_000.0,
            unrealized_pnl: 0.0,
            liquidation_px: Some(90_000.0),
            margin_used_usd: Some(200.0),
            is_isolated: Some(false),
        }],
        now,
    ));
    set_live(&env, live_account(
        "acc-b",
        "entropy",
        vec![LivePosition {
            symbol: "io:BTC".to_string(),
            side: "short".to_string(),
            qty: 0.02,
            entry_price: 100_000.0,
            mark_price: 100_000.0,
            unrealized_pnl: 0.0,
            liquidation_px: Some(110_000.0),
            margin_used_usd: Some(200.0),
            is_isolated: Some(false),
        }],
        now,
    ));

    // Leg A fills its close (sell), while Leg B rejects with after-hours price-band error.
    env.fake_a
        .fill_fraction
        .lock()
        .unwrap()
        .insert("acc-a".to_string(), 1.0);
    env.fake_b
        .fail_reason_accounts
        .lock()
        .unwrap()
        .insert(
            "acc-b".to_string(),
            "FILL_WILL_EXCEED_TRADING_BOUND".to_string(),
        );

    let deps = make_deps(&env);
    run_tick_with_maker_wait(&deps, &env.instance, now, 10).await;

    // Verify Leg A had: (1) reduce_only sell close, followed immediately by (2) non-reduce_only buy rollback!
    let placed_a = env.fake_a.placed.lock().unwrap();
    let close_order = placed_a
        .iter()
        .find(|r| r.side == "sell" && r.reduce_only && r.trigger_px.is_none());
    let rollback_order = placed_a
        .iter()
        .find(|r| r.side == "buy" && !r.reduce_only && r.trigger_px.is_none());
    assert!(close_order.is_some(), "expected close order on leg A");
    assert!(
        rollback_order.is_some(),
        "expected immediate IOC rollback re-open on leg A"
    );

    // Verify 30-minute pause persisted in RotationState.
    st = load_state(&env.db, &env.instance.id, now + 1_000);
    assert!(st.is_price_band_paused("BTC", now + 1_000));
    assert!(!st.is_price_band_paused("BTC", now + 31 * 60_000));
}

#[tokio::test]
async fn scenario_5_state_persistence_corrupt_fallback_and_delete_cleanup() {
    let now = crate::core::util::now_ms();
    let env = pair_env(now, rotation_input(false));
    let id = env.instance.id.clone();

    let mut st = RotationState {
        active_symbol: Some("ETH".to_string()),
        symbol_a: "ETH".to_string(),
        symbol_b: "io:ETH".to_string(),
        direction: Some(HedgeDirection::ShortALongB),
        opened_at_ms: Some(now),
        ..Default::default()
    };
    st.pause_price_band("SOL", now);
    save_state(&env.db, &id, &st).expect("save");

    let loaded = load_state(&env.db, &id, now + 5_000);
    assert_eq!(loaded.active_symbol.as_deref(), Some("ETH"));
    assert!(loaded.is_price_band_paused("SOL", now + 5_000));

    // Corrupt JSON must safely fall back to Default without panicking.
    env.db
        .set_setting(&crate::strategy::rotation::state::state_key(&id), "{bad json")
        .expect("corrupt write");
    let fallback = load_state(&env.db, &id, now);
    assert_eq!(fallback, RotationState::default());

    // Re-save, then delete strategy + state cleanup.
    save_state(&env.db, &id, &st).expect("resave");
    let _ = delete_strategy_with_canceled(&env.db, &env.exec.streams, &id, 0).expect("delete");
    delete_state(&env.db, &id).expect("delete state");
    assert!(env
        .db
        .get_setting(&crate::strategy::rotation::state::state_key(&id))
        .expect("get")
        .is_none());
}

#[tokio::test]
async fn scenario_6_maker_timeout_cancels_and_falls_back_to_concurrent_ioc() {
    let now = crate::core::util::now_ms();
    let env = pair_env(now, rotation_input(false));
    seed_market(&env, "hyperliquid", "BTC", 100_000.0, 0.0001, now);
    seed_market(&env, "entropy", "io:BTC", 100_000.0, 0.0006, now);

    // Wide spread on B so choose_execution_legs picks MakerB.
    let book_a = order_book(
        "hyperliquid",
        "BTC",
        &[(99_999.0, 50.0)],
        &[(100_001.0, 50.0)],
        now,
    );
    let book_b = order_book(
        "entropy",
        "io:BTC",
        &[(99_995.0, 50.0)],
        &[(100_005.0, 50.0)],
        now,
    );
    env.exec
        .streams
        .inject_book(&("hyperliquid".to_string(), "BTC".to_string()), book_a.clone());
    env.exec
        .streams
        .inject_book(&("entropy".to_string(), "io:BTC".to_string()), book_b.clone());
    env.exec.bus.publish(crate::bus::AppEvent::Book(book_a.clone()));
    env.exec.bus.publish(crate::bus::AppEvent::Book(book_b.clone()));

    assert_eq!(
        choose_execution_legs(&book_a, &book_b, 0.0, 0.0, true, true, false),
        ExecutionLegChoice::MakerB
    );

    // Leg B has 0 fill initially -> Maker post_only rests & times out -> gets canceled.
    // Then switch fill_fraction to 1.0? Instead: keep acc-b at 0.0 for post_only, or verify
    // that Maker post_only was attempted, canceled on timeout, and concurrent IOC was attempted.
    let mut inst = env.instance.clone();
    inst.active_symbol = Some("BTC".to_string());
    inst.leg_a.symbol = "BTC".to_string();
    inst.leg_b.symbol = "io:BTC".to_string();
    let params = inst.rotation_params.clone().unwrap_or_default();
    let deps = make_deps(&env);

    // acc-b = 0.0 (so post_only times out with 0 fill and cancels, then concurrent IOC fires on both).
    env.fake_a
        .fill_fraction
        .lock()
        .unwrap()
        .insert("acc-a".to_string(), 1.0);
    env.fake_b
        .fill_fraction
        .lock()
        .unwrap()
        .insert("acc-b".to_string(), 0.0);

    let _ = execute_rotation_open(
        &deps,
        &inst,
        &params,
        HedgeDirection::LongAShortB,
        0.01,
        10.0,
        &book_a,
        &book_b,
        true,
        true,
        15, // 15ms timeout for fast test
    )
    .await;

    let placed_b = env.fake_b.placed.lock().unwrap();
    assert!(
        placed_b.iter().any(|r| r.order_type == "post_only"),
        "expected Maker post_only attempt on leg B"
    );
    assert!(
        !env.fake_b.cancels.lock().unwrap().is_empty(),
        "expected timed-out Maker order on leg B to be canceled"
    );
    assert!(
        placed_b.iter().any(|r| r.order_type == "ioc"),
        "expected IOC fallback on leg B after Maker timeout"
    );

    // Also verify analyze_pool_for_strategy returns clean summary with 1 common symbol.
    let analysis = analyze_pool_for_strategy(
        &env.db,
        &env.exec.catalog,
        &env.exec.bus,
        &env.exec.sync,
        &env.instance,
        now,
        true,
    );
    assert_eq!(analysis.total_common, 1);
    assert_eq!(analysis.tradable_count, 1);
    assert!(analysis.candidates[0].backtest_24h.is_some());
}
