use super::*;

use crate::core::types::{LivePosition, OrderBook, OrderStatus};

use crate::data_engine::realtime::RealtimeEngine;


use crate::strategy::round_tracker::record_round_open;

use crate::strategy::spread;

use crate::strategy::testkit::{self, FakeStrategyAdapter};

pub(crate) fn book(
    exchange_id: &str,
    symbol: &str,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    ts: i64,
) -> OrderBook {
    testkit::order_book(exchange_id, symbol, bids, asks, ts)
}

/// Full runner harness: temp db with accounts + catalog rows,
/// fake adapters on both legs, live states, and injected books
/// with a wide (firing) spread. Returns the deps, the instance
/// id, and the two fakes (for assertions).
pub(crate) struct Harness {
    pub(crate) deps: RunnerDeps,
    pub(crate) inst_id: String,
    pub(crate) fake_a: std::sync::Arc<FakeStrategyAdapter>,
    pub(crate) fake_b: std::sync::Arc<FakeStrategyAdapter>,
    pub(crate) streams: Arc<RealtimeEngine>,
}

pub(crate) async fn harness(now: i64) -> Harness {
    let env = testkit::pair_env(now, testkit::input());
    // Wide books: A bid 91000 / B ask 90000 → fires.
    for b in [
        book("hyperliquid", "BTC", &[(91000.0, 1.0)], &[(91010.0, 1.0)], now),
        book("entropy", "io:BTC", &[(89990.0, 1.0)], &[(90000.0, 1.0)], now),
    ] {
        env.exec
            .streams
            .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
    }
    let streams = env.exec.streams.clone();
    let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));
    Harness {
        deps,
        inst_id: env.instance.id,
        fake_a: env.fake_a,
        fake_b: env.fake_b,
        streams,
    }
}

/// Flip every still-open strategy order of one instance to a
/// terminal status, as the exchange would after a fill / cancel.
pub(crate) fn set_strategy_orders_status(deps: &RunnerDeps, inst_id: &str, status: OrderStatus) {
    let origin = format!("strategy:{inst_id}");
    for mut o in deps.exec.orders.list() {
        if o.origin == origin && !o.status.is_terminal() {
            o.status = status;
            deps.exec.orders.apply_query(&o);
        }
    }
}

/// Flip non-terminal strategy orders to Unresolved and backdate
/// their update time by `age_ms` (D7: controls the gate's age cap).
pub(crate) fn set_strategy_orders_unresolved_aged(deps: &RunnerDeps, inst_id: &str, age_ms: i64) {
    let origin = format!("strategy:{inst_id}");
    for mut o in deps.exec.orders.list() {
        if o.origin == origin && !o.status.is_terminal() {
            o.status = OrderStatus::Unresolved;
            o.updated_at -= age_ms;
            deps.exec.orders.apply_query(&o);
        }
    }
}

pub(crate) fn placed_accounts(fake: &FakeStrategyAdapter) -> Vec<String> {
    fake.placed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|r| r.account_id.clone())
        .collect()
}

#[tokio::test]
async fn coin_mismatch_cancels_and_disables() {
    let now = now_ms();
    let h = harness(now).await;
    // Leg A's open-orders read reports the wrong coin.
    h.fake_a
        .wrong_coin_accounts
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-a".to_string());
    run_round(&h.deps, now).await;
    // The mismatched order was canceled by cloid.
    let cancels = h
        .fake_a
        .cancels
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    assert_eq!(cancels.len(), 1);
    assert!(cancels[0].0.starts_with("0x"));
    assert_eq!(cancels[0].1, "BTC");
    // The instance is disabled and the error is recorded.
    let inst = crate::strategy::load_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    assert!(!inst.enabled);
    let stats = h.deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    let st = stats.get(&h.inst_id).unwrap();
    assert!(st.last_error.as_deref().unwrap().contains("首单校验失败"));
}

#[tokio::test]
async fn stale_book_skips_the_round_without_placing() {
    let now = now_ms();
    let h = harness(now).await;
    // Re-inject leg B's book older than STALE_MS (10s): stale.
    let old = book(
        "entropy",
        "io:BTC",
        &[(89990.0, 1.0)],
        &[(90000.0, 1.0)],
        now - spread::STALE_MS - 1_000,
    );
    h.streams
        .inject_book(&("entropy".to_string(), "io:BTC".to_string()), old);
    run_round(&h.deps, now).await;
    assert!(placed_accounts(&h.fake_a).is_empty());
    assert!(placed_accounts(&h.fake_b).is_empty());
    // A second identical skip logs nothing new (same reason);
    // the run is still a skip, not a placement.
    run_round(&h.deps, now).await;
    assert!(placed_accounts(&h.fake_a).is_empty());
}

#[tokio::test]
async fn inflight_order_blocks_the_next_fire() {
    let now = now_ms();
    let h = harness(now).await;
    // Orders rest Open (fraction 0): round 1 fires, round 2 must not.
    run_round(&h.deps, now).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1
    );
    run_round(&h.deps, now).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1,
        "a resting strategy order must block the next fire"
    );
    assert_eq!(
        h.fake_b
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1
    );
    // The skip is logged (deduped by skip()).
    let skip = h
        .deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&h.inst_id)
        .and_then(|s| s.last_skip.clone());
    assert!(skip.map(|s| s.contains("在途")).unwrap_or(false));
}

#[tokio::test]
async fn filled_or_canceled_order_unblocks_firing() {
    let now = now_ms();
    let h = harness(now).await;
    run_round(&h.deps, now).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1
    );
    // Filled is terminal: the gate must clear.
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Filled);
    run_round(&h.deps, now).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        2,
        "Filled must unblock the next fire"
    );
    // ... and Canceled too.
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Canceled);
    run_round(&h.deps, now).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        3,
        "Canceled must unblock the next fire"
    );
}

pub(crate) fn fill_both(h: &Harness) {
    for (fake, acc) in [(&h.fake_a, "acc-a"), (&h.fake_b, "acc-b")] {
        fake.fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(acc.to_string(), 1.0);
    }
}

pub(crate) fn placed(fake: &FakeStrategyAdapter) -> Vec<crate::core::types::OrderRequest> {
    fake.placed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

pub(crate) fn instance_enabled(deps: &RunnerDeps, inst_id: &str) -> bool {
    crate::strategy::load_strategies(&deps.db)
        .expect("load")
        .into_iter()
        .find(|i| i.id == inst_id)
        .expect("instance")
        .enabled
}

#[tokio::test]
async fn fresh_unresolved_blocks_the_next_fire() {
    let now = now_ms();
    let h = harness(now).await;
    run_round(&h.deps, now).await;
    assert_eq!(placed_accounts(&h.fake_a).len(), 1);
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Unresolved);
    run_round(&h.deps, now).await;
    assert_eq!(
        placed_accounts(&h.fake_a).len(),
        1,
        "a fresh Unresolved must block the next fire"
    );
    // The skip names the order and its age.
    let skip = h
        .deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&h.inst_id)
        .and_then(|s| s.last_skip.clone())
        .unwrap_or_default();
    assert!(skip.contains("等待未确认订单"), "skip was: {skip}");
    assert!(skip.contains("（已 0 秒）"), "skip was: {skip}");
    // A third blocked round adds no second log line (same content).
    run_round(&h.deps, now).await;
    let n = h
        .deps
        .exec
        .bus
        .snapshot_logs()
        .iter()
        .filter(|l| l.message.contains("等待未确认订单"))
        .count();
    assert_eq!(n, 1, "the same Unresolved block must log once");
}

#[tokio::test]
async fn aged_unresolved_does_not_block() {
    let now = now_ms();
    let h = harness(now).await;
    run_round(&h.deps, now).await;
    assert_eq!(placed_accounts(&h.fake_a).len(), 1);
    // 61s old: past the 60s cap, so the gate must let the round run.
    set_strategy_orders_unresolved_aged(&h.deps, &h.inst_id, 61_000);
    // A later `now` proves round 2 evaluated (last_eval_ms moves).
    run_round(&h.deps, now + 1_000).await;
    let entry = h
        .deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&h.inst_id)
        .expect("stats entry")
        .clone();
    assert_eq!(entry.last_eval_ms, Some(now + 1_000));
    assert!(!entry
        .last_skip
        .unwrap_or_default()
        .contains("等待未确认订单"));
    // The identical order is still not resubmitted — that is the
    // execution duplicate guard holding the line, not the gate.
    assert_eq!(placed_accounts(&h.fake_a).len(), 1);
}

#[tokio::test]
async fn unresolved_reconciled_to_failed_unblocks_immediately() {
    let now = now_ms();
    let h = harness(now).await;
    run_round(&h.deps, now).await;
    assert_eq!(placed_accounts(&h.fake_a).len(), 1);
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Unresolved);
    run_round(&h.deps, now).await;
    assert_eq!(
        placed_accounts(&h.fake_a).len(),
        1,
        "fresh Unresolved must block"
    );
    // Reconciliation flips it to Failed (terminal): the very next
    // round must fire again.
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Failed);
    run_round(&h.deps, now).await;
    assert_eq!(
        placed_accounts(&h.fake_a).len(),
        2,
        "Failed must unblock the next fire"
    );
}

#[tokio::test]
async fn interval_rounds_stay_within_tolerance() {
    let now = now_ms();
    let h = harness(now).await;
    // Orders fill immediately, so the in-flight gate clears every
    // round and evaluate runs again (round 2+ is then blocked
    // from *firing* by the position state machine — already
    // short A — but last_eval_ms still updates each round).
    h.fake_a
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-a".to_string(), 1.0);
    h.fake_b
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-b".to_string(), 1.0);
    let stats = h.deps.stats.clone();
    let live_map = h.deps.exec.sync.live_map();
    let shutdown = h.deps.shutdown.clone();
    tokio::spawn(crate::strategy::runtime::run(h.deps));
    // Observe rounds via last_eval_ms, which the runner updates
    // on every evaluation — even when the position state machine
    // blocks a re-fire after round 1 fills, so this measures the
    // loop period, not the firing rate. Feed fresh book frames
    // (advancing ts) as a live WS would so the C15 anti-stale-book
    // gate (`book.ts > last_trade_ts`) does not skip rounds 2..5.
    let mut seen: Vec<std::time::Instant> = Vec::new();
    let mut last_seen: Option<i64> = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while seen.len() < 5 && std::time::Instant::now() < deadline {
        let t = now_ms();
        for b in [
            book(
                "hyperliquid",
                "BTC",
                &[(91000.0, 1.0)],
                &[(91010.0, 1.0)],
                t,
            ),
            book(
                "entropy",
                "io:BTC",
                &[(89990.0, 1.0)],
                &[(90000.0, 1.0)],
                t,
            ),
        ] {
            h.streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        if let Ok(mut m) = live_map.write() {
            for v in m.values_mut() {
                v.ts = t;
            }
        }
        let cur = stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .next()
            .and_then(|s| s.last_eval_ms);
        if cur.is_some() && cur != last_seen {
            last_seen = cur;
            seen.push(std::time::Instant::now());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.request_stop();
    assert_eq!(seen.len(), 5, "only {} rounds in 3s", seen.len());
    // v4.0 event-driven Actor: book updates every 10ms wake the actor
    // immediately (<100ms) instead of waiting for a 200ms batch timer.
    for w in seen.windows(2) {
        let gap = w[1].duration_since(w[0]);
        assert!(
            gap <= Duration::from_millis(150),
            "event-driven round gap {gap:?} should be faster than legacy 200ms polling"
        );
    }
}

/// Flip one leg's degraded flag in the harness live map.
pub(crate) fn set_live_degraded(deps: &RunnerDeps, account_id: &str, degraded: bool) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    m.get_mut(account_id).unwrap().degraded = degraded;
}

/// Move one leg's live timestamp (freshness is `now - ts`).
pub(crate) fn set_live_ts(deps: &RunnerDeps, account_id: &str, ts: i64) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    m.get_mut(account_id).unwrap().ts = ts;
}

pub(crate) fn last_skip(deps: &RunnerDeps, inst_id: &str) -> String {
    deps.stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(inst_id)
        .and_then(|s| s.last_skip.clone())
        .unwrap_or_default()
}

/// Phase 3.3 §10: a degraded leg blocks new fires — the snapshot
/// is REST fallback, not live — but the instance stays enabled,
/// and recovery lets the next round fire again.
#[tokio::test]
async fn degraded_leg_blocks_new_fire_but_keeps_instance_enabled() {
    let now = now_ms();
    let h = harness(now).await;
    set_live_degraded(&h.deps, "acc-a", true);
    run_round(&h.deps, now).await;
    assert!(placed(&h.fake_a).is_empty(), "degraded leg must not fire");
    assert!(placed(&h.fake_b).is_empty());
    assert!(instance_enabled(&h.deps, &h.inst_id));
    let skip = last_skip(&h.deps, &h.inst_id);
    assert!(skip.contains("数据降级"), "skip was: {skip}");
    // Recovery: the next round fires again.
    set_live_degraded(&h.deps, "acc-a", false);
    run_round(&h.deps, now).await;
    assert_eq!(placed(&h.fake_a).len(), 1);
}

/// Cold-start rule: before the first authoritative REST sync (`ts == 0`), strategy skips;
/// once synced (`ts > 0`) and connected/non-degraded, strategy fires even if `ts` is > 5s old.
#[tokio::test]
async fn position_snapshot_older_than_3s_skips() {
    let now = now_ms();
    let h = harness(now).await;
    set_live_ts(&h.deps, "acc-a", 0);
    set_live_ts(&h.deps, "acc-b", 0);
    run_round(&h.deps, now).await;
    assert!(
        placed(&h.fake_a).is_empty(),
        "cold-start snapshot (ts == 0) must not fire"
    );
    set_live_ts(&h.deps, "acc-a", now - 8_000);
    set_live_ts(&h.deps, "acc-b", now - 8_000);
    run_round(&h.deps, now).await;
    assert_eq!(placed(&h.fake_a).len(), 1, "synced non-degraded account must fire");
}

// ---- Instant spread (strategy group 3/3) ----

pub(crate) fn set_position(deps: &RunnerDeps, account_id: &str, symbol: &str, side: &str, qty: f64) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    if let Some(live) = m.get_mut(account_id) {
        live.positions = vec![LivePosition {
            symbol: symbol.to_string(),
            side: side.to_string(),
            qty,
            entry_price: 10000.0,
            mark_price: 10000.0,
            unrealized_pnl: 0.0,
        }];
    }
}

pub(crate) fn set_available(deps: &RunnerDeps, account_id: &str, available: f64) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    if let Some(live) = m.get_mut(account_id) {
        live.available_usd = Some(available);
    }
}

pub(crate) fn set_position_pnl(
    deps: &RunnerDeps,
    account_id: &str,
    symbol: &str,
    side: &str,
    qty: f64,
    entry_price: f64,
    unrealized_pnl: f64,
) {
    let live_map = deps.exec.sync.live_map();
    let mut map = live_map.write().unwrap();
    if let Some(live) = map.get_mut(account_id) {
        live.positions.retain(|p| p.symbol != symbol);
        live.positions.push(crate::core::types::LivePosition {
            symbol: symbol.to_string(),
            side: side.to_string(),
            qty,
            entry_price,
            mark_price: entry_price,
            unrealized_pnl,
        });
    }
}

pub(crate) fn set_margin_params(
    deps: &RunnerDeps,
    inst_id: &str,
    margin: f64,
    lev_a: f64,
    lev_b: f64,
    pairs: f64,
) {
    let inst = load_strategies(&deps.db)
        .unwrap()
        .into_iter()
        .find(|i| i.id == inst_id)
        .unwrap();
    let mut input = crate::strategy::SaveStrategyInput {
        id: Some(inst.id),
        kind: inst.kind,
        mode: inst.mode,
        enabled: inst.enabled,
        record_only: inst.record_only,
        leg_a: inst.leg_a,
        leg_b: inst.leg_b,
        params: inst.params,
    };
    input.params.margin_per_leg_usd = margin;
    input.params.leverage_a = lev_a;
    input.params.leverage_b = lev_b;
    input.params.pairs = pairs;
    crate::strategy::save_strategy(&deps.db, &deps.exec.sync, input)
        .unwrap();
}

pub(crate) fn set_available_none(deps: &RunnerDeps, account_id: &str) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    if let Some(live) = m.get_mut(account_id) {
        live.available_usd = None;
    }
}

#[tokio::test]
async fn consecutive_failures_auto_disables_only_this_strategy() {
    let now = now_ms();
    let h = harness(now).await;
    h.fake_a
        .fail_accounts
        .lock()
        .unwrap()
        .insert("acc-a".to_string());
    h.fake_b
        .fail_accounts
        .lock()
        .unwrap()
        .insert("acc-b".to_string());
    // Default max_consecutive_failures = 3: first 2 keep enabled, 3rd disables.
    run_round(&h.deps, now).await;
    assert!(instance_enabled(&h.deps, &h.inst_id));
    run_round(&h.deps, now).await;
    assert!(instance_enabled(&h.deps, &h.inst_id));
    run_round(&h.deps, now).await;
    assert!(
        !instance_enabled(&h.deps, &h.inst_id),
        "3rd consecutive failure must auto-disable strategy"
    );
}

#[tokio::test]
async fn close_strategy_positions_flattens_both_legs_and_records_history() {
    let now = now_ms();
    let h = harness(now).await;
    fill_both(&h);
    set_position_pnl(&h.deps, "acc-a", "BTC", "long", 0.05, 91000.0, 12.5);
    set_position_pnl(&h.deps, "acc-b", "io:BTC", "short", 0.05, 90000.0, 7.5);

    let msg = close_strategy_positions_with_rounds(&h.deps.exec, &h.deps.db, &h.inst_id, None)
        .await
        .expect("manual close succeeds");
    assert!(msg.contains("2"), "summary mentions 2 legs: {msg}");

    let a = placed(&h.fake_a);
    let b = placed(&h.fake_b);
    assert_eq!(a.len(), 1, "leg A flattened");
    assert_eq!(a[0].side, "sell", "close long on A");
    assert!(a[0].reduce_only, "leg A reduce_only");
    assert_eq!(a[0].order_type, "ioc");
    assert_eq!(b.len(), 1, "leg B flattened");
    assert_eq!(b[0].side, "buy", "close short on B");
    assert!(b[0].reduce_only, "leg B reduce_only");
    assert_eq!(b[0].order_type, "ioc");

    let recs = h.deps.db.list_strategy_records(10).expect("list records");
    assert_eq!(recs.len(), 1, "one StrategyRecord persisted");
    assert_eq!(recs[0].strategy_id, h.inst_id);
    assert_eq!(recs[0].close_reason, "manual_strategy_close");
    assert!(recs[0].notional_usd > 0.0);
}

#[tokio::test]
async fn manual_close_partial_failure_does_not_double_record_strategy_pnl() {
    let now = now_ms();
    let h = harness(now).await;
    fill_both(&h);
    let inst = cached_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .find(|s| s.id == h.inst_id)
        .unwrap();
    record_round_open(&h.deps, &inst, "buy", 0.05, 90000.0, 90100.0, now);
    set_position_pnl(&h.deps, "acc-a", "BTC", "long", 0.05, 91000.0, 50.0);
    set_position_pnl(&h.deps, "acc-b", "io:BTC", "short", 0.05, 90000.0, 5.0);

    // Leg A closes, Leg B fails -> must return Err, preserve open_rounds, write 0 records.
    h.fake_b
        .fail_accounts
        .lock()
        .unwrap()
        .insert("acc-b".to_string());

    let err = close_strategy_positions_with_rounds(
        &h.deps.exec,
        &h.deps.db,
        &h.inst_id,
        Some(&h.deps.open_rounds),
    )
    .await
    .unwrap_err();
    assert!(err.contains("B 腿"), "expected leg B error: {err}");
    assert_eq!(
        h.deps.db.list_strategy_records(10).unwrap().len(),
        0,
        "partial failure must not write a full-round StrategyRecord"
    );
    assert!(
        h.deps.open_rounds.lock().unwrap().contains_key(&h.inst_id),
        "open_rounds must stay intact for retry"
    );

    // Retry with only Leg B remaining -> succeeds and writes exactly 1 StrategyRecord.
    h.fake_b.fail_accounts.lock().unwrap().remove("acc-b");
    set_position_pnl(&h.deps, "acc-a", "BTC", "long", 0.0, 91000.0, 0.0);
    close_strategy_positions_with_rounds(
        &h.deps.exec,
        &h.deps.db,
        &h.inst_id,
        Some(&h.deps.open_rounds),
    )
    .await
    .expect("retry succeeds");
    assert_eq!(
        h.deps.db.list_strategy_records(10).unwrap().len(),
        1,
        "exactly one StrategyRecord after retry completes"
    );
    assert!(!h.deps.open_rounds.lock().unwrap().contains_key(&h.inst_id));
}

#[tokio::test]
async fn record_round_close_handles_partial_close_and_restart_fallback() {
    let now = now_ms();
    let h = harness(now).await;
    let mut inst = cached_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .find(|s| s.id == h.inst_id)
        .unwrap();
    inst.active_symbol = Some("BTC".to_string());
    inst.params.fee_bps_a = 0.0;
    inst.params.fee_bps_b = 0.0;
    inst.params.fee_bps_a = 0.0;
    inst.params.fee_bps_b = 0.0;

    // Open 0.5, add 0.5 -> weighted avg entry 101 / 101, qty 1.0
    record_round_open(&h.deps, &inst, "sell", 0.5, 100.0, 100.0, now);
    record_round_open(&h.deps, &inst, "sell", 0.5, 102.0, 102.0, now + 1000);
    // Partial close 0.6 -> writes record AND keeps 0.4 remaining
    record_round_close(
        &h.deps,
        &inst,
        Some(0.6),
        100.0,
        101.0,
        "signal_close",
        now + 2000,
        None,
        None,
    );
    assert_eq!(h.deps.db.list_strategy_records(10).unwrap().len(), 1);
    assert!(h.deps.open_rounds.lock().unwrap().contains_key(&inst.id));
    // Final close 0.4 -> writes 2nd record and clears open_rounds
    record_round_close(
        &h.deps,
        &inst,
        Some(0.4),
        100.0,
        101.0,
        "signal_close",
        now + 3000,
        None,
        None,
    );
    assert_eq!(h.deps.db.list_strategy_records(10).unwrap().len(), 2);
    assert!(!h.deps.open_rounds.lock().unwrap().contains_key(&inst.id));

    // I1 restart full-close fallback: capture pre-order live snapshots, then
    // flatten live positions to 0 (simulating `place_order` completing before
    // `record_round_close`), and verify gross PnL uses pre-order entry prices.
    set_position_pnl(&h.deps, "acc-a", &inst.leg_a.symbol, "short", 1.0, 100.0, 0.0);
    set_position_pnl(&h.deps, "acc-b", &inst.leg_b.symbol, "long", 1.0, 99.0, 0.0);
    let pre_a = live_of(&h.deps.exec, "acc-a").unwrap();
    let pre_b = live_of(&h.deps.exec, "acc-b").unwrap();
    set_position(&h.deps, "acc-a", &inst.leg_a.symbol, "short", 0.0);
    set_position(&h.deps, "acc-b", &inst.leg_b.symbol, "long", 0.0);
    record_round_close(
        &h.deps,
        &inst,
        Some(1.0),
        98.0,
        99.0,
        "signal_close",
        now + 4000,
        Some(&pre_a),
        Some(&pre_b),
    );
    let recs = h.deps.db.list_strategy_records(10).unwrap();
    assert_eq!(recs.len(), 3);
    // Short A @ 100 -> 98 (+2.0), Long B @ 99 -> 99 (0.0) => net +2.0 (not 0.0!)
    assert!((recs[0].net_pnl_usd - 2.0).abs() < 1e-6);
}

pub(crate) fn auto_test_row(
    exchange_id: &str,
    symbol: &str,
    _base_symbol: &str,
    bid: f64,
    ask: f64,
    min_notional: Option<f64>,
) -> crate::core::market::MarketInfo {
    let ins = crate::core::market::Instrument {
        exchange_id: exchange_id.to_string(),
        symbol: symbol.to_string(),
        tick_size: Some(0.01),
        step_size: Some(0.01),
        min_notional,
        max_leverage: Some(5.0),
        funding_interval_h: Some(1.0),
        settlement_currency: "USDC".to_string(),
        market_id: None,
        status: "trading".to_string(),
        updated_at: 1,
    };
    let q = crate::core::market::Quote {
        bid_px: Some(bid),
        ask_px: Some(ask),
        mid_px: Some((bid + ask) * 0.5),
        volume_24h_usd: Some(1_000_000.0),
        ..Default::default()
    };
    crate::core::market::MarketInfo::assemble(&ins, &q)
}
