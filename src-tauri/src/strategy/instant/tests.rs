//! Strategy 2 (`spread_instant` — maker-then-hedge) end-to-end runtime & auto-pool tests.

use crate::core::util::now_ms;
use crate::strategy::runtime::tests::{
    auto_test_row, book, instance_enabled, placed, set_position, Harness,
};
use crate::strategy::runtime::{cached_strategies, run_round, RunnerDeps};
use crate::strategy::{instant, testkit};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Instant harness: an instant instance + books that fire the
/// given direction. `long` books: maker bid 10000 / market bid
/// 10200 (long edge ~194 bps). Short books: maker ask 10010 /
/// market ask 9810 (short edge ~194 bps).
async fn instant_harness(now: i64, long: bool) -> Harness {
    let env = testkit::pair_env(now, testkit::instant_input());
    // Orders fill at once (fake fraction 1.0); the maker executor
    // then hedges in the same round.
    for (fake, acc) in [(&env.fake_a, "acc-a"), (&env.fake_b, "acc-b")] {
        fake.fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(acc.to_string(), 1.0);
    }
    let books = if long {
        [
            book("hyperliquid", "BTC", &[(10000.0, 1.0)], &[(10010.0, 1.0)], now),
            book("entropy", "io:BTC", &[(10200.0, 1.0)], &[(10210.0, 1.0)], now),
        ]
    } else {
        [
            book("hyperliquid", "BTC", &[(10000.0, 1.0)], &[(10010.0, 1.0)], now),
            book("entropy", "io:BTC", &[(9800.0, 1.0)], &[(9810.0, 1.0)], now),
        ]
    };
    for b in books {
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

/// Long signal: buys the maker leg (post-only at its best bid)
/// and sells the market leg; both fill (fake fraction 1.0).
#[tokio::test]
async fn instant_long_signal_places_maker_and_hedge() {
    let now = now_ms();
    let h = instant_harness(now, true).await;
    run_round(&h.deps, now).await;
    let a = placed(&h.fake_a);
    let b = placed(&h.fake_b);
    assert_eq!(a.len(), 1, "maker leg must place once");
    assert_eq!(b.len(), 1, "market leg must hedge once");
    assert_eq!(a[0].side, "buy");
    assert_eq!(a[0].order_type, "post_only");
    assert!((a[0].quantity - 0.05).abs() < 1e-12);
    assert_eq!(b[0].side, "sell");
    assert_eq!(b[0].order_type, "ioc");
    assert!((b[0].quantity - 0.05).abs() < 1e-12);
    assert!(instance_enabled(&h.deps, &h.inst_id));
}

/// Maker price is one tick inside the counterparty price: long
/// buys at ask − tick (10010 − 1 = 10009), short sells at bid +
/// tick (10000 + 1 = 10001). Both stay post-only.
#[tokio::test]
async fn instant_maker_price_is_one_tick_inside() {
    let now = now_ms();
    let h = instant_harness(now, true).await;
    run_round(&h.deps, now).await;
    let a = placed(&h.fake_a);
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].side, "buy");
    assert!(
        (a[0].price.unwrap_or(0.0) - 10009.0).abs() < 1e-9,
        "long maker price must be ask - tick"
    );

    let now = now_ms();
    let h = instant_harness(now, false).await;
    run_round(&h.deps, now).await;
    let a = placed(&h.fake_a);
    assert_eq!(a.len(), 1);
    assert_eq!(a[0].side, "sell");
    assert!(
        (a[0].price.unwrap_or(0.0) - 10001.0).abs() < 1e-9,
        "short maker price must be bid + tick"
    );
}

/// Position gate: maker leg already at max_position_base (0.2)
/// long — no same-direction open. The market leg is hedged
/// (-0.2) so the net exposure stays 0 and only the gate blocks.
#[tokio::test]
async fn instant_position_gate_blocks_at_cap() {
    let now = now_ms();
    let h = instant_harness(now, true).await;
    set_position(&h.deps, "acc-a", "BTC", "long", 0.2);
    set_position(&h.deps, "acc-b", "io:BTC", "short", 0.2);
    run_round(&h.deps, now).await;
    assert!(placed(&h.fake_a).is_empty(), "at cap: no maker order");
    assert!(placed(&h.fake_b).is_empty(), "at cap: no hedge order");
    assert!(instance_enabled(&h.deps, &h.inst_id));
}

/// Maker rejected: no market-leg call at all, instance stays enabled.
#[tokio::test]
async fn instant_maker_rejected_places_no_hedge() {
    let now = now_ms();
    let h = instant_harness(now, true).await;
    h.fake_a
        .fail_accounts
        .lock()
        .unwrap()
        .insert("acc-a".to_string());
    run_round(&h.deps, now).await;
    assert_eq!(placed(&h.fake_a).len(), 1, "maker attempt was made");
    assert!(
        placed(&h.fake_b).is_empty(),
        "rejected maker must not hedge"
    );
    assert!(instance_enabled(&h.deps, &h.inst_id));
}

/// Net exposure over 2 × size_base (0.1) blocks new opens and routes
/// through dual-leg REST orphan/exposure rescue without disabling the strategy.
#[tokio::test]
async fn instant_net_exposure_over_limit_skips_and_keeps_enabled() {
    let now = now_ms();
    let h = instant_harness(now, true).await;
    set_position(&h.deps, "acc-a", "BTC", "long", 0.20);
    set_position(&h.deps, "acc-b", "io:BTC", "short", 0.05);
    run_round(&h.deps, now).await;
    assert!(
        instance_enabled(&h.deps, &h.inst_id),
        "must remain enabled for REST rescue retry"
    );
    let orders_a = placed(&h.fake_a);
    assert!(
        orders_a.iter().all(|o| o.reduce_only),
        "must block new opens (only reduce_only imbalance rescue allowed): {orders_a:?}"
    );
}

/// Reverse signal: holding a long, a short signal sells the
/// maker leg (closes the old position), hedge buys.
#[tokio::test]
async fn instant_reverse_signal_sells_maker_leg() {
    let now = now_ms();
    let h = instant_harness(now, false).await;
    set_position(&h.deps, "acc-a", "BTC", "long", 0.05);
    set_position(&h.deps, "acc-b", "io:BTC", "short", 0.05);
    run_round(&h.deps, now).await;
    let a = placed(&h.fake_a);
    let b = placed(&h.fake_b);
    assert_eq!(a.len(), 1, "maker leg must place once");
    assert_eq!(a[0].side, "sell", "reverse signal sells the maker leg");
    assert_eq!(a[0].order_type, "post_only");
    assert_eq!(b.len(), 1, "market leg must hedge once");
    assert_eq!(b[0].side, "buy");
    assert!(instance_enabled(&h.deps, &h.inst_id));
}

/// Auto `spread_instant` pool selection:
/// Candidate A (`THIN`) ranks #1 by raw spread but lacks B-leg depth.
/// Candidate B (`DEEP`) has sufficient B-leg depth and positive post-fee edge.
/// Auto instant must skip `THIN` and pick `DEEP` with a precomputed signal.
#[tokio::test]
async fn auto_instant_selects_highest_executable_net_edge_in_pool() {
    let now = now_ms();
    let h = instant_harness(now, true).await;
    h.deps.exec.catalog.store(
        "hyperliquid",
        vec![
            auto_test_row("hyperliquid", "THIN", "THIN", 99.90, 100.00, None),
            auto_test_row("hyperliquid", "DEEP", "DEEP", 99.90, 100.00, None),
        ],
    );
    h.deps.exec.catalog.store(
        "entropy",
        vec![
            auto_test_row("entropy", "io:THIN", "THIN", 100.40, 100.45, None),
            auto_test_row("entropy", "io:DEEP", "DEEP", 100.25, 100.30, None),
        ],
    );

    for b in [
        // THIN: B-leg bid depth is only 0.01 (< size_base 0.05) -> rejected!
        book("hyperliquid", "THIN", &[(99.90, 5.0)], &[(100.00, 5.0)], now),
        book("entropy", "io:THIN", &[(100.40, 0.01)], &[(100.45, 5.0)], now),
        // DEEP: B-leg bid depth is 5.0 (>= size_base 0.05) -> executable!
        book("hyperliquid", "DEEP", &[(99.90, 5.0)], &[(100.00, 5.0)], now),
        book("entropy", "io:DEEP", &[(100.25, 5.0)], &[(100.30, 5.0)], now),
    ] {
        h.deps
            .exec
            .streams
            .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
    }

    let mut auto_inst = cached_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .find(|s| s.id == h.inst_id)
        .unwrap();
    auto_inst.mode = "auto".into();
    auto_inst.active_symbol = None;
    auto_inst.leg_a.symbol.clear();
    auto_inst.leg_b.symbol.clear();

    let resolved = instant::auto_pool::resolve_auto(&h.deps, &auto_inst, now)
        .expect("auto instant must resolve DEEP");
    assert_eq!(resolved.inst.active_symbol.as_deref(), Some("DEEP"));
    assert!(
        resolved.precomputed.is_some(),
        "must return precomputed instant signal directly"
    );
}

#[tokio::test]
async fn auto_instant_rejects_live_price_deviation_above_max_price_diff_bps() {
    let now = now_ms();
    let h = instant_harness(now, true).await;
    // Catalog looks normal (within 500 bps), but live book jumps > 600 bps!
    h.deps.exec.catalog.store(
        "hyperliquid",
        vec![auto_test_row("hyperliquid", "JUMP", "JUMP", 100.00, 100.05, None)],
    );
    h.deps.exec.catalog.store(
        "entropy",
        vec![auto_test_row("entropy", "io:JUMP", "JUMP", 100.10, 100.15, None)],
    );
    for b in [
        book("hyperliquid", "JUMP", &[(100.00, 5.0)], &[(100.05, 5.0)], now),
        // Live B leg jumped to 107.0 (+680 bps > 500 bps cap)
        book("entropy", "io:JUMP", &[(107.00, 5.0)], &[(107.05, 5.0)], now),
    ] {
        h.deps
            .exec
            .streams
            .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
    }
    let mut auto_inst = cached_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .find(|s| s.id == h.inst_id)
        .unwrap();
    auto_inst.mode = "auto".into();
    auto_inst.active_symbol = None;
    auto_inst.leg_a.symbol.clear();
    auto_inst.leg_b.symbol.clear();
    auto_inst.params.max_price_diff_bps = 500.0;

    let resolved = instant::auto_pool::resolve_auto(&h.deps, &auto_inst, now)
        .expect("auto instant still returns pool head");
    assert!(
        resolved.precomputed.is_none(),
        "live deviation > max_price_diff_bps must NOT emit an executable instant signal"
    );
}
