//! v5.0 Property-Based Test Suite locking down every Phase 0–2 invariant and
//! fixed bug (I1, I2, I3, I4, I5, I6, dynamic Top-5 pool, N37, `fmt_num`,
//! and `RealtimeEngine` owner-scoped stream refcounting).

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use proptest::prelude::*;

use crate::bus::EventBus;
use crate::core::types::{AccountLive, LivePosition, TradeInfo};
use crate::data_engine::realtime::RealtimeEngine;
use crate::data_engine::DataEngine;
use crate::market::catalog::MarketCatalog;
use crate::market::sync::SyncManager;
use crate::portable::PortablePaths;
use crate::store::orders::OrderStore;
use crate::strategy::pool::{
    isolated_margin_top_up_usd, update_auto_recording_pool, MarginReservations,
};
use crate::strategy::round_tracker::{fmt_num, record_round_close, record_round_open};
use crate::strategy::runner::RunnerDeps;
use crate::strategy::{check_strategy_symbol_conflict, LegRef, StrategyInstance};
use crate::venues::hyperliquid::rest::{merge_perp, merge_spot, SpotBalance};
use crate::venues::hyperliquid::Snapshot;

fn mk_paths(root: PathBuf) -> PortablePaths {
    let data_dir = root.join("data");
    PortablePaths {
        root,
        log_dir: data_dir.join("logs"),
        db_path: data_dir.join("desss.db"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        data_dir,
    }
}

fn mk_deps(dir: PathBuf) -> (Arc<DataEngine>, RunnerDeps) {
    let db = Arc::new(DataEngine::open(mk_paths(dir)).unwrap());
    let bus = EventBus::new(64);
    let catalog = Arc::new(MarketCatalog::new(bus.clone()));
    let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
    let orders = Arc::new(OrderStore::new());
    let exec = crate::execution::ExecDeps {
        orders,
        sync: Arc::new(SyncManager::new()),
        streams,
        catalog,
        bus,
    };
    let deps = RunnerDeps::new(exec, db.clone(), Default::default());
    (db, deps)
}

#[allow(clippy::too_many_arguments)]
fn mk_inst(
    id: &str,
    mode: &str,
    enabled: bool,
    active_symbol: Option<&str>,
    acc_a: &str,
    sym_a: &str,
    acc_b: &str,
    sym_b: &str,
) -> StrategyInstance {
    StrategyInstance {
        id: id.to_string(),
        kind: "spread".to_string(),
        mode: mode.to_string(),
        active_symbol: active_symbol.map(|s| s.to_string()),
        leg_a: LegRef {
            account_id: acc_a.to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: sym_a.to_string(),
        },
        leg_b: LegRef {
            account_id: acc_b.to_string(),
            exchange_id: "entropy".to_string(),
            symbol: sym_b.to_string(),
        },
        params: crate::strategy::testkit::params(),
        instant_params: None,
        enabled,
        record_only: false,
        created_at: 0,
    }
}

fn mk_live(acc_id: &str, sym: &str, side: &str, qty: f64, entry_px: f64) -> AccountLive {
    AccountLive {
        account_id: acc_id.to_string(),
        adapter_id: "hyperliquid".to_string(),
        wallet_key: None,
        status: "connected".to_string(),
        latency_ms: Some(10),
        equity_usd: 1000.0,
        available_usd: Some(1000.0),
        pnl_usd: Some(0.0),
        currency: "USDC".to_string(),
        positions: vec![LivePosition {
            symbol: sym.to_string(),
            side: side.to_string(),
            qty,
            entry_price: entry_px,
            mark_price: entry_px,
            unrealized_pnl: 0.0,
        }],
        error: None,
        source: "ws".to_string(),
        degraded: false,
        ts: 1,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// I1: Post-restart full close (empty `open_rounds`, post-order live positions
    /// already flattened to 0) MUST compute exact gross PnL from pre-order
    /// `pre_live_a`/`pre_live_b` entry prices instead of collapsing to $0.
    #[test]
    fn p_i1_post_restart_full_close_pnl_exact(
        entry_a in 10.0f64..1000.0,
        entry_b in 10.0f64..1000.0,
        exit_a in 10.0f64..1000.0,
        exit_b in 10.0f64..1000.0,
        qty in 0.01f64..50.0,
        long_a in any::<bool>(),
    ) {
        let dir = std::env::temp_dir().join(format!("desss_p_i1_{}", uuid::Uuid::new_v4()));
        let (db, deps) = mk_deps(dir.clone());
        let inst = mk_inst("s-i1", "manual", true, None, "acc-a", "ETH", "acc-b", "io:ETH");

        let (side_a, side_b) = if long_a { ("long", "short") } else { ("short", "long") };
        let pre_a = mk_live("acc-a", "ETH", side_a, qty, entry_a);
        let pre_b = mk_live("acc-b", "io:ETH", side_b, qty, entry_b);

        // `open_rounds` is empty (restart) and live store has 0 positions (post-fill).
        record_round_close(
            &deps,
            &inst,
            Some(qty),
            exit_a,
            exit_b,
            "signal_close",
            10_000,
            Some(&pre_a),
            Some(&pre_b),
        );

        let recs = db.list_strategy_records(5).unwrap();
        prop_assert_eq!(recs.len(), 1);
        let expected_a = if long_a { (exit_a - entry_a) * qty } else { (entry_a - exit_a) * qty };
        let expected_b = if long_a { (entry_b - exit_b) * qty } else { (exit_b - entry_b) * qty };
        let expected = expected_a + expected_b;
        prop_assert!(
            (recs[0].net_pnl_usd - expected).abs() < 1e-5,
            "got {}, expected {}",
            recs[0].net_pnl_usd,
            expected
        );
        drop(deps);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// I2: Clearing `open_rounds` on manual close leaves no stale entry state
    /// for subsequent rounds opened on the same strategy id.
    #[test]
    fn p_i2_open_round_manual_clear_prevents_stale_leak(
        px_a1 in 10.0f64..500.0,
        px_b1 in 10.0f64..500.0,
        px_a2 in 10.0f64..500.0,
        px_b2 in 10.0f64..500.0,
        qty1 in 0.1f64..10.0,
        qty2 in 0.1f64..10.0,
    ) {
        let dir = std::env::temp_dir().join(format!("desss_p_i2_{}", uuid::Uuid::new_v4()));
        let (db, deps) = mk_deps(dir.clone());
        let inst = mk_inst("s-i2", "manual", true, None, "acc-a", "BTC", "acc-b", "io:BTC");

        record_round_open(&deps, &inst, "buy", qty1, px_a1, px_b1, 1000);
        prop_assert!(deps.open_rounds.lock().unwrap().contains_key(&inst.id));

        // Simulate `close_strategy_positions` clearing `open_rounds`.
        deps.open_rounds.lock().unwrap().remove(&inst.id);
        prop_assert!(!deps.open_rounds.lock().unwrap().contains_key(&inst.id));

        // Next round must reflect ONLY round 2's entry prices and qty.
        record_round_open(&deps, &inst, "sell", qty2, px_a2, px_b2, 2000);
        let r = deps.open_rounds.lock().unwrap().get(&inst.id).cloned().unwrap();
        prop_assert!((r.qty - qty2).abs() < 1e-9);
        prop_assert!((r.entry_px_a - px_a2).abs() < 1e-9);
        prop_assert!((r.entry_px_b - px_b2).abs() < 1e-9);
        prop_assert_eq!(r.side_a, "sell");
        drop(deps);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// I3: Hyperliquid unified-account `merge_spot(merge_perp(p1, p2), &[USDC])`
    /// never double-counts perp margin held in `spot.USDC.hold`, remains exact
    /// under arbitrarily deep unrealized loss, and preserves pure-spot USDC.
    #[test]
    fn p_i3_hl_unified_equity_conservation(
        margin_1 in 0.0f64..5_000.0,
        margin_2 in 0.0f64..5_000.0,
        upnl_1 in -4_000.0f64..4_000.0,
        upnl_2 in -4_000.0f64..4_000.0,
        free_spot in 0.0f64..20_000.0,
    ) {
        let total_margin = margin_1 + margin_2;
        let spot_total = total_margin + free_spot;

        // Unified account: perp accountValue = margin + upnl; spot hold = total_margin.
        let p1 = Snapshot {
            equity_usd: margin_1 + upnl_1,
            available_usd: 0.0,
            margin_used_usd: margin_1,
            pnl_usd: upnl_1,
            positions: vec![],
        };
        let p2 = Snapshot {
            equity_usd: margin_2 + upnl_2,
            available_usd: 0.0,
            margin_used_usd: margin_2,
            pnl_usd: upnl_2,
            positions: vec![],
        };
        let spot = vec![SpotBalance {
            coin: "USDC".to_string(),
            total: spot_total,
            hold: total_margin,
            entry_ntl: 0.0,
        }];
        let merged = merge_spot(merge_perp(p1, p2), &spot, &|_| None);

        // Exact conservation: unified equity = spot_total + upnl_1 + upnl_2.
        let expected_eq = spot_total + upnl_1 + upnl_2;
        prop_assert!(
            (merged.equity_usd - expected_eq).abs() < 1e-6,
            "got {}, expected {}",
            merged.equity_usd,
            expected_eq
        );
        // Available = free_spot.
        prop_assert!((merged.available_usd - free_spot).abs() < 1e-6);

        // Pure-spot account (perp margin_used == 0): keeps 100% of spot_total even with open spot holds.
        let pure_spot = merge_spot(Snapshot::default(), &spot, &|_| None);
        prop_assert!((pure_spot.equity_usd - spot_total).abs() < 1e-6);
    }

    /// I4a: `check_strategy_symbol_conflict` blocks any overlapping `(account_id, symbol)`
    /// across enabled strategies, while ignoring disabled strategies, self, and
    /// inactive auto strategies.
    #[test]
    fn p_i4_symbol_conflict_detection(
        other_enabled in any::<bool>(),
        target_enabled in any::<bool>(),
        other_auto in any::<bool>(),
        other_has_active in any::<bool>(),
        share_leg_a in any::<bool>(),
        share_leg_b in any::<bool>(),
    ) {
        let other_acc_a = if share_leg_a { "acc-1" } else { "acc-3" };
        let other_acc_b = if share_leg_b { "acc-2" } else { "acc-4" };
        let other = mk_inst(
            "s-other",
            if other_auto { "auto" } else { "manual" },
            other_enabled,
            if other_auto && other_has_active { Some("BTC") } else { None },
            other_acc_a,
            "BTC",
            other_acc_b,
            "io:BTC",
        );
        let target = mk_inst(
            "s-target",
            "manual",
            target_enabled,
            None,
            "acc-1",
            "BTC",
            "acc-2",
            "io:BTC",
        );

        let res = check_strategy_symbol_conflict(&[other.clone(), target.clone()], &target);
        let other_active = other_enabled && (!other_auto || other_has_active);
        let should_conflict = target_enabled && other_active && (share_leg_a || share_leg_b);
        prop_assert_eq!(res.is_err(), should_conflict);
    }

    /// I4b: Atomic `MarginReservations` never allows cumulative reservations to
    /// exceed available balance (including same-account dual-leg reservations),
    /// and dropping all guards restores reserved margin to exactly 0.
    #[test]
    fn p_i4_margin_reservations_conservation(
        avail_a in 10.0f64..1000.0,
        avail_b in 10.0f64..1000.0,
        reqs in prop::collection::vec((1.0f64..300.0, 1.0f64..300.0, any::<bool>()), 1..20),
    ) {
        let pool = Arc::new(MarginReservations::default());
        let mut guards = Vec::new();
        let mut used_a = 0.0;
        let mut used_b = 0.0;

        for (ma, mb, same_acc) in reqs {
            if same_acc {
                let res = pool.try_reserve_pair("acc-a", ma, avail_a, "acc-a", mb, avail_a);
                let fits = ma + mb <= (avail_a - used_a).max(0.0) + 1e-9;
                prop_assert_eq!(res.is_ok(), fits);
                if let Ok(g) = res {
                    used_a += ma + mb;
                    guards.push(g);
                }
            } else {
                let res = pool.try_reserve_pair("acc-a", ma, avail_a, "acc-b", mb, avail_b);
                let fits = ma <= (avail_a - used_a).max(0.0) + 1e-9
                    && mb <= (avail_b - used_b).max(0.0) + 1e-9;
                prop_assert_eq!(res.is_ok(), fits);
                if let Ok(g) = res {
                    used_a += ma;
                    used_b += mb;
                    guards.push(g);
                }
            }
            prop_assert!(used_a <= avail_a + 1e-6);
            prop_assert!(used_b <= avail_b + 1e-6);
        }

        // Dropping all guards must release 100% of reserved margin.
        drop(guards);
        let full = pool.try_reserve_pair("acc-a", avail_a, avail_a, "acc-b", avail_b, avail_b);
        prop_assert!(full.is_ok(), "after releasing all guards, full balance must be reservable");
    }

    /// I6 + Phase 2: Dynamic Top-N recording pool invariants:
    /// - length bounded by `min(max_len, unique(ranked_bases))`
    /// - strictly unique & subset of `ranked_bases`
    /// - warming symbols (`1..=29` min) already in pool are protected
    /// - stagnant `0`-min symbols outside Top-N are evicted
    /// - ready (`>= 30` min) symbols outside Top-`2*max_len` are evicted
    #[test]
    fn p_i6_dynamic_top5_pool_invariants(
        max_len in 1usize..=6,
        universe_sz in 1usize..=16,
        init_indices in prop::collection::vec(0usize..16, 0..10),
        mins in prop::collection::vec(0usize..90, 16..=16),
    ) {
        let ranked: Vec<String> = (0..universe_sz).map(|i| format!("SYM{i}")).collect();
        let mut progress: HashMap<String, usize> = HashMap::new();
        for (i, sym) in ranked.iter().enumerate() {
            progress.insert(sym.clone(), mins[i]);
        }
        let mut pool: Vec<String> = init_indices
            .into_iter()
            .map(|i| format!("SYM{i}"))
            .collect();
        let valid_set: HashSet<&str> = ranked.iter().map(|s| s.as_str()).collect();
        let prev_warming: Vec<String> = {
            let mut seen = HashSet::new();
            pool.iter()
                .filter(|s| {
                    valid_set.contains(s.as_str())
                        && matches!(progress.get(*s).copied().unwrap_or(0), 1..=29)
                        && seen.insert((*s).clone())
                })
                .cloned()
                .collect()
        };

        update_auto_recording_pool(&mut pool, &ranked, &progress, max_len);

        // 1. Exact length bound and uniqueness.
        let expected_len = ranked.len().min(max_len);
        prop_assert_eq!(pool.len(), expected_len);
        let uniq: HashSet<&str> = pool.iter().map(|s| s.as_str()).collect();
        prop_assert_eq!(uniq.len(), pool.len());

        // 2. Every pooled symbol must be valid.
        for s in &pool {
            prop_assert!(valid_set.contains(s.as_str()));
        }

        // 3. Previously warming (1..29 min) symbols are protected up to max_len.
        for s in prev_warming.iter().take(max_len) {
            prop_assert!(
                pool.contains(s),
                "warming symbol {s} should be protected in pool {pool:?}"
            );
        }

        // 4. No ready (>=30 min) symbol ranked outside Top-(2*max_len) stays in pool
        //    when there are enough higher-ranked candidates.
        let cold_cutoff = max_len.saturating_mul(2);
        if ranked.len() >= cold_cutoff {
            for s in &pool {
                let rank = ranked.iter().position(|r| r == s).unwrap();
                let m = progress.get(s).copied().unwrap_or(0);
                if m >= 30 {
                    prop_assert!(
                        rank < cold_cutoff,
                        "cold ready symbol {s} (rank {rank}) should not stay in pool {pool:?}"
                    );
                }
            }
        }
    }

    /// N37: `isolated_margin_top_up_usd` is always finite, non-negative,
    /// monotonically non-decreasing in `avail_usd`, and monotonically
    /// non-increasing in `remaining_pairs` and `consumed_this_fill_usd`.
    #[test]
    fn p_n37_isolated_margin_top_up_invariants(
        avail in 0.0f64..10_000.0,
        delta_avail in 0.0f64..1_000.0,
        rem_pairs in 0.0f64..20.0,
        margin_per_leg in 0.0f64..500.0,
        consumed in 0.0f64..500.0,
    ) {
        let base = isolated_margin_top_up_usd(avail, rem_pairs, margin_per_leg, consumed);
        prop_assert!(base.is_finite() && base >= 0.0);

        let more_avail = isolated_margin_top_up_usd(avail + delta_avail, rem_pairs, margin_per_leg, consumed);
        prop_assert!(more_avail + 1e-9 >= base);

        let more_pairs = isolated_margin_top_up_usd(avail, rem_pairs + 1.0, margin_per_leg, consumed);
        prop_assert!(more_pairs <= base + 1e-9);

        let more_consumed = isolated_margin_top_up_usd(avail, rem_pairs, margin_per_leg, consumed + 10.0);
        prop_assert!(more_consumed <= base + 1e-9);

        prop_assert_eq!(isolated_margin_top_up_usd(f64::NAN, rem_pairs, margin_per_leg, consumed), 0.0);
        prop_assert_eq!(isolated_margin_top_up_usd(f64::INFINITY, rem_pairs, margin_per_leg, consumed), 0.0);
    }

    /// `fmt_num` produces clean human-readable decimals: never `-0`, never
    /// trailing fractional zeros, never trailing `.`, and round-trips within 1e-6.
    #[test]
    fn p_fmt_num_clean_and_accurate(v in -1e8f64..1e8f64) {
        let s = fmt_num(v);
        prop_assert_ne!(s.as_str(), "-0");
        prop_assert!(!s.ends_with('.'));
        if s.contains('.') {
            prop_assert!(!s.ends_with('0'), "trailing zero in {s}");
        }
        let parsed: f64 = s.parse().unwrap();
        prop_assert!((parsed - v).abs() <= 1e-6 + 1e-9);
    }
}

/// I5: Synthetic `local:*` fills are cleanly replaced when real WS fills arrive
/// for the same `cloid`, and real fills survive a full SQLite restart/re-hydration.
#[test]
fn p_i5_trade_fills_persistence_and_local_replacement() {
    let dir = std::env::temp_dir().join(format!("desss_p_i5_{}", uuid::Uuid::new_v4()));
    let cloid = "cloid-i5-test";
    let synth = TradeInfo {
        trade_id: format!("local:{cloid}"),
        exchange_id: "hyperliquid".to_string(),
        order_id: "oid-1".to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acc-a".to_string(),
        symbol: "ETH".to_string(),
        side: "buy".to_string(),
        price: 3000.0,
        quantity: 1.5,
        fee: Some(0.0),
        fee_currency: Some("USDC".to_string()),
        timestamp: 1000,
    };
    let real = TradeInfo {
        trade_id: "ws-fill-999".to_string(),
        exchange_id: "hyperliquid".to_string(),
        order_id: "oid-1".to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acc-a".to_string(),
        symbol: "ETH".to_string(),
        side: "buy".to_string(),
        price: 3001.25,
        quantity: 1.5,
        fee: Some(0.45),
        fee_currency: Some("USDC".to_string()),
        timestamp: 1005,
    };

    {
        let db = Arc::new(DataEngine::open(mk_paths(dir.clone())).unwrap());
        let store = OrderStore::with_runtime(db.clone(), EventBus::new(64));
        store.record_synthetic_fill(cloid, synth);
        assert_eq!(store.list_fills().len(), 1);
        assert!(store.list_fills()[0].trade_id.starts_with("local:"));

        // Real WS fill arrives -> replaces synthetic `local:*` row.
        store.record_fills(cloid, vec![real.clone()]);
        let after = store.list_fills();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].trade_id, "ws-fill-999");
        // Drop store + db so the async SQLite writer drains and commits.
        drop(store);
        drop(db);
    }

    // Reopen fresh DataEngine + OrderStore -> real fill hydrated from SQLite, zero local:* rows.
    let db2 = Arc::new(DataEngine::open(mk_paths(dir.clone())).unwrap());
    let store2 = OrderStore::with_runtime(db2, EventBus::new(64));
    let hydrated = store2.list_fills();
    assert_eq!(hydrated.len(), 1);
    assert_eq!(hydrated[0].trade_id, "ws-fill-999");
    assert!((hydrated[0].price - 3001.25).abs() < 1e-9);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Phase 1/2: `RealtimeEngine::replace_wanted_for` is idempotent and strictly
/// isolates owners (releasing owner A never drops keys still held by owner B).
#[tokio::test]
async fn p_realtime_owner_isolation_and_replace_idempotence() {
    let bus = EventBus::new(64);
    let catalog = Arc::new(MarketCatalog::new(bus.clone()));
    let rt = Arc::new(RealtimeEngine::new(bus, catalog, None));

    let k1 = ("hyperliquid".to_string(), "BTC".to_string());
    let k2 = ("hyperliquid".to_string(), "ETH".to_string());
    let k3 = ("entropy".to_string(), "io:SOL".to_string());

    rt.replace_wanted_for("strategy:a", vec![k1.clone(), k2.clone()]);
    rt.replace_wanted_for("strategy:b", vec![k2.clone(), k3.clone()]);
    assert!(rt.is_wanted(&k1) && rt.is_wanted(&k2) && rt.is_wanted(&k3));

    // Idempotent second call with identical set (even in different order).
    rt.replace_wanted_for("strategy:a", vec![k2.clone(), k1.clone()]);
    assert!(rt.is_wanted(&k1) && rt.is_wanted(&k2) && rt.is_wanted(&k3));

    // Releasing owner A drops k1, but k2 stays wanted because owner B holds it.
    rt.release_all_for("strategy:a");
    assert!(!rt.is_wanted(&k1));
    assert!(rt.is_wanted(&k2));
    assert!(rt.is_wanted(&k3));

    // Releasing owner B drops both k2 and k3.
    rt.release_all_for("strategy:b");
    assert!(!rt.is_wanted(&k2));
    assert!(!rt.is_wanted(&k3));
}
