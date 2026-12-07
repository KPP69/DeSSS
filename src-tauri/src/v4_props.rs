//! v4.0 Property-Based Test Suite locking down all Phase 0–3 invariants
//! (N1, N2, N7, N8, N13, N16, N17, N26, N27, N34, N35, N37, Dual-Bus & Leverage Cache).

use std::collections::HashMap;
use std::time::{Duration, Instant};

use proptest::prelude::*;
use rust_decimal::Decimal;

use crate::bus::{AppEvent, EventBus};
use crate::core::book::BookState;
use crate::core::precision::is_aligned;
use crate::core::signing::{decode_agent_secret, try_address_from_secret};
use crate::core::symbol::normalize_base_symbol;
use crate::core::types::{OrderBook, PriceLevel};
use crate::market::reconcile::{ReconcileState, RECONCILE_GRACE_MS};
use crate::market::sync::SyncManager;
use crate::store::orders::OrderStore;
use crate::strategy::instant::{evaluate_with_size, InstantParams};
use crate::strategy::runtime::{isolated_margin_top_up_usd, update_auto_recording_pool};
use crate::strategy::spread::BookSnapshot;
use crate::venues::hyperliquid::account_ws::WsState;
use crate::venues::hyperliquid::sign::{
    update_isolated_margin_action_json, update_isolated_margin_action_mp, usd_to_ntli,
};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// N1: Reconnecting a Hyperliquid WS session always resets session timestamps,
    /// so a freshly dialed socket is never falsely zombie-killed within 49s (50s silence threshold).
    #[test]
    fn p_n1_hl_ws_session_state_machine(
        old_silence_s in 50u64..600,
        new_age_s in 0u64..49,
    ) {
        let mut st = WsState::default();
        let t0 = Instant::now();
        st.on_connect(t0);
        st.on_frame(t0);
        let t_zombie = t0 + Duration::from_secs(old_silence_s);
        prop_assert!(st.is_zombie_at(t_zombie));
        st.on_disconnect();
        prop_assert!(!st.is_zombie_at(t_zombie));
        // Fresh reconnect at t_zombie must get a full 50s grace window.
        st.on_connect(t_zombie);
        prop_assert!(!st.is_zombie_at(t_zombie + Duration::from_secs(new_age_s)));
        prop_assert!(st.is_zombie_at(t_zombie + Duration::from_secs(50)));
    }

    /// N2: After BookState::clear(), in-flight deltas arriving before a fresh
    /// snapshot are discarded and never create a fake single-level book.
    #[test]
    fn p_n2_book_state_awaiting_snapshot_ignores_deltas(
        px in 1.0f64..100_000.0,
        qty in 0.001f64..100.0,
        nonce in 1u64..10_000,
    ) {
        let mut book = BookState::new();
        prop_assert!(!book.is_synced());
        prop_assert!(book.apply_delta(&[(px, qty)], &[(px + 1.0, qty)], Some(nonce), Some(nonce + 1)).is_ok());
        prop_assert!(book.is_empty());

        book.apply_snapshot_with_nonce(Some(nonce), &[(px, qty)], &[(px + 1.0, qty)]);
        prop_assert!(book.is_synced());
        prop_assert!(!book.is_empty());

        book.clear();
        prop_assert!(!book.is_synced());
        prop_assert!(book.is_empty());
        prop_assert!(book.apply_delta(&[(px, qty)], &[(px + 1.0, qty)], Some(nonce + 1), Some(nonce + 2)).is_ok());
        prop_assert!(book.is_empty());
    }

    /// N7: Arbitrary 32-byte secrets (including all-zero / >= N) never panic.
    #[test]
    fn p_n7_evm_secret_decode_never_panics(bytes in prop::array::uniform32(any::<u8>())) {
        let hex_str = format!("0x{}", hex::encode(bytes));
        let dec = decode_agent_secret(&hex_str);
        let addr = try_address_from_secret(&bytes);
        prop_assert_eq!(dec.is_ok(), addr.is_ok());
        if let Ok(a) = addr {
            prop_assert!(a.starts_with("0x") && a.len() == 42);
        }
    }

    /// N8: Instant strategy depth gate enforces derived `effective_size_base`
    /// even when `p.size_base == 0.0`.
    #[test]
    fn p_n8_instant_depth_gate_respects_effective_size(
        eff_size in 0.5f64..10.0,
        avail_frac in 0.01f64..0.95,
    ) {
        let maker = BookSnapshot {
            bids: vec![(100.0, 100.0)],
            asks: vec![(100.2, 100.0)],
            last_update_ms: 0,
        };
        let market = BookSnapshot {
            bids: vec![(101.0, eff_size * avail_frac)],
            asks: vec![(101.2, eff_size * avail_frac)],
            last_update_ms: 0,
        };
        let p = InstantParams {
            size_base: 0.0,
            max_position_base: 100.0,
            enter_bps: 5.0,
            fee_maker_bps: 1.0,
            fee_taker_bps: 1.0,
            fill_timeout_ms: 1500.0,
            slippage_bps: 20.0,
            long_threshold_bps: None,
            short_threshold_bps: None,
            cooldown_sec: 0.0,
            hedge_slippage_bps: 20.0,
        };
        prop_assert!(evaluate_with_size(&maker, &market, 0.1, &p, eff_size).is_none());
    }

    /// N13: Consuming the time-0 placeholder on WS arrival ensures a second
    /// equal-size partial fill on the same order is never dropped.
    #[test]
    fn p_n13_note_applied_fill_preserves_second_equal_partial_fill(
        oid in 1u64..1_000_000,
        sz in 0.001f64..100.0,
        t1 in 1_000i64..1_000_000,
        dt in 1i64..10_000,
    ) {
        let store = OrderStore::new();
        // 1) HTTP place_order records time-0 placeholder
        prop_assert!(store.note_applied_fill("acc-1", oid, sz, 0));
        // 2) First WS fill with real timestamp t1 matches & consumes placeholder
        prop_assert!(!store.note_applied_fill("acc-1", oid, sz, t1));
        // 3) Second distinct partial fill of the exact same size at t1 + dt MUST be accepted
        prop_assert!(store.note_applied_fill("acc-1", oid, sz, t1 + dt));
        // 4) Exact replay of second fill is rejected
        prop_assert!(!store.note_applied_fill("acc-1", oid, sz, t1 + dt));
    }

    /// N17: `is_aligned` never panics on extreme Decimal values and tiny steps.
    #[test]
    fn p_n17_is_aligned_extreme_decimals_never_panic(
        lo in any::<u32>(),
        mid in any::<u32>(),
        hi in any::<u32>(),
        neg in any::<bool>(),
        scale in 0u32..=28,
        step_mant in 1i128..1_000_000,
        step_scale in 0u32..=12,
    ) {
        let val = Decimal::from_parts(lo, mid, hi, neg, scale);
        let step = Decimal::from_i128_with_scale(step_mant, step_scale);
        let _ = is_aligned(val, step);
    }

    /// N26: Monotonic grace window in ReconcileState holds strictly for < RECONCILE_GRACE_MS.
    #[test]
    fn p_n26_reconcile_monotonic_grace_window(elapsed_ms in 0u64..12_000) {
        let rec = ReconcileState::new();
        let t0 = Instant::now();
        rec.note_fill_at("acc", t0);
        let t1 = t0 + Duration::from_millis(elapsed_ms);
        prop_assert_eq!(rec.in_grace_at("acc", t1), (elapsed_ms as i64) < RECONCILE_GRACE_MS);
    }

    /// N27: `normalize_base_symbol` is idempotent, strips lowercase `rh`, and preserves `RHM`.
    #[test]
    fn p_n27_normalize_base_symbol_invariants(sym in "[A-Za-z0-9:/-]{1,20}") {
        let once = normalize_base_symbol(&sym);
        let twice = normalize_base_symbol(&once);
        prop_assert_eq!(once, twice);
        prop_assert_eq!(normalize_base_symbol("RHM/USDC"), "RHM");
        prop_assert_eq!(normalize_base_symbol("rhSPY/USDC"), "SPY");
    }

    /// N34/N35: Stable Auto recording pool stays bounded <= 5 and protects
    /// symbols with recorded progress from rank-jitter eviction.
    #[test]
    fn p_n34_n35_auto_recording_pool_bounded_and_hysteresis(
        ranked in prop::collection::vec("[A-Z]{2,5}", 1..15),
        progressed_idx in 0usize..5,
    ) {
        let mut pool = Vec::new();
        let mut progress = HashMap::new();
        update_auto_recording_pool(&mut pool, &ranked, &progress, 5);
        prop_assert!(pool.len() <= 5);
        if let Some(sym) = pool.get(progressed_idx % pool.len()).cloned() {
            progress.insert(sym.clone(), 12);
            let mut reversed = ranked.clone();
            reversed.reverse();
            update_auto_recording_pool(&mut pool, &reversed, &progress, 5);
            prop_assert!(pool.len() <= 5);
            prop_assert!(pool.contains(&sym), "progressed symbol {sym} must not be evicted by rank jitter");
        }
    }

    /// N37: Isolated margin top-up formula is non-negative, preserves reserve for
    /// remaining pairs + $1 buffer, and `usd_to_ntli` encodes cleanly without overflow.
    #[test]
    fn p_n37_isolated_margin_top_up_and_ntli_invariants(
        avail in 0.0f64..100_000.0,
        rem_pairs in 0.0f64..20.0,
        margin in 1.0f64..5_000.0,
        consumed in 0.0f64..5_000.0,
    ) {
        let top_up = isolated_margin_top_up_usd(avail, rem_pairs, margin, consumed);
        prop_assert!(top_up >= 0.0 && top_up.is_finite());
        if top_up > 0.0 {
            let eff_avail = (avail - consumed).max(0.0);
            let left = eff_avail - top_up;
            prop_assert!(left + 1e-6 >= rem_pairs * margin + 1.0);
            let ntli = usd_to_ntli(top_up).expect("finite USD must encode to ntli");
            prop_assert!(ntli >= 0);
            let mp = update_isolated_margin_action_mp(0, true, ntli);
            let mut buf = Vec::new();
            crate::core::signing::encode_msgpack(&mp, &mut buf);
            prop_assert!(!buf.is_empty());
            let j = update_isolated_margin_action_json(0, true, ntli);
            prop_assert_eq!(j["type"].as_str(), Some("updateIsolatedMargin"));
            prop_assert_eq!(j["ntli"].as_i64(), Some(ntli));
        }
    }
}

#[test]
fn p_phase2_leverage_cache_and_dual_bus_isolation() {
    let sync = SyncManager::new();
    assert_eq!(sync.cached_leverage("acc-1", "BTC"), None);
    sync.set_cached_leverage("acc-1", "BTC", 10);
    assert_eq!(sync.cached_leverage("acc-1", "BTC"), Some(10));
    sync.invalidate_leverage_account("acc-1");
    assert_eq!(sync.cached_leverage("acc-1", "BTC"), None);

    // Dual-channel EventBus: flooding 100 orderbook frames into a 16-slot bus
    // must NOT lag or drop a single control event on `subscribe()`.
    let bus = EventBus::new(16);
    let mut ctrl_rx = bus.subscribe();
    bus.log("info", "test", "critical-control-event".to_string());
    for i in 0..100 {
        bus.publish(AppEvent::Book(OrderBook {
            adapter_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            bids: vec![PriceLevel(90000.0 + i as f64, 1.0)],
            asks: vec![PriceLevel(90001.0 + i as f64, 1.0)],
            ts: i as i64,
        }));
    }
    let ev = ctrl_rx.try_recv().expect("control event must never be lagged by book floods");
    assert!(matches!(ev, AppEvent::Log(_)));
    let latest = bus.get_book("hyperliquid", "BTC").expect("zero-alloc book lookup");
    assert_eq!(latest.ts, 99);
}
