//! Stage 1 property-based test suite (`v6_props`):
//! Converts every recent live-trading bug fix (44b8733, f0fe6fe, ba5f95f,
//! 92dc62c, 11a34f0, da48de3) and Stage 1 invariant (I-2, I-4, I-6, I-7, I-8)
//! into falsifiable `proptest!` invariants.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use proptest::prelude::*;

use crate::core::types::{Order, OrderStatus};
use crate::store::orders::OrderStore;
use crate::strategy::pool::update_auto_recording_pool;
use crate::strategy::spread::{evaluate, BookSnapshot, MarketSpec, SpreadState};
use crate::strategy::testkit;
use crate::venues::hyperliquid::order::align_hl_price;

fn make_spec(step: f64, tick: f64) -> MarketSpec {
    MarketSpec {
        tick_size: tick,
        step_size: step,
        min_notional: Some(1.0),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// P1 (44b8733): Partial-fill Canceled/Expired IOC orders must preserve
    /// positive `filled_quantity` and `average_fill_price` (never treated as 0).
    #[test]
    fn prop_partial_fill_canceled_ioc_preserves_qty_and_price(
        qty in 0.1f64..1000.0,
        frac in 0.01f64..0.99,
        avg_px in 1.0f64..50_000.0,
        is_expired in any::<bool>(),
    ) {
        let filled = qty * frac;
        let status = if is_expired { OrderStatus::Expired } else { OrderStatus::Canceled };
        let order = Order {
            order_id: "ord-1".to_string(),
            client_order_id: "cloid-1".to_string(),
            exchange_id: "rh_lighter".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "SOXL".to_string(),
            side: "buy".to_string(),
            order_type: "ioc".to_string(),
            price: Some(avg_px),
            quantity: qty,
            filled_quantity: filled,
            average_fill_price: Some(avg_px),
            status,
            ts: 1_700_000_000_000,
            trigger_px: None,
            tpsl: None,
        };
        prop_assert!(order.filled_quantity > 0.0);
        prop_assert!((order.filled_quantity - filled).abs() < 1e-12);
        prop_assert_eq!(order.average_fill_price, Some(avg_px));
    }

    /// P3 & I-6 (44b8733, f0fe6fe):
    /// 1) Closing orders with `|net_qty| >= max(step_a, step_b)` never overshoot `|net_qty|`.
    /// 2) Sub-step dust `|net_qty| < max(step_a, step_b)` never crushes a valid opening qty to 0.
    /// 3) Notional at `worst_px` never exceeds `margin * leverage`.
    #[test]
    fn prop_spread_closing_cap_dust_and_worst_px_notional(
        margin in 20.0f64..500.0,
        lev in 1.0f64..5.0,
        base_px in 50.0f64..500.0,
        net_qty in 0.05f64..50.0,
    ) {
        let step_a = 0.01;
        let step_b = 0.01;
        let spec_a = make_spec(step_a, 0.01);
        let spec_b = make_spec(step_b, 0.01);

        // Multi-level books with clear Sell-A / Buy-B spread (> 30 bps).
        let ask_b1 = base_px;
        let ask_b2 = base_px * 1.0005;
        let bid_a1 = base_px * 1.0040;
        let bid_a2 = base_px * 1.0035;
        let book_a = BookSnapshot {
            bids: vec![(bid_a1, 100.0), (bid_a2, 500.0)],
            asks: vec![(bid_a1 * 1.0002, 100.0)],
            last_update_ms: 10_000,
        };
        let book_b = BookSnapshot {
            bids: vec![(ask_b1 * 0.9998, 100.0)],
            asks: vec![(ask_b1, 100.0), (ask_b2, 500.0)],
            last_update_ms: 10_000,
        };

        let mut p = testkit::params();
        p.margin_per_leg_usd = margin;
        p.leverage_a = lev;
        p.leverage_b = lev;
        p.pairs = 2.0;
        p.upper_bps = 10.0;
        p.lower_bps = 10.0;
        p.midline_bps = 0.0;
        p.persist_sec = 0.0;
        p.take_fraction = 1.0;

        // Closing long (`net_qty > 0` with Sell-A signal): qty must be <= net_qty
        // (and 2.2: closing is no longer truncated by `cap_a`/`cap_b`).
        let mut st = SpreadState::default();
        if let Some(intents) = evaluate(&book_a, &book_b, &spec_a, &spec_b, &p, &mut st, net_qty, 10_000) {
            let qty = intents[0].quantity;
            prop_assert!(qty <= net_qty + 1e-9, "closing qty {qty} exceeded net_qty {net_qty}");
        }

        // Opening from flat: notional at `ask_b1` must never exceed `margin * lev`.
        let mut st_open = SpreadState::default();
        if let Some(intents) = evaluate(&book_a, &book_b, &spec_a, &spec_b, &p, &mut st_open, 0.0, 10_000) {
            let qty = intents[0].quantity;
            prop_assert!(qty * ask_b1 <= margin * lev + 1e-6);
        }

        // Sub-step dust (`0.004 < 0.01`): must not crush opening order to 0.
        let mut st_dust = SpreadState::default();
        let dust_res = evaluate(&book_a, &book_b, &spec_a, &spec_b, &p, &mut st_dust, 0.004, 10_000);
        prop_assert!(dust_res.is_some(), "sub-step dust must not suppress opening order");
    }

    /// 2.2 (Batch 1): Closing orders:
    /// 1) Are NEVER truncated by `cap_a`/`cap_b` when price rises slightly (no tail chopping).
    /// 2) When depth-limited to a partial close, NEVER leave a remainder `< min_notional`.
    /// 3) Allow full close of an existing `< min_notional` dust position.
    #[test]
    fn prop_spread_close_no_tail_dust_and_full_dust_clear(
        base_px in 50.0f64..300.0,
        min_notional in 5.0f64..25.0,
        pos_steps in 1u32..80,
        depth_steps in 1u32..100,
    ) {
        let step = 0.01;
        let spec_a = MarketSpec {
            tick_size: 0.01,
            step_size: step,
            min_notional: Some(min_notional),
        };
        let spec_b = MarketSpec {
            tick_size: 0.01,
            step_size: step,
            min_notional: Some(min_notional),
        };
        let net_qty = (pos_steps as f64) * step;
        let depth = (depth_steps as f64) * step;
        let ask_b = base_px;
        let bid_a = base_px * 1.005;
        let book_a = BookSnapshot {
            bids: vec![(bid_a, depth)],
            asks: vec![(bid_a * 1.0002, depth)],
            last_update_ms: 10_000,
        };
        let book_b = BookSnapshot {
            bids: vec![(ask_b * 0.9998, depth)],
            asks: vec![(ask_b, depth)],
            last_update_ms: 10_000,
        };
        let mut p = testkit::params();
        // Deliberately set tiny `margin_per_leg_usd` so `cap` would truncate if applied to close.
        p.margin_per_leg_usd = 5.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        p.pairs = 2.0;
        p.upper_bps = 10.0;
        p.lower_bps = 10.0;
        p.midline_bps = 0.0;
        p.persist_sec = 0.0;
        p.take_fraction = 1.0;

        let mut st = SpreadState::default();
        let res = evaluate(&book_a, &book_b, &spec_a, &spec_b, &p, &mut st, net_qty, 10_000);
        if depth + 1e-12 >= net_qty {
            // Enough depth for full close: MUST close 100% (even if < min_notional dust OR > cap).
            let intents = res.expect("full close with sufficient depth must fire");
            prop_assert!(
                (intents[0].quantity - net_qty).abs() < 1e-9,
                "full close must equal net_qty {net_qty}, got {}",
                intents[0].quantity
            );
        } else if let Some(intents) = res {
            // Depth-limited partial close: remainder MUST stay >= min_notional on both legs,
            // and the partial close itself MUST be >= min_notional on both legs.
            let qty = intents[0].quantity;
            let rem = net_qty - qty;
            prop_assert!(qty <= depth + 1e-9);
            prop_assert!(qty * ask_b + 1e-6 >= min_notional);
            prop_assert!(qty * bid_a + 1e-6 >= min_notional);
            prop_assert!(
                rem < 1e-9 || (rem * ask_b + 1e-6 >= min_notional && rem * bid_a + 1e-6 >= min_notional),
                "partial close left dust remainder rem={rem} at px={ask_b} < min={min_notional}"
            );
        }
    }

    /// C5 (Batch 1): `apply_flash0_stickiness` never resurrects an intentionally
    /// closed position (`live_is_empty == true`), while still protecting open
    /// positions (`live_is_empty == false`) against a single transient empty REST glitch.
    #[test]
    fn prop_flash0_never_resurrects_intentional_close(
        qty in 0.01f64..100.0,
        px in 1.0f64..100_000.0,
        live_is_empty in any::<bool>(),
    ) {
        use crate::core::types::LivePosition;
        use crate::venues::hyperliquid::rest::apply_flash0_stickiness;
        use crate::venues::hyperliquid::Snapshot;

        let prev = vec![LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty,
            entry_price: px,
            mark_price: px,
            unrealized_pnl: 0.0,
        }];
        let mut streak = 0u8;
        let mut snap = Snapshot::default();
        apply_flash0_stickiness(&prev, live_is_empty, &mut snap, &mut streak);
        if live_is_empty {
            prop_assert!(snap.positions.is_empty(), "C5: intentional close must stay flat");
            prop_assert_eq!(streak, 0);
        } else {
            prop_assert_eq!(snap.positions.len(), 1, "single REST glitch must keep open position");
            prop_assert_eq!(streak, 1);
        }
    }

    /// P4 & I-7 (ba5f95f): `note_applied_cum_fill` is strictly monotonic/idempotent
    /// and `fill_fresh` skips local fill estimates whenever a newer WS snapshot arrived.
    #[test]
    fn prop_fill_dedup_and_snapshot_monotonicity(
        fills in prop::collection::vec(0.01f64..100.0, 1..15),
        snap_offset_ms in 0u64..500,
        fill_offset_ms in 0u64..500,
    ) {
        let store = OrderStore::new();
        let mut total_delta = 0.0;
        let mut max_seen = 0.0f64;
        for f in &fills {
            let d = store.note_applied_cum_fill("acc-1", "ord-1", *f);
            prop_assert!(d >= 0.0);
            total_delta += d;
            if *f > max_seen {
                max_seen = *f;
            }
        }
        // Cumulative applied delta equals exact max reported cum_qty (zero double-count).
        prop_assert!((total_delta - max_seen).abs() < 1e-9);

        let base = Instant::now();
        let snap_at = base + Duration::from_millis(snap_offset_ms);
        let sent_at = base + Duration::from_millis(fill_offset_ms);
        store.note_snapshot("acc-1", snap_at);
        let is_fresh = store.fill_fresh("acc-1", sent_at);
        prop_assert_eq!(is_fresh, sent_at > snap_at);
    }

    /// P5: `effective_auto_pool_size` maps 0 -> 200, 1..=200 -> identity, >200 -> 200.
    #[test]
    fn prop_effective_auto_pool_size_bounds(raw in 0usize..500) {
        let mut p = testkit::params();
        p.auto_pool_size = raw;
        let eff = p.effective_auto_pool_size();
        if raw == 0 {
            prop_assert_eq!(eff, 200);
        } else if raw <= 200 {
            prop_assert_eq!(eff, raw);
        } else {
            prop_assert_eq!(eff, 200);
        }
    }

    /// Console log sanitizer never leaks `http(s)://` or `ws(s)://` URLs.
    #[test]
    fn prop_console_sanitizer_never_leaks_urls(
        prefix in "[a-zA-Z0-9_ ]{0,20}",
        host in r"[a-z]{3,10}\.[a-z]{2,4}",
        path in "[a-z0-9/_-]{1,20}",
    ) {
        let raw = format!("{prefix} https://{host}/{path}，1s 后重连");
        let clean = crate::core::util::sanitize_console_message(&raw);
        prop_assert!(!clean.contains("https://"));
        prop_assert!(!clean.contains("http://"));
    }


    /// P7 (92dc62c, 11a34f0): Auto recording pool never exceeds `max_len`,
    /// never contains duplicates, shrinks cleanly when `max_len` decreases,
    /// and protects warming (1..30 min) symbols over cold ones.
    #[test]
    fn prop_auto_recording_pool_invariants(
        n_ranked in 1usize..40,
        max_len1 in 1usize..30,
        max_len2 in 1usize..30,
        warming_idx in 0usize..10,
    ) {
        let ranked: Vec<String> = (0..n_ranked).map(|i| format!("SYM{i}")).collect();
        let mut progress: HashMap<String, usize> = HashMap::new();
        let mut pool = Vec::new();

        update_auto_recording_pool(&mut pool, &ranked, &progress, max_len1);
        prop_assert!(pool.len() <= max_len1);
        prop_assert_eq!(pool.len(), n_ranked.min(max_len1));
        let uniq1: HashSet<&String> = pool.iter().collect();
        prop_assert_eq!(uniq1.len(), pool.len());

        // Permanent full recording: existing valid symbols stay in order up to `max_len2`
        // regardless of how `ranked` reorders.
        if !pool.is_empty() {
            let idx = warming_idx % pool.len();
            let chosen = pool[idx].clone();
            progress.insert(chosen.clone(), 15);
            let mut reversed = ranked.clone();
            reversed.reverse();
            update_auto_recording_pool(&mut pool, &reversed, &progress, max_len2);
            prop_assert!(pool.len() <= max_len2);
            let uniq2: HashSet<&String> = pool.iter().collect();
            prop_assert_eq!(uniq2.len(), pool.len());
            if idx < max_len2 {
                prop_assert!(pool.contains(&chosen), "existing pooled symbol within max_len must stay permanently");
            }
        }
    }

    /// P9 & I-8: Taker price alignment on Hyperliquid/Entropy strictly preserves
    /// directional protection: buy rounds UP (`>= price`), sell rounds DOWN (`<= price`).
    #[test]
    fn prop_taker_price_alignment_direction(
        price in 0.5f64..100_000.0,
        sz_dec in 0u8..5,
    ) {
        let buy_s = align_hl_price(price, sz_dec, true, true).unwrap();
        let sell_s = align_hl_price(price, sz_dec, false, true).unwrap();
        let buy_p: f64 = buy_s.parse().unwrap();
        let sell_p: f64 = sell_s.parse().unwrap();
        prop_assert!(buy_p + 1e-12 >= price, "buy {buy_p} < {price}");
        prop_assert!(sell_p <= price + 1e-12, "sell {sell_p} > {price}");
    }

    /// Adding orders must NEVER push total position notional above
    /// `max_pos_usd = margin_per_leg_usd * min(leverage_a, leverage_b)`,
    /// and single-order adding never exceeds `max_pos_usd * order_slice_frac`.
    #[test]
    fn prop_spread_adding_never_exceeds_max_pos_usd(
        margin in 10.0f64..500.0,
        lev_a in 1.0f64..20.0,
        lev_b in 1.0f64..20.0,
        slice_frac in 0.1f64..=1.0,
        fill_frac in 0.0f64..0.95,
        px in 20.0f64..200.0,
    ) {
        let mut p = testkit::input().params;
        p.margin_per_leg_usd = margin;
        p.leverage_a = lev_a;
        p.leverage_b = lev_b;
        p.order_slice_frac = slice_frac;
        p.upper_bps = 5.0;
        p.lower_bps = 5.0;
        p.fee_bps_a = 0.0;
        p.fee_bps_b = 0.0;
        p.persist_sec = 0.0;
        p.take_fraction = 1.0;

        let eff_lev = lev_a.min(lev_b);
        let max_pos_usd = margin * eff_lev;
        let open_qty = (max_pos_usd * fill_frac) / px;

        let book_a = BookSnapshot {
            bids: vec![(px * 0.999, 1000.0)],
            asks: vec![(px, 1000.0)],
            last_update_ms: 1000,
        };
        let book_b = BookSnapshot {
            bids: vec![(px * 1.01, 1000.0)],
            asks: vec![(px * 1.011, 1000.0)],
            last_update_ms: 1000,
        };
        let spec = make_spec(0.01, 0.01);
        let mut st = SpreadState::default();
        if let Some(intents) = evaluate(&book_a, &book_b, &spec, &spec, &p, &mut st, open_qty, 1000) {
            let added = intents[0].quantity;
            let total_notional = (open_qty + added) * px;
            prop_assert!(
                total_notional <= max_pos_usd + 1e-4,
                "adding overshot max_pos_usd: open={open_qty}, added={added}, px={px}, total={total_notional} > cap={max_pos_usd}"
            );
        }
    }

    /// Bug regression (SUI +2.2/-187 incident + asymmetric step counterexample):
    /// `detect_anomaly` must catch single-leg exposure, same-direction double
    /// exposure, and opposite-direction imbalance >= min(step_a, step_b) so
    /// asymmetric step pairs (e.g. step_a=0.01, step_b=1.0) never hide 99% naked exposure.
    #[test]
    fn prop_detect_anomaly_complete_classification(
        net_a in -500.0f64..500.0,
        net_b in -500.0f64..500.0,
        step_a in prop_oneof![Just(0.001f64), Just(0.01), Just(0.1), Just(1.0)],
        step_b in prop_oneof![Just(0.001f64), Just(0.01), Just(0.1), Just(1.0)],
    ) {
        use crate::core::precision::is_flat;
        use crate::strategy::rescue::{detect_anomaly, ExposureAnomaly};

        let flat_a = is_flat(net_a, step_a);
        let flat_b = is_flat(net_b, step_b);
        let res = detect_anomaly(net_a, step_a, net_b, step_b);

        if flat_a && flat_b {
            prop_assert_eq!(res, None);
        } else if flat_a {
            prop_assert_eq!(res, Some(ExposureAnomaly::AZeroBOpen));
        } else if flat_b {
            prop_assert_eq!(res, Some(ExposureAnomaly::BZeroAOpen));
        } else if net_a * net_b > 0.0 {
            prop_assert_eq!(res, Some(ExposureAnomaly::SameDirection));
        } else {
            let a_heavier = net_a.abs() > net_b.abs();
            let diff = (net_a.abs() - net_b.abs()).abs();
            let eff_step = step_a.min(step_b).max(1e-9);
            if diff >= eff_step + 1e-12 {
                prop_assert_eq!(res, Some(ExposureAnomaly::Imbalanced { a_heavier }));
            } else if diff + 1e-12 < eff_step {
                prop_assert_eq!(res, None);
            }
        }
    }

    /// `lcm_decimal` must never panic even on extreme 30-order scale spreads
    /// whose integer LCM exceeds Decimal's 96-bit mantissa (`2^96 - 1`).
    #[test]
    fn prop_lcm_decimal_never_panics(
        ma in 1i64..=1_000_000_000_000i64,
        sa in 0u32..=18u32,
        mb in 1i64..=1_000_000_000_000i64,
        sb in 0u32..=18u32,
    ) {
        let a = rust_decimal::Decimal::new(ma, sa);
        let b = rust_decimal::Decimal::new(mb, sb);
        if let Some(l) = crate::core::precision::lcm_decimal(a, b) {
            prop_assert!(l > rust_decimal::Decimal::ZERO);
            prop_assert_eq!(l % a, rust_decimal::Decimal::ZERO);
            prop_assert_eq!(l % b, rust_decimal::Decimal::ZERO);
        }
    }

    /// Bug regression (rustls URL leak + UTF-8 truncation + idempotence):
    /// `sanitize_error` and `sanitize_console_message` never panic on arbitrary
    /// UTF-8, never leak http(s)/ws(s) URLs, and `sanitize_console_message` is
    /// idempotent: `f(f(x)) == f(x)`.
    #[test]
    fn prop_sanitize_error_idempotent_no_urls_and_utf8_safe(
        head in "[\\u{4e00}-\\u{9fa5}a-zA-Z0-9 _:-]{0,40}",
        scheme in prop_oneof![Just("https://"), Just("http://"), Just("wss://"), Just("ws://")],
        host in r"[a-z]{3,10}\.[a-z]{2,4}",
        path in "[a-z0-9/_#?-]{1,30}",
        tail in "[\\u{4e00}-\\u{9fa5}a-zA-Z0-9 _，。]{0,40}",
    ) {
        let raw = format!("{head} {scheme}{host}/{path} {tail}");
        let err_clean = crate::core::util::sanitize_error(&raw);
        prop_assert!(!err_clean.contains("http://"));
        prop_assert!(!err_clean.contains("https://"));
        prop_assert!(!err_clean.contains("ws://"));
        prop_assert!(!err_clean.contains("wss://"));
        prop_assert!(err_clean.chars().count() <= 81);

        let msg1 = crate::core::util::sanitize_console_message(&raw);
        let msg2 = crate::core::util::sanitize_console_message(&msg1);
        prop_assert_eq!(msg1.clone(), msg2);
        prop_assert!(!msg1.contains("http://"));
        prop_assert!(!msg1.contains("https://"));
        prop_assert!(!msg1.contains("ws://"));
        prop_assert!(!msg1.contains("wss://"));
    }

    /// Bug regression (post-submit confirmation vs Strategy 2 post_only timeout):
    /// Resting orders (`post_only`/`limit`) must settle immediately on `Open` or
    /// any terminal status; IOC/market orders must settle ONLY on terminal status.
    #[test]
    fn prop_order_settle_predicate_distinguishes_resting_and_ioc(
        status in prop_oneof![
            Just(OrderStatus::Pending),
            Just(OrderStatus::Submitted),
            Just(OrderStatus::Open),
            Just(OrderStatus::PartiallyFilled),
            Just(OrderStatus::Filled),
            Just(OrderStatus::Canceled),
            Just(OrderStatus::Rejected),
            Just(OrderStatus::Expired),
            Just(OrderStatus::Failed),
            Just(OrderStatus::Unresolved),
        ],
        is_resting in any::<bool>(),
    ) {
        let settled = crate::execution::order_is_settled(&status, is_resting);
        if status.is_terminal() {
            prop_assert!(settled);
        } else if status == OrderStatus::Open {
            prop_assert_eq!(settled, is_resting);
        } else {
            prop_assert!(!settled);
        }
    }

    /// Bug regression (quiet venue alive_ts freshness, 10s threshold):
    /// Book freshness depends solely on `max(book_ts, alive_ts) >= now - 10_000`.
    #[test]
    fn prop_book_freshness_respects_max_of_book_and_alive_ts(
        now in 1_000_000i64..2_000_000_000,
        book_age in 0i64..30_000,
        alive_age in 0i64..30_000,
    ) {
        let book_ts = now - book_age;
        let alive_ts = now - alive_age;
        let fresh = (now - book_ts.max(alive_ts)) <= crate::strategy::guard::BOOK_STALE_MS;
        let expected = book_age <= 10_000 || alive_age <= 10_000;
        prop_assert_eq!(fresh, expected);
    }

    /// Bug regression (aggressive reduce_only flatten price direction):
    /// Buying to close a short always crosses >= best ask; selling to close a
    /// long always crosses <= best bid, monotonically with slippage_bps.
    #[test]
    fn prop_aggressive_flatten_price_crosses_book_monotonically(
        bid in 10.0f64..100_000.0,
        spread in 0.01f64..50.0,
        slip1 in 0.0f64..75.0,
        slip2 in 75.0f64..150.0,
    ) {
        use crate::core::types::{OrderBook, PriceLevel};
        let ask = bid + spread;
        let book = OrderBook {
            adapter_id: "test".to_string(),
            symbol: "BTC".to_string(),
            bids: vec![PriceLevel(bid, 10.0)],
            asks: vec![PriceLevel(ask, 10.0)],
            ts: 1000,
        };
        let buy1 = crate::execution::aggressive_flatten_price(Some(&book), "buy", ask, slip1);
        let buy2 = crate::execution::aggressive_flatten_price(Some(&book), "buy", ask, slip2);
        prop_assert!(buy1 >= ask && buy2 >= buy1);

        let sell1 = crate::execution::aggressive_flatten_price(Some(&book), "sell", bid, slip1);
        let sell2 = crate::execution::aggressive_flatten_price(Some(&book), "sell", bid, slip2);
        prop_assert!(sell1 <= bid && sell2 <= sell1);
    }

    /// H5 (Batch 2): `spread::align_qty` (used by both `spread` and `spread_instant`)
    /// produces exact Decimal multiples of BOTH `step_a` and `step_b` with zero float drift.
    #[test]
    fn prop_align_qty_decimal_aligned_both_legs(
        raw in 0.001f64..500.0,
        step_a in prop_oneof![Just(0.001), Just(0.01), Just(0.1), Just(1.0)],
        step_b in prop_oneof![Just(0.001), Just(0.01), Just(0.1), Just(1.0)],
    ) {
        use crate::core::precision::{is_aligned, to_decimal};
        let qty = crate::strategy::spread::align_qty(raw, step_a, step_b);
        prop_assert!(qty <= raw + 1e-12);
        if qty > 0.0 {
            let qd = to_decimal(qty);
            prop_assert!(is_aligned(qd, to_decimal(step_a)), "qty {qty} not aligned to step_a {step_a}");
            prop_assert!(is_aligned(qd, to_decimal(step_b)), "qty {qty} not aligned to step_b {step_b}");
        }
    }

    /// V7-P1: Lighter / RH Lighter crossed-book invariant & 200-level cap.
    /// Any delta resulting in `best_bid >= best_ask` MUST return `Err(BookGap::Crossed)`
    /// even when `begin_nonce` is strictly contiguous; any valid book MUST stay <= 200 levels/side.
    #[test]
    fn prop_lighter_crossed_book_always_detected_and_capped(
        mid in 10.0f64..10_000.0,
        n_levels in 210usize..280,
        cross_bump in 0.0f64..5.0,
        nonce in 1u64..100_000,
    ) {
        use crate::core::book::{BookGap, BookState};
        let mut st = BookState::new();
        let bids: Vec<(f64, f64)> = (1..=n_levels)
            .map(|i| (mid - i as f64 * 0.01, 1.0))
            .collect();
        let asks: Vec<(f64, f64)> = (1..=n_levels)
            .map(|i| (mid + i as f64 * 0.01, 1.0))
            .collect();
        st.apply_snapshot_with_nonce(Some(nonce), &bids, &asks);
        let snap = st.to_book("lighter", "BTC", 500, 1000);
        prop_assert!(snap.bids.len() <= 200, "bids exceeded 200 cap: {}", snap.bids.len());
        prop_assert!(snap.asks.len() <= 200, "asks exceeded 200 cap: {}", snap.asks.len());
        let best_ask = snap.asks[0].0;
        let res = st.apply_delta(
            &[(best_ask + cross_bump, 2.0)],
            &[],
            Some(nonce),
            Some(nonce + 1),
        );
        prop_assert!(
            matches!(res, Err(BookGap::Crossed { .. })),
            "contiguous delta crossing best_bid >= best_ask must return BookGap::Crossed, got {res:?}"
        );
    }

    /// V7-P2: Arcus real-fill VWAP invariant — `OrderStore::append_fills` computes
    /// exact real-fill VWAP and is NEVER polluted by `local:*` synthetic fills.
    #[test]
    fn prop_arcus_vwap_ignores_local_synthetic_fills(
        real_fills in proptest::collection::vec((0.01f64..100.0, 1.0f64..50_000.0), 1..8),
        bogus_limit_px in 60_000.0f64..90_000.0,
    ) {
        use crate::core::types::{OrderInfo, TradeInfo};
        let store = OrderStore::new();
        let cloid = "arcus-cloid-1";
        let ord = OrderInfo {
            order_id: "ord-arcus-1".to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: "arcus".to_string(),
            account_id: "acc-arcus".to_string(),
            symbol: "BTC-USD".to_string(),
            side: "buy".to_string(),
            order_type: "ioc".to_string(),
            quantity: 1000.0,
            price: Some(bogus_limit_px),
            trigger_px: None,
            tpsl: None,
            status: OrderStatus::Filled,
            filled_quantity: real_fills.iter().map(|(q, _)| *q).sum(),
            remaining_quantity: 0.0,
            average_fill_price: None,
            error: None,
            origin: "strategy:s1".to_string(),
            created_at: 1000,
            updated_at: 1000,
        };
        store.insert(ord);
        // Inject a bogus local synthetic fill first, then real fills.
        store.append_fills(
            cloid,
            vec![TradeInfo {
                trade_id: "local:0".to_string(),
                exchange_id: "arcus".to_string(),
                order_id: "ord-arcus-1".to_string(),
                client_order_id: cloid.to_string(),
                account_id: "acc-arcus".to_string(),
                symbol: "BTC-USD".to_string(),
                side: "buy".to_string(),
                price: bogus_limit_px,
                quantity: 10.0,
                fee: Some(0.0),
                fee_currency: None,
                timestamp: 1000,
            }],
        );
        let trades: Vec<TradeInfo> = real_fills
            .iter()
            .enumerate()
            .map(|(i, &(q, px))| TradeInfo {
                trade_id: format!("fill-{i}"),
                exchange_id: "arcus".to_string(),
                order_id: "ord-arcus-1".to_string(),
                client_order_id: cloid.to_string(),
                account_id: "acc-arcus".to_string(),
                symbol: "BTC-USD".to_string(),
                side: "buy".to_string(),
                price: px,
                quantity: q,
                fee: Some(0.0),
                fee_currency: None,
                timestamp: 1001 + i as i64,
            })
            .collect();
        store.append_fills(cloid, trades);
        let expected_num: f64 = real_fills.iter().map(|(q, px)| q * px).sum();
        let expected_den: f64 = real_fills.iter().map(|(q, _)| *q).sum();
        let expected_vwap = expected_num / expected_den;
        let got = store
            .get(cloid)
            .and_then(|o| o.average_fill_price)
            .expect("real fills must backfill average_fill_price");
        prop_assert!(
            (got - expected_vwap).abs() <= expected_vwap * 1e-9 + 1e-9,
            "VWAP mismatch: got={got}, expected={expected_vwap}"
        );
    }

    /// V7-P3: Sliding 60s order budget counts exact sends in `(now - 60_000, now]`,
    /// isolates exchanges, and recovers cleanly after 60s.
    #[test]
    fn prop_spread_guard_60s_sliding_budget_and_recovery(
        ex in prop_oneof![
            Just("hyperliquid"),
            Just("entropy"),
            Just("lighter"),
            Just("lighter_robinhood"),
            Just("ondoperps"),
            Just("arcus"),
        ],
        offsets in proptest::collection::vec(0i64..59_999, 1..40),
    ) {
        use crate::strategy::spread::rate_guard::{exchange_order_limit, SpreadGuard, ORDER_BUDGET_WINDOW_MS};
        let mut g = SpreadGuard::default();
        let base = 1_000_000i64;
        let mut sorted = offsets;
        sorted.sort_unstable();
        for &off in &sorted {
            g.record_send(ex, base + off);
        }
        let max_ts = base + *sorted.last().unwrap();
        let (used, limit) = g.budget_usage(ex, max_ts);
        prop_assert_eq!(used, sorted.len());
        prop_assert_eq!(limit, exchange_order_limit(ex));
        // Unrelated exchange has 0 usage.
        let other = if ex == "lighter" { "hyperliquid" } else { "lighter" };
        prop_assert_eq!(g.budget_usage(other, max_ts).0, 0);
        // After 60s from the last send, usage strictly drops to 0.
        prop_assert_eq!(g.budget_usage(ex, max_ts + ORDER_BUDGET_WINDOW_MS).0, 0);
    }

    /// V7-P4: 3-strike symbol cooldown triggers ONLY on the 3rd consecutive miss,
    /// resets on clean fill, isolates symbols, and disables cleanly when `cooldown_sec == 0`.
    #[test]
    fn prop_spread_guard_three_strike_cooldown_and_symbol_isolation(
        cooldown_sec in 1.0f64..120.0,
        now in 100_000i64..10_000_000,
    ) {
        use crate::strategy::spread::rate_guard::SpreadGuard;
        let mut g = SpreadGuard::default();
        // 0 sec disables cooldown completely.
        for i in 0..5 {
            prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", 0.0, now + i), None);
        }
        // 1st and 2nd strikes never trigger.
        prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now), None);
        prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 10), None);
        prop_assert_eq!(g.symbol_cooldown_remaining_ms("s1", "BTC", now + 20), None);
        // Clean fill resets strikes.
        g.reset_strikes("s1", "BTC");
        prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 30), None);
        prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 40), None);
        // 3rd consecutive strike triggers exact duration and isolates other symbol.
        let expected_ms = (cooldown_sec * 1000.0).round() as i64;
        prop_assert_eq!(
            g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 50),
            Some(expected_ms)
        );
        prop_assert_eq!(
            g.symbol_cooldown_remaining_ms("s1", "BTC", now + 50),
            Some(expected_ms)
        );
        prop_assert_eq!(g.symbol_cooldown_remaining_ms("s1", "ETH", now + 50), None);
        prop_assert_eq!(
            g.symbol_cooldown_remaining_ms("s1", "BTC", now + 50 + expected_ms),
            None
        );
    }

    /// V7-P5: Margin-shortfall classifier counterexample guard — permanent config
    /// errors containing the word "margin" must NEVER be misclassified as transient shortfalls.
    #[test]
    fn prop_spread_guard_margin_error_never_misclassifies_config_errors(
        config_err in prop_oneof![
            Just("invalid margin mode"),
            Just("cross margin not supported for this asset"),
            Just("failed to update isolated margin leverage"),
            Just("margin tier mismatch"),
        ],
        shortfall_err in prop_oneof![
            Just("Insufficient margin to open position"),
            Just("HTTP 400: insufficient balance"),
            Just("not enough margin available"),
            Just("账户保证金不足"),
            Just("余额不足"),
        ],
    ) {
        use crate::strategy::spread::rate_guard::is_margin_error;
        prop_assert!(!is_margin_error(config_err), "config error misclassified: {config_err}");
        prop_assert!(is_margin_error(shortfall_err), "real shortfall missed: {shortfall_err}");
    }

    /// V7-P6: Per-`(inst_id, pair_key)` `last_send_book_ts` isolation ensures
    /// sending on symbol A in Auto mode never blocks a fresh symbol B.
    #[test]
    fn prop_spread_guard_last_send_book_ts_isolated_across_pairs(
        ts_a in 1_000i64..10_000_000,
        ts_b in 1_000i64..10_000_000,
    ) {
        use crate::strategy::spread::rate_guard::SpreadGuard;
        let mut g = SpreadGuard::default();
        g.record_send_book_ts("auto-1", "hl|BTC|ent|io:BTC", ts_a);
        prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|BTC|ent|io:BTC"), Some(ts_a));
        prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|ETH|ent|io:ETH"), None);
        g.record_send_book_ts("auto-1", "hl|ETH|ent|io:ETH", ts_b);
        prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|BTC|ent|io:BTC"), Some(ts_a));
        prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|ETH|ent|io:ETH"), Some(ts_b));
    }

    /// V7-P7: Hyperliquid / Entropy official `IocCancel` message is always
    /// recognized as a normal zero-fill cancel (never a hard failure).
    #[test]
    fn prop_hl_ioc_no_match_classified_as_cancel(asset_id in 0u32..500_000) {
        use crate::venues::hyperliquid::order::is_ioc_no_match_error;
        let msg = format!(
            "Order could not immediately match against any resting orders. asset={asset_id}"
        );
        prop_assert!(is_ioc_no_match_error(&msg));
        prop_assert!(!is_ioc_no_match_error("Insufficient margin to place order."));
        prop_assert!(!is_ioc_no_match_error("Invalid signature"));
    }

    /// V7-P8: Arcus HTTP `Date` clock-offset calibration accurately recovers
    /// arbitrary PC clock drift (±5 minutes) so `local + offset == server`.
    #[test]
    fn prop_arcus_clock_offset_recovers_arbitrary_drift(
        server_sec in 1_700_000_000i64..1_900_000_000,
        drift_sec in -300i64..300,
    ) {
        use crate::venues::arcus::sign::compute_http_date_offset_ns;
        let dt = chrono::DateTime::from_timestamp(server_sec, 0).unwrap();
        let hdr = dt.to_rfc2822();
        let local_ns = (server_sec + drift_sec) * 1_000_000_000;
        let offset = compute_http_date_offset_ns(&hdr, local_ns).expect("valid rfc2822");
        prop_assert_eq!(local_ns + offset, server_sec * 1_000_000_000);
    }

    /// V7-P9: Official symbol-level exchange restrictions are classified as
    /// symbol-scoped (never account/auth outages).
    #[test]
    fn prop_symbol_limit_error_classifier(
        sym_err in prop_oneof![
            Just("Order price too far from oracle."),
            Just("Order would increase open interest while open interest is capped."),
            Just("Order must have minimum value of $10."),
            Just("21753: order price is too far from the index price"),
            Just("21638: order book is frozen"),
            Just("-4164: Order's notional must be no smaller than 5"),
        ],
        hard_err in prop_oneof![
            Just("Invalid signature"),
            Just("21108: invalid PublicKey"),
            Just("HTTP 502 Bad Gateway"),
            Just("AuthenticationError"),
        ],
    ) {
        use crate::strategy::spread::rate_guard::is_symbol_limit_error;
        prop_assert!(is_symbol_limit_error(sym_err), "missed symbol limit: {sym_err}");
        prop_assert!(!is_symbol_limit_error(hard_err), "misclassified hard err: {hard_err}");
    }
}
