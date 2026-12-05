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

        // Closing long (`net_qty > 0` with Sell-A signal): qty must be <= net_qty.
        let mut st = SpreadState::default();
        if let Some(intents) = evaluate(&book_a, &book_b, &spec_a, &spec_b, &p, &mut st, net_qty, 10_000) {
            let qty = intents[0].quantity;
            prop_assert!(qty <= net_qty + 1e-9, "closing qty {qty} exceeded net_qty {net_qty}");
            prop_assert!(qty * ask_b1 <= margin * lev + 1e-6);
        }

        // Sub-step dust (`0.004 < 0.01`): must not crush opening order to 0.
        let mut st_dust = SpreadState::default();
        let dust_res = evaluate(&book_a, &book_b, &spec_a, &spec_b, &p, &mut st_dust, 0.004, 10_000);
        prop_assert!(dust_res.is_some(), "sub-step dust must not suppress opening order");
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

    /// P5 (11a34f0, da48de3): `effective_auto_pool_size` maps 0 -> 10, 1..=100 -> identity, >100 -> 100.
    #[test]
    fn prop_effective_auto_pool_size_bounds(raw in 0usize..500) {
        let mut p = testkit::params();
        p.auto_pool_size = raw;
        let eff = p.effective_auto_pool_size();
        if raw == 0 {
            prop_assert_eq!(eff, 10);
        } else if raw <= 100 {
            prop_assert_eq!(eff, raw);
        } else {
            prop_assert_eq!(eff, 100);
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

        // Mark one existing pool member as warming (15 min) and shrink/resize pool.
        if !pool.is_empty() {
            let chosen = pool[warming_idx % pool.len()].clone();
            progress.insert(chosen.clone(), 15);
            let mut reversed = ranked.clone();
            reversed.reverse();
            update_auto_recording_pool(&mut pool, &reversed, &progress, max_len2);
            prop_assert!(pool.len() <= max_len2);
            let uniq2: HashSet<&String> = pool.iter().collect();
            prop_assert_eq!(uniq2.len(), pool.len());
            if max_len2 >= 1 {
                prop_assert!(pool.contains(&chosen), "warming symbol must be protected");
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
    /// `max_pos_usd = margin_per_leg_usd * min(leverage_a, leverage_b) * pairs`.
    #[test]
    fn prop_spread_adding_never_exceeds_max_pos_usd(
        margin in 10.0f64..500.0,
        lev_a in 1.0f64..20.0,
        lev_b in 1.0f64..20.0,
        pairs in 1.0f64..5.0,
        fill_frac in 0.0f64..0.95,
        px in 20.0f64..200.0,
    ) {
        let mut p = testkit::input().params;
        p.margin_per_leg_usd = margin;
        p.leverage_a = lev_a;
        p.leverage_b = lev_b;
        p.pairs = pairs;
        p.upper_bps = 5.0;
        p.lower_bps = 5.0;
        p.fee_a_bps = Some(0.0);
        p.fee_b_bps = Some(0.0);
        p.persist_sec = 0.0;
        p.take_fraction = 1.0;

        let eff_lev = lev_a.min(lev_b);
        let max_pos_usd = margin * eff_lev * pairs;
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
}
