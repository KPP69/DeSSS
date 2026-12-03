//! v6 Property-Based Test Suite (`proptest!`):
//! Turns every bug fixed across Phases 1-3, Audit Rounds 1-3, and Counterexamples
//! E1-E8 into permanent, randomized property invariants.

use std::time::{Duration, Instant};

use proptest::prelude::*;
use serde_json::json;

use crate::bus::EventBus;
use crate::core::market::{MarketInfo, QuoteUpdate};
use crate::core::types::{OrderInfo, OrderStatus};
use crate::market::catalog::MarketCatalog;
use crate::market::market_ws::{
    apply_arcus_markets, apply_asterdex_mark_prices, apply_hl_all_dexs_ctxs,
    apply_lighter_market_stats, MarketWsHub,
};
use crate::market::reconcile::{ReconcileState, RECONCILE_GRACE_MS};
use crate::store::orders::OrderStore;
use crate::venues::common::WsSessionState;
use crate::venues::lighter::LIGHTER;
use crate::venues::Venue;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// E2: AsterDEX WS and REST must map every status string identically,
    /// preserving `OrderStatus::Expired` for GTX Post-Only rejections.
    #[test]
    fn prop_asterdex_ws_rest_status_parity(
        idx in 0usize..9,
        filled in 0.0f64..100.0,
    ) {
        let statuses = [
            "NEW", "PARTIALLY_FILLED", "FILLED", "CANCELED",
            "REJECTED", "EXPIRED", "EXPIRED_IN_MATCH", "UNKNOWN_X", "",
        ];
        let raw = statuses[idx];
        let mapped = crate::venues::asterdex::order::map_order_status(raw, filled);
        match raw {
            "NEW" if filled > 0.0 => prop_assert_eq!(mapped, OrderStatus::PartiallyFilled),
            "NEW" => prop_assert_eq!(mapped, OrderStatus::Open),
            "PARTIALLY_FILLED" => prop_assert_eq!(mapped, OrderStatus::PartiallyFilled),
            "FILLED" => prop_assert_eq!(mapped, OrderStatus::Filled),
            "CANCELED" => prop_assert_eq!(mapped, OrderStatus::Canceled),
            "REJECTED" => prop_assert_eq!(mapped, OrderStatus::Rejected),
            "EXPIRED" | "EXPIRED_IN_MATCH" => prop_assert_eq!(mapped, OrderStatus::Expired),
            _ => prop_assert_eq!(mapped, OrderStatus::Unresolved),
        }
    }

    /// E3: Arcus WS and REST status mapping never conflates non-terminal ACK/PENDING
    /// with terminal states, and maps ERROR -> Failed consistently.
    #[test]
    fn prop_arcus_status_mapping_non_terminal_invariants(
        idx in 0usize..14,
        filled in 0.0f64..100.0,
    ) {
        let statuses = [
            "PENDING", "ACK", "OPEN", "UNTRIGGERED", "PARTIALLY_FILLED",
            "FILLED", "CANCELED", "MARGIN_CANCELED", "CANCEL_PENDING",
            "LIQUIDATED", "ADL", "REJECTED", "ERROR", "MYSTERY",
        ];
        let raw = statuses[idx];
        let mapped = crate::venues::arcus::order::map_order_status(raw, filled);
        match raw {
            "PENDING" => {
                prop_assert_eq!(mapped, OrderStatus::Pending);
                prop_assert!(!mapped.is_terminal());
            }
            "ACK" => {
                prop_assert_eq!(mapped, OrderStatus::Submitted);
                prop_assert!(!mapped.is_terminal());
            }
            "OPEN" | "UNTRIGGERED" => {
                prop_assert!(!mapped.is_terminal());
            }
            "PARTIALLY_FILLED" => {
                prop_assert_eq!(mapped, OrderStatus::PartiallyFilled);
                prop_assert!(!mapped.is_terminal());
            }
            "FILLED" => prop_assert_eq!(mapped, OrderStatus::Filled),
            "REJECTED" => prop_assert_eq!(mapped, OrderStatus::Rejected),
            "ERROR" => prop_assert_eq!(mapped, OrderStatus::Failed),
            "CANCELED" | "MARGIN_CANCELED" | "CANCEL_PENDING" | "LIQUIDATED" | "ADL" => {
                prop_assert_eq!(mapped, OrderStatus::Canceled);
            }
            _ => {
                prop_assert_eq!(mapped, OrderStatus::Unresolved);
                prop_assert!(!mapped.is_terminal());
            }
        }
    }

    /// Phase 1: Lighter credential validation rejects account_index <= 0
    /// and reserved api_key_index (0..=3, 157) across the full integer domain.
    #[test]
    fn prop_lighter_credential_bounds(
        acct in -50i64..500,
        api_idx in -10i64..300,
    ) {
        let map = json!({
            "account_index": acct,
            "api_key_index": api_idx,
            "api_key_private_key": "0xdeadbeef"
        })
        .as_object()
        .unwrap()
        .clone();
        let res = LIGHTER.validate_credentials(&map);
        let valid_acct = acct >= 1;
        let valid_api = (4..=254).contains(&api_idx) && api_idx != 157;
        prop_assert_eq!(res.is_ok(), valid_acct && valid_api);
    }

    /// Round 2 P0: Hyperliquid `allDexsAssetCtxs` with arbitrary `isDelisted`
    /// gaps NEVER shifts a single active symbol's price or `change_24h`.
    #[test]
    fn prop_hl_delisted_gaps_zero_index_shift(
        delisted in prop::collection::vec(any::<bool>(), 1..30),
        base_px in 10.0f64..50_000.0,
    ) {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(16));
        let mut active_rows = Vec::new();
        let mut ctxs = Vec::new();
        for (i, &is_dead) in delisted.iter().enumerate() {
            let px = base_px + (i as f64) * 7.5;
            let prev = px * 0.95;
            ctxs.push(json!({
                "markPx": format!("{px}"),
                "oraclePx": format!("{px}"),
                "funding": "0.0001",
                "dayNtlVlm": "100000",
                "openInterest": "10",
                "prevDayPx": format!("{prev}")
            }));
            if !is_dead {
                active_rows.push(MarketInfo {
                    exchange_id: "hyperliquid".into(),
                    symbol: format!("SYM{i}"),
                    base_symbol: format!("SYM{i}"),
                    settlement_currency: "USDC".into(),
                    market_id: Some(i as u64),
                    ..Default::default()
                });
            }
        }
        if active_rows.is_empty() {
            return Ok(());
        }
        catalog.store("hyperliquid", active_rows.clone());
        apply_hl_all_dexs_ctxs(&hub, &catalog, &json!({ "ctxs": [["", ctxs]] }));
        for row in active_rows {
            let idx = row.market_id.unwrap() as usize;
            let expected_px = base_px + (idx as f64) * 7.5;
            let expected_chg = 1.0 / 0.95 - 1.0;
            let got = catalog
                .search(&row.symbol, &["hyperliquid".into()])
                .into_iter()
                .find(|m| m.symbol == row.symbol)
                .unwrap();
            prop_assert!((got.mark_px.unwrap() - expected_px).abs() < 1e-6);
            prop_assert!((got.change_24h.unwrap() - expected_chg).abs() < 1e-6);
        }
    }

    /// Round 3 P0: Lighter WS `market_stats/all` units match REST within 1e-9:
    /// 1h% funding (/100), direct `open_interest_usd`, and % `daily_price_change` (/100).
    #[test]
    fn prop_lighter_ws_units_match_rest(
        mark in 1.0f64..100_000.0,
        fr_1h_pct in -0.5f64..0.5,
        oi_usd in 1_000.0f64..500_000_000.0,
        chg_pct in -90.0f64..200.0,
        as_map in any::<bool>(),
    ) {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(16));
        catalog.store("lighter_robinhood", vec![MarketInfo {
            exchange_id: "lighter_robinhood".into(),
            symbol: "NVDA".into(),
            base_symbol: "NVDA".into(),
            settlement_currency: "USDG".into(),
            market_id: Some(7),
            ..Default::default()
        }]);
        let obj = json!({
            "market_id": 7,
            "mark_price": format!("{mark}"),
            "index_price": format!("{mark}"),
            "current_funding_rate": format!("{fr_1h_pct}"),
            "open_interest": format!("{}", oi_usd / 2.0),
            "open_interest_usd": format!("{oi_usd}"),
            "daily_quote_token_volume": 1_000_000.0,
            "daily_price_change": chg_pct
        });
        let payload = if as_map { json!({ "7": obj }) } else { obj };
        apply_lighter_market_stats(&hub, &catalog, "lighter_robinhood", &payload);
        prop_assert!(hub.is_fresh("lighter_robinhood"));
        let got = catalog.search("NVDA", &["lighter_robinhood".into()]).into_iter().next().unwrap();
        let expected_1h = fr_1h_pct / 100.0;
        prop_assert!((got.funding_1h.unwrap() - expected_1h).abs() < 1e-9);
        prop_assert!((got.funding_apr.unwrap() - expected_1h * 8760.0 * 100.0).abs() < 1e-4);
        prop_assert!((got.open_interest_usd.unwrap() - oi_usd).abs() < 1e-2);
        prop_assert!((got.change_24h.unwrap() - chg_pct / 100.0).abs() < 1e-9);
    }

    /// Round 3 P0: Arcus `markets` WS always resolves USD volume from `volume24hNotional`
    /// or `volume24h * mark`, and normalizes `nextFundingAt` to milliseconds.
    #[test]
    fn prop_arcus_markets_ws_notional_and_timestamps(
        mark in 1.0f64..100_000.0,
        base_vol in 1.0f64..50_000.0,
        has_notional in any::<bool>(),
        ts_in_seconds in any::<bool>(),
    ) {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(16));
        catalog.store("arcus", vec![MarketInfo {
            exchange_id: "arcus".into(),
            symbol: "ETH-USD".into(),
            base_symbol: "ETH".into(),
            settlement_currency: "USDG".into(),
            ..Default::default()
        }]);
        let expected_usd = base_vol * mark;
        let ts_sec = 1_796_324_400i64;
        let mut item = json!({
            "marketDisplayName": "ETH-USD",
            "markPrice": format!("{mark}"),
            "oraclePrice": format!("{mark}"),
            "fundingRate": "0.00001",
            "nextFundingAt": if ts_in_seconds { ts_sec } else { ts_sec * 1000 },
            "volume24h": format!("{base_vol}"),
            "openInterest": "10.0"
        });
        if has_notional {
            item["volume24hNotional"] = json!(format!("{expected_usd}"));
        }
        apply_arcus_markets(&hub, &catalog, &json!({ "2": item }));
        let got = catalog.search("ETH", &["arcus".into()]).into_iter().next().unwrap();
        prop_assert!((got.volume_24h_usd.unwrap() - expected_usd).abs() / expected_usd < 1e-6);
        prop_assert_eq!(got.next_funding_time, Some(ts_sec * 1000));
    }

    /// E8: AsterDEX unknown-interval symbol clears any stale `funding_1h` / `funding_apr`
    /// when a new `funding_rate_raw` arrives with `funding_1h: None`.
    #[test]
    fn prop_asterdex_unknown_interval_clears_stale_apr(
        old_1h in -0.01f64..0.01,
        new_raw in -0.01f64..0.01,
    ) {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(16));
        catalog.store("asterdex", vec![MarketInfo {
            exchange_id: "asterdex".into(),
            symbol: "STALEUSDT".into(),
            base_symbol: "STALE".into(),
            settlement_currency: "USDT".into(),
            funding_interval_hours: None,
            funding_1h: Some(old_1h),
            funding_apr: Some(old_1h * 8760.0 * 100.0),
            ..Default::default()
        }]);
        apply_asterdex_mark_prices(
            &hub,
            &catalog,
            &json!([{"s": "STALEUSDT", "p": "100.0", "i": "100.0", "r": format!("{new_raw}"), "T": 1796324400000i64}]),
        );
        let got = catalog.search("STALEUSDT", &["asterdex".into()]).into_iter().next().unwrap();
        prop_assert!((got.funding_rate_raw.unwrap() - new_raw).abs() < 1e-12);
        prop_assert!(got.funding_1h.is_none());
        prop_assert!(got.funding_apr.is_none());
    }

    /// E4: `OrderStore::fresh_unresolved_for_origin` blocks on `Unresolved`,
    /// `Submitted`, AND `Pending` while fresh, and never blocks on terminal states.
    #[test]
    fn prop_order_store_fresh_unresolved_covers_all_async_states(
        status_idx in 0usize..8,
        age_ms in 0i64..120_000,
    ) {
        let statuses = [
            OrderStatus::Pending,
            OrderStatus::Submitted,
            OrderStatus::Unresolved,
            OrderStatus::Open,
            OrderStatus::PartiallyFilled,
            OrderStatus::Filled,
            OrderStatus::Canceled,
            OrderStatus::Rejected,
        ];
        let st = statuses[status_idx].clone();
        let store = OrderStore::new();
        let now = 1_000_000i64;
        let gate_ms = 60_000i64;
        store.insert(OrderInfo {
            order_id: "oid-1".into(),
            client_order_id: "cloid-1".into(),
            exchange_id: "arcus".into(),
            account_id: "acc-1".into(),
            symbol: "BTC-USD".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status: st.clone(),
            price: Some(50_000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "spread:1".into(),
            created_at: now - age_ms,
            updated_at: now - age_ms,
        });
        let hit = store.fresh_unresolved_for_origin("spread:1", now, gate_ms);
        let expect_block = matches!(
            st,
            OrderStatus::Pending | OrderStatus::Submitted | OrderStatus::Unresolved
        ) && age_ms < gate_ms;
        prop_assert_eq!(hit.is_some(), expect_block);
    }

    /// E6: `ReconcileState` 5s post-fill grace window is exact across all elapsed durations.
    #[test]
    fn prop_reconcile_grace_window_exact(elapsed_ms in 0u64..15_000) {
        let r = ReconcileState::new();
        let t0 = Instant::now();
        r.note_fill_at("acc-1", t0);
        let t1 = t0 + Duration::from_millis(elapsed_ms);
        let expected_in_grace = (elapsed_ms as i64) < RECONCILE_GRACE_MS;
        prop_assert_eq!(r.in_grace_at("acc-1", t1), expected_in_grace);
    }

    /// N1 & N14: Arbitrary random sequences of Connect / Frame / Tick / Disconnect
    /// on `WsSessionState` never violate session isolation or zombie detection.
    #[test]
    fn prop_ws_session_state_random_sequences(
        ops in prop::collection::vec((0u8..4, 0u64..120), 1..60),
    ) {
        let mut st = WsSessionState::new(Duration::from_secs(30), Duration::from_secs(60));
        let mut now = Instant::now();
        for (op, dt) in ops {
            now += Duration::from_secs(dt);
            match op {
                0 => {
                    st.on_connect(now);
                    prop_assert!(st.is_degraded_at(now));
                    prop_assert!(!st.is_zombie_at(now));
                }
                1 => {
                    if st.session.is_some() {
                        st.on_frame(now);
                        prop_assert!(!st.is_degraded_at(now));
                        prop_assert!(!st.is_zombie_at(now));
                    }
                }
                2 => {
                    st.on_disconnect();
                    prop_assert!(st.is_degraded_at(now));
                    prop_assert!(!st.is_zombie_at(now));
                }
                _ => {
                    if st.session.is_none() {
                        prop_assert!(st.is_degraded_at(now));
                        prop_assert!(!st.is_zombie_at(now));
                    }
                }
            }
        }
    }
}

#[test]
fn apply_quotes_direct_e8_clears_stale_funding_1h_on_none() {
    let catalog = MarketCatalog::new(EventBus::new(16));
    catalog.store("asterdex", vec![MarketInfo {
        exchange_id: "asterdex".into(),
        symbol: "TESTUSDT".into(),
        base_symbol: "TEST".into(),
        settlement_currency: "USDT".into(),
        funding_1h: Some(0.0005),
        funding_apr: Some(438.0),
        ..Default::default()
    }]);
    catalog.apply_quotes_pub(
        "asterdex",
        vec![QuoteUpdate {
            symbol: "TESTUSDT".into(),
            mark_px: Some(10.0),
            index_px: None,
            funding_rate_raw: Some(0.0001),
            funding_1h: None,
            funding_apr: None,
            next_funding_time: None,
            volume_24h_usd: None,
            open_interest_usd: None,
            change_24h: None,
        }],
        1_000,
    );
    let got = catalog.search("TESTUSDT", &["asterdex".into()]).into_iter().next().unwrap();
    assert!(got.funding_1h.is_none());
    assert!(got.funding_apr.is_none());
}
