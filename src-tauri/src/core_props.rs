//! Property-based tests (`proptest!`) covering Phase 1 core invariants:
//! P2 (proxy URL parsing), P3 (logging init/file safety), P4 (SQLite WAL & PRAGMAs),
//! P5 (RealtimeEngine owner-scoped pinned state machine), P7 (precision alignment & is_flat),
//! P12–P13 (OrderStore 500-cap eviction, terminal immutability, fill dedup & monotonic cum fills),
//! P19 (IPC DTO camelCase JSON round-trip), and P20 (BookState safety & Vault corruption non-overwrite).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use proptest::prelude::*;
use ring::digest::{digest, SHA256};
use rust_decimal::Decimal;

use crate::bus::EventBus;
use crate::core::book::BookState;
use crate::core::precision::{
    align_down, align_price_for_order_type, align_up, is_aligned, is_flat,
};
use crate::core::types::{
    AccountLive, LivePosition, OrderBook, OrderInfo, OrderStatus, PlaceOrderInput, PriceLevel,
    TradeInfo,
};
use crate::data_engine::realtime::{RealtimeEngine, StreamKey};
use crate::data_engine::DataEngine;
use crate::market::catalog::{CommonSymbolRank, MarketCatalog};
use crate::net::proxy::parse_proxy_url;
use crate::portable::PortablePaths;
use crate::store::orders::OrderStore;
use crate::vault::VaultStore;

fn temp_paths(tag: &str) -> PortablePaths {
    let root = std::env::temp_dir().join(format!(
        "desss-core-props-{}-{}",
        std::process::id(),
        tag
    ));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("data");
    PortablePaths {
        db_path: data_dir.join("desss.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root,
        data_dir,
    }
}

fn assert_no_snake_case_keys(v: &serde_json::Value) -> Result<(), TestCaseError> {
    match v {
        serde_json::Value::Object(map) => {
            for (k, val) in map {
                prop_assert!(
                    !k.contains('_'),
                    "IPC JSON key must be camelCase (no '_'), got `{k}`"
                );
                assert_no_snake_case_keys(val)?;
            }
        }
        serde_json::Value::Array(arr) => {
            for item in arr {
                assert_no_snake_case_keys(item)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn sample_order(cloid: &str, status: OrderStatus, updated_at: i64) -> OrderInfo {
    OrderInfo {
        order_id: format!("oid-{cloid}"),
        client_order_id: cloid.to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-1".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        status,
        price: Some(90_000.0),
        quantity: 0.1,
        filled_quantity: 0.0,
        remaining_quantity: 0.1,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        error: None,
        origin: "manual".to_string(),
        created_at: updated_at,
        updated_at,
    }
}

// ---------------------------------------------------------------------------
// P2: Proxy URL parser never panics and enforces http:// + valid host/port
// ---------------------------------------------------------------------------
proptest! {
    #[test]
    fn p2_proxy_url_never_panics_and_enforces_http(raw in ".*") {
        let res = parse_proxy_url(&raw);
        if !raw.starts_with("http://") {
            prop_assert!(res.is_err());
        }
        if let Ok((host, _port)) = res {
            prop_assert!(!host.is_empty());
        }
    }

    #[test]
    fn p2_valid_http_proxy_url_roundtrips(
        a in 1u8..=254,
        b in 0u8..=255,
        c in 0u8..=255,
        d in 1u8..=254,
        port in 1u16..=65535
    ) {
        let url = format!("http://{a}.{b}.{c}.{d}:{port}");
        let (host, parsed_port) = parse_proxy_url(&url).expect("valid http proxy");
        prop_assert_eq!(host, format!("{a}.{b}.{c}.{d}"));
        prop_assert_eq!(parsed_port, port);
    }
}

// ---------------------------------------------------------------------------
// P3 & P4: Logging init safety + SQLite WAL / busy_timeout / foreign_keys
// ---------------------------------------------------------------------------
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    #[test]
    fn p3_p4_sqlite_wal_pragmas_and_logging_dir(tag in "[a-z0-9]{4,10}") {
        let paths = temp_paths(&format!("p4-{tag}"));
        paths.ensure_dirs().expect("ensure_dirs");
        // P3: logging::init is idempotent and never panics on a valid log dir.
        crate::logging::init(&paths.log_dir);

        // P4: DataEngine::open enforces WAL, busy_timeout >= 5000, foreign_keys = 1.
        let db = DataEngine::open(paths.clone()).expect("open db");
        {
            let conn = db.lock();
            let mode: String = conn
                .query_row("PRAGMA journal_mode;", [], |r| r.get(0))
                .expect("journal_mode");
            let busy: i64 = conn
                .query_row("PRAGMA busy_timeout;", [], |r| r.get(0))
                .expect("busy_timeout");
            let fk: i64 = conn
                .query_row("PRAGMA foreign_keys;", [], |r| r.get(0))
                .expect("foreign_keys");
            prop_assert_eq!(mode.to_ascii_lowercase(), "wal");
            prop_assert!(busy >= 5000);
            prop_assert_eq!(fk, 1);
        }
        drop(db);
        let _ = std::fs::remove_dir_all(&paths.root);
    }
}

// ---------------------------------------------------------------------------
// P5: RealtimeEngine owner-scoped pinned state machine
// ---------------------------------------------------------------------------
#[derive(Clone, Debug)]
enum StreamOp {
    SetUi(Vec<usize>),
    Pin(usize, Vec<usize>),
    Release(usize, Vec<usize>),
    ReleaseAll(usize),
}

fn stream_op_strategy() -> impl Strategy<Value = StreamOp> {
    prop_oneof![
        prop::collection::vec(0usize..4, 0..=4).prop_map(StreamOp::SetUi),
        (0usize..3, prop::collection::vec(0usize..4, 1..=3))
            .prop_map(|(o, ks)| StreamOp::Pin(o, ks)),
        (0usize..3, prop::collection::vec(0usize..4, 1..=3))
            .prop_map(|(o, ks)| StreamOp::Release(o, ks)),
        (0usize..3).prop_map(StreamOp::ReleaseAll),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn p5_realtime_owner_pinned_state_machine(
        ops in prop::collection::vec(stream_op_strategy(), 1..25)
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("rt");
        rt.block_on(async {
            let universe: Vec<StreamKey> = vec![
                ("hyperliquid".into(), "BTC".into()),
                ("hyperliquid".into(), "ETH".into()),
                ("entropy".into(), "io:NVDA".into()),
                ("arcus".into(), "SOL-USD".into()),
            ];
            let owners = ["strategy:a", "strategy:b", "order:1"];
            let bus = EventBus::new(64);
            let catalog = Arc::new(MarketCatalog::new(bus.clone()));
            let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));

            let mut model_ui: HashSet<StreamKey> = HashSet::new();
            let mut model_pinned: HashMap<StreamKey, HashSet<String>> = HashMap::new();

            for op in ops {
                match op {
                    StreamOp::SetUi(idxs) => {
                        let ks: Vec<StreamKey> = idxs.into_iter().map(|i| universe[i].clone()).collect();
                        engine.set_wanted(ks.clone());
                        model_ui = ks.into_iter().collect();
                    }
                    StreamOp::Pin(o_idx, idxs) => {
                        let owner = owners[o_idx];
                        let ks: Vec<StreamKey> = idxs.into_iter().map(|i| universe[i].clone()).collect();
                        engine.ensure_wanted_for(owner, ks.clone());
                        for k in ks {
                            model_pinned.entry(k).or_default().insert(owner.to_string());
                        }
                    }
                    StreamOp::Release(o_idx, idxs) => {
                        let owner = owners[o_idx];
                        let ks: Vec<StreamKey> = idxs.into_iter().map(|i| universe[i].clone()).collect();
                        engine.release_pinned_for(owner, &ks);
                        for k in ks {
                            if let Some(set) = model_pinned.get_mut(&k) {
                                set.remove(owner);
                                if set.is_empty() {
                                    model_pinned.remove(&k);
                                }
                            }
                        }
                    }
                    StreamOp::ReleaseAll(o_idx) => {
                        let owner = owners[o_idx];
                        engine.release_all_for(owner);
                        model_pinned.retain(|_, set| {
                            set.remove(owner);
                            !set.is_empty()
                        });
                    }
                }
                for k in &universe {
                    let expected = model_ui.contains(k)
                        || model_pinned.get(k).map(|s| !s.is_empty()).unwrap_or(false);
                    assert_eq!(engine.is_wanted(k), expected, "mismatch for {k:?}");
                }
            }
            // Cleanup spawned tasks cleanly.
            engine.set_wanted(vec![]);
            for owner in owners {
                engine.release_all_for(owner);
            }
        });
    }
}

// ---------------------------------------------------------------------------
// P7: Precision alignment, idempotence, directional invariants & is_flat
// ---------------------------------------------------------------------------
proptest! {
    #[test]
    fn p7_precision_alignment_invariants(
        price_units in 1i64..10_000_000,
        tick_exp in 0u32..=4,
        tick_mantissa in prop::sample::select(vec![1i64, 2, 5]),
        is_buy in any::<bool>()
    ) {
        let price = Decimal::new(price_units, 4);
        let tick = Decimal::new(tick_mantissa, tick_exp);

        let taker = align_price_for_order_type(price, tick, is_buy, "ioc");
        let maker = align_price_for_order_type(price, tick, is_buy, "limit");

        prop_assert!(is_aligned(taker, tick));
        prop_assert!(is_aligned(maker, tick));
        // Idempotence.
        prop_assert_eq!(align_price_for_order_type(taker, tick, is_buy, "ioc"), taker);
        prop_assert_eq!(align_price_for_order_type(maker, tick, is_buy, "limit"), maker);
        // Directional guarantees.
        if is_buy {
            prop_assert!(taker >= price);
            prop_assert!(maker <= price);
        } else {
            prop_assert!(taker <= price);
            prop_assert!(maker >= price);
        }
        // align_down <= price <= align_up.
        prop_assert!(align_down(price, tick) <= price);
        prop_assert!(align_up(price, tick) >= price);
        // Decimal formatting never emits scientific notation.
        let s = taker.to_string();
        prop_assert!(!s.contains('e') && !s.contains('E'));
    }

    #[test]
    fn p7_is_flat_invariants(
        qty in -1000.0f64..1000.0,
        step in 0.0f64..10.0
    ) {
        let flat = is_flat(qty, step);
        let thresh = (step * 0.5).max(1e-12);
        prop_assert_eq!(flat, qty.abs() < thresh);
        prop_assert_eq!(is_flat(-qty, step), flat);
    }
}

// ---------------------------------------------------------------------------
// P12–P13: OrderStore 500-cap eviction, terminal immutability & D10 fill dedup
// ---------------------------------------------------------------------------
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn p12_order_store_terminal_cap_and_immutability(
        extra in 1usize..40
    ) {
        let store = OrderStore::new();
        let total = 500 + extra;
        for i in 0..total {
            let cloid = format!("c-{i}");
            store.record_fills(
                &cloid,
                vec![TradeInfo {
                    trade_id: format!("tr-{i}"),
                    exchange_id: "hyperliquid".into(),
                    order_id: format!("oid-{i}"),
                    client_order_id: cloid.clone(),
                    account_id: "acc-1".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    price: 90_000.0,
                    quantity: 0.1,
                    fee: Some(0.0),
                    fee_currency: Some("USDC".into()),
                    timestamp: 1000 + i as i64,
                }],
            );
            store.insert(sample_order(&cloid, OrderStatus::Filled, 1000 + i as i64));
        }
        prop_assert!(store.list().len() <= 500);
        prop_assert!(store.list_fills().len() <= 500);
        // Attempt to overwrite a surviving terminal order with Open must be ignored.
        let newest = format!("c-{}", total - 1);
        store.insert(sample_order(&newest, OrderStatus::Open, 999_999));
        prop_assert_eq!(store.get(&newest).unwrap().status, OrderStatus::Filled);
    }

    #[test]
    fn p13_fill_dedup_and_cum_fill_monotonic(
        events in prop::collection::vec(
            (0usize..4, 0u32..5, 0.0f64..10.0, any::<bool>()),
            1..50
        )
    ) {
        let store = OrderStore::new();
        let mut seen_ids: HashSet<(String, String)> = HashSet::new();
        let mut max_cum: HashMap<String, f64> = HashMap::new();
        let mut sum_delta: HashMap<String, f64> = HashMap::new();

        for (ord_idx, tid_idx, cum_qty, do_snapshot) in events {
            if do_snapshot {
                store.note_snapshot("acc-1", Instant::now());
                for (oid, &m) in &max_cum {
                    let s = sum_delta.get(oid).copied().unwrap_or(0.0);
                    prop_assert!((s - m).abs() < 1e-9, "sum={s} vs max={m}");
                }
                // H2: `note_snapshot` clears per-fill IDs (`seen_ids`), but MUST
                // preserve `applied_cum_fills` (`max_cum`/`sum_delta`) so partial fills
                // spanning a snapshot never double-count pre-snapshot volume!
                seen_ids.clear();
                continue;
            }
            let oid = format!("oid-{ord_idx}");
            let tid = format!("tid-{tid_idx}");
            let expected_new = seen_ids.insert((oid.clone(), tid.clone()));
            prop_assert_eq!(store.note_applied_fill_id("acc-1", &oid, &tid), expected_new);

            let delta = store.note_applied_cum_fill("acc-1", &oid, cum_qty);
            prop_assert!(delta >= 0.0);
            *sum_delta.entry(oid.clone()).or_insert(0.0) += delta;
            let entry = max_cum.entry(oid).or_insert(0.0);
            if cum_qty > *entry {
                *entry = cum_qty;
            }
        }
        for (oid, &m) in &max_cum {
            let s = sum_delta.get(oid).copied().unwrap_or(0.0);
            prop_assert!((s - m).abs() < 1e-9, "final sum={s} vs max={m}");
        }
    }
}

// ---------------------------------------------------------------------------
// P19: IPC DTO camelCase JSON round-trip (zero snake_case keys)
// ---------------------------------------------------------------------------
proptest! {
    #[test]
    fn p19_ipc_dtos_camel_case_roundtrip(
        qty in 0.001f64..1000.0,
        price in 1.0f64..200_000.0,
        ts in 1_600_000_000_000i64..1_900_000_000_000i64,
        reduce_only in any::<bool>()
    ) {
        let input = PlaceOrderInput {
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            quantity: qty,
            price,
            reduce_only: Some(reduce_only),
            trigger_px: None,
            tpsl: None,
            is_market: Some(true),
            trigger_is_market: Some(true),
        };
        let v = serde_json::to_value(&input).unwrap();
        assert_no_snake_case_keys(&v)?;
        let decoded: PlaceOrderInput = serde_json::from_value(v).unwrap();
        prop_assert_eq!(decoded.account_id, input.account_id);

        let ord = sample_order("cloid-p19", OrderStatus::Open, ts);
        let ov = serde_json::to_value(&ord).unwrap();
        assert_no_snake_case_keys(&ov)?;
        let _: OrderInfo = serde_json::from_value(ov).unwrap();

        let book = OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(price, qty)],
            asks: vec![PriceLevel(price + 1.0, qty)],
            ts,
        };
        let bv = serde_json::to_value(&book).unwrap();
        assert_no_snake_case_keys(&bv)?;
        let _: OrderBook = serde_json::from_value(bv).unwrap();

        let live = AccountLive {
            account_id: "acc-1".into(),
            adapter_id: "hyperliquid".into(),
            wallet_key: Some("0xabc".into()),
            status: "connected".into(),
            latency_ms: Some(42),
            equity_usd: 10_000.0,
            available_usd: Some(8_000.0),
            pnl_usd: Some(12.5),
            currency: "USDC".into(),
            positions: vec![LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty,
                entry_price: price,
                mark_price: price,
                unrealized_pnl: 0.0,
            }],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts,
        };
        let lv = serde_json::to_value(&live).unwrap();
        assert_no_snake_case_keys(&lv)?;
        let _: AccountLive = serde_json::from_value(lv).unwrap();

        let rank = CommonSymbolRank {
            base_symbol: "BTC".into(),
            symbol_a: "BTC".into(),
            symbol_b: "BTCUSDT".into(),
            spread_bps: 12.5,
            max_leverage_a: Some(40),
            max_leverage_b: Some(20),
            max_leverage: Some(20),
            price_a: Some(price),
            price_b: Some(price),
            volume_24h_usd: 1_000_000.0,
        };
        let rv = serde_json::to_value(&rank).unwrap();
        assert_no_snake_case_keys(&rv)?;
        let _: CommonSymbolRank = serde_json::from_value(rv).unwrap();
    }
}

// ---------------------------------------------------------------------------
// P20: BookState safety + Vault corruption never overwrites on-disk bytes
// ---------------------------------------------------------------------------
proptest! {
    #[test]
    fn p20_book_state_random_snapshots_and_deltas_never_panic(
        snap_bids in prop::collection::vec((prop::num::f64::ANY, prop::num::f64::ANY), 0..20),
        snap_asks in prop::collection::vec((prop::num::f64::ANY, prop::num::f64::ANY), 0..20),
        delta_bids in prop::collection::vec((prop::num::f64::ANY, prop::num::f64::ANY), 0..20),
        delta_asks in prop::collection::vec((prop::num::f64::ANY, prop::num::f64::ANY), 0..20),
    ) {
        let mut book = BookState::new();
        book.apply_snapshot(&snap_bids, &snap_asks);
        let _ = book.apply_delta(&delta_bids, &delta_asks, None, None);
        let out = book.to_book("hl", "BTC", 20, 1);

        for w in out.bids.windows(2) {
            prop_assert!(w[0].0 >= w[1].0, "bids must be descending");
        }
        for w in out.asks.windows(2) {
            prop_assert!(w[0].0 <= w[1].0, "asks must be ascending");
        }
        for lvl in out.bids.iter().chain(out.asks.iter()) {
            prop_assert!(lvl.0.is_finite() && lvl.0 > 0.0);
            prop_assert!(lvl.1.is_finite() && lvl.1 > 0.0);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    #[test]
    fn p20_vault_corruption_never_overwrites_file(
        tag in "[a-z0-9]{4,10}",
        flip_idx in 0usize..256,
        xor_mask in 1u8..=255
    ) {
        let paths = temp_paths(&format!("vault-{tag}"));
        {
            let store = VaultStore::open(&paths).expect("open");
            store
                .set(
                    "acc-1",
                    serde_json::json!({"wallet_address": "0x123", "secret": "0xabc"}),
                )
                .expect("set");
        }
        let mut raw = std::fs::read(&paths.vault_enc_path).expect("read enc");
        let idx = flip_idx % raw.len();
        raw[idx] ^= xor_mask;
        std::fs::write(&paths.vault_enc_path, &raw).expect("write corrupt");
        let hash_before = digest(&SHA256, &raw);

        prop_assert!(VaultStore::open(&paths).is_err());

        let raw_after = std::fs::read(&paths.vault_enc_path).expect("read after");
        let hash_after = digest(&SHA256, &raw_after);
        prop_assert_eq!(hash_before.as_ref(), hash_after.as_ref());

        let _ = std::fs::remove_dir_all(&paths.root);
    }
}

// ---------------------------------------------------------------------------
// Batch 1 P0 Regression Property Tests (C1, C2, C9)
// ---------------------------------------------------------------------------
fn arb_order_status() -> impl Strategy<Value = OrderStatus> {
    prop_oneof![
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
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// C1: Full 10x10 `OrderInfo::transition` matrix.
    /// `Submitted -> Expired` MUST succeed (IOC/reduce-only expiration), and
    /// every terminal status MUST reject transitions to any different status.
    #[test]
    fn p21_order_status_transition_full_matrix(
        from in arb_order_status(),
        to in arb_order_status(),
    ) {
        let mut info = OrderInfo {
            order_id: "oid-1".to_string(),
            client_order_id: "0x01".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "ioc".to_string(),
            status: from.clone(),
            price: Some(90000.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: 1000,
            updated_at: 1000,
        };
        let res = info.transition(to.clone(), 2000);
        if from == to {
            prop_assert!(res.is_ok());
        } else if from.is_terminal() {
            prop_assert!(res.is_err(), "terminal {from:?} must reject transition to {to:?}");
            prop_assert_eq!(info.status, from);
        } else if from == OrderStatus::Submitted && to == OrderStatus::Expired {
            prop_assert!(res.is_ok(), "C1: Submitted -> Expired must be allowed");
            prop_assert_eq!(info.status, OrderStatus::Expired);
        } else if to == OrderStatus::Unresolved {
            prop_assert!(res.is_ok());
            prop_assert_eq!(info.status, OrderStatus::Unresolved);
        }
    }

    /// C2: `SyncManager::apply_fill` must NEVER book an empty/invalid `side` as SELL;
    /// `"buy"` adds +qty and `"sell"` adds -qty.
    #[test]
    fn p22_sync_apply_fill_rejects_empty_or_invalid_side(
        qty in 0.01f64..100.0,
        price in 1.0f64..100_000.0,
        bad_side in prop_oneof![Just("".to_string()), Just("BUY".to_string()), Just("unknown".to_string()), "[a-z]{5,10}"],
    ) {
        prop_assume!(bad_side != "buy" && bad_side != "sell");
        let sync = crate::market::sync::SyncManager::new();
        sync.live_map().write().unwrap().insert(
            "acc-1".to_string(),
            AccountLive {
                account_id: "acc-1".to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: None,
                status: "connected".to_string(),
                latency_ms: None,
                equity_usd: 10_000.0,
                available_usd: Some(10_000.0),
                pnl_usd: Some(0.0),
                currency: "USDC".to_string(),
                positions: vec![],
                error: None,
                source: "ws".to_string(),
                degraded: false,
                ts: 1000,
            },
        );
        // Invalid/empty side must return None and leave positions untouched.
        prop_assert!(sync.apply_fill("acc-1", "BTC", &bad_side, qty, price).is_none());
        prop_assert!(sync.get_live("acc-1").unwrap().positions.is_empty());

        // Valid BUY must create a LONG position, never SHORT.
        let after_buy = sync.apply_fill("acc-1", "BTC", "buy", qty, price).unwrap();
        prop_assert_eq!(after_buy.positions.len(), 1);
        prop_assert_eq!(after_buy.positions[0].side.as_str(), "long");
        prop_assert!((after_buy.positions[0].qty - qty).abs() < 1e-9);
    }

    /// C9: `clear_stream_state` (nonce gap / unsubscribe) and `clear_exchange_state`
    /// (WS disconnect) immediately drop cached EventBus books AND primed timestamps,
    /// and subsequent `touch_alive_all` frames from other symbols NEVER re-prime them.
    #[test]
    fn p23_ws_disconnect_and_nonce_gap_clear_book_and_primed(
        sym_a in "[A-Z]{2,6}",
        sym_b in "[A-Z]{2,6}",
        bid in 10.0f64..1000.0,
    ) {
        prop_assume!(sym_a != sym_b);
        let bus = EventBus::new(64);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let rt = RealtimeEngine::new(bus.clone(), catalog, None);
        let key_a = ("lighter".to_string(), sym_a.clone());
        let key_b = ("lighter".to_string(), sym_b.clone());
        let mk_book = |sym: &str| OrderBook {
            adapter_id: "lighter".to_string(),
            symbol: sym.to_string(),
            bids: vec![PriceLevel(bid, 5.0)],
            asks: vec![PriceLevel(bid + 1.0, 5.0)],
            ts: crate::core::util::now_ms(),
        };
        rt.inject_book(&key_a, mk_book(&sym_a));
        rt.inject_book(&key_b, mk_book(&sym_b));
        prop_assert!(bus.get_book("lighter", &sym_a).is_some());
        prop_assert!(rt.last_update_at(&key_a).is_some());

        // Single-symbol nonce gap / unsubscribe clears only sym_a.
        rt.clear_stream_state(&key_a);
        prop_assert!(bus.get_book("lighter", &sym_a).is_none());
        prop_assert!(rt.last_update_at(&key_a).is_none());
        prop_assert!(bus.get_book("lighter", &sym_b).is_some());

        // Active traffic on sym_b must NEVER re-prime sym_a.
        let mut sub = HashSet::new();
        sub.insert(sym_a.clone());
        sub.insert(sym_b.clone());
        rt.touch_alive_all("lighter", &sub);
        prop_assert!(rt.last_update_at(&key_a).is_none());
        prop_assert!(bus.get_book("lighter", &sym_a).is_none());
        prop_assert!(rt.last_update_at(&key_b).is_some());

        // Full exchange WS disconnect clears sym_b too.
        rt.clear_exchange_state("lighter");
        prop_assert!(bus.get_book("lighter", &sym_b).is_none());
        prop_assert!(rt.last_update_at(&key_b).is_none());
    }

    /// H15: `core::util::f64_from` ALWAYS returns a finite number, rejecting
    /// `"NaN"`, `"-NaN"`, `"Infinity"`, `"-Infinity"`, `"inf"` as `0.0`.
    #[test]
    fn p24_f64_from_always_finite(
        raw in prop_oneof![
            Just(serde_json::json!("NaN")),
            Just(serde_json::json!("-NaN")),
            Just(serde_json::json!("Infinity")),
            Just(serde_json::json!("-Infinity")),
            Just(serde_json::json!("inf")),
            Just(serde_json::json!("-inf")),
            Just(serde_json::Value::Null),
            (-1e12f64..1e12f64).prop_map(|v| serde_json::json!(v)),
            (-1e12f64..1e12f64).prop_map(|v| serde_json::json!(v.to_string())),
        ],
    ) {
        let out = crate::core::util::f64_from(&raw);
        prop_assert!(out.is_finite(), "f64_from({raw:?}) returned non-finite {out}");
    }
}
