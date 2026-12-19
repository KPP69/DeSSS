//! Zero-dependency hot-path microbenchmarks for DeUn's core trading loop:
//! 1. L2 `BookState` incremental delta apply + top-of-book extraction
//! 2. `OrderStore` high-churn insert + bounded terminal eviction (<= 500)
//! 3. `spread::signal` multi-level depth-walk + Decimal alignment evaluation
//!
//! Run via: `cargo bench --locked --manifest-path src-tauri/Cargo.toml --bench hot_paths`

use std::hint::black_box;
use std::time::Instant;

use deun_lib::core::book::BookState;
use deun_lib::core::types::{OrderInfo, OrderStatus};
use deun_lib::store::orders::OrderStore;
use deun_lib::strategy::spread::signal::{
    evaluate_detailed, BookSnapshot, MarketSpec, SpreadState,
};
use deun_lib::strategy::SpreadParams;

fn report(name: &str, samples_ns: &mut [u128], total_ns: u128) {
    samples_ns.sort_unstable();
    let n = samples_ns.len();
    let p50 = samples_ns[n / 2];
    let p99 = samples_ns[(n * 99) / 100];
    let total_secs = (total_ns as f64) / 1e9;
    let ops_per_sec = if total_secs > 0.0 {
        (n as f64) / total_secs
    } else {
        0.0
    };
    println!(
        "[bench] {:<38} iters={:<6} total={:>7.2}ms  throughput={:>10.0} ops/s  p50={:>6}ns  p99={:>7}ns",
        name,
        n,
        (total_ns as f64) / 1e6,
        ops_per_sec,
        p50,
        p99,
    );
}

fn bench_order_book(iters: usize) {
    let mut book = BookState::new();
    let init_bids: Vec<(f64, f64)> = (0..40)
        .map(|k| (90_000.0 - (k as f64) * 0.5, 1.0 + (k as f64) * 0.1))
        .collect();
    let init_asks: Vec<(f64, f64)> = (0..40)
        .map(|k| (90_001.0 + (k as f64) * 0.5, 1.0 + (k as f64) * 0.1))
        .collect();
    book.apply_snapshot_with_nonce(Some(0), &init_bids, &init_asks).expect("bench init snapshot");

    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let prev = i as u64;
        let next = prev + 1;
        let offset = (i % 5) as f64;
        let bid_px = 90_000.0 - offset * 0.5;
        let ask_px = 90_001.0 + offset * 0.5;
        let qty = 1.0 + ((i % 7) as f64) * 0.25;

        let t0 = Instant::now();
        book.apply_delta(&[(bid_px, qty)], &[(ask_px, qty)], Some(prev), Some(next))
            .expect("contiguous non-crossed delta");
        let snap = book.to_book("hyperliquid", "BTC", 5, i as i64);
        black_box((
            snap.bids.first().map(|l| l.0),
            snap.asks.first().map(|l| l.0),
        ));
        samples.push(t0.elapsed().as_nanos());
    }
    let total_ns = suite_start.elapsed().as_nanos();
    let final_snap = book.to_book("hyperliquid", "BTC", 5, iters as i64);
    assert!(
        final_snap.bids[0].0 < final_snap.asks[0].0,
        "order book must remain uncrossed"
    );
    report("order_book_delta_and_bbo", &mut samples, total_ns);
}

fn make_terminal_order(i: usize) -> OrderInfo {
    let ts = 1_700_000_000_000 + i as i64;
    OrderInfo {
        order_id: format!("oid-{i}"),
        client_order_id: format!("cloid-{i}"),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-bench".to_string(),
        symbol: "BTC".to_string(),
        side: if i.is_multiple_of(2) { "buy" } else { "sell" }.to_string(),
        order_type: "ioc".to_string(),
        status: OrderStatus::Filled,
        price: Some(90_000.0),
        quantity: 0.05,
        filled_quantity: 0.05,
        remaining_quantity: 0.0,
        average_fill_price: Some(90_000.0),
        trigger_px: None,
        tpsl: None,
        error: None,
        origin: "strategy:bench".to_string(),
        created_at: ts,
        updated_at: ts,
        reduce_only: false,
        is_position_tpsl: false,
    }
}

fn bench_order_store(iters: usize) {
    let store = OrderStore::new();
    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let info = make_terminal_order(i);
        let t0 = Instant::now();
        store.insert(info);
        samples.push(t0.elapsed().as_nanos());
    }
    let total_ns = suite_start.elapsed().as_nanos();

    let terminal_count = store
        .list()
        .into_iter()
        .filter(|o| o.status.is_terminal())
        .count();
    assert!(
        terminal_count <= 500,
        "OrderStore terminal count must remain <= 500 after churn, got {terminal_count}"
    );
    report("order_store_churn_and_eviction", &mut samples, total_ns);
}

fn bench_spread_signal(iters: usize) {
    let now_ms = 1_700_000_000_000i64;
    let book_a = BookSnapshot {
        bids: vec![
            (91_000.0, 0.02),
            (90_995.0, 0.05),
            (90_990.0, 0.25),
            (90_980.0, 0.50),
            (90_950.0, 1.00),
        ],
        asks: vec![
            (91_010.0, 0.05),
            (91_015.0, 0.10),
            (91_020.0, 0.25),
            (91_030.0, 0.50),
            (91_050.0, 1.00),
        ],
        last_update_ms: now_ms,
    };
    let book_b = BookSnapshot {
        bids: vec![
            (89_990.0, 0.05),
            (89_985.0, 0.10),
            (89_980.0, 0.25),
            (89_970.0, 0.50),
            (89_950.0, 1.00),
        ],
        asks: vec![
            (90_000.0, 0.03),
            (90_005.0, 0.05),
            (90_010.0, 0.25),
            (90_020.0, 0.50),
            (90_050.0, 1.00),
        ],
        last_update_ms: now_ms,
    };
    let spec_a = MarketSpec {
        tick_size: 0.5,
        step_size: 0.001,
        min_notional: Some(10.0),
    };
    let spec_b = MarketSpec {
        tick_size: 0.5,
        step_size: 0.001,
        min_notional: Some(10.0),
    };
    let params = SpreadParams {
        midline_bps: 0.0,
        upper_bps: 10.0,
        lower_bps: 10.0,
        persist_sec: 0.0,
        take_fraction: 0.5,
        fee_bps_a: 2.0,
        fee_bps_b: 2.0,
        margin_per_leg_usd: 1_000.0,
        leverage_a: 5.0,
        leverage_b: 5.0,
        order_slice_frac: 0.5,
        max_consecutive_failures: 3,
        inventory_scale_bps: 5.0,
        inventory_floor_frac: 0.0,
        leg_slippage_bps: 20.0,
        hedge_slippage_bps: 20.0,
        cooldown_sec: 10.0,
        max_price_diff_bps: 500.0,
        auto_pool_size: 200,
        auto_min_upper_bps: 4.0,
        auto_min_lower_bps: 4.0,
        close_only: false,
    };

    let mut state = SpreadState::default();
    let mut samples = Vec::with_capacity(iters);
    let mut fired = 0usize;
    let suite_start = Instant::now();
    for _ in 0..iters {
        let t0 = Instant::now();
        let res = evaluate_detailed(
            black_box(&book_a),
            black_box(&book_b),
            &spec_a,
            &spec_b,
            &params,
            &mut state,
            0.0,
            now_ms,
        );
        if res.is_some() {
            fired += 1;
        }
        black_box(res);
        samples.push(t0.elapsed().as_nanos());
    }
    let total_ns = suite_start.elapsed().as_nanos();
    assert_eq!(
        fired, iters,
        "expected every spread signal evaluation to fire"
    );
    report("spread_signal_evaluate_detailed", &mut samples, total_ns);
}

fn main() {
    bench_order_book(10_000);
    bench_order_store(5_000);
    bench_spread_signal(10_000);
}
