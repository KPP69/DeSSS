//! Shared pre-trade readiness gate for both `spread` and `spread_instant`.
//!
//! Ensures streams are subscribed, both books and position snapshots are
//! fresh, both accounts are connected and non-degraded, catalog specs exist,
//! and no in-flight or fresh-unresolved strategy order is pending.

use crate::core::types::{AccountLive, OrderBook, OrderStatus};
use crate::execution::ExecDeps;

use super::spread::MarketSpec;
use super::{LegRef, StrategyInstance};

/// A book older than this is stale for the runner.
pub const BOOK_STALE_MS: i64 = 5_000;
/// A position snapshot older than this is stale (account WS heartbeat is 1s).
pub const POSITION_STALE_MS: i64 = 3_000;
/// Fresh Unresolved orders younger than this block new strategy fires.
pub const UNRESOLVED_GATE_MS: i64 = 60_000;

/// Verified inputs for one strategy evaluation round.
pub struct ReadyContext {
    pub book_a: OrderBook,
    pub book_b: OrderBook,
    pub live_a: AccountLive,
    pub live_b: AccountLive,
    pub spec_a: MarketSpec,
    pub spec_b: MarketSpec,
}

/// Outcome of the shared readiness check.
pub enum ReadyResult {
    Ready(ReadyContext),
    RecordOnly {
        book_a: OrderBook,
        book_b: OrderBook,
    },
    Skip(String),
}

pub fn find_book(books: &[OrderBook], leg: &LegRef) -> Option<OrderBook> {
    books
        .iter()
        .find(|b| b.adapter_id == leg.exchange_id && b.symbol == leg.symbol)
        .cloned()
}

pub fn live_of(exec: &ExecDeps, account_id: &str) -> Option<AccountLive> {
    exec.sync
        .live_states()
        .into_iter()
        .find(|s| s.account_id == account_id)
}

/// Signed net position of one symbol in a live snapshot (long +, short -).
pub fn net_qty(live: &AccountLive, symbol: &str) -> f64 {
    live.positions
        .iter()
        .find(|p| p.symbol == symbol)
        .map(|p| if p.side == "short" { -p.qty } else { p.qty })
        .unwrap_or(0.0)
}

pub fn spec_for(exec: &ExecDeps, leg: &LegRef) -> Option<MarketSpec> {
    let row = exec
        .catalog
        .search(&leg.symbol, std::slice::from_ref(&leg.exchange_id))
        .into_iter()
        .find(|r| r.symbol == leg.symbol)?;
    MarketSpec::from_row(&row)
}

/// True while this instance has a non-terminal, non-trigger order in flight.
pub fn has_inflight_order(exec: &ExecDeps, inst_id: &str) -> bool {
    let origin = format!("strategy:{inst_id}");
    exec.orders.list().iter().any(|o| {
        o.origin == origin
            && o.trigger_px.is_none()
            && matches!(
                o.status,
                OrderStatus::Pending
                    | OrderStatus::Submitted
                    | OrderStatus::Open
                    | OrderStatus::PartiallyFilled
            )
    })
}

/// First Unresolved strategy order younger than 60s, with its age in seconds.
pub fn fresh_unresolved(exec: &ExecDeps, inst_id: &str, now: i64) -> Option<(String, u64)> {
    let origin = format!("strategy:{inst_id}");
    exec.orders.list().iter().find_map(|o| {
        let age = now - o.updated_at;
        (o.origin == origin && o.status == OrderStatus::Unresolved && age < UNRESOLVED_GATE_MS)
            .then(|| (o.client_order_id.clone(), (age.max(0) / 1000) as u64))
    })
}

/// Unified readiness gate used by both `spread` and `spread_instant`.
/// When `last_trade_ts` is `Some(ts)`, both books must have a strictly
/// newer timestamp (`book.ts > ts`) to prevent double-firing on the
/// same pre-trade book frame.
pub fn check_ready(
    exec: &ExecDeps,
    inst: &StrategyInstance,
    now: i64,
    last_trade_ts: Option<i64>,
) -> ReadyResult {
    let books = exec.bus.snapshot_books();
    let owner = format!("strategy:{}", inst.id);
    let mut missing = Vec::new();
    for leg in [&inst.leg_a, &inst.leg_b] {
        let fresh = find_book(&books, leg).map(|b| now - b.ts <= BOOK_STALE_MS);
        if fresh != Some(true) {
            missing.push((leg.exchange_id.clone(), leg.symbol.clone()));
        }
    }
    if !missing.is_empty() {
        exec.streams.ensure_wanted_for(&owner, missing);
    }
    let Some(book_a) = find_book(&books, &inst.leg_a) else {
        return ReadyResult::Skip("A 腿盘口尚未就绪".to_string());
    };
    let Some(book_b) = find_book(&books, &inst.leg_b) else {
        return ReadyResult::Skip("B 腿盘口尚未就绪".to_string());
    };
    if now - book_a.ts > BOOK_STALE_MS {
        return ReadyResult::Skip("A 腿盘口陈旧".to_string());
    }
    if now - book_b.ts > BOOK_STALE_MS {
        return ReadyResult::Skip("B 腿盘口陈旧".to_string());
    }
    if inst.record_only {
        return ReadyResult::RecordOnly { book_a, book_b };
    }
    if let Some(ts) = last_trade_ts {
        if book_a.ts <= ts || book_b.ts <= ts {
            return ReadyResult::Skip("等待成交后的新盘口帧".to_string());
        }
    }

    let Some(live_a) = live_of(exec, &inst.leg_a.account_id) else {
        return ReadyResult::Skip("无法获取 A 腿可用保证金，请确认账户已连接".to_string());
    };
    let Some(live_b) = live_of(exec, &inst.leg_b.account_id) else {
        return ReadyResult::Skip("无法获取 B 腿可用保证金，请确认账户已连接".to_string());
    };
    if live_a.status != "connected" {
        return ReadyResult::Skip(format!("A 腿账户状态 {}", live_a.status));
    }
    if live_b.status != "connected" {
        return ReadyResult::Skip(format!("B 腿账户状态 {}", live_b.status));
    }
    if live_a.degraded {
        return ReadyResult::Skip("A 腿账户数据降级，不开新仓".to_string());
    }
    if live_b.degraded {
        return ReadyResult::Skip("B 腿账户数据降级，不开新仓".to_string());
    }
    if now - live_a.ts > POSITION_STALE_MS {
        return ReadyResult::Skip("A 腿持仓快照陈旧".to_string());
    }
    if now - live_b.ts > POSITION_STALE_MS {
        return ReadyResult::Skip("B 腿持仓快照陈旧".to_string());
    }

    let Some(spec_a) = spec_for(exec, &inst.leg_a) else {
        return ReadyResult::Skip("A 腿品种不在目录中".to_string());
    };
    let Some(spec_b) = spec_for(exec, &inst.leg_b) else {
        return ReadyResult::Skip("B 腿品种不在目录中".to_string());
    };

    if has_inflight_order(exec, &inst.id) {
        return ReadyResult::Skip("有在途策略单，等待成交或撤销".to_string());
    }
    if let Some((cloid, age)) = fresh_unresolved(exec, &inst.id, now) {
        return ReadyResult::Skip(format!("等待未确认订单 {cloid}（已 {age} 秒）"));
    }

    ReadyResult::Ready(ReadyContext {
        book_a,
        book_b,
        live_a,
        live_b,
        spec_a,
        spec_b,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::core::market::Instrument;
    use crate::core::types::PriceLevel;
    use crate::core::util::now_ms;
    use crate::data_engine::realtime::RealtimeEngine;
    use crate::market::catalog::MarketCatalog;
    use crate::market::sync::SyncManager;
    use crate::store::orders::OrderStore;
    use crate::strategy::testkit::{self, FakeStrategyAdapter};
    use std::sync::Arc;

    fn setup(now: i64) -> (ExecDeps, StrategyInstance) {
        let (db, _dir) = testkit::temp_db();
        let sync = Arc::new(SyncManager::new());
        let fake_a = Arc::new(FakeStrategyAdapter::new("hyperliquid"));
        let fake_b = Arc::new(FakeStrategyAdapter::new("entropy"));
        for (id, ex, fake) in [
            ("acc-a", "hyperliquid", fake_a),
            ("acc-b", "entropy", fake_b),
        ] {
            db.insert_account(&testkit::account_row(id, ex)).unwrap();
            sync.insert(id.to_string(), fake);
            db.replace_instruments(
                ex,
                &[Instrument {
                    exchange_id: ex.to_string(),
                    symbol: if ex == "hyperliquid" {
                        "BTC".into()
                    } else {
                        "io:BTC".into()
                    },
                    tick_size: Some(1.0),
                    step_size: Some(0.001),
                    min_notional: Some(10.0),
                    max_leverage: Some(40.0),
                    funding_interval_h: Some(1.0),
                    settlement_currency: "USDC".into(),
                    market_id: None,
                    status: "trading".into(),
                    updated_at: now,
                }],
            )
            .unwrap();
        }
        let saved =
            crate::strategy::save_strategy(&db, &sync, testkit::instant_input()).unwrap();
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        {
            let map = sync.live_map();
            let mut m = map.write().unwrap();
            for (id, ex) in [("acc-a", "hyperliquid"), ("acc-b", "entropy")] {
                m.insert(
                    id.to_string(),
                    AccountLive {
                        account_id: id.to_string(),
                        adapter_id: ex.to_string(),
                        wallet_key: None,
                        status: "connected".into(),
                        latency_ms: Some(50),
                        equity_usd: 10_000.0,
                        available_usd: Some(10_000.0),
                        pnl_usd: Some(0.0),
                        currency: "USDC".into(),
                        positions: vec![],
                        source: "ws".into(),
                        degraded: false,
                        error: None,
                        ts: now,
                    },
                );
            }
        }
        for (ex, sym) in [("hyperliquid", "BTC"), ("entropy", "io:BTC")] {
            streams.inject_book(
                &(ex.to_string(), sym.to_string()),
                OrderBook {
                    adapter_id: ex.to_string(),
                    symbol: sym.to_string(),
                    bids: vec![PriceLevel(90000.0, 1.0)],
                    asks: vec![PriceLevel(90010.0, 1.0)],
                    ts: now,
                },
            );
        }
        let exec = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync,
            streams,
            catalog,
            bus,
        };
        (exec, saved.instance)
    }

    #[test]
    fn check_ready_blocks_degraded_and_stale_position_and_record_only() {
        let now = now_ms();
        let (exec, mut inst) = setup(now);
        assert!(matches!(
            check_ready(&exec, &inst, now, None),
            ReadyResult::Ready(_)
        ));
        // Anti-stale-book-after-trade gate: book.ts == last_trade_ts must skip.
        assert!(matches!(
            check_ready(&exec, &inst, now, Some(now)),
            ReadyResult::Skip(_)
        ));
        assert!(matches!(
            check_ready(&exec, &inst, now, Some(now - 1)),
            ReadyResult::Ready(_)
        ));

        // Degraded leg skips.
        exec.sync.live_map().write().unwrap().get_mut("acc-a").unwrap().degraded = true;
        assert!(matches!(
            check_ready(&exec, &inst, now, None),
            ReadyResult::Skip(_)
        ));
        exec.sync.live_map().write().unwrap().get_mut("acc-a").unwrap().degraded = false;

        // Stale position (>3s) skips.
        assert!(matches!(
            check_ready(&exec, &inst, now + POSITION_STALE_MS + 1, None),
            ReadyResult::Skip(_)
        ));

        // Record-only returns RecordOnly even if position is degraded.
        inst.record_only = true;
        assert!(matches!(
            check_ready(&exec, &inst, now, None),
            ReadyResult::RecordOnly { .. }
        ));
    }
}
