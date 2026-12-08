//! Low-level read-only helpers for strategy modules.
//!
//! Each strategy (`spread`, `instant`) owns its own independent readiness gate,
//! auto-pool, signal, execution, and exposure policy so editing one strategy
//! can never affect another.

use std::sync::Arc;

use crate::core::market::MarketInfo;
use crate::core::types::{AccountLive, OrderBook};
use crate::execution::ExecDeps;

use super::LegRef;

/// One side of the book the evaluator reads: levels best-first plus
/// the receipt time of the last frame.
#[derive(Clone, Debug)]
pub struct BookSnapshot {
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
    pub last_update_ms: i64,
}

impl BookSnapshot {
    pub fn from_order_book(book: &OrderBook) -> Self {
        Self::from_order_book_with_ts(book, book.ts)
    }

    pub fn from_order_book_with_ts(book: &OrderBook, last_update_ms: i64) -> Self {
        Self {
            bids: book.bids.iter().map(|l| (l.0, l.1)).collect(),
            asks: book.asks.iter().map(|l| (l.0, l.1)).collect(),
            last_update_ms,
        }
    }

    pub fn best_bid(&self) -> Option<f64> {
        self.bids.first().map(|l| l.0)
    }

    pub fn best_ask(&self) -> Option<f64> {
        self.asks.first().map(|l| l.0)
    }

    pub fn mid(&self) -> Option<f64> {
        match (self.best_bid(), self.best_ask()) {
            (Some(b), Some(a)) if b > 0.0 && a > 0.0 => Some(0.5 * (b + a)),
            (Some(b), None) if b > 0.0 => Some(b),
            (None, Some(a)) if a > 0.0 => Some(a),
            _ => None,
        }
    }
}

/// Static contract facts the evaluator needs, from the catalog row.
/// `None` when the row has no usable step — without a step the
/// quantity cannot be aligned, so the runner skips the round.
#[derive(Clone, Debug)]
pub struct MarketSpec {
    pub tick_size: f64,
    pub step_size: f64,
    pub min_notional: Option<f64>,
}

impl MarketSpec {
    pub fn from_row(row: &MarketInfo) -> Option<Self> {
        let step = row.step_size.filter(|s| *s > 0.0)?;
        Some(Self {
            tick_size: row.tick_size.unwrap_or(0.0),
            step_size: step,
            min_notional: row.min_notional,
        })
    }
}

/// A book older than this (when connection has no heartbeat) is stale (10s).
pub const BOOK_STALE_MS: i64 = 10_000;
/// Fresh Unresolved orders younger than this block new strategy fires.
pub const UNRESOLVED_GATE_MS: i64 = 60_000;

/// Effective freshness timestamp `max(book.ts, stream.last_update_at)` so
/// quiet-venue heartbeats stay preserved inside `BookSnapshot`.
pub fn effective_book_ts(exec: &ExecDeps, leg: &LegRef, book: &OrderBook) -> i64 {
    exec.streams
        .last_update_at(&(leg.exchange_id.clone(), leg.symbol.clone()))
        .map(|alive| book.ts.max(alive))
        .unwrap_or(book.ts)
}

/// Freshness check for one leg using `max(book.ts, stream.alive_ts)`.
pub fn book_is_fresh(exec: &ExecDeps, leg: &LegRef, book: &OrderBook, now: i64) -> bool {
    now - effective_book_ts(exec, leg, book) <= BOOK_STALE_MS
}

/// Verified inputs for one strategy evaluation round.
pub struct ReadyContext {
    pub book_a: Arc<OrderBook>,
    pub book_b: Arc<OrderBook>,
    pub live_a: AccountLive,
    pub live_b: AccountLive,
    pub spec_a: MarketSpec,
    pub spec_b: MarketSpec,
}

/// Outcome of a strategy's independent readiness check.
pub enum ReadyResult {
    Ready(Box<ReadyContext>),
    RecordOnly {
        book_a: Arc<OrderBook>,
        book_b: Arc<OrderBook>,
    },
    Skip(String),
}

pub fn find_book(exec: &ExecDeps, leg: &LegRef) -> Option<Arc<OrderBook>> {
    exec.bus.get_book(&leg.exchange_id, &leg.symbol)
}

pub fn live_of(exec: &ExecDeps, account_id: &str) -> Option<AccountLive> {
    exec.sync.get_live(account_id)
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
    let ins = exec.catalog.get_exact(&leg.exchange_id, &leg.symbol)?;
    let step = ins.step_size.filter(|s| *s > 0.0)?;
    Some(MarketSpec {
        tick_size: ins.tick_size.unwrap_or(0.0),
        step_size: step,
        min_notional: ins.min_notional,
    })
}

/// True while this instance has a non-terminal, non-trigger order in flight (O(1) scan).
pub fn has_inflight_order(exec: &ExecDeps, inst_id: &str) -> bool {
    let origin = format!("strategy:{inst_id}");
    exec.orders.has_active_for_origin(&origin)
}

/// First Unresolved strategy order younger than 60s, with its age in seconds.
pub fn fresh_unresolved(exec: &ExecDeps, inst_id: &str, now: i64) -> Option<(String, u64)> {
    let origin = format!("strategy:{inst_id}");
    exec.orders
        .fresh_unresolved_for_origin(&origin, now, UNRESOLVED_GATE_MS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::util::now_ms;
    use crate::strategy::{instant, spread, testkit, StrategyInstance};

    fn setup(now: i64) -> (ExecDeps, StrategyInstance) {
        let env = testkit::pair_env(now, testkit::instant_input());
        (env.exec, env.instance)
    }

    #[test]
    fn independent_engines_block_degraded_cold_start_and_allow_connected_live() {
        let now = now_ms();
        let (exec, mut inst) = setup(now);

        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Ready(_)
        ));
        assert!(matches!(
            instant::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Ready(_)
        ));

        // Even 8s after last live.ts, connected + !degraded + ts > 0 stays Ready
        // (no redundant 5s position staleness gate in strategy layer).
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now + 8_000, None),
            ReadyResult::Ready(_)
        ));

        inst.record_only = true;
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::RecordOnly { .. }
        ));
        inst.record_only = false;

        // Cold-start (ts == 0, no initial authoritative REST sync yet) must skip.
        {
            let map = exec.sync.live_map();
            map.write().unwrap().get_mut(&inst.leg_a.account_id).unwrap().ts = 0;
        }
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Skip(_)
        ));
        assert!(matches!(
            instant::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Skip(_)
        ));

        // Degraded channel (NaN) must skip.
        {
            let map = exec.sync.live_map();
            let mut m = map.write().unwrap();
            let l = m.get_mut(&inst.leg_a.account_id).unwrap();
            l.ts = now;
            l.degraded = true;
        }
        assert!(matches!(
            spread::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Skip(_)
        ));
        assert!(matches!(
            instant::engine::check_ready(&exec, &inst, now, None),
            ReadyResult::Skip(_)
        ));
    }
}
