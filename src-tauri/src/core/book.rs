//! Pure in-memory order-book state machine shared by the real adapters.
//!
//! No I/O, no timers — every transition is a pure function, so the
//! continuity rules are covered by unit tests here instead of against a
//! live exchange.
//!
//! - Hyperliquid `l2Book` frames carry the full book: use `apply_snapshot`.
//! - Lighter `order_book` frames are incremental: use `apply_delta`, which
//!   validates continuity with `begin_nonce` only. Lighter's `offset` is
//!   explicitly NOT a continuity counter (the docs say it is server-scoped
//!   and may jump), so it is never used as a gap signal.

use crate::core::types::{OrderBook, PriceLevel};

/// Maximum price levels retained per side to prevent unbounded stale-level buildup.
const MAX_BOOK_LEVELS: usize = 200;

/// One side of the book, kept sorted best-first after every mutation.
#[derive(Clone, Debug, Default)]
struct Side {
    /// (price, qty), sorted best-first (bids desc, asks asc).
    levels: Vec<(f64, f64)>,
    desc: bool,
}

impl Side {
    fn new(desc: bool) -> Self {
        Self {
            levels: Vec::new(),
            desc,
        }
    }

    fn replace(&mut self, levels: &[(f64, f64)]) {
        self.levels.clear();
        self.levels.extend(
            levels
                .iter()
                .copied()
                .filter(|&(p, q)| p.is_finite() && p > 0.0 && q.is_finite() && q > 0.0),
        );
        // Fast-path: exchange L2 snapshots normally arrive pre-sorted; skip
        // O(N log N) sort when already in best-first order.
        let already_sorted = if self.desc {
            self.levels
                .windows(2)
                .all(|w| w[0].0.total_cmp(&w[1].0).is_ge())
        } else {
            self.levels
                .windows(2)
                .all(|w| w[0].0.total_cmp(&w[1].0).is_le())
        };
        if !already_sorted {
            self.sort();
        }
        if self.levels.len() > MAX_BOOK_LEVELS {
            self.levels.truncate(MAX_BOOK_LEVELS);
        }
    }

    fn apply(&mut self, levels: &[(f64, f64)]) {
        // Maintain sorted order incrementally via binary search (O(log N)
        // lookup, zero full-book re-sort on Lighter deltas).
        for &(px, qty) in levels {
            if !px.is_finite() || px <= 0.0 || !qty.is_finite() || qty < 0.0 {
                continue;
            }
            let res = if self.desc {
                self.levels.binary_search_by(|(p, _)| px.total_cmp(p))
            } else {
                self.levels.binary_search_by(|(p, _)| p.total_cmp(&px))
            };
            match res {
                Ok(pos) => {
                    if qty == 0.0 {
                        self.levels.remove(pos);
                    } else {
                        self.levels[pos].1 = qty;
                    }
                }
                Err(pos) => {
                    if qty > 0.0 {
                        self.levels.insert(pos, (px, qty));
                    }
                }
            }
        }
        if self.levels.len() > MAX_BOOK_LEVELS {
            self.levels.truncate(MAX_BOOK_LEVELS);
        }
    }

    fn sort(&mut self) {
        if self.desc {
            self.levels.sort_by(|a, b| b.0.total_cmp(&a.0));
        } else {
            self.levels.sort_by(|a, b| a.0.total_cmp(&b.0));
        }
    }

    fn top(&self, depth: usize) -> Vec<PriceLevel> {
        self.levels
            .iter()
            .take(depth)
            .map(|&(p, q)| PriceLevel(p, q))
            .collect()
    }
}

/// Synchronization state of a local order book (N2): deltas arriving before
/// the initial snapshot or after `clear()` are discarded instead of creating
/// a fake single-level book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyncState {
    AwaitingSnapshot,
    Synced { last_nonce: Option<u64> },
}

/// Local order book for one market.
#[derive(Clone, Debug)]
pub struct BookState {
    bids: Side,
    asks: Side,
    sync: SyncState,
}

impl Default for BookState {
    fn default() -> Self {
        Self::new()
    }
}

impl BookState {
    pub fn new() -> Self {
        Self {
            bids: Side::new(true),
            asks: Side::new(false),
            sync: SyncState::AwaitingSnapshot,
        }
    }

    pub fn clear(&mut self) {
        self.bids.levels.clear();
        self.asks.levels.clear();
        self.sync = SyncState::AwaitingSnapshot;
    }

    pub fn is_synced(&self) -> bool {
        matches!(self.sync, SyncState::Synced { .. })
    }

    pub fn is_empty(&self) -> bool {
        self.bids.levels.is_empty() && self.asks.levels.is_empty()
    }

    /// Full-book frame (Hyperliquid l2Book): replace both sides.
    pub fn apply_snapshot(&mut self, bids: &[(f64, f64)], asks: &[(f64, f64)]) {
        self.bids.replace(bids);
        self.asks.replace(asks);
        self.sync = SyncState::Synced { last_nonce: None };
    }

    /// Incremental frame (Lighter order_book). Continuity is checked with
    /// `begin_nonce` (must equal previous frame's `nonce`) AND post-update
    /// book integrity (`best_bid < best_ask`). While `AwaitingSnapshot`, deltas
    /// are silently discarded without mutating the book. A nonce mismatch or
    /// crossed book while synced returns `Err(BookGap)` so the caller clears
    /// and resubscribes for a fresh snapshot.
    pub fn apply_delta(
        &mut self,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
        begin_nonce: Option<u64>,
        nonce: Option<u64>,
    ) -> Result<(), BookGap> {
        let last_nonce = match self.sync {
            SyncState::AwaitingSnapshot => return Ok(()),
            SyncState::Synced { last_nonce } => last_nonce,
        };
        if let (Some(begin), Some(prev)) = (begin_nonce, last_nonce) {
            if begin != prev {
                return Err(BookGap::NonceGap {
                    expected: prev,
                    got: begin,
                });
            }
        }
        self.bids.apply(bids);
        self.asks.apply(asks);
        if nonce.is_some() {
            self.sync = SyncState::Synced { last_nonce: nonce };
        }
        if let (Some(&(best_bid, _)), Some(&(best_ask, _))) =
            (self.bids.levels.first(), self.asks.levels.first())
        {
            if best_bid >= best_ask {
                return Err(BookGap::Crossed { best_bid, best_ask });
            }
        }
        Ok(())
    }

    /// Snapshot frame with a nonce (Lighter resync): replace both sides
    /// and record the nonce as the new baseline.
    pub fn apply_snapshot_with_nonce(
        &mut self,
        nonce: Option<u64>,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
    ) {
        self.bids.replace(bids);
        self.asks.replace(asks);
        self.sync = SyncState::Synced { last_nonce: nonce };
    }

    pub fn to_book(&self, adapter_id: &str, symbol: &str, depth: usize, ts: i64) -> OrderBook {
        OrderBook {
            adapter_id: adapter_id.to_string(),
            symbol: symbol.to_string(),
            bids: self.bids.top(depth),
            asks: self.asks.top(depth),
            ts,
        }
    }
}

/// Incremental order-book integrity failure: either `begin_nonce` skipped
/// past the previous frame's `nonce`, or a stale level caused `best_bid >= best_ask`.
#[derive(Clone, Debug, PartialEq)]
pub enum BookGap {
    NonceGap { expected: u64, got: u64 },
    Crossed { best_bid: f64, best_ask: f64 },
}

impl std::fmt::Display for BookGap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BookGap::NonceGap { expected, got } => write!(
                f,
                "order book nonce gap: expected begin_nonce == {}, got {}",
                expected, got
            ),
            BookGap::Crossed { best_bid, best_ask } => write!(
                f,
                "order book crossed: best_bid {} >= best_ask {}",
                best_bid, best_ask
            ),
        }
    }
}

impl std::error::Error for BookGap {}

#[cfg(test)]
mod tests {
    use super::*;

    fn state() -> BookState {
        BookState::new()
    }

    #[test]
    fn snapshot_sorts_best_first() {
        let mut b = state();
        b.apply_snapshot(&[(100.0, 1.0), (99.5, 2.0)], &[(101.0, 1.0), (100.5, 3.0)]);
        let book = b.to_book("hl", "BTC", 10, 0);
        assert_eq!(book.bids[0].0, 100.0);
        assert_eq!(book.asks[0].0, 100.5);
    }

    #[test]
    fn delta_upserts_and_removes_zero_qty() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[(101.0, 1.0)]);
        b.apply_delta(
            &[(100.0, 0.0), (99.0, 5.0)],
            &[(101.0, 2.0)],
            Some(10),
            Some(12),
        )
        .expect("delta");
        let book = b.to_book("li", "BTC-USDC", 10, 0);
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].0, 99.0);
        assert_eq!(book.asks[0].1, 2.0);
    }

    #[test]
    fn delta_rejects_nonce_gap() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[], &[]);
        assert!(b.apply_delta(&[], &[], Some(9), Some(11)).is_err());
        assert!(b.apply_delta(&[], &[], Some(10), Some(11)).is_ok());
        // After the accepted frame the baseline is its nonce (11).
        assert!(b.apply_delta(&[], &[], Some(10), Some(12)).is_err());
        assert!(b.apply_delta(&[], &[], Some(11), Some(12)).is_ok());
    }

    #[test]
    fn clear_resets_nonce_baseline() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[]);
        b.clear();
        assert!(b.is_empty());
        assert!(b
            .apply_delta(&[(100.0, 1.0)], &[], Some(5), Some(6))
            .is_ok());
    }

    #[test]
    fn filters_non_finite_and_non_positive_levels() {
        let mut b = state();
        b.apply_snapshot(
            &[
                (f64::NAN, 1.0),
                (f64::INFINITY, 1.0),
                (-10.0, 1.0),
                (100.0, 0.0),
                (100.0, -2.0),
                (99.0, 2.5),
            ],
            &[(101.0, f64::NAN), (102.0, 1.5)],
        );
        let book = b.to_book("hl", "BTC", 10, 0);
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.bids[0].0, 99.0);
        assert_eq!(book.asks.len(), 1);
        assert_eq!(book.asks[0].0, 102.0);

        // Delta ignores NaN / negative qty, removes on qty == 0.0.
        b.apply_delta(
            &[(f64::NAN, 1.0), (99.0, -1.0), (99.0, 0.0)],
            &[(103.0, f64::INFINITY)],
            None,
            None,
        )
        .expect("delta");
        let book2 = b.to_book("hl", "BTC", 10, 0);
        assert!(book2.bids.is_empty());
        assert_eq!(book2.asks.len(), 1);
    }

    #[test]
    fn delta_detects_crossed_book_even_when_nonce_is_contiguous() {
        let mut b = state();
        b.apply_snapshot_with_nonce(Some(10), &[(100.0, 1.0)], &[(101.0, 1.0)]);
        // Server pushes a lower ask (99.5) without deleting stale bid (100.0).
        let err = b
            .apply_delta(&[], &[(99.5, 2.0)], Some(10), Some(11))
            .expect_err("crossed book must trigger resync");
        assert_eq!(
            err,
            BookGap::Crossed {
                best_bid: 100.0,
                best_ask: 99.5
            }
        );
    }
}
