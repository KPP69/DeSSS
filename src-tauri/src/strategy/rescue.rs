//! Orphan-leg rescue: flatten an unmatched fill excess on one leg
//! with a reduce-only IOC order priced aggressively off the latest
//! live order book (never stale pre-execution snapshots).

use crate::core::types::{OrderBook, OrderInfo};
use crate::execution::{self, ExecDeps, PlaceIntent};

use super::guard::find_book;
use super::LegRef;

/// Aggressive IOC slippage buffer for orphan rescue (20 bps).
pub const RESCUE_SLIPPAGE_BPS: f64 = 20.0;

/// Compute the aggressive crossing price for a rescue order:
/// - Buying to close a short crosses the ask (`ask * (1 + bps)`).
/// - Selling to close a long crosses the bid (`bid * (1 - bps)`).
pub fn aggressive_rescue_price(
    book: Option<&OrderBook>,
    rescue_side: &str,
    fallback_px: f64,
    slippage_bps: f64,
) -> f64 {
    let slip = slippage_bps / 10_000.0;
    if rescue_side == "buy" {
        let base = book
            .and_then(|b| b.asks.first().map(|l| l.0))
            .unwrap_or(fallback_px);
        base * (1.0 + slip)
    } else {
        let base = book
            .and_then(|b| b.bids.first().map(|l| l.0))
            .unwrap_or(fallback_px);
        base * (1.0 - slip)
    }
}

/// Flatten `excess` on `leg` (opposite of `original_side`) using a
/// reduce-only IOC priced from the freshest live book snapshot.
pub async fn rescue_orphan(
    exec: &ExecDeps,
    leg: &LegRef,
    original_side: &str,
    excess: f64,
    fallback_px: f64,
    origin: &str,
) -> Result<OrderInfo, String> {
    let rescue_side = if original_side == "sell" {
        "buy"
    } else {
        "sell"
    };
    let latest_books = exec.bus.snapshot_books();
    let latest_book = find_book(&latest_books, leg);
    let price = aggressive_rescue_price(
        latest_book.as_ref(),
        rescue_side,
        fallback_px,
        RESCUE_SLIPPAGE_BPS,
    );
    execution::place_order(
        exec,
        PlaceIntent {
            account_id: leg.account_id.clone(),
            symbol: leg.symbol.clone(),
            side: rescue_side.to_string(),
            order_type: "ioc".to_string(),
            quantity: excess,
            price,
            reduce_only: true,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            origin: origin.to_string(),
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::PriceLevel;

    #[test]
    fn rescue_price_crosses_correct_side_with_slippage() {
        let book = OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(90000.0, 1.0)],
            asks: vec![PriceLevel(90010.0, 1.0)],
            ts: 1000,
        };
        // Buying to close a short crosses the ask (+20 bps).
        let buy_px = aggressive_rescue_price(Some(&book), "buy", 89000.0, 20.0);
        assert!((buy_px - 90010.0 * 1.002).abs() < 1e-9, "{buy_px}");
        // Selling to close a long crosses the bid (-20 bps).
        let sell_px = aggressive_rescue_price(Some(&book), "sell", 91000.0, 20.0);
        assert!((sell_px - 90000.0 * 0.998).abs() < 1e-9, "{sell_px}");
    }
}
