//! Instant spread (kind "spread_instant"): cross-venue arbitrage that
//! captures the spread at once, instead of waiting for mean reversion.
//! leg_a is the maker leg (post-only), leg_b the market leg (hedged
//! with IOC). A signal fires when the top-of-book edge, net of both
//! legs' fees, exceeds `enter_bps`; the maker executor then buys the
//! cheap leg and sells the dear one (or the reverse). A rejected maker
//! order or a no-fill cancel abandons the signal — it never degrades
//! to a market order.

use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::core::precision::to_decimal;

use crate::strategy::guard::BookSnapshot;

fn default_enter_bps() -> f64 {
    10.0
}

fn default_fee_bps() -> f64 {
    3.0
}

fn default_fill_timeout_ms() -> f64 {
    1500.0
}

fn default_slippage_bps() -> f64 {
    50.0
}

fn default_hedge_slippage_bps() -> f64 {
    20.0
}

/// Instant-spread parameters. `size_base` / `max_position_base` are
/// in base units and must be >= 0 (0 = auto-derived from margin * leverage);
/// the rest carry defaults when the frontend omits them.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct InstantParams {
    #[serde(default)]
    pub size_base: f64,
    #[serde(default)]
    pub max_position_base: f64,
    #[serde(default = "default_enter_bps")]
    pub enter_bps: f64,
    #[serde(default = "default_fee_bps")]
    pub fee_maker_bps: f64,
    #[serde(default = "default_fee_bps")]
    pub fee_taker_bps: f64,
    #[serde(default = "default_fill_timeout_ms")]
    pub fill_timeout_ms: f64,
    #[serde(default = "default_slippage_bps")]
    pub slippage_bps: f64,
    /// Optional asymmetric Long threshold (bps); when `Some(v)` with `v > 0`, overrides `enter_bps`.
    #[serde(default)]
    pub long_threshold_bps: Option<f64>,
    /// Optional asymmetric Short threshold (bps); when `Some(v)` with `v > 0`, overrides `enter_bps`.
    #[serde(default)]
    pub short_threshold_bps: Option<f64>,
    /// Minimum seconds between filled rounds (0 = no cooldown).
    #[serde(default)]
    pub cooldown_sec: f64,
    /// Hedge IOC / rescue slippage protection (bps, default 20).
    #[serde(default = "default_hedge_slippage_bps")]
    pub hedge_slippage_bps: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InstantDir {
    /// Buy the maker leg (post-only at its best bid), sell the market leg.
    Long,
    /// Sell the maker leg (post-only at its best ask), buy the market leg.
    Short,
}

/// Full instant-spread evaluation result including the volume-weighted
/// post-fee net edge (bps) across the hedge-leg depth needed for `size_base`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct InstantEvalDetail {
    pub dir: InstantDir,
    pub maker_price: f64,
    pub exec_net_bps: f64,
}

/// The signal, in bps net of fees, computed on the maker price
/// (not the same-side best bid/ask): long buys at ask − tick, short
/// sells at bid + tick — one tick inside the counterparty price, so
/// the order stays post-only. `mid` is the average of the two legs'
/// mid-prices. Long is checked first, then short. Returns the
/// direction and the maker price to place at.
pub fn evaluate(
    maker: &BookSnapshot,
    market: &BookSnapshot,
    tick: f64,
    p: &InstantParams,
) -> Option<(InstantDir, f64)> {
    evaluate_with_size(maker, market, tick, p, p.size_base)
}

/// Evaluate an instant maker-hedge opportunity using the actual order size
/// `effective_size_base` (derived from `margin_per_leg_usd * leverage / px`
/// when `p.size_base == 0.0`) so depth checks are never bypassed (N8).
fn vwap_hedge(levels: &[(f64, f64)], target: f64, fallback: f64) -> f64 {
    if !(target > 0.0 && target.is_finite()) {
        return fallback;
    }
    let mut rem = target;
    let mut notional = 0.0;
    let mut filled = 0.0;
    for &(px, q) in levels {
        if rem <= 0.0 {
            break;
        }
        let take = rem.min(q.max(0.0));
        if take > 0.0 {
            notional += take * px;
            filled += take;
            rem -= take;
        }
    }
    if filled > 0.0 {
        notional / filled
    } else {
        fallback
    }
}

pub fn evaluate_with_size(
    maker: &BookSnapshot,
    market: &BookSnapshot,
    tick: f64,
    p: &InstantParams,
    effective_size_base: f64,
) -> Option<(InstantDir, f64)> {
    evaluate_with_size_detailed(maker, market, tick, p, effective_size_base)
        .map(|d| (d.dir, d.maker_price))
}

pub fn evaluate_with_size_detailed(
    maker: &BookSnapshot,
    market: &BookSnapshot,
    tick: f64,
    p: &InstantParams,
    effective_size_base: f64,
) -> Option<InstantEvalDetail> {
    let min_depth = if effective_size_base > 0.0 {
        effective_size_base
    } else {
        p.size_base
    };
    if !(tick > 0.0 && tick.is_finite()) {
        return None;
    }
    let maker_bid = maker.best_bid()?;
    let maker_ask = maker.best_ask()?;
    let market_bid = market.best_bid()?;
    let market_ask = market.best_ask()?;
    let mid = ((maker_bid + maker_ask) / 2.0 + (market_bid + market_ask) / 2.0) / 2.0;
    if !mid.is_finite() || mid <= 0.0 {
        return None;
    }
    let fees = p.fee_maker_bps + p.fee_taker_bps;
    let long_thresh = p
        .long_threshold_bps
        .filter(|v| *v > 0.0)
        .unwrap_or(p.enter_bps);
    let short_thresh = p
        .short_threshold_bps
        .filter(|v| *v > 0.0)
        .unwrap_or(p.enter_bps);
    let tick_dec = to_decimal(tick);
    let long_px = (to_decimal(maker_ask) - tick_dec).to_f64()?;
    if long_px > 0.0 {
        let long_edge = (market_bid - long_px) / mid * 10_000.0 - fees;
        if long_edge > long_thresh {
            let crossable: f64 = market
                .bids
                .iter()
                .take_while(|&&(px, _)| (px - long_px) / mid * 10_000.0 - fees > long_thresh)
                .map(|&(_, q)| q)
                .sum();
            if min_depth <= 0.0 || crossable >= min_depth {
                let hedge_vwap = vwap_hedge(&market.bids, min_depth, market_bid);
                let exec_net_bps = (hedge_vwap - long_px) / mid * 10_000.0 - fees;
                return Some(InstantEvalDetail {
                    dir: InstantDir::Long,
                    maker_price: long_px,
                    exec_net_bps,
                });
            }
        }
    }
    let short_px = (to_decimal(maker_bid) + tick_dec).to_f64()?;
    if short_px > 0.0 {
        let short_edge = (short_px - market_ask) / mid * 10_000.0 - fees;
        if short_edge > short_thresh {
            let crossable: f64 = market
                .asks
                .iter()
                .take_while(|&&(px, _)| (short_px - px) / mid * 10_000.0 - fees > short_thresh)
                .map(|&(_, q)| q)
                .sum();
            if min_depth <= 0.0 || crossable >= min_depth {
                let hedge_vwap = vwap_hedge(&market.asks, min_depth, market_ask);
                let exec_net_bps = (short_px - hedge_vwap) / mid * 10_000.0 - fees;
                return Some(InstantEvalDetail {
                    dir: InstantDir::Short,
                    maker_price: short_px,
                    exec_net_bps,
                });
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn book(bid: f64, ask: f64) -> BookSnapshot {
        BookSnapshot {
            bids: vec![(bid, 10.0)],
            asks: vec![(ask, 10.0)],
            last_update_ms: 0,
        }
    }

    fn params() -> InstantParams {
        InstantParams {
            size_base: 0.05,
            max_position_base: 0.2,
            enter_bps: 10.0,
            fee_maker_bps: 3.0,
            fee_taker_bps: 3.0,
            fill_timeout_ms: 1500.0,
            slippage_bps: 50.0,
            long_threshold_bps: None,
            short_threshold_bps: None,
            cooldown_sec: 0.0,
            hedge_slippage_bps: 20.0,
        }
    }

    /// Boundary, computed on the maker price (ask − tick for long).
    /// Both books share mid 10000, tick 1: long edge is the gap
    /// between the market bid and the maker price (9999), minus 6
    /// fees. Gap 16 is exactly 10 net (no fire, strict `>`); gap 17
    /// is 11 (fires). The old same-side formula would give 44 here
    /// and fire — the maker price is what keeps it honest.
    #[test]
    fn signal_boundary_long() {
        let p = params();
        let maker = book(9965.0, 10000.0);
        assert_eq!(evaluate(&maker, &book(10015.0, 10020.0), 1.0, &p), None);
        assert_eq!(
            evaluate(&maker, &book(10016.0, 10019.0), 1.0, &p),
            Some((InstantDir::Long, 9999.0))
        );
    }

    /// Boundary, computed on the maker price (bid + tick for short):
    /// short edge is the gap between the maker price (9996) and the
    /// market ask, minus 6 fees. Gap 16 is exactly 10 net (no fire);
    /// gap 17 is 11 (fires short, long stays negative).
    #[test]
    fn signal_boundary_short() {
        let p = params();
        let maker = book(9995.0, 10050.0);
        assert_eq!(evaluate(&maker, &book(9975.0, 9980.0), 1.0, &p), None);
        assert_eq!(
            evaluate(&maker, &book(9976.0, 9979.0), 1.0, &p),
            Some((InstantDir::Short, 9996.0))
        );
    }

    #[test]
    fn signal_long_checked_before_short() {
        // Both edges fire: long wins (checked first). Maker price for
        // long is ask − tick = 10009.
        let p = params();
        let maker = book(10000.0, 10010.0);
        assert_eq!(
            evaluate(&maker, &book(10200.0, 9800.0), 1.0, &p),
            Some((InstantDir::Long, 10009.0))
        );
    }

    #[test]
    fn signal_no_edge_no_fire() {
        let p = params();
        let maker = book(10000.0, 10010.0);
        assert_eq!(evaluate(&maker, &book(10005.0, 10015.0), 1.0, &p), None);
    }

    #[test]
    fn decimal_tick_avoids_float_drift_and_rejects_zero_tick() {
        use crate::core::precision::is_aligned;
        let p = params();
        // 0.1 + 0.2 in f64 is 0.30000000000000004, which would fail Decimal is_aligned.
        let maker = book(0.2, 0.4);
        let market = book(0.2, 0.25);
        let res = evaluate(&maker, &market, 0.1, &p);
        let (dir, px) = res.expect("short signal should fire");
        assert_eq!(dir, InstantDir::Short);
        assert!(
            is_aligned(to_decimal(px), to_decimal(0.1)),
            "maker price {px} must stay tick-aligned"
        );
        // Zero / negative / NaN tick returns None.
        assert_eq!(evaluate(&maker, &market, 0.0, &p), None);
        assert_eq!(evaluate(&maker, &market, -0.1, &p), None);
        assert_eq!(evaluate(&maker, &market, f64::NAN, &p), None);
    }

    #[test]
    fn insufficient_hedge_depth_blocks_signal() {
        let p = params(); // size_base = 0.05
        let maker = book(9965.0, 10000.0);
        // Market bid clears enter_bps, but depth is only 0.02 < 0.05.
        let thin_market = BookSnapshot {
            bids: vec![(10020.0, 0.02), (9990.0, 10.0)],
            asks: vec![(10025.0, 10.0)],
            last_update_ms: 0,
        };
        assert_eq!(evaluate(&maker, &thin_market, 1.0, &p), None);
    }

    #[test]
    fn asymmetric_long_and_short_thresholds_override_enter_bps() {
        let mut p = params();
        p.enter_bps = 10.0;
        p.long_threshold_bps = Some(20.0);
        p.short_threshold_bps = Some(5.0);
        // Long edge is 11 bps (> enter_bps 10, but <= long_threshold_bps 20) -> blocked!
        let maker = book(9965.0, 10000.0);
        assert_eq!(evaluate(&maker, &book(10016.0, 10019.0), 1.0, &p), None);
        // Short edge is 6 bps (< enter_bps 10, but > short_threshold_bps 5) -> fires!
        let maker_s = book(9995.0, 10050.0);
        assert_eq!(
            evaluate(&maker_s, &book(9980.0, 9984.0), 1.0, &p),
            Some((InstantDir::Short, 9996.0))
        );
    }

    #[test]
    fn evaluate_with_size_detailed_computes_vwap_hedge_net_bps() {
        let mut p = params();
        p.size_base = 2.0;
        p.enter_bps = 10.0;
        p.fee_maker_bps = 0.0;
        p.fee_taker_bps = 0.0;
        // Maker ask=10000, tick=1 -> long_px = 9999.
        // Market bids: 1.0 @ 10029 (+30 bps) + 1.0 @ 10019 (+20 bps) -> VWAP = 10024 (~25 bps).
        let maker = book(9990.0, 10000.0);
        let market = BookSnapshot {
            bids: vec![(10029.0, 1.0), (10019.0, 1.0)],
            asks: vec![(10035.0, 2.0)],
            last_update_ms: 0,
        };
        let detail = evaluate_with_size_detailed(&maker, &market, 1.0, &p, 2.0)
            .expect("should fire with 2.0 depth");
        assert_eq!(detail.dir, InstantDir::Long);
        assert!(
            detail.exec_net_bps > 24.0 && detail.exec_net_bps < 26.0,
            "VWAP hedge net bps should be ~25, got {}",
            detail.exec_net_bps
        );
    }
}
