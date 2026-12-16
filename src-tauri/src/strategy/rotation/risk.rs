//! Pure order-book VWAP, round-trip cost, liquidation distance, and safe sizing.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::core::precision::{align_down, align_up, lcm_decimal, to_decimal};
use crate::core::types::{LivePosition, OrderBook};

use super::{HedgeDirection, RotationParams};

const QTY_EPS: f64 = 1e-12;

/// Mid price of an order book. Returns `None` if top-of-book is missing,
/// non-finite, non-positive, or crossed (`best_bid >= best_ask`).
pub fn book_mid_px(book: &OrderBook) -> Option<f64> {
    let bid = book.bids.first()?.0;
    let ask = book.asks.first()?.0;
    if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || ask <= bid {
        return None;
    }
    let mid = (bid + ask) * 0.5;
    if mid.is_finite() && mid > 0.0 {
        Some(mid)
    } else {
        None
    }
}

/// Volume-weighted average execution price for filling `qty` on `side` (`"buy"` | `"sell"`).
///
/// Hard invariants:
/// - Crossed or invalid top-of-book returns `None`.
/// - Non-finite or non-positive level price or negative size returns `None`.
/// - Insufficient order-book depth (`total_size < qty`) MUST return `None`
///   and NEVER fall back to L1.
pub fn book_vwap_for_qty(book: &OrderBook, side: &str, qty: f64) -> Option<f64> {
    if !qty.is_finite() || qty <= 0.0 {
        return None;
    }
    book_mid_px(book)?;
    let levels = match side {
        "buy" => &book.asks,
        "sell" => &book.bids,
        _ => return None,
    };
    let qty_eps = (qty * 1e-9).clamp(1e-15, QTY_EPS);
    let mut remaining = qty;
    let mut total_notional = 0.0;
    for lvl in levels {
        let px = lvl.0;
        let sz = lvl.1;
        if !px.is_finite() || px <= 0.0 || !sz.is_finite() || sz < 0.0 {
            return None;
        }
        if sz == 0.0 {
            continue;
        }
        let take = remaining.min(sz);
        total_notional += take * px;
        remaining -= take;
        if remaining <= qty_eps {
            break;
        }
    }
    if remaining > qty_eps {
        return None;
    }
    let vwap = total_notional / qty;
    if vwap.is_finite() && vwap > 0.0 {
        Some(vwap)
    } else {
        None
    }
}

fn slippage_vs_mid_bps(vwap: f64, mid: f64, side: &str) -> Option<f64> {
    let bps = match side {
        "buy" => (vwap - mid) / mid * 10_000.0,
        "sell" => (mid - vwap) / mid * 10_000.0,
        _ => return None,
    };
    if bps.is_finite() {
        Some(bps)
    } else {
        None
    }
}

/// Round-trip taker cost in bps: entry VWAP slippage (A + B) + reverse exit
/// VWAP slippage (A + B) + `2 * (fee_bps_a + fee_bps_b)`.
///
/// Returns `None` if either book is invalid, crossed, or lacks depth for `qty`.
pub fn round_trip_cost_bps(
    book_a: &OrderBook,
    book_b: &OrderBook,
    direction: HedgeDirection,
    qty: f64,
    fee_bps_a: f64,
    fee_bps_b: f64,
) -> Option<f64> {
    if !fee_bps_a.is_finite() || !fee_bps_b.is_finite() {
        return None;
    }
    let mid_a = book_mid_px(book_a)?;
    let mid_b = book_mid_px(book_b)?;
    let (entry_a, entry_b) = direction.leg_sides();
    let (exit_a, exit_b) = direction.close_sides();

    let vwap_entry_a = book_vwap_for_qty(book_a, entry_a, qty)?;
    let vwap_entry_b = book_vwap_for_qty(book_b, entry_b, qty)?;
    let vwap_exit_a = book_vwap_for_qty(book_a, exit_a, qty)?;
    let vwap_exit_b = book_vwap_for_qty(book_b, exit_b, qty)?;

    let slip_entry_a = slippage_vs_mid_bps(vwap_entry_a, mid_a, entry_a)?;
    let slip_entry_b = slippage_vs_mid_bps(vwap_entry_b, mid_b, entry_b)?;
    let slip_exit_a = slippage_vs_mid_bps(vwap_exit_a, mid_a, exit_a)?;
    let slip_exit_b = slippage_vs_mid_bps(vwap_exit_b, mid_b, exit_b)?;

    let total = slip_entry_a
        + slip_entry_b
        + slip_exit_a
        + slip_exit_b
        + 2.0 * (fee_bps_a + fee_bps_b);
    if total.is_finite() {
        Some(total)
    } else {
        None
    }
}

/// Resolve an effective maintenance margin fraction (`mmf`), preferring the
/// venue-reported value and falling back conservatively to `1 / (2 * max_lev)`.
pub fn resolve_mmf(mmf: Option<f64>, max_leverage: Option<f64>) -> Option<f64> {
    if let Some(m) = mmf {
        if m.is_finite() && m > 0.0 && m < 1.0 {
            return Some(m);
        }
    }
    if let Some(lev) = max_leverage {
        if lev.is_finite() && lev > 0.5 {
            let est = 1.0 / (2.0 * lev);
            if est.is_finite() && est > 0.0 && est < 1.0 {
                return Some(est);
            }
        }
    }
    None
}

/// Liquidation distance (%) for a live position.
///
/// Prefers `pos.liquidation_px` (validating long `< mark` and short `> mark`).
/// When absent and the position is cross-margin (`is_isolated != Some(true)`),
/// falls back to `cross_liquidation_distance * 100.0` (note: `< 1x` leverage
/// produces `>= 100.0%`, which is valid and never `None`).
pub fn position_liq_distance_pct(
    pos: &LivePosition,
    account_equity: Option<f64>,
    mmf: Option<f64>,
    max_leverage: Option<f64>,
    other_cross_notional: f64,
    other_cross_mm: f64,
) -> Option<f64> {
    if !pos.mark_price.is_finite()
        || pos.mark_price <= 0.0
        || !pos.qty.is_finite()
        || pos.qty <= 0.0
    {
        return None;
    }
    let is_long = pos.side.eq_ignore_ascii_case("long") || pos.side.eq_ignore_ascii_case("buy");
    let is_short = pos.side.eq_ignore_ascii_case("short") || pos.side.eq_ignore_ascii_case("sell");
    if !is_long && !is_short {
        return None;
    }

    if let Some(liq) = pos.liquidation_px {
        if liq.is_finite() && liq > 0.0 {
            if is_long {
                if liq >= pos.mark_price {
                    return Some(0.0);
                }
                let pct = (pos.mark_price - liq) / pos.mark_price * 100.0;
                if pct.is_finite() {
                    return Some(pct);
                }
            } else if is_short {
                if liq <= pos.mark_price {
                    return Some(0.0);
                }
                let pct = (liq - pos.mark_price) / pos.mark_price * 100.0;
                if pct.is_finite() {
                    return Some(pct);
                }
            }
        }
    }

    if pos.is_isolated == Some(true) {
        return None;
    }
    let equity = account_equity?;
    let eff_mmf = resolve_mmf(mmf, max_leverage)?;
    let pos_notional = pos.qty * pos.mark_price;
    crate::venues::arcus::cross_liquidation_distance(
        equity,
        pos_notional,
        eff_mmf,
        other_cross_notional,
        other_cross_mm,
    )
    .map(|x| x * 100.0)
}

/// Pre-entry projected worst-case cross-margin liquidation distance (%).
pub fn projected_liq_distance_pct(
    equity: f64,
    target_notional: f64,
    mmf: Option<f64>,
    max_leverage: Option<f64>,
    other_cross_notional: f64,
    other_cross_mm: f64,
) -> Option<f64> {
    let eff_mmf = resolve_mmf(mmf, max_leverage)?;
    crate::venues::arcus::cross_liquidation_distance(
        equity,
        target_notional,
        eff_mmf,
        other_cross_notional,
        other_cross_mm,
    )
    .map(|x| x * 100.0)
}

/// Inputs required to compute a safe, depth-feasible two-leg order size.
pub struct SizingInput<'a> {
    pub book_a: &'a OrderBook,
    pub book_b: &'a OrderBook,
    pub direction: HedgeDirection,
    pub step_a: f64,
    pub step_b: f64,
    pub min_notional_a: f64,
    pub min_notional_b: f64,
    pub equity_a: f64,
    pub equity_b: f64,
    pub mmf_a: Option<f64>,
    pub mmf_b: Option<f64>,
    pub max_lev_a: f64,
    pub max_lev_b: f64,
    pub other_cross_notional_a: f64,
    pub other_cross_mm_a: f64,
    pub other_cross_notional_b: f64,
    pub other_cross_mm_b: f64,
    pub params: &'a RotationParams,
}

/// Verified sizing plan that satisfies common-step precision, min notional,
/// round-trip cost ceiling, and liquidation distance floor on both legs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SizedPlan {
    pub qty: f64,
    pub common_step: f64,
    pub notional_usd: f64,
    pub round_trip_cost_bps: f64,
    pub liq_distance_a_pct: f64,
    pub liq_distance_b_pct: f64,
    pub min_liq_distance_pct: f64,
    pub effective_leverage: f64,
}

/// Compute the largest `common_step`-aligned quantity in `[min_qty, qty_max]`
/// that simultaneously passes `min_notional`, `max_round_trip_cost_bps`, and
/// `min_liq_distance_pct` on both legs (using up to 16 binary-search rounds).
pub fn size_for_safety_and_depth(input: &SizingInput<'_>) -> Option<SizedPlan> {
    if !input.max_lev_a.is_finite()
        || input.max_lev_a <= 0.0
        || !input.max_lev_b.is_finite()
        || input.max_lev_b <= 0.0
        || !input.params.margin_per_leg_usd.is_finite()
        || input.params.margin_per_leg_usd <= 0.0
    {
        return None;
    }

    let mid_a = book_mid_px(input.book_a)?;
    let mid_b = book_mid_px(input.book_b)?;
    let ref_px = (mid_a + mid_b) * 0.5;
    if !ref_px.is_finite() || ref_px <= 0.0 {
        return None;
    }

    let step_a_dec = to_decimal(input.step_a);
    let step_b_dec = to_decimal(input.step_b);
    let common_step_dec = lcm_decimal(step_a_dec, step_b_dec)?;
    let common_step = common_step_dec.to_f64()?;
    if !common_step.is_finite() || common_step <= 0.0 {
        return None;
    }

    let lev_a = if input.params.leverage_a > 0.0 && input.params.leverage_a.is_finite() {
        input.params.leverage_a.min(input.max_lev_a)
    } else {
        input.max_lev_a
    };
    let lev_b = if input.params.leverage_b > 0.0 && input.params.leverage_b.is_finite() {
        input.params.leverage_b.min(input.max_lev_b)
    } else {
        input.max_lev_b
    };
    let eff_lev = lev_a.min(lev_b);
    if !eff_lev.is_finite() || eff_lev <= 0.0 {
        return None;
    }

    let max_notional = input.params.margin_per_leg_usd * eff_lev;
    if !max_notional.is_finite() || max_notional <= 0.0 {
        return None;
    }
    let qty_max_dec = align_down(to_decimal(max_notional / ref_px), common_step_dec);

    let min_not_a = if input.min_notional_a.is_finite() {
        input.min_notional_a.max(0.0)
    } else {
        0.0
    };
    let min_not_b = if input.min_notional_b.is_finite() {
        input.min_notional_b.max(0.0)
    } else {
        0.0
    };
    let min_qty_raw = (min_not_a / mid_a).max(min_not_b / mid_b);
    let min_qty_dec = if min_qty_raw > 0.0 && min_qty_raw.is_finite() {
        align_up(to_decimal(min_qty_raw), common_step_dec).max(common_step_dec)
    } else {
        common_step_dec
    };

    if qty_max_dec < min_qty_dec {
        return None;
    }

    let eval_qty = |q_dec: Decimal| -> Option<SizedPlan> {
        let q = q_dec.to_f64()?;
        if !q.is_finite() || q <= 0.0 {
            return None;
        }
        let not_a = q * mid_a;
        let not_b = q * mid_b;
        if not_a + 1e-9 < min_not_a || not_b + 1e-9 < min_not_b {
            return None;
        }
        let rtc = round_trip_cost_bps(
            input.book_a,
            input.book_b,
            input.direction,
            q,
            input.params.fee_bps_a,
            input.params.fee_bps_b,
        )?;
        if rtc > input.params.max_round_trip_cost_bps {
            return None;
        }
        let liq_a = projected_liq_distance_pct(
            input.equity_a,
            not_a,
            input.mmf_a,
            Some(input.max_lev_a),
            input.other_cross_notional_a,
            input.other_cross_mm_a,
        )?;
        let liq_b = projected_liq_distance_pct(
            input.equity_b,
            not_b,
            input.mmf_b,
            Some(input.max_lev_b),
            input.other_cross_notional_b,
            input.other_cross_mm_b,
        )?;
        let min_liq = liq_a.min(liq_b);
        if min_liq < input.params.min_liq_distance_pct {
            return None;
        }
        Some(SizedPlan {
            qty: q,
            common_step,
            notional_usd: q * ref_px,
            round_trip_cost_bps: rtc,
            liq_distance_a_pct: liq_a,
            liq_distance_b_pct: liq_b,
            min_liq_distance_pct: min_liq,
            effective_leverage: eff_lev,
        })
    };

    if let Some(plan) = eval_qty(qty_max_dec) {
        return Some(plan);
    }

    let mut best = eval_qty(min_qty_dec)?;
    let lo_steps = (min_qty_dec.checked_div(common_step_dec)?)
        .floor()
        .to_u128()?;
    let hi_steps = (qty_max_dec.checked_div(common_step_dec)?)
        .floor()
        .to_u128()?;

    let mut lo = lo_steps;
    let mut hi = hi_steps;
    for _ in 0..64 {
        if hi <= lo + 1 {
            break;
        }
        let mid = lo + (hi - lo) / 2;
        let Some(mid_dec) = Decimal::from(mid).checked_mul(common_step_dec) else {
            break;
        };
        if let Some(plan) = eval_qty(mid_dec) {
            lo = mid;
            best = plan;
        } else {
            hi = mid;
        }
    }

    Some(best)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::precision::is_aligned;
    use crate::core::types::PriceLevel;
    use proptest::prelude::*;

    fn mk_book(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> OrderBook {
        OrderBook {
            adapter_id: "test".to_string(),
            symbol: "BTC".to_string(),
            bids: bids.iter().map(|&(p, s)| PriceLevel(p, s)).collect(),
            asks: asks.iter().map(|&(p, s)| PriceLevel(p, s)).collect(),
            ts: 1_000,
        }
    }

    #[test]
    fn vwap_insufficient_depth_and_crossed_book_return_none() {
        let shallow = mk_book(&[(99.9, 1.0), (99.8, 1.0)], &[(100.1, 1.0), (100.2, 1.0)]);
        assert!(book_vwap_for_qty(&shallow, "buy", 2.0).is_some());
        // Depth is only 2.0 -> asking for 2.5 MUST return None (never L1).
        assert!(book_vwap_for_qty(&shallow, "buy", 2.5).is_none());
        assert!(book_vwap_for_qty(&shallow, "sell", 2.5).is_none());

        // Crossed book -> None.
        let crossed = mk_book(&[(100.5, 5.0)], &[(100.0, 5.0)]);
        assert!(book_mid_px(&crossed).is_none());
        assert!(book_vwap_for_qty(&crossed, "buy", 1.0).is_none());
    }

    #[test]
    fn sub_1x_leverage_returns_over_100_pct_not_none() {
        // Equity $2000, notional $1000 (< 1x leverage), mmf 5% -> x > 1.0 -> > 100%.
        let dist = projected_liq_distance_pct(2000.0, 1000.0, Some(0.05), None, 0.0, 0.0)
            .expect("valid >100% distance");
        assert!(dist >= 100.0);

        let pos = LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty: 0.01,
            entry_price: 100_000.0,
            mark_price: 100_000.0,
            unrealized_pnl: 0.0,
            liquidation_px: None,
            margin_used_usd: Some(500.0),
            is_isolated: Some(false),
        };
        let pos_dist =
            position_liq_distance_pct(&pos, Some(2000.0), Some(0.05), None, 0.0, 0.0)
                .expect("valid cross fallback");
        assert!(pos_dist >= 100.0);
    }

    #[test]
    fn sizing_binary_search_finds_safe_step_aligned_qty() {
        // Tight top-of-book for small size, wider deeper levels that breach cost ceiling.
        let book_a = mk_book(
            &[(99.99, 5.0), (99.50, 50.0)],
            &[(100.01, 5.0), (100.50, 50.0)],
        );
        let book_b = mk_book(
            &[(99.99, 5.0), (99.50, 50.0)],
            &[(100.01, 5.0), (100.50, 50.0)],
        );
        let params = RotationParams {
            margin_per_leg_usd: 500.0,
            leverage_a: 5.0,
            leverage_b: 5.0,
            max_round_trip_cost_bps: 5.0,
            min_liq_distance_pct: 5.0,
            ..Default::default()
        };

        let plan = size_for_safety_and_depth(&SizingInput {
            book_a: &book_a,
            book_b: &book_b,
            direction: HedgeDirection::LongAShortB,
            step_a: 0.2,
            step_b: 0.5,
            min_notional_a: 10.0,
            min_notional_b: 10.0,
            equity_a: 1000.0,
            equity_b: 1000.0,
            mmf_a: Some(0.05),
            mmf_b: Some(0.05),
            max_lev_a: 10.0,
            max_lev_b: 10.0,
            other_cross_notional_a: 0.0,
            other_cross_mm_a: 0.0,
            other_cross_notional_b: 0.0,
            other_cross_mm_b: 0.0,
            params: &params,
        })
        .expect("sized plan");

        // lcm(0.2, 0.5) == 1.0
        assert!((plan.common_step - 1.0).abs() < 1e-12);
        assert!(is_aligned(
            to_decimal(plan.qty),
            to_decimal(plan.common_step)
        ));
        assert!(plan.round_trip_cost_bps <= params.max_round_trip_cost_bps);
        assert!(plan.min_liq_distance_pct >= params.min_liq_distance_pct);
        assert!((plan.qty - 5.0).abs() < 1e-9);
    }

    proptest! {
        #[test]
        fn prop_vwap_monotonic_with_qty(
            mid in 10.0f64..10000.0f64,
            s1 in 1.0f64..20.0f64,
            s2 in 1.0f64..20.0f64,
            s3 in 1.0f64..20.0f64,
            q1_frac in 0.05f64..0.5f64,
            q2_frac in 0.51f64..0.99f64,
        ) {
            let total = s1 + s2 + s3;
            let book = mk_book(
                &[
                    (mid * 0.999, s1),
                    (mid * 0.997, s2),
                    (mid * 0.994, s3),
                ],
                &[
                    (mid * 1.001, s1),
                    (mid * 1.003, s2),
                    (mid * 1.006, s3),
                ],
            );
            let q1 = total * q1_frac;
            let q2 = total * q2_frac;
            let buy1 = book_vwap_for_qty(&book, "buy", q1).expect("buy1");
            let buy2 = book_vwap_for_qty(&book, "buy", q2).expect("buy2");
            let sell1 = book_vwap_for_qty(&book, "sell", q1).expect("sell1");
            let sell2 = book_vwap_for_qty(&book, "sell", q2).expect("sell2");

            prop_assert!(buy2 + 1e-9 >= buy1);
            prop_assert!(sell2 <= sell1 + 1e-9);
            prop_assert!(book_vwap_for_qty(&book, "buy", total * 1.05).is_none());
        }
    }

    #[test]
    fn breached_liq_distance_returns_zero_and_tiny_qty_requires_depth() {
        let breached_long = LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 1.0,
            entry_price: 100.0,
            mark_price: 90.0,
            unrealized_pnl: -10.0,
            liquidation_px: Some(92.0),
            margin_used_usd: Some(5.0),
            is_isolated: Some(true),
        };
        assert_eq!(
            position_liq_distance_pct(&breached_long, Some(1000.0), Some(0.02), Some(20.0), 0.0, 0.0),
            Some(0.0)
        );
        let breached_short = LivePosition {
            side: "short".into(),
            liquidation_px: Some(88.0),
            ..breached_long
        };
        assert_eq!(
            position_liq_distance_pct(&breached_short, Some(1000.0), Some(0.02), Some(20.0), 0.0, 0.0),
            Some(0.0)
        );
        // Tiny qty below 1e-12 must still require non-zero book depth.
        let empty_asks = mk_book(&[(99.0, 1.0)], &[(101.0, 0.0)]);
        assert!(book_vwap_for_qty(&empty_asks, "buy", 1e-13).is_none());
    }
}
