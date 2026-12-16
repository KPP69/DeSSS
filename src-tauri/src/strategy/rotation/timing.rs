//! Pure basis calculation, entry timing evaluation, and dynamic take-profit.

use serde::{Deserialize, Serialize};

use super::{HedgeDirection, RotationParams};

const MIN_HISTORY_MINUTES_FOR_BASIS_WAIT: f64 = 30.0;

/// Relative basis between venue A and venue B in bps:
/// `(mid_a - mid_b) / ((mid_a + mid_b) / 2) * 10_000`.
pub fn basis_bps(mid_a: f64, mid_b: f64) -> Option<f64> {
    if !mid_a.is_finite() || !mid_b.is_finite() || mid_a <= 0.0 || mid_b <= 0.0 {
        return None;
    }
    let avg = (mid_a + mid_b) * 0.5;
    if !avg.is_finite() || avg <= 0.0 {
        return None;
    }
    let bps = (mid_a - mid_b) / avg * 10_000.0;
    if bps.is_finite() {
        Some(bps)
    } else {
        None
    }
}

/// Direction-signed basis advantage relative to the 4h mean (in bps).
///
/// - `LongAShortB` prefers venue A cheaper than usual (`mean_4h_bps - smooth_60s_bps`).
/// - `ShortALongB` prefers venue A pricier than usual (`smooth_60s_bps - mean_4h_bps`).
pub fn direction_favor_bps(
    direction: HedgeDirection,
    smooth_60s_bps: f64,
    mean_4h_bps: f64,
) -> f64 {
    match direction {
        HedgeDirection::LongAShortB => mean_4h_bps - smooth_60s_bps,
        HedgeDirection::ShortALongB => smooth_60s_bps - mean_4h_bps,
    }
}

/// Decision returned by `evaluate_entry_timing`.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TimingDecision {
    /// Less than 30 minutes of basis history (or missing stats): enter immediately.
    EnterImmediateNoHistory,
    /// Basis advantage meets or exceeds `basis_favor_bps`: enter now.
    EnterBasisFavorable { favor_bps: f64 },
    /// Waited at least `max_basis_wait_min` without hitting target: enter anyway.
    EnterWaitExpired { waited_min: f64, favor_bps: f64 },
    /// Continue waiting for a better entry basis.
    WaitForBasis {
        favor_bps: f64,
        target_bps: f64,
        waited_min: f64,
    },
}

/// Evaluate whether to enter now or wait for favorable basis.
///
/// Hard invariant: `history_minutes < 30.0` (or missing/non-finite basis stats)
/// MUST return `EnterImmediateNoHistory` so live entry is never blocked on cold start.
pub fn evaluate_entry_timing(
    direction: HedgeDirection,
    history_minutes: f64,
    smooth_60s_bps: Option<f64>,
    mean_4h_bps: Option<f64>,
    waited_min: f64,
    params: &RotationParams,
) -> TimingDecision {
    if !history_minutes.is_finite() || history_minutes < MIN_HISTORY_MINUTES_FOR_BASIS_WAIT {
        return TimingDecision::EnterImmediateNoHistory;
    }
    let (Some(smooth), Some(mean)) = (smooth_60s_bps, mean_4h_bps) else {
        return TimingDecision::EnterImmediateNoHistory;
    };
    if !smooth.is_finite() || !mean.is_finite() {
        return TimingDecision::EnterImmediateNoHistory;
    }

    let favor_bps = direction_favor_bps(direction, smooth, mean);
    if !favor_bps.is_finite() {
        return TimingDecision::EnterImmediateNoHistory;
    }

    let waited = if waited_min.is_finite() && waited_min > 0.0 {
        waited_min
    } else {
        0.0
    };
    let target = if params.basis_favor_bps.is_finite() {
        params.basis_favor_bps.max(0.0)
    } else {
        0.0
    };
    let max_wait = if params.max_basis_wait_min.is_finite() {
        params.max_basis_wait_min.max(0.0)
    } else {
        0.0
    };

    if favor_bps >= target {
        TimingDecision::EnterBasisFavorable { favor_bps }
    } else if waited >= max_wait {
        TimingDecision::EnterWaitExpired {
            waited_min: waited,
            favor_bps,
        }
    } else {
        TimingDecision::WaitForBasis {
            favor_bps,
            target_bps: target,
            waited_min: waited,
        }
    }
}

/// Effective take-profit threshold in bps:
/// uses `params.take_profit_bps` when `> 0`, otherwise `(2 * round_trip_cost_bps + 4).max(6)`.
pub fn effective_take_profit_bps(params: &RotationParams, round_trip_cost_bps: f64) -> f64 {
    if params.take_profit_bps.is_finite() && params.take_profit_bps > 0.0 {
        return params.take_profit_bps;
    }
    let rtc = if round_trip_cost_bps.is_finite() {
        round_trip_cost_bps.max(0.0)
    } else {
        0.0
    };
    (2.0 * rtc + 4.0).max(6.0)
}

/// True when `net_unrealized_bps` meets or exceeds a valid positive `threshold_bps`.
/// Non-finite inputs always return `false`.
pub fn should_take_profit(net_unrealized_bps: f64, threshold_bps: f64) -> bool {
    net_unrealized_bps.is_finite()
        && threshold_bps.is_finite()
        && threshold_bps > 0.0
        && net_unrealized_bps >= threshold_bps
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn under_30m_history_enters_immediately() {
        let params = RotationParams::default();
        let d = evaluate_entry_timing(
            HedgeDirection::LongAShortB,
            29.9,
            Some(10.0),
            Some(0.0),
            0.0,
            &params,
        );
        assert_eq!(d, TimingDecision::EnterImmediateNoHistory);
    }

    #[test]
    fn basis_wait_timeout_and_favorable_entry() {
        let params = RotationParams {
            basis_favor_bps: 2.0,
            max_basis_wait_min: 30.0,
            ..Default::default()
        };

        // Unfavorable basis, within wait window -> wait.
        let d_wait = evaluate_entry_timing(
            HedgeDirection::LongAShortB,
            60.0,
            Some(1.0),
            Some(2.0), // favor = 1.0 < 2.0
            10.0,
            &params,
        );
        assert!(matches!(d_wait, TimingDecision::WaitForBasis { .. }));

        // Wait expired -> enter anyway.
        let d_exp = evaluate_entry_timing(
            HedgeDirection::LongAShortB,
            60.0,
            Some(1.0),
            Some(2.0),
            30.0,
            &params,
        );
        assert!(matches!(d_exp, TimingDecision::EnterWaitExpired { .. }));

        // Favorable basis -> enter immediately.
        let d_fav = evaluate_entry_timing(
            HedgeDirection::LongAShortB,
            60.0,
            Some(-1.0),
            Some(2.0), // favor = 3.0 >= 2.0
            0.0,
            &params,
        );
        assert!(matches!(d_fav, TimingDecision::EnterBasisFavorable { .. }));
    }

    #[test]
    fn take_profit_auto_formula_and_nan_guard() {
        let params = RotationParams::default();
        assert!((effective_take_profit_bps(&params, 0.5) - 6.0).abs() < 1e-12);
        assert!((effective_take_profit_bps(&params, 3.0) - 10.0).abs() < 1e-12);
        assert!(should_take_profit(10.0, 10.0));
        assert!(!should_take_profit(f64::NAN, 10.0));
        assert!(!should_take_profit(10.0, f64::NAN));
    }

    proptest! {
        #[test]
        fn prop_opposite_direction_negates_favor_bps(
            smooth in -500.0f64..500.0f64,
            mean in -500.0f64..500.0f64,
        ) {
            let f1 = direction_favor_bps(HedgeDirection::LongAShortB, smooth, mean);
            let f2 = direction_favor_bps(HedgeDirection::ShortALongB, smooth, mean);
            prop_assert!((f1 + f2).abs() < 1e-9);
        }
    }
}
