//! Pure paired SL/TP protection planner and drift detector for hedged legs.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::core::precision::{align_down, align_up, to_decimal};

use super::HedgeDirection;

/// Mirrored stop-loss and take-profit trigger prices for both hedged legs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PairedProtectPlan {
    pub sl_pct: f64,
    pub leg_a_sl_px: f64,
    pub leg_a_tp_px: f64,
    pub leg_b_sl_px: f64,
    pub leg_b_tp_px: f64,
}

fn align_leg_sl_tp(
    is_long: bool,
    mark: f64,
    tick: f64,
    frac: f64,
    liq_px: Option<f64>,
) -> Option<(f64, f64)> {
    let mark_dec = to_decimal(mark);
    let tick_dec = to_decimal(tick);
    if mark_dec <= Decimal::ZERO || tick_dec <= Decimal::ZERO {
        return None;
    }

    if is_long {
        let raw_sl = mark * (1.0 - frac);
        let raw_tp = mark * (1.0 + frac);
        if !raw_sl.is_finite() || raw_sl <= 0.0 || !raw_tp.is_finite() {
            return None;
        }
        // Conservative alignment: SL closer to mark (align_up), TP not crossing (align_down).
        let mut sl_dec = align_up(to_decimal(raw_sl), tick_dec);
        if sl_dec >= mark_dec {
            sl_dec = align_down(mark_dec - tick_dec, tick_dec);
        }
        let mut tp_dec = align_down(to_decimal(raw_tp), tick_dec);
        if tp_dec <= mark_dec {
            tp_dec = align_up(mark_dec + tick_dec, tick_dec);
        }
        let sl = sl_dec.to_f64()?;
        let tp = tp_dec.to_f64()?;
        if !sl.is_finite() || !tp.is_finite() || sl <= 0.0 || !(sl < mark && mark < tp) {
            return None;
        }
        if let Some(liq) = liq_px {
            if liq.is_finite() && liq > 0.0 && (liq >= mark || sl <= liq) {
                return None;
            }
        }
        Some((sl, tp))
    } else {
        let raw_sl = mark * (1.0 + frac);
        let raw_tp = mark * (1.0 - frac);
        if !raw_sl.is_finite() || !raw_tp.is_finite() || raw_tp <= 0.0 {
            return None;
        }
        // Conservative alignment: short SL closer to mark (align_down), short TP not crossing (align_up).
        let mut sl_dec = align_down(to_decimal(raw_sl), tick_dec);
        if sl_dec <= mark_dec {
            sl_dec = align_up(mark_dec + tick_dec, tick_dec);
        }
        let mut tp_dec = align_up(to_decimal(raw_tp), tick_dec);
        if tp_dec >= mark_dec {
            tp_dec = align_down(mark_dec - tick_dec, tick_dec);
        }
        let sl = sl_dec.to_f64()?;
        let tp = tp_dec.to_f64()?;
        if !sl.is_finite() || !tp.is_finite() || tp <= 0.0 || !(tp < mark && mark < sl) {
            return None;
        }
        if let Some(liq) = liq_px {
            if liq.is_finite() && (liq <= mark || sl >= liq) {
                return None;
            }
        }
        Some((sl, tp))
    }
}

/// Build mirrored SL/TP trigger prices for both legs.
///
/// - `sl_pct = (0.5 * min_liq_pct).clamp(1.5, 12.0)` capped strictly below `min_liq_pct * 0.85`.
/// - Returns `None` if `min_liq_pct <= 0.5` or any price/tick/ordering invariant fails.
/// - Enforces `liq < sl < mark < tp` for long legs and `tp < mark < sl < liq` for short legs.
#[allow(clippy::too_many_arguments)]
pub fn plan_paired_protection(
    direction: HedgeDirection,
    mark_a: f64,
    mark_b: f64,
    tick_a: f64,
    tick_b: f64,
    liq_a: Option<f64>,
    liq_b: Option<f64>,
    min_liq_pct: f64,
) -> Option<PairedProtectPlan> {
    if !mark_a.is_finite()
        || mark_a <= 0.0
        || !mark_b.is_finite()
        || mark_b <= 0.0
        || !tick_a.is_finite()
        || tick_a <= 0.0
        || !tick_b.is_finite()
        || tick_b <= 0.0
        || !min_liq_pct.is_finite()
        || min_liq_pct <= 0.5
    {
        return None;
    }

    let cap = min_liq_pct * 0.84;
    let sl_pct = (0.5 * min_liq_pct).clamp(1.5, 12.0).min(cap);
    if !sl_pct.is_finite() || sl_pct <= 0.0 || sl_pct >= min_liq_pct * 0.85 {
        return None;
    }
    let frac = sl_pct / 100.0;

    let (long_a, long_b) = match direction {
        HedgeDirection::LongAShortB => (true, false),
        HedgeDirection::ShortALongB => (false, true),
    };

    let (leg_a_sl_px, leg_a_tp_px) = align_leg_sl_tp(long_a, mark_a, tick_a, frac, liq_a)?;
    let (leg_b_sl_px, leg_b_tp_px) = align_leg_sl_tp(long_b, mark_b, tick_b, frac, liq_b)?;

    Some(PairedProtectPlan {
        sl_pct,
        leg_a_sl_px,
        leg_a_tp_px,
        leg_b_sl_px,
        leg_b_tp_px,
    })
}

/// True when no active protection exists or any of the 4 trigger prices has
/// drifted by more than `drift_threshold_pct` (defaults to `0.5%` if invalid).
pub fn needs_protection_refresh(
    active: Option<&PairedProtectPlan>,
    target: &PairedProtectPlan,
    drift_threshold_pct: f64,
) -> bool {
    let Some(cur) = active else {
        return true;
    };
    let threshold = if drift_threshold_pct.is_finite() && drift_threshold_pct > 0.0 {
        drift_threshold_pct
    } else {
        0.5
    };
    let pairs = [
        (cur.leg_a_sl_px, target.leg_a_sl_px),
        (cur.leg_a_tp_px, target.leg_a_tp_px),
        (cur.leg_b_sl_px, target.leg_b_sl_px),
        (cur.leg_b_tp_px, target.leg_b_tp_px),
    ];
    for (a, t) in pairs {
        if !a.is_finite() || !t.is_finite() || a <= 0.0 || t <= 0.0 {
            return true;
        }
        let drift_pct = (t - a).abs() / a * 100.0;
        if !drift_pct.is_finite() || drift_pct > threshold {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn low_liq_distance_returns_none_and_drift_threshold_works() {
        assert!(plan_paired_protection(
            HedgeDirection::LongAShortB,
            100.0,
            100.0,
            0.01,
            0.01,
            None,
            None,
            0.5
        )
        .is_none());

        let base = plan_paired_protection(
            HedgeDirection::LongAShortB,
            100.0,
            100.0,
            0.01,
            0.01,
            Some(90.0),
            Some(110.0),
            10.0,
        )
        .expect("plan");

        assert!(needs_protection_refresh(None, &base, 0.5));
        assert!(!needs_protection_refresh(Some(&base), &base, 0.5));

        // 0.4% drift -> no refresh.
        let mut small_drift = base.clone();
        small_drift.leg_a_sl_px = base.leg_a_sl_px * 1.004;
        assert!(!needs_protection_refresh(Some(&base), &small_drift, 0.5));

        // 0.6% drift -> refresh.
        let mut big_drift = base.clone();
        big_drift.leg_a_sl_px = base.leg_a_sl_px * 1.006;
        assert!(needs_protection_refresh(Some(&base), &big_drift, 0.5));
    }

    proptest! {
        #[test]
        fn prop_paired_protection_strict_price_ordering(
            mark_a in 10.0f64..50000.0f64,
            mark_b in 10.0f64..50000.0f64,
            min_liq_pct in 2.0f64..40.0f64,
            long_a in any::<bool>(),
        ) {
            let dir = if long_a {
                HedgeDirection::LongAShortB
            } else {
                HedgeDirection::ShortALongB
            };
            let tick_a = (mark_a * 0.0001).max(0.0001);
            let tick_b = (mark_b * 0.0001).max(0.0001);
            let liq_a = if long_a {
                Some(mark_a * (1.0 - min_liq_pct / 100.0))
            } else {
                Some(mark_a * (1.0 + min_liq_pct / 100.0))
            };
            let liq_b = if long_a {
                Some(mark_b * (1.0 + min_liq_pct / 100.0))
            } else {
                Some(mark_b * (1.0 - min_liq_pct / 100.0))
            };

            let plan = plan_paired_protection(
                dir,
                mark_a,
                mark_b,
                tick_a,
                tick_b,
                liq_a,
                liq_b,
                min_liq_pct,
            ).expect("valid plan");

            prop_assert!(plan.sl_pct < min_liq_pct * 0.85);
            if long_a {
                prop_assert!(liq_a.unwrap() < plan.leg_a_sl_px);
                prop_assert!(plan.leg_a_sl_px < mark_a);
                prop_assert!(mark_a < plan.leg_a_tp_px);

                prop_assert!(plan.leg_b_tp_px < mark_b);
                prop_assert!(mark_b < plan.leg_b_sl_px);
                prop_assert!(plan.leg_b_sl_px < liq_b.unwrap());
            } else {
                prop_assert!(plan.leg_a_tp_px < mark_a);
                prop_assert!(mark_a < plan.leg_a_sl_px);
                prop_assert!(plan.leg_a_sl_px < liq_a.unwrap());

                prop_assert!(liq_b.unwrap() < plan.leg_b_sl_px);
                prop_assert!(plan.leg_b_sl_px < mark_b);
                prop_assert!(mark_b < plan.leg_b_tp_px);
            }
        }
    }

    #[test]
    fn breached_liq_returns_none_and_half_pct_boundary_matches_validate() {
        // Breached long (liq >= mark) and breached short (liq <= mark) MUST return None.
        assert!(plan_paired_protection(
            HedgeDirection::LongAShortB,
            100.0,
            100.0,
            0.01,
            0.01,
            Some(100.0),
            Some(120.0),
            10.0,
        ).is_none());
        assert!(plan_paired_protection(
            HedgeDirection::LongAShortB,
            100.0,
            100.0,
            0.01,
            0.01,
            Some(80.0),
            Some(99.5),
            10.0,
        ).is_none());
        // min_liq_pct == 0.5 is rejected by both RotationParams::validate() and plan_paired_protection().
        assert!(plan_paired_protection(
            HedgeDirection::LongAShortB,
            1000.0,
            1000.0,
            0.01,
            0.01,
            Some(995.0),
            Some(1005.0),
            0.5,
        ).is_none());
        let mut p = crate::strategy::rotation::RotationParams {
            min_liq_distance_pct: 0.5,
            ..Default::default()
        };
        assert!(p.validate().is_err());
        p.min_liq_distance_pct = 0.6;
        assert!(p.validate().is_ok());
    }
}
