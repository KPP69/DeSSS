//! Pure funding-rate direction selection, period-anomaly guard, and exit logic.

use serde::{Deserialize, Serialize};

use super::HedgeDirection;

const HOURS_PER_YEAR: f64 = 24.0 * 365.0;
const EPS_RATE: f64 = 1e-12;

/// Selected hedge direction and expected funding carry derived from 1h rates.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FundingSignal {
    pub direction: HedgeDirection,
    /// Positive net funding earned per hour as a decimal fraction (e.g. `0.0001` = 1 bps/h).
    pub net_1h: f64,
    /// Net funding earned per hour in basis points (`net_1h * 10_000`).
    pub net_bps_per_hour: f64,
    /// Annualized net funding rate in percent (`net_1h * 24 * 365 * 100`).
    pub net_apr_pct: f64,
}

/// Choose the funding-positive hedge direction from two 1-hour funding rates.
///
/// Convention: positive `funding_1h` means longs pay shorts.
/// - If `funding_1h_a < funding_1h_b`, Long A + Short B earns `funding_1h_b - funding_1h_a`.
/// - If `funding_1h_b < funding_1h_a`, Short A + Long B earns `funding_1h_a - funding_1h_b`.
/// - Equal rates (within `1e-12`) or non-finite inputs return `None`.
pub fn choose_direction(funding_1h_a: f64, funding_1h_b: f64) -> Option<FundingSignal> {
    if !funding_1h_a.is_finite() || !funding_1h_b.is_finite() {
        return None;
    }
    let diff = funding_1h_b - funding_1h_a;
    if !diff.is_finite() || diff.abs() <= EPS_RATE {
        return None;
    }
    let (direction, net_1h) = if diff > 0.0 {
        (HedgeDirection::LongAShortB, diff)
    } else {
        (HedgeDirection::ShortALongB, -diff)
    };
    let net_bps_per_hour = net_1h * 10_000.0;
    let net_apr_pct = net_1h * HOURS_PER_YEAR * 100.0;
    if !net_bps_per_hour.is_finite() || !net_apr_pct.is_finite() {
        return None;
    }
    Some(FundingSignal {
        direction,
        net_1h,
        net_bps_per_hour,
        net_apr_pct,
    })
}

/// Signed net 1h funding rate earned by an existing position in `direction`.
/// Positive means earning carry; negative means paying carry.
pub fn holding_net_funding_1h(
    direction: HedgeDirection,
    funding_1h_a: f64,
    funding_1h_b: f64,
) -> Option<f64> {
    if !funding_1h_a.is_finite() || !funding_1h_b.is_finite() {
        return None;
    }
    let net = match direction {
        HedgeDirection::LongAShortB => funding_1h_b - funding_1h_a,
        HedgeDirection::ShortALongB => funding_1h_a - funding_1h_b,
    };
    if net.is_finite() {
        Some(net)
    } else {
        None
    }
}

/// Detect a venue-wide funding-period mismatch or batch dirty feed across common symbols.
///
/// Returns `false` when fewer than 5 valid finite pairs are available (avoiding
/// false positives on small pools). Flags an anomaly when at least 30% of valid
/// pairs exceed 15% APR AND at least 85% of those high-APR pairs skew in the
/// exact same direction (characteristic of an 8h-vs-1h unit mismatch or a stuck
/// zero/floor feed on one venue).
pub fn detect_funding_period_anomaly(pairs: &[(f64, f64)]) -> bool {
    let mut valid_count: usize = 0;
    let mut high_apr_count: usize = 0;
    let mut pos_high_count: usize = 0;
    let mut neg_high_count: usize = 0;

    for &(a, b) in pairs {
        if !a.is_finite() || !b.is_finite() {
            continue;
        }
        let diff = b - a;
        if !diff.is_finite() {
            continue;
        }
        valid_count += 1;
        let apr_pct = diff.abs() * HOURS_PER_YEAR * 100.0;
        if apr_pct > 15.0 {
            high_apr_count += 1;
            if diff > 0.0 {
                pos_high_count += 1;
            } else {
                neg_high_count += 1;
            }
        }
    }

    if valid_count < 5 || high_apr_count == 0 {
        return false;
    }
    let high_ratio = high_apr_count as f64 / valid_count as f64;
    if high_ratio < 0.30 {
        return false;
    }
    let dominant_share = pos_high_count.max(neg_high_count) as f64 / high_apr_count as f64;
    dominant_share >= 0.85
}

/// Result of checking whether a held position should exit due to adverse funding.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FundingExitDecision {
    Hold {
        net_apr_pct: f64,
        negative_elapsed_hours: f64,
    },
    ExitNegativeFunding {
        net_apr_pct: f64,
        negative_elapsed_hours: f64,
    },
}

/// Evaluate whether an active hedged position should exit because its net funding
/// turned negative (or below `min_hold_apr_pct` if negative) for longer than
/// `exit_negative_funding_hours`.
pub fn evaluate_funding_exit(
    direction: HedgeDirection,
    funding_1h_a: f64,
    funding_1h_b: f64,
    negative_since_ms: Option<i64>,
    now_ms: i64,
    exit_negative_funding_hours: f64,
) -> FundingExitDecision {
    let Some(net_1h) = holding_net_funding_1h(direction, funding_1h_a, funding_1h_b) else {
        return FundingExitDecision::Hold {
            net_apr_pct: 0.0,
            negative_elapsed_hours: 0.0,
        };
    };
    let net_apr_pct = net_1h * HOURS_PER_YEAR * 100.0;
    if !net_apr_pct.is_finite() || net_1h >= -EPS_RATE {
        return FundingExitDecision::Hold {
            net_apr_pct: if net_apr_pct.is_finite() {
                net_apr_pct
            } else {
                0.0
            },
            negative_elapsed_hours: 0.0,
        };
    }

    let elapsed_hours = negative_since_ms
        .map(|since| ((now_ms - since).max(0) as f64) / 3_600_000.0)
        .unwrap_or(0.0);

    if !exit_negative_funding_hours.is_finite() || exit_negative_funding_hours <= 0.0 {
        return FundingExitDecision::ExitNegativeFunding {
            net_apr_pct,
            negative_elapsed_hours: elapsed_hours,
        };
    }

    if elapsed_hours >= exit_negative_funding_hours {
        FundingExitDecision::ExitNegativeFunding {
            net_apr_pct,
            negative_elapsed_hours: elapsed_hours,
        }
    } else {
        FundingExitDecision::Hold {
            net_apr_pct,
            negative_elapsed_hours: elapsed_hours,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn choose_direction_basic_and_edge_cases() {
        let sig = choose_direction(0.0001, 0.0003).expect("signal");
        assert_eq!(sig.direction, HedgeDirection::LongAShortB);
        assert!((sig.net_1h - 0.0002).abs() < 1e-12);
        assert!((sig.net_bps_per_hour - 2.0).abs() < 1e-9);
        assert!((sig.net_apr_pct - 0.0002 * 24.0 * 365.0 * 100.0).abs() < 1e-6);

        assert!(choose_direction(0.0001, 0.0001).is_none());
        assert!(choose_direction(f64::NAN, 0.0001).is_none());
        assert!(choose_direction(0.0001, f64::INFINITY).is_none());
    }

    #[test]
    fn anomaly_detection_ignores_small_pools_and_catches_skewed_batch() {
        // Fewer than 5 pairs must never trigger.
        let small = vec![(0.0, 0.001); 4];
        assert!(!detect_funding_period_anomaly(&small));

        // 10 pairs where 40% exceed 15% APR and all skew in the same direction -> anomaly.
        let mut skewed = vec![(0.00001, 0.00001); 6];
        skewed.extend(vec![(0.00001, 0.0002); 4]);
        assert!(detect_funding_period_anomaly(&skewed));

        // 10 pairs where 40% exceed 15% APR but evenly split in both directions -> healthy.
        let mut balanced = vec![(0.00001, 0.00001); 6];
        balanced.extend(vec![(0.00001, 0.0002); 2]);
        balanced.extend(vec![(0.0002, 0.00001); 2]);
        assert!(!detect_funding_period_anomaly(&balanced));
    }

    #[test]
    fn funding_exit_respects_grace_period_and_immediate_mode() {
        // Positive carry -> hold.
        let d1 = evaluate_funding_exit(
            HedgeDirection::LongAShortB,
            0.0001,
            0.0003,
            Some(0),
            7_200_000,
            1.0,
        );
        assert!(matches!(d1, FundingExitDecision::Hold { .. }));

        // Negative carry within grace period -> hold.
        let d2 = evaluate_funding_exit(
            HedgeDirection::LongAShortB,
            0.0003,
            0.0001,
            Some(1_000),
            1_000 + 1_800_000, // 0.5h
            1.0,
        );
        assert!(matches!(d2, FundingExitDecision::Hold { .. }));

        // Negative carry past grace period -> exit.
        let d3 = evaluate_funding_exit(
            HedgeDirection::LongAShortB,
            0.0003,
            0.0001,
            Some(1_000),
            1_000 + 3_600_000, // 1.0h
            1.0,
        );
        assert!(matches!(
            d3,
            FundingExitDecision::ExitNegativeFunding { .. }
        ));

        // Immediate mode (0h) -> exit right away even without negative_since_ms.
        let d4 = evaluate_funding_exit(
            HedgeDirection::LongAShortB,
            0.0003,
            0.0001,
            None,
            5_000,
            0.0,
        );
        assert!(matches!(
            d4,
            FundingExitDecision::ExitNegativeFunding { .. }
        ));
    }

    proptest! {
        #[test]
        fn prop_choose_direction_antisymmetric(
            a in -0.05f64..0.05f64,
            b in -0.05f64..0.05f64,
        ) {
            let ab = choose_direction(a, b);
            let ba = choose_direction(b, a);
            match (ab, ba) {
                (None, None) => {}
                (Some(s1), Some(s2)) => {
                    prop_assert_eq!(s1.direction, s2.direction.opposite());
                    prop_assert!((s1.net_1h - s2.net_1h).abs() < 1e-12);
                    prop_assert!((s1.net_apr_pct - s2.net_apr_pct).abs() < 1e-6);
                    prop_assert!(s1.net_1h > 0.0);
                    prop_assert!(s1.net_apr_pct > 0.0);
                }
                _ => prop_assert!(false, "asymmetric None/Some for ({a}, {b})"),
            }
        }
    }
}
