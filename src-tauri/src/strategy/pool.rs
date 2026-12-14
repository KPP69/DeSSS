//! Auto-mode Top-5 candidate pool (with hysteresis & dynamic refresh),
//! isolated-margin top-up math, and atomic cross-strategy margin reservations.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

/// Cached Top-5 auto-mode candidate pool entry (I6).
#[derive(Clone)]
pub struct AutoPoolCacheEntry {
    pub ts_ms: i64,
    pub extra_pair: Option<(String, String)>,
    pub auto_pool_size: usize,
    pub max_price_diff_bps_bits: u64,
    pub top5: Vec<crate::market::catalog::CommonSymbolRank>,
}

/// Atomic per-account margin reservation pool (I4).
#[derive(Default)]
pub struct MarginReservations {
    reserved: Mutex<HashMap<String, f64>>,
}

/// RAII guard releasing reserved margin automatically when dropped.
pub struct MarginReservationGuard {
    pool: Arc<MarginReservations>,
    items: Vec<(String, f64)>,
}

impl Drop for MarginReservationGuard {
    fn drop(&mut self) {
        let mut m = self.pool.reserved.lock().unwrap_or_else(|e| e.into_inner());
        for (acc, amt) in &self.items {
            if let Some(v) = m.get_mut(acc) {
                *v = (*v - amt).max(0.0);
                if *v <= 1e-9 {
                    m.remove(acc);
                }
            }
        }
    }
}

impl MarginReservations {
    pub fn try_reserve_pair(
        self: &Arc<Self>,
        acc_a: &str,
        margin_a: f64,
        avail_a: f64,
        acc_b: &str,
        margin_b: f64,
        avail_b: f64,
    ) -> Result<MarginReservationGuard, String> {
        if !(margin_a.is_finite()
            && margin_b.is_finite()
            && avail_a.is_finite()
            && avail_b.is_finite()
            && margin_a >= 0.0
            && margin_b >= 0.0)
        {
            return Err("保证金参数无效（非有限数值）".to_string());
        }
        let mut m = self.reserved.lock().unwrap_or_else(|e| e.into_inner());
        if acc_a == acc_b {
            let cur = m.get(acc_a).copied().unwrap_or(0.0);
            let need = margin_a + margin_b;
            let eff_avail = (avail_a.min(avail_b) - cur).max(0.0);
            if need > eff_avail + 1e-9 {
                return Err(format!(
                    "账户所需保证金 {need:.2}，扣除并发预留后可用 {eff_avail:.2}"
                ));
            }
            *m.entry(acc_a.to_string()).or_insert(0.0) += need;
            return Ok(MarginReservationGuard {
                pool: Arc::clone(self),
                items: vec![(acc_a.to_string(), need)],
            });
        }
        let cur_a = m.get(acc_a).copied().unwrap_or(0.0);
        let eff_a = (avail_a - cur_a).max(0.0);
        if margin_a > eff_a + 1e-9 {
            return Err(format!("A 腿所需保证金 {margin_a:.2}，可用 {eff_a:.2}"));
        }
        let cur_b = m.get(acc_b).copied().unwrap_or(0.0);
        let eff_b = (avail_b - cur_b).max(0.0);
        if margin_b > eff_b + 1e-9 {
            return Err(format!("B 腿所需保证金 {margin_b:.2}，可用 {eff_b:.2}"));
        }
        *m.entry(acc_a.to_string()).or_insert(0.0) += margin_a;
        *m.entry(acc_b.to_string()).or_insert(0.0) += margin_b;
        Ok(MarginReservationGuard {
            pool: Arc::clone(self),
            items: vec![
                (acc_a.to_string(), margin_a),
                (acc_b.to_string(), margin_b),
            ],
        })
    }
}

/// Permanent full-recording Auto pool maintenance (no eviction / no rotation thrashing):
/// - Removes only symbols that disappeared from `ranked_bases`.
/// - Keeps all remaining pooled symbols permanently (from minute 0 up to 24h),
///   deduplicating and capping at `max_len`.
/// - Appends any newly discovered symbols from `ranked_bases` up to `max_len`.
pub(crate) fn update_auto_recording_pool_simple(
    pool: &mut Vec<String>,
    ranked_bases: &[String],
    max_len: usize,
) {
    let valid: HashSet<&str> = ranked_bases.iter().map(|s| s.as_str()).collect();
    let mut kept = Vec::with_capacity(max_len.min(ranked_bases.len()));
    let mut seen = HashSet::new();
    for s in pool.drain(..) {
        if kept.len() >= max_len {
            break;
        }
        if valid.contains(s.as_str()) && seen.insert(s.clone()) {
            kept.push(s);
        }
    }
    for s in ranked_bases {
        if kept.len() >= max_len {
            break;
        }
        if seen.insert(s.clone()) {
            kept.push(s.clone());
        }
    }
    *pool = kept;
}

#[cfg(test)]
pub(crate) fn update_auto_recording_pool(
    pool: &mut Vec<String>,
    ranked_bases: &[String],
    _progress: &HashMap<String, usize>,
    max_len: usize,
) {
    update_auto_recording_pool_simple(pool, ranked_bases, max_len);
}

#[cfg(test)]
pub(crate) fn update_auto_recording_pool_with_quality(
    pool: &mut Vec<String>,
    ranked_bases: &[String],
    _progress: &HashMap<String, usize>,
    _quality: &HashMap<String, f64>,
    max_len: usize,
) {
    update_auto_recording_pool_simple(pool, ranked_bases, max_len);
}

/// Pure isolated-margin top-up formula (N37):
/// `max(0, (avail_usd - consumed_this_fill) - remaining_pairs * margin_per_leg - 1)`.
pub(crate) fn isolated_margin_top_up_usd(
    avail_usd: f64,
    remaining_pairs: f64,
    margin_per_leg_usd: f64,
    consumed_this_fill_usd: f64,
) -> f64 {
    if !avail_usd.is_finite()
        || !remaining_pairs.is_finite()
        || !margin_per_leg_usd.is_finite()
        || !consumed_this_fill_usd.is_finite()
    {
        return 0.0;
    }
    let after_fill = (avail_usd - consumed_this_fill_usd.max(0.0)).max(0.0);
    let reserve = remaining_pairs.max(0.0) * margin_per_leg_usd.max(0.0) + 1.0;
    let raw = (after_fill - reserve).max(0.0);
    (raw * 100.0).floor() / 100.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn margin_reservations_prevent_concurrent_double_spend_and_release_on_drop() {
        let pool = Arc::new(MarginReservations::default());
        let g1 = pool
            .try_reserve_pair("acc-a", 15.0, 20.0, "acc-b", 12.0, 20.0)
            .expect("first reservation fits");
        let err = pool
            .try_reserve_pair("acc-a", 10.0, 20.0, "acc-b", 5.0, 20.0)
            .err()
            .expect("second reservation must fail");
        assert!(err.contains("A 腿"), "{err}");
        drop(g1);
        let _g2 = pool
            .try_reserve_pair("acc-a", 10.0, 20.0, "acc-b", 5.0, 20.0)
            .expect("after drop, reservation succeeds");
    }

    #[test]
    fn auto_pool_permanently_retains_valid_symbols_from_minute_zero_without_eviction() {
        let mut pool = vec![
            "WARM".to_string(),
            "READY_SYMBOL".to_string(),
            "ZERO_NEW".to_string(),
            "DELISTED".to_string(),
        ];
        let ranked: Vec<String> = vec![
            "NEW1", "NEW2", "NEW3", "WARM", "READY_SYMBOL", "ZERO_NEW",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let mut progress = HashMap::new();
        progress.insert("WARM".to_string(), 15);
        progress.insert("READY_SYMBOL".to_string(), 60);
        progress.insert("ZERO_NEW".to_string(), 0);

        update_auto_recording_pool(&mut pool, &ranked, &progress, 200);
        assert_eq!(pool.len(), 6);
        assert!(pool.contains(&"WARM".to_string()));
        assert!(pool.contains(&"READY_SYMBOL".to_string()));
        assert!(pool.contains(&"ZERO_NEW".to_string()), "0-min newcomer must never be evicted");
        assert!(!pool.contains(&"DELISTED".to_string()), "delisted symbol is dropped");
        assert!(pool.contains(&"NEW1".to_string()));
    }

    #[test]
    fn auto_pool_caps_at_max_len_and_deduplicates() {
        let mut pool = vec!["A".to_string(), "A".to_string(), "B".to_string()];
        let ranked: Vec<String> = vec!["A", "B", "C", "D"]
            .into_iter()
            .map(String::from)
            .collect();
        let progress = HashMap::new();
        let quality = HashMap::new();
        update_auto_recording_pool_with_quality(&mut pool, &ranked, &progress, &quality, 3);
        assert_eq!(pool, vec!["A".to_string(), "B".to_string(), "C".to_string()]);
    }
}


#[cfg(test)]
mod prop_tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    use proptest::prelude::*;

    use super::{isolated_margin_top_up_usd, update_auto_recording_pool, MarginReservations};
    use crate::strategy::testkit;
    use crate::venues::hyperliquid::sign::{
        update_isolated_margin_action_json, update_isolated_margin_action_mp, usd_to_ntli,
    };

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn p_i4_margin_reservations_conservation(
            avail_a in 10.0f64..1000.0,
            avail_b in 10.0f64..1000.0,
            reqs in prop::collection::vec((1.0f64..300.0, 1.0f64..300.0, any::<bool>()), 1..20),
        ) {
            let pool = Arc::new(MarginReservations::default());
            let mut guards = Vec::new();
            let mut used_a = 0.0;
            let mut used_b = 0.0;

            for (ma, mb, same_acc) in reqs {
                if same_acc {
                    let res = pool.try_reserve_pair("acc-a", ma, avail_a, "acc-a", mb, avail_a);
                    let fits = ma + mb <= (avail_a - used_a).max(0.0) + 1e-9;
                    prop_assert_eq!(res.is_ok(), fits);
                    if let Ok(g) = res {
                        used_a += ma + mb;
                        guards.push(g);
                    }
                } else {
                    let res = pool.try_reserve_pair("acc-a", ma, avail_a, "acc-b", mb, avail_b);
                    let fits = ma <= (avail_a - used_a).max(0.0) + 1e-9
                        && mb <= (avail_b - used_b).max(0.0) + 1e-9;
                    prop_assert_eq!(res.is_ok(), fits);
                    if let Ok(g) = res {
                        used_a += ma;
                        used_b += mb;
                        guards.push(g);
                    }
                }
                prop_assert!(used_a <= avail_a + 1e-6);
                prop_assert!(used_b <= avail_b + 1e-6);
            }

            drop(guards);
            let full = pool.try_reserve_pair("acc-a", avail_a, avail_a, "acc-b", avail_b, avail_b);
            prop_assert!(full.is_ok(), "after releasing all guards, full balance must be reservable");
        }

        #[test]
        fn p_i6_auto_recording_pool_invariants(
            max_len1 in 1usize..=20,
            max_len2 in 1usize..=20,
            universe_sz in 1usize..=30,
            init_indices in prop::collection::vec(0usize..30, 0..10),
            mins in prop::collection::vec(0usize..90, 30..=30),
        ) {
            let ranked: Vec<String> = (0..universe_sz).map(|i| format!("SYM{i}")).collect();
            let mut progress: HashMap<String, usize> = HashMap::new();
            for (i, sym) in ranked.iter().enumerate() {
                progress.insert(sym.clone(), mins[i]);
            }
            let mut pool: Vec<String> = init_indices
                .into_iter()
                .map(|i| format!("SYM{i}"))
                .collect();
            let valid_set: HashSet<&str> = ranked.iter().map(|s| s.as_str()).collect();
            let prev_valid: Vec<String> = {
                let mut seen = HashSet::new();
                pool.iter()
                    .filter(|s| valid_set.contains(s.as_str()) && seen.insert((*s).clone()))
                    .cloned()
                    .collect()
            };

            update_auto_recording_pool(&mut pool, &ranked, &progress, max_len1);
            prop_assert_eq!(pool.len(), ranked.len().min(max_len1));
            let uniq: HashSet<&str> = pool.iter().map(|s| s.as_str()).collect();
            prop_assert_eq!(uniq.len(), pool.len());
            for s in &pool {
                prop_assert!(valid_set.contains(s.as_str()));
            }
            for s in prev_valid.iter().take(max_len1) {
                prop_assert!(pool.contains(s));
            }

            let mut reversed = ranked.clone();
            reversed.reverse();
            let before_rev = pool.clone();
            update_auto_recording_pool(&mut pool, &reversed, &progress, max_len2);
            prop_assert!(pool.len() <= max_len2);
            for s in before_rev.iter().take(max_len2) {
                prop_assert!(pool.contains(s));
            }
        }

        #[test]
        fn prop_effective_auto_pool_size_bounds(raw in 0usize..500) {
            let mut p = testkit::params();
            p.auto_pool_size = raw;
            let eff = p.effective_auto_pool_size();
            if raw == 0 {
                prop_assert_eq!(eff, 200);
            } else if raw <= 200 {
                prop_assert_eq!(eff, raw);
            } else {
                prop_assert_eq!(eff, 200);
            }
        }

        #[test]
        fn p_n37_isolated_margin_top_up_and_ntli_invariants(
            avail in 0.0f64..100_000.0,
            delta_avail in 0.0f64..1_000.0,
            rem_pairs in 0.0f64..20.0,
            margin in 1.0f64..5_000.0,
            consumed in 0.0f64..5_000.0,
        ) {
            let top_up = isolated_margin_top_up_usd(avail, rem_pairs, margin, consumed);
            prop_assert!(top_up >= 0.0 && top_up.is_finite());
            prop_assert!(isolated_margin_top_up_usd(avail + delta_avail, rem_pairs, margin, consumed) + 1e-9 >= top_up);
            prop_assert!(isolated_margin_top_up_usd(avail, rem_pairs + 1.0, margin, consumed) <= top_up + 1e-9);
            prop_assert!(isolated_margin_top_up_usd(avail, rem_pairs, margin, consumed + 10.0) <= top_up + 1e-9);
            prop_assert_eq!(isolated_margin_top_up_usd(f64::NAN, rem_pairs, margin, consumed), 0.0);
            prop_assert_eq!(isolated_margin_top_up_usd(f64::INFINITY, rem_pairs, margin, consumed), 0.0);

            if top_up > 0.0 {
                let eff_avail = (avail - consumed).max(0.0);
                let left = eff_avail - top_up;
                prop_assert!(left + 1e-6 >= rem_pairs * margin + 1.0);
                let ntli = usd_to_ntli(top_up).expect("finite USD must encode to ntli");
                prop_assert!(ntli >= 0);
                let mp = update_isolated_margin_action_mp(0, true, ntli);
                let mut buf = Vec::new();
                crate::core::signing::encode_msgpack(&mp, &mut buf);
                prop_assert!(!buf.is_empty());
                let j = update_isolated_margin_action_json(0, true, ntli);
                prop_assert_eq!(j["type"].as_str(), Some("updateIsolatedMargin"));
                prop_assert_eq!(j["ntli"].as_i64(), Some(ntli));
            }
        }
    }
}
