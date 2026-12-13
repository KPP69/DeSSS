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
