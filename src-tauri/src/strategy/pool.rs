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

/// Update the stable Top-N auto-mode recording pool with smart hysteresis:
/// - Mid-recording symbols (`1..30` min) are protected so in-progress warmup is
///   never discarded by transient rank jitter.
/// - Ready symbols (`>= 30` min) stay while they remain inside the top `2 * max_len`
///   of `ranked_bases`; once a ready symbol cools off and drops outside top `2 * max_len`,
///   it is rotated out so fresher top-ranked symbols can enter the pool.
/// - `0`-minute symbols (no book / no progress) do not block fresher top-ranked symbols.
#[cfg(test)]
pub(crate) fn update_auto_recording_pool(
    pool: &mut Vec<String>,
    ranked_bases: &[String],
    progress: &HashMap<String, usize>,
    max_len: usize,
) {
    let empty_quality: HashMap<String, f64> = HashMap::new();
    update_auto_recording_pool_with_quality(pool, ranked_bases, progress, &empty_quality, max_len);
}

/// Quality-aware auto-mode recording pool maintenance:
/// - Symbols with `1..30` recorded minutes are protected so warm-up completes.
/// - Ready symbols (`>= 30` minutes) are retained when they either have
///   positive historical daily net yield (`quality > 0`) or remain within
///   `top 2 * max_len`, ordered by descending historical quality so proven
///   profitable pairs stay ahead of dead-water pairs.
/// - Remaining slots are filled from `ranked_bases`.
pub(crate) fn update_auto_recording_pool_with_quality(
    pool: &mut Vec<String>,
    ranked_bases: &[String],
    progress: &HashMap<String, usize>,
    quality: &HashMap<String, f64>,
    max_len: usize,
) {
    let valid: HashSet<&str> = ranked_bases.iter().map(|s| s.as_str()).collect();
    let keep_window = max_len.saturating_mul(2).max(max_len);
    let top_window: HashSet<&str> = ranked_bases
        .iter()
        .take(keep_window)
        .map(|s| s.as_str())
        .collect();
    pool.retain(|s| valid.contains(s.as_str()));

    let mut protected_warming = Vec::new();
    let mut kept_ready_hot = Vec::new();
    let mut kept_ready_cold = Vec::new();
    for s in pool.drain(..) {
        let mins = progress.get(&s).copied().unwrap_or(0);
        let q = quality.get(&s).copied().unwrap_or(0.0);
        if (1..30).contains(&mins) {
            protected_warming.push(s);
        } else if mins >= 30 && q > 0.0 {
            kept_ready_hot.push((s, q));
        } else if mins >= 30 && top_window.contains(s.as_str()) {
            kept_ready_cold.push(s);
        }
    }
    kept_ready_hot.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    for s in protected_warming
        .into_iter()
        .chain(kept_ready_hot.into_iter().map(|(s, _)| s))
    {
        if pool.len() >= max_len {
            break;
        }
        if !pool.contains(&s) {
            pool.push(s);
        }
    }
    // Prefer fresh/unqualified-free ranked symbols inside `top_window` before
    // falling back to proven dead-water (`q <= 0`) ready symbols, so unqualified
    // pairs rotate out for fresh top-window candidates without ever pulling a
    // cold ready symbol outside `keep_window` into the pool (v5_props I6).
    for s in ranked_bases.iter().take(keep_window) {
        if pool.len() >= max_len {
            break;
        }
        if kept_ready_cold.contains(s) {
            continue;
        }
        if !pool.contains(s) {
            pool.push(s.clone());
        }
    }
    for s in kept_ready_cold {
        if pool.len() >= max_len {
            break;
        }
        if !pool.contains(&s) {
            pool.push(s);
        }
    }
    for s in ranked_bases {
        if pool.len() >= max_len {
            break;
        }
        if !pool.contains(s) {
            pool.push(s.clone());
        }
    }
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
    fn auto_pool_protects_warming_and_rotates_out_stale_or_cold_ready_symbols() {
        let mut pool = vec![
            "WARM".to_string(),
            "COLD_READY".to_string(),
            "ZERO_STUCK".to_string(),
        ];
        // Build 12 ranked symbols where NEW1..NEW5 are top, WARM & COLD_READY fell to #11/#12.
        let ranked: Vec<String> = vec![
            "NEW1", "NEW2", "NEW3", "NEW4", "NEW5", "M6", "M7", "M8", "M9", "M10", "WARM",
            "COLD_READY", "ZERO_STUCK",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let mut progress = HashMap::new();
        progress.insert("WARM".to_string(), 15); // 1..29 -> protected!
        progress.insert("COLD_READY".to_string(), 60); // >= 30 & outside top 10 -> rotated out!
        progress.insert("ZERO_STUCK".to_string(), 0); // 0 min -> rotated out!

        update_auto_recording_pool(&mut pool, &ranked, &progress, 5);
        assert_eq!(pool.len(), 5);
        assert!(pool.contains(&"WARM".to_string()), "warming symbol must be protected");
        assert!(!pool.contains(&"COLD_READY".to_string()), "cold ready symbol outside top-10 rotates out");
        assert!(!pool.contains(&"ZERO_STUCK".to_string()), "0-min stagnant symbol rotates out");
        assert!(pool.contains(&"NEW1".to_string()));
    }

    #[test]
    fn quality_aware_pool_prefers_profitable_ready_symbols_over_dead_water() {
        let mut pool = vec!["DEAD".to_string(), "PROFIT".to_string()];
        let ranked: Vec<String> = vec![
            "NEW1".into(),
            "NEW2".into(),
            "DEAD".into(),
            "PROFIT".into(),
        ];
        let mut progress = HashMap::new();
        progress.insert("DEAD".into(), 60);
        progress.insert("PROFIT".into(), 60);
        let mut quality = HashMap::new();
        quality.insert("DEAD".into(), 0.0);
        quality.insert("PROFIT".into(), 180.0);
        update_auto_recording_pool_with_quality(&mut pool, &ranked, &progress, &quality, 2);
        assert_eq!(pool[0], "PROFIT", "profitable ready symbol must rank first");
    }

    #[test]
    fn unqualified_ready_symbol_rotates_out_for_unrecorded_candidate() {
        let mut pool = vec!["SNDK".to_string(), "SOXL".to_string()];
        let ranked: Vec<String> = vec![
            "SNDK".into(),
            "SOXL".into(),
            "FRESH".into(),
        ];
        let mut progress = HashMap::new();
        progress.insert("SNDK".into(), 60);
        progress.insert("SOXL".into(), 60);
        let mut quality = HashMap::new();
        quality.insert("SNDK".into(), 0.0); // unqualified
        quality.insert("SOXL".into(), 220.0); // qualified
        update_auto_recording_pool_with_quality(&mut pool, &ranked, &progress, &quality, 2);
        assert_eq!(pool[0], "SOXL");
        assert!(pool.contains(&"FRESH".to_string()), "unqualified SNDK must yield slot to FRESH: {pool:?}");
        assert!(!pool.contains(&"SNDK".to_string()));
    }
}
