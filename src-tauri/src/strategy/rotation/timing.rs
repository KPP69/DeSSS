//! Rolling basis midline ring buffer and entry/exit timing gate for `费率对冲轮换`.
//!
//! Pure, zero-I/O module ported from `Parallax-Hedge v1.12.0`:
//! - Maintains a time-windowed ring of `(ts_ms, basis_bps)` samples over `basis_window_hours`.
//! - Smooths the live basis over `SMOOTH_MS` (`60_000 ms`) to suppress single-tick noise.
//! - Requires at least `MIN_WINDOW_MS` (`1_800_000 ms` = 30 min) of history before enforcing
//!   basis-edge gating; until warm (or once `timing_timeout_min` elapses), falls back cleanly.
//! - Blocks opens when raw open basis exceeds `MAX_OPEN_BASIS_BPS` (`300.0 bps`).

use std::collections::VecDeque;

/// Smoothing window for current live basis (60 seconds).
pub const SMOOTH_MS: i64 = 60_000;

/// Minimum window history required before basis-edge gating is considered warm (30 minutes).
pub const MIN_WINDOW_MS: i64 = 1_800_000;

/// Maximum staleness of the latest sample before the ring is considered stale (45 seconds).
pub const FRESH_MS: i64 = 45_000;

/// Hard safety cap on absolute open basis (300 bps = 3%).
pub const MAX_OPEN_BASIS_BPS: f64 = 300.0;

/// Decision produced by the entry/exit basis timing gate.
#[derive(Debug, Clone, PartialEq)]
pub enum TimingDecision {
    /// Edge is favorable — proceed immediately.
    Execute { edge_bps: f64, reason: &'static str },
    /// Timing timeout elapsed — proceed at market/maker despite neutral basis.
    TimeoutExecute { waited_sec: f64, edge_bps: Option<f64> },
    /// Edge not yet reached — wait and re-check on next tick.
    Wait { edge_bps: f64, needed_bps: f64 },
    /// Hard safety block (e.g. extreme basis > 300 bps).
    Blocked { reason: &'static str, basis_bps: f64 },
}

/// Snapshot of rolling basis statistics for diagnostics (`信号数据`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BasisStats {
    pub sample_count: usize,
    pub span_ms: i64,
    pub is_warm: bool,
    pub is_fresh: bool,
    pub smoothed_basis_bps: Option<f64>,
    pub midline_bps: Option<f64>,
}

/// Time-windowed basis ring buffer (`basis_bps = (px_b - px_a) / mid * 10_000`).
#[derive(Debug, Clone)]
pub struct BasisMidlineRing {
    window_ms: i64,
    samples: VecDeque<(i64, f64)>,
}

impl BasisMidlineRing {
    pub fn new(window_hours: f64) -> Self {
        let clamped_h = if window_hours.is_finite() {
            window_hours.clamp(0.5, 48.0)
        } else {
            4.0
        };
        Self {
            window_ms: (clamped_h * 3_600_000.0) as i64,
            samples: VecDeque::with_capacity(512),
        }
    }

    pub fn window_ms(&self) -> i64 {
        self.window_ms
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// Push a finite `(ts_ms, basis_bps)` sample and evict samples older than `ts_ms - window_ms`.
    pub fn push(&mut self, ts_ms: i64, basis_bps: f64) {
        if !basis_bps.is_finite() {
            return;
        }
        if let Some(&(last_ts, _)) = self.samples.back() {
            if ts_ms < last_ts {
                return;
            }
        }
        self.samples.push_back((ts_ms, basis_bps));
        let cutoff = ts_ms.saturating_sub(self.window_ms);
        while let Some(&(front_ts, _)) = self.samples.front() {
            if front_ts < cutoff {
                self.samples.pop_front();
            } else {
                break;
            }
        }
    }

    /// Compute rolling statistics at `now_ms`.
    pub fn stats(&self, now_ms: i64) -> BasisStats {
        let Some(&(first_ts, _)) = self.samples.front() else {
            return BasisStats {
                sample_count: 0,
                span_ms: 0,
                is_warm: false,
                is_fresh: false,
                smoothed_basis_bps: None,
                midline_bps: None,
            };
        };
        let &(last_ts, _) = self.samples.back().unwrap_or(&(first_ts, 0.0));
        let span_ms = (last_ts - first_ts).max(0);
        let is_warm = span_ms >= MIN_WINDOW_MS && self.samples.len() >= 10;
        let is_fresh = (now_ms - last_ts).abs() <= FRESH_MS;

        // Smoothed current basis: mean over the most recent SMOOTH_MS.
        let smooth_cutoff = last_ts.saturating_sub(SMOOTH_MS);
        let mut smooth_sum = 0.0;
        let mut smooth_n = 0usize;
        let mut all_sum = 0.0;
        for &(ts, val) in &self.samples {
            all_sum += val;
            if ts >= smooth_cutoff {
                smooth_sum += val;
                smooth_n += 1;
            }
        }
        let smoothed = if smooth_n > 0 {
            Some(smooth_sum / smooth_n as f64)
        } else {
            None
        };
        let midline = Some(all_sum / self.samples.len() as f64);

        BasisStats {
            sample_count: self.samples.len(),
            span_ms,
            is_warm,
            is_fresh,
            smoothed_basis_bps: smoothed,
            midline_bps: midline,
        }
    }

    /// Evaluate entry timing for a hedge direction.
    ///
    /// Convention: `basis_bps = (px_b - px_a) / mid * 10_000`.
    /// - `long_a_short_b == true`: buying A, selling B → favorable when `basis_bps` is HIGH
    ///   (`edge_bps = smoothed - midline`).
    /// - `long_a_short_b == false`: selling A, buying B → favorable when `basis_bps` is LOW
    ///   (`edge_bps = midline - smoothed`).
    pub fn evaluate_entry(
        &self,
        now_ms: i64,
        wait_started_ms: i64,
        current_basis_bps: f64,
        long_a_short_b: bool,
        entry_edge_bps: f64,
        timing_timeout_min: f64,
    ) -> TimingDecision {
        if current_basis_bps.is_finite() && current_basis_bps.abs() > MAX_OPEN_BASIS_BPS {
            return TimingDecision::Blocked {
                reason: "开仓基差超过 300 bps 安全上限",
                basis_bps: current_basis_bps,
            };
        }
        let stats = self.stats(now_ms);
        let waited_sec = ((now_ms - wait_started_ms).max(0) as f64) / 1000.0;
        let timeout_sec = timing_timeout_min.max(0.0) * 60.0;

        if entry_edge_bps <= 0.0 || !stats.is_warm || !stats.is_fresh {
            return TimingDecision::Execute {
                edge_bps: 0.0,
                reason: if entry_edge_bps <= 0.0 {
                    "基差门槛为 0，立即执行"
                } else {
                    "基差窗口预热中，直接执行"
                },
            };
        }

        let (Some(smoothed), Some(midline)) = (stats.smoothed_basis_bps, stats.midline_bps) else {
            return TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "基差样本不足，直接执行",
            };
        };

        let edge_bps = if long_a_short_b {
            smoothed - midline
        } else {
            midline - smoothed
        };

        if edge_bps >= entry_edge_bps {
            TimingDecision::Execute {
                edge_bps,
                reason: "开仓基差达到优势门槛",
            }
        } else if timeout_sec > 0.0 && waited_sec >= timeout_sec {
            TimingDecision::TimeoutExecute {
                waited_sec,
                edge_bps: Some(edge_bps),
            }
        } else {
            TimingDecision::Wait {
                edge_bps,
                needed_bps: entry_edge_bps,
            }
        }
    }

    /// Evaluate exit timing (opposite sign of entry edge).
    pub fn evaluate_exit(
        &self,
        now_ms: i64,
        wait_started_ms: i64,
        long_a_short_b: bool,
        exit_edge_bps: f64,
        timing_timeout_min: f64,
    ) -> TimingDecision {
        let stats = self.stats(now_ms);
        let waited_sec = ((now_ms - wait_started_ms).max(0) as f64) / 1000.0;
        let timeout_sec = timing_timeout_min.max(0.0) * 60.0;

        if exit_edge_bps <= 0.0 || !stats.is_warm || !stats.is_fresh {
            return TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "平仓择时直接执行",
            };
        }
        let (Some(smoothed), Some(midline)) = (stats.smoothed_basis_bps, stats.midline_bps) else {
            return TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "平仓基差样本不足，直接执行",
            };
        };

        // Closing Long A / Short B means selling A, buying B → favorable when basis is LOW.
        let edge_bps = if long_a_short_b {
            midline - smoothed
        } else {
            smoothed - midline
        };

        if edge_bps >= exit_edge_bps {
            TimingDecision::Execute {
                edge_bps,
                reason: "平仓基差达到优势门槛",
            }
        } else if timeout_sec > 0.0 && waited_sec >= timeout_sec {
            TimingDecision::TimeoutExecute {
                waited_sec,
                edge_bps: Some(edge_bps),
            }
        } else {
            TimingDecision::Wait {
                edge_bps,
                needed_bps: exit_edge_bps,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn blocks_open_when_basis_exceeds_300_bps() {
        let ring = BasisMidlineRing::new(4.0);
        let d = ring.evaluate_entry(10_000, 0, 305.0, true, 2.0, 30.0);
        assert!(matches!(d, TimingDecision::Blocked { .. }));
    }

    #[test]
    fn waits_until_edge_or_timeout_once_warm() {
        let mut ring = BasisMidlineRing::new(4.0);
        // Push 40 minutes of 0.0 bps samples (1 per minute).
        for m in 0..40 {
            ring.push(m * 60_000, 0.0);
        }
        let now = 39 * 60_000;
        // Edge is 0 < 2.0 -> Wait
        let d_wait = ring.evaluate_entry(now, now, 0.0, true, 2.0, 30.0);
        assert!(matches!(d_wait, TimingDecision::Wait { .. }));
        // After 30 min timeout -> TimeoutExecute
        let d_to = ring.evaluate_entry(now, now - 31 * 60_000, 0.0, true, 2.0, 30.0);
        assert!(matches!(d_to, TimingDecision::TimeoutExecute { .. }));
        // Push a favorable 10 bps spike -> Execute
        ring.push(now + 60_000, 10.0);
        let d_exec = ring.evaluate_entry(now + 60_000, now, 10.0, true, 2.0, 30.0);
        assert!(matches!(d_exec, TimingDecision::Execute { .. }));
    }

    proptest! {
        #[test]
        fn midline_always_within_sample_bounds_and_window_enforced(
            vals in prop::collection::vec(-100.0f64..100.0f64, 1..60),
            window_h in 0.5f64..12.0f64,
        ) {
            let mut ring = BasisMidlineRing::new(window_h);
            let mut ts = 1_000_000i64;
            for v in &vals {
                ring.push(ts, *v);
                ts += 60_000;
            }
            let stats = ring.stats(ts - 60_000);
            prop_assert!(stats.span_ms <= ring.window_ms());
            if let Some(mid) = stats.midline_bps {
                let min_v = vals.iter().copied().fold(f64::INFINITY, f64::min);
                let max_v = vals.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                prop_assert!(mid >= min_v - 1e-9 && mid <= max_v + 1e-9);
            }
        }
    }
}
