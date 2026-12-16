//! Pure 3-tier pool scoring/ranking and 24h anti-lookahead rotation backtest.

use serde::{Deserialize, Serialize};

use super::funding::{choose_direction, holding_net_funding_1h};
use super::timing::{basis_bps, effective_take_profit_bps, should_take_profit};
use super::{GateCheck, GateStatus, HedgeDirection, RotationParams};

const MAX_QUOTE_AGE_MS: i64 = 15_000;
const SIGNAL_FILL_DELAY_MS: i64 = 5_000;
const MIN_BACKTEST_MINUTES: f64 = 30.0;
const MIN_HISTORY_WARN_MINUTES: f64 = 30.0;

/// 3-tier classification for common symbols in the rotation pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolTier {
    Tradable = 0,
    Watchlist = 1,
    Filtered = 2,
}

/// Pre-computed snapshot of one common symbol across venue A and venue B.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateInput {
    pub base_symbol: String,
    pub symbol_a: String,
    pub symbol_b: String,
    pub funding_1h_a: f64,
    pub funding_1h_b: f64,
    pub round_trip_cost_bps: Option<f64>,
    pub min_liq_distance_pct: Option<f64>,
    pub sized_qty: Option<f64>,
    pub sized_notional_usd: Option<f64>,
    pub history_minutes: f64,
    pub smooth_60s_bps: Option<f64>,
    pub mean_4h_bps: Option<f64>,
    pub quote_ts_ms: i64,
    pub funding_anomaly: bool,
}

/// Ranked candidate record with tier, composite score, and gate diagnostics.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RankedCandidate {
    pub base_symbol: String,
    pub symbol_a: String,
    pub symbol_b: String,
    pub tier: PoolTier,
    pub score: f64,
    pub direction: Option<HedgeDirection>,
    pub net_funding_apr_pct: f64,
    pub net_funding_bps_per_hour: f64,
    pub round_trip_cost_bps: Option<f64>,
    pub net_24h_edge_bps: f64,
    pub min_liq_distance_pct: Option<f64>,
    pub sized_qty: Option<f64>,
    pub sized_notional_usd: Option<f64>,
    pub history_minutes: f64,
    pub gates: Vec<GateCheck>,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backtest_24h: Option<Backtest24hSummary>,
}

/// Classify, score (`0..=100` finite), and stably rank all pool candidates.
///
/// Ordering is total and permutation-invariant:
/// `tier` asc -> `score` desc -> `net_funding_apr_pct` desc -> `base_symbol` asc.
///
/// Note: `history_minutes < 30.0` still qualifies for `PoolTier::Tradable`
/// (it emits a `Warn` gate instead of filtering out the candidate).
pub fn score_and_rank_pool(
    candidates: &[CandidateInput],
    params: &RotationParams,
    now_ms: i64,
) -> Vec<RankedCandidate> {
    let mut ranked: Vec<RankedCandidate> = candidates
        .iter()
        .map(|c| evaluate_candidate(c, params, now_ms))
        .collect();

    ranked.sort_by(|a, b| {
        a.tier
            .cmp(&b.tier)
            .then_with(|| b.score.total_cmp(&a.score))
            .then_with(|| b.net_funding_apr_pct.total_cmp(&a.net_funding_apr_pct))
            .then_with(|| a.base_symbol.cmp(&b.base_symbol))
    });
    ranked
}

fn evaluate_candidate(
    c: &CandidateInput,
    params: &RotationParams,
    now_ms: i64,
) -> RankedCandidate {
    let mut gates = Vec::with_capacity(6);
    let mut hard_fail_reason: Option<String> = None;

    // 1. Funding anomaly check.
    if c.funding_anomaly {
        gates.push(GateCheck {
            key: "funding_anomaly".to_string(),
            label: "费率口径".to_string(),
            status: GateStatus::Fail,
            detail: "检测到费率周期或批量异常".to_string(),
        });
        hard_fail_reason.get_or_insert_with(|| "费率周期异常".to_string());
    }

    // 2. Quote freshness check.
    let quote_age_ms = if c.quote_ts_ms > 0 {
        (now_ms - c.quote_ts_ms).max(0)
    } else {
        i64::MAX
    };
    if c.quote_ts_ms <= 0 {
        gates.push(GateCheck {
            key: "quote_fresh".to_string(),
            label: "行情时效".to_string(),
            status: GateStatus::Fail,
            detail: "暂无实时盘口".to_string(),
        });
        hard_fail_reason.get_or_insert_with(|| "暂无实时盘口".to_string());
    } else if quote_age_ms > MAX_QUOTE_AGE_MS {
        gates.push(GateCheck {
            key: "quote_fresh".to_string(),
            label: "行情时效".to_string(),
            status: GateStatus::Fail,
            detail: format!("行情已过期 {}s", quote_age_ms / 1000),
        });
        hard_fail_reason.get_or_insert_with(|| "行情过期".to_string());
    } else {
        gates.push(GateCheck {
            key: "quote_fresh".to_string(),
            label: "行情时效".to_string(),
            status: GateStatus::Pass,
            detail: "实时盘口正常".to_string(),
        });
    }

    // 3. Funding direction & APR.
    let sig = choose_direction(c.funding_1h_a, c.funding_1h_b);
    let (direction, net_apr_pct, net_bps_per_hour) = match sig {
        Some(s) => (Some(s.direction), s.net_apr_pct, s.net_bps_per_hour),
        None => {
            gates.push(GateCheck {
                key: "funding_dir".to_string(),
                label: "费率方向".to_string(),
                status: GateStatus::Fail,
                detail: "无有效费率差".to_string(),
            });
            hard_fail_reason.get_or_insert_with(|| "无有效费率差".to_string());
            (None, 0.0, 0.0)
        }
    };

    // 4. Depth & round-trip cost.
    let valid_rtc = c.round_trip_cost_bps.filter(|v| v.is_finite());
    let valid_qty = c.sized_qty.filter(|v| v.is_finite() && *v > 0.0);
    match (valid_rtc, valid_qty) {
        (Some(rtc), Some(_)) if rtc <= params.max_round_trip_cost_bps => {
            gates.push(GateCheck {
                key: "cost".to_string(),
                label: "往返成本".to_string(),
                status: GateStatus::Pass,
                detail: format!("{rtc:.2} bps"),
            });
        }
        (Some(rtc), Some(_)) => {
            gates.push(GateCheck {
                key: "cost".to_string(),
                label: "往返成本".to_string(),
                status: GateStatus::Fail,
                detail: format!(
                    "{rtc:.2} bps > 上限 {:.2} bps",
                    params.max_round_trip_cost_bps
                ),
            });
            hard_fail_reason.get_or_insert_with(|| "往返成本过高".to_string());
        }
        _ => {
            gates.push(GateCheck {
                key: "cost".to_string(),
                label: "往返成本".to_string(),
                status: GateStatus::Fail,
                detail: "盘口深度不足或无法对齐数量".to_string(),
            });
            hard_fail_reason.get_or_insert_with(|| "盘口深度不足".to_string());
        }
    }

    // 5. Liquidation distance.
    let valid_liq = c.min_liq_distance_pct.filter(|v| v.is_finite() && *v >= 0.0);
    match valid_liq {
        Some(liq) if liq >= params.min_liq_distance_pct => {
            gates.push(GateCheck {
                key: "liq".to_string(),
                label: "强平距离".to_string(),
                status: GateStatus::Pass,
                detail: format!("{liq:.1}%"),
            });
        }
        Some(liq) => {
            gates.push(GateCheck {
                key: "liq".to_string(),
                label: "强平距离".to_string(),
                status: GateStatus::Fail,
                detail: format!("{liq:.1}% < 下限 {:.1}%", params.min_liq_distance_pct),
            });
            hard_fail_reason.get_or_insert_with(|| "强平距离不足".to_string());
        }
        None => {
            gates.push(GateCheck {
                key: "liq".to_string(),
                label: "强平距离".to_string(),
                status: GateStatus::Fail,
                detail: "无法评估强平距离".to_string(),
            });
            hard_fail_reason.get_or_insert_with(|| "强平距离未知".to_string());
        }
    }

    // 6. History depth (informational warning only — NEVER filters out Tradable).
    let hist_min = if c.history_minutes.is_finite() && c.history_minutes > 0.0 {
        c.history_minutes
    } else {
        0.0
    };
    if hist_min < MIN_HISTORY_WARN_MINUTES {
        gates.push(GateCheck {
            key: "history".to_string(),
            label: "基差样本".to_string(),
            status: GateStatus::Warn,
            detail: format!("历史仅 {hist_min:.0} 分钟，将直接按当前盘口评估"),
        });
    } else {
        gates.push(GateCheck {
            key: "history".to_string(),
            label: "基差样本".to_string(),
            status: GateStatus::Pass,
            detail: format!("已累计 {hist_min:.0} 分钟"),
        });
    }

    let net_24h_edge_bps = match valid_rtc {
        Some(rtc) => {
            let edge = net_bps_per_hour * 24.0 - rtc;
            if edge.is_finite() { edge } else { 0.0 }
        }
        None => 0.0,
    };

    let (tier, reason) = if let Some(fail_msg) = hard_fail_reason {
        (PoolTier::Filtered, fail_msg)
    } else if net_apr_pct >= params.min_funding_apr_pct && net_24h_edge_bps > 0.0 {
        (PoolTier::Tradable, "满足开仓门槛".to_string())
    } else if net_apr_pct < params.min_funding_apr_pct {
        (
            PoolTier::Watchlist,
            format!(
                "年化 {net_apr_pct:.1}% 低于门槛 {:.1}%",
                params.min_funding_apr_pct
            ),
        )
    } else {
        (PoolTier::Watchlist, "24h 净费率不足以覆盖成本".to_string())
    };

    // Composite score in [0.0, 100.0]:
    // 45% net_24h_edge_bps + 30% low round_trip_cost_bps + 15% net_funding_apr_pct + 10% min_liq_distance_pct.
    let s_edge = (net_24h_edge_bps / 20.0).clamp(0.0, 1.0) * 45.0;
    let s_cost = match valid_rtc {
        Some(rtc) => {
            let denom = params.max_round_trip_cost_bps.max(0.5);
            (1.0 - rtc / denom).clamp(0.0, 1.0) * 30.0
        }
        None => 0.0,
    };
    let s_apr = (net_apr_pct / 100.0).clamp(0.0, 1.0) * 15.0;
    let s_liq = match valid_liq {
        Some(liq) => ((liq - params.min_liq_distance_pct) / 20.0).clamp(0.0, 1.0) * 10.0,
        None => 0.0,
    };
    let raw_score = s_edge + s_cost + s_apr + s_liq;
    let score = if raw_score.is_finite() {
        raw_score.clamp(0.0, 100.0)
    } else {
        0.0
    };

    RankedCandidate {
        base_symbol: c.base_symbol.clone(),
        symbol_a: c.symbol_a.clone(),
        symbol_b: c.symbol_b.clone(),
        tier,
        score,
        direction,
        net_funding_apr_pct: net_apr_pct,
        net_funding_bps_per_hour: net_bps_per_hour,
        round_trip_cost_bps: valid_rtc,
        net_24h_edge_bps,
        min_liq_distance_pct: valid_liq,
        sized_qty: valid_qty,
        sized_notional_usd: c.sized_notional_usd.filter(|v| v.is_finite() && *v > 0.0),
        history_minutes: hist_min,
        gates,
        reason,
        backtest_24h: None,
    }
}

/// One time-series sample for the 24h rotation backtest.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BacktestSample {
    pub ts_ms: i64,
    pub mid_a: f64,
    pub mid_b: f64,
    pub funding_1h_a: f64,
    pub funding_1h_b: f64,
}

/// Result summary of the 24h anti-lookahead rotation backtest.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Backtest24hSummary {
    pub eligible: bool,
    pub duration_minutes: f64,
    pub sample_count: usize,
    pub trades: u32,
    pub funding_pnl_bps: f64,
    pub spread_pnl_bps: f64,
    pub fee_bps: f64,
    pub net_pnl_bps: f64,
    pub max_drawdown_bps: f64,
    pub note: String,
}

#[derive(Clone, Copy)]
struct ActivePos {
    direction: HedgeDirection,
    entry_basis_bps: f64,
    negative_since_ms: Option<i64>,
    last_ts_ms: i64,
    accrued_funding_bps: f64,
}

#[derive(Clone, Copy)]
enum PendingAction {
    Enter {
        direction: HedgeDirection,
        ready_ts_ms: i64,
    },
    Exit {
        ready_ts_ms: i64,
    },
}

fn unrealized_spread_pnl_bps(
    direction: HedgeDirection,
    entry_basis: f64,
    current_basis: f64,
) -> f64 {
    // Long A / Short B profits when basis (A - B) rises; Short A / Long B profits when basis falls.
    match direction {
        HedgeDirection::LongAShortB => current_basis - entry_basis,
        HedgeDirection::ShortALongB => entry_basis - current_basis,
    }
}

/// Pure 24h rotation backtest with strict 5-second signal-to-fill delay (anti-lookahead).
///
/// - Total span `< 30` minutes sets `eligible = false`.
/// - Every entry/exit signal at `ts` executes only at the first sample with
///   `sample.ts_ms >= ts + 5_000`.
/// - Tracks funding carry, spread PnL, real two-leg fees (`fee_bps_a + fee_bps_b` per side),
///   net PnL, and max drawdown in bps.
pub fn backtest_24h_rotation(
    samples: &[BacktestSample],
    params: &RotationParams,
    fee_bps_a: f64,
    fee_bps_b: f64,
) -> Backtest24hSummary {
    let mut valid: Vec<&BacktestSample> = samples
        .iter()
        .filter(|s| {
            s.mid_a.is_finite()
                && s.mid_a > 0.0
                && s.mid_b.is_finite()
                && s.mid_b > 0.0
                && s.funding_1h_a.is_finite()
                && s.funding_1h_b.is_finite()
        })
        .collect();
    valid.sort_by_key(|s| s.ts_ms);

    if valid.len() < 2 {
        return Backtest24hSummary {
            eligible: false,
            duration_minutes: 0.0,
            sample_count: valid.len(),
            trades: 0,
            funding_pnl_bps: 0.0,
            spread_pnl_bps: 0.0,
            fee_bps: 0.0,
            net_pnl_bps: 0.0,
            max_drawdown_bps: 0.0,
            note: "有效样本不足，无法生成 24h 回测".to_string(),
        };
    }

    let first_ts = valid[0].ts_ms;
    let last_ts = valid[valid.len() - 1].ts_ms;
    let duration_minutes = ((last_ts - first_ts).max(0) as f64) / 60_000.0;
    if duration_minutes < MIN_BACKTEST_MINUTES {
        return Backtest24hSummary {
            eligible: false,
            duration_minutes,
            sample_count: valid.len(),
            trades: 0,
            funding_pnl_bps: 0.0,
            spread_pnl_bps: 0.0,
            fee_bps: 0.0,
            net_pnl_bps: 0.0,
            max_drawdown_bps: 0.0,
            note: format!("样本时长仅 {duration_minutes:.1} 分钟（需至少 30 分钟）"),
        };
    }

    let one_way_fee_bps = if fee_bps_a.is_finite() && fee_bps_b.is_finite() {
        fee_bps_a + fee_bps_b
    } else {
        0.0
    };
    let tp_threshold_bps = effective_take_profit_bps(params, (2.0 * one_way_fee_bps).max(0.0));
    let cooldown_ms = if params.cooldown_sec.is_finite() && params.cooldown_sec > 0.0 {
        (params.cooldown_sec * 1_000.0) as i64
    } else {
        0
    };

    let mut pos: Option<ActivePos> = None;
    let mut pending: Option<PendingAction> = None;
    let mut last_exit_ts_ms: Option<i64> = None;

    let mut trades: u32 = 0;
    let mut realized_funding_bps: f64 = 0.0;
    let mut realized_spread_bps: f64 = 0.0;
    let mut total_fee_bps: f64 = 0.0;
    let mut peak_equity_bps: f64 = 0.0;
    let mut max_drawdown_bps: f64 = 0.0;

    for s in &valid {
        let Some(cur_basis) = basis_bps(s.mid_a, s.mid_b) else {
            continue;
        };

        // 1. Accrue funding carry on open position.
        if let Some(ref mut p) = pos {
            let dt_hours = ((s.ts_ms - p.last_ts_ms).max(0) as f64) / 3_600_000.0;
            if let Some(net_1h) = holding_net_funding_1h(p.direction, s.funding_1h_a, s.funding_1h_b)
            {
                p.accrued_funding_bps += net_1h * 10_000.0 * dt_hours;
                if net_1h < 0.0 {
                    p.negative_since_ms.get_or_insert(s.ts_ms);
                } else {
                    p.negative_since_ms = None;
                }
            }
            p.last_ts_ms = s.ts_ms;
        }

        // 2. Execute pending action once the 5-second delay has elapsed.
        if let Some(act) = pending {
            match act {
                PendingAction::Enter {
                    direction,
                    ready_ts_ms,
                } if s.ts_ms >= ready_ts_ms && pos.is_none() => {
                    pos = Some(ActivePos {
                        direction,
                        entry_basis_bps: cur_basis,
                        negative_since_ms: None,
                        last_ts_ms: s.ts_ms,
                        accrued_funding_bps: 0.0,
                    });
                    total_fee_bps += one_way_fee_bps;
                    pending = None;
                }
                PendingAction::Exit { ready_ts_ms } if s.ts_ms >= ready_ts_ms => {
                    if let Some(p) = pos.take() {
                        let spread =
                            unrealized_spread_pnl_bps(p.direction, p.entry_basis_bps, cur_basis);
                        realized_spread_bps += spread;
                        realized_funding_bps += p.accrued_funding_bps;
                        total_fee_bps += one_way_fee_bps;
                        trades += 1;
                        last_exit_ts_ms = Some(s.ts_ms);
                    }
                    pending = None;
                }
                _ => {}
            }
        }

        // 3. Update mark-to-market equity and drawdown.
        let (unr_spread, unr_funding) = match pos {
            Some(p) => (
                unrealized_spread_pnl_bps(p.direction, p.entry_basis_bps, cur_basis),
                p.accrued_funding_bps,
            ),
            None => (0.0, 0.0),
        };
        let equity_bps =
            realized_funding_bps + realized_spread_bps + unr_funding + unr_spread - total_fee_bps;
        if equity_bps > peak_equity_bps {
            peak_equity_bps = equity_bps;
        }
        let dd = (peak_equity_bps - equity_bps).max(0.0);
        if dd > max_drawdown_bps {
            max_drawdown_bps = dd;
        }

        // 4. Generate new signals (only when no pending order is in flight).
        if pending.is_some() {
            continue;
        }
        if let Some(p) = pos {
            let net_unr = unr_spread + unr_funding - 2.0 * one_way_fee_bps;
            let tp_hit = should_take_profit(net_unr, tp_threshold_bps);
            let neg_exit = matches!(
                super::funding::evaluate_funding_exit(
                    p.direction,
                    s.funding_1h_a,
                    s.funding_1h_b,
                    p.negative_since_ms,
                    s.ts_ms,
                    params.exit_negative_funding_hours,
                ),
                super::funding::FundingExitDecision::ExitNegativeFunding { .. }
            );
            if tp_hit || neg_exit {
                pending = Some(PendingAction::Exit {
                    ready_ts_ms: s.ts_ms + SIGNAL_FILL_DELAY_MS,
                });
            }
        } else {
            let in_cooldown = last_exit_ts_ms
                .map(|t| s.ts_ms - t < cooldown_ms)
                .unwrap_or(false);
            if !in_cooldown {
                if let Some(sig) = choose_direction(s.funding_1h_a, s.funding_1h_b) {
                    if sig.net_apr_pct >= params.min_funding_apr_pct {
                        pending = Some(PendingAction::Enter {
                            direction: sig.direction,
                            ready_ts_ms: s.ts_ms + SIGNAL_FILL_DELAY_MS,
                        });
                    }
                }
            }
        }
    }

    // Include open-position mark-to-market at the end of the window.
    let (end_spread, end_funding) = match pos {
        Some(p) => {
            let last = valid[valid.len() - 1];
            let end_basis = basis_bps(last.mid_a, last.mid_b).unwrap_or(p.entry_basis_bps);
            (
                unrealized_spread_pnl_bps(p.direction, p.entry_basis_bps, end_basis),
                p.accrued_funding_bps,
            )
        }
        None => (0.0, 0.0),
    };

    let funding_pnl_bps = realized_funding_bps + end_funding;
    let spread_pnl_bps = realized_spread_bps + end_spread;
    let net_pnl_bps = funding_pnl_bps + spread_pnl_bps - total_fee_bps;

    Backtest24hSummary {
        eligible: true,
        duration_minutes,
        sample_count: valid.len(),
        trades,
        funding_pnl_bps,
        spread_pnl_bps,
        fee_bps: total_fee_bps,
        net_pnl_bps,
        max_drawdown_bps,
        note: format!("已回测 {duration_minutes:.0} 分钟（严格 5s 延迟成交）"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn mk_candidate(sym: &str, f_a: f64, f_b: f64, rtc: Option<f64>, liq: Option<f64>, hist: f64) -> CandidateInput {
        CandidateInput {
            base_symbol: sym.to_string(),
            symbol_a: sym.to_string(),
            symbol_b: sym.to_string(),
            funding_1h_a: f_a,
            funding_1h_b: f_b,
            round_trip_cost_bps: rtc,
            min_liq_distance_pct: liq,
            sized_qty: rtc.map(|_| 1.0),
            sized_notional_usd: rtc.map(|_| 100.0),
            history_minutes: hist,
            smooth_60s_bps: None,
            mean_4h_bps: None,
            quote_ts_ms: 100_000,
            funding_anomaly: false,
        }
    }

    #[test]
    fn short_history_still_qualifies_as_tradable() {
        let params = RotationParams::default();
        let c = mk_candidate("BTC", 0.0001, 0.0005, Some(1.5), Some(15.0), 5.0);
        let ranked = score_and_rank_pool(&[c], &params, 101_000);
        assert_eq!(ranked.len(), 1);
        assert_eq!(ranked[0].tier, PoolTier::Tradable);
        assert!(ranked[0]
            .gates
            .iter()
            .any(|g| g.key == "history" && g.status == GateStatus::Warn));
    }

    #[test]
    fn backtest_under_30m_is_not_eligible() {
        let params = RotationParams::default();
        let samples = vec![
            BacktestSample {
                ts_ms: 0,
                mid_a: 100.0,
                mid_b: 100.0,
                funding_1h_a: 0.0,
                funding_1h_b: 0.0005,
            },
            BacktestSample {
                ts_ms: 20 * 60_000, // 20m < 30m
                mid_a: 100.0,
                mid_b: 100.0,
                funding_1h_a: 0.0,
                funding_1h_b: 0.0005,
            },
        ];
        let res = backtest_24h_rotation(&samples, &params, 1.0, 1.0);
        assert!(!res.eligible);
    }

    #[test]
    fn backtest_enforces_5s_anti_lookahead_delay() {
        let params = RotationParams::default();
        // Signal fires at t=0, price jumps massively at t=2_000ms (before 5s delay),
        // then settles flat at t=5_000ms..60m. Entry MUST happen at t=5_000ms,
        // NOT capturing the pre-5s jump.
        let mut samples = vec![
            BacktestSample {
                ts_ms: 0,
                mid_a: 100.0,
                mid_b: 100.0, // basis 0 bps
                funding_1h_a: 0.0,
                funding_1h_b: 0.0005, // ~438% APR -> signal fires at t=0
            },
            BacktestSample {
                ts_ms: 2_000,
                mid_a: 105.0, // huge spike before 5s delay
                mid_b: 100.0,
                funding_1h_a: 0.0,
                funding_1h_b: 0.0005,
            },
            BacktestSample {
                ts_ms: 5_000,
                mid_a: 105.0, // actual fill happens here (basis ~487.8 bps)
                mid_b: 100.0,
                funding_1h_a: 0.0,
                funding_1h_b: 0.0005,
            },
            BacktestSample {
                ts_ms: 35 * 60_000,
                mid_a: 105.0, // unchanged since t=5_000 -> spread PnL must be ~0!
                mid_b: 100.0,
                funding_1h_a: 0.0,
                funding_1h_b: 0.0005,
            },
        ];
        // Add a final point at 40m
        samples.push(BacktestSample {
            ts_ms: 40 * 60_000,
            mid_a: 105.0,
            mid_b: 100.0,
            funding_1h_a: 0.0,
            funding_1h_b: 0.0005,
        });

        let res = backtest_24h_rotation(&samples, &params, 1.0, 1.0);
        assert!(res.eligible);
        // If lookahead had happened at t=0, spread_pnl_bps would be ~487 bps.
        // With strict 5s delay, entry is at t=5_000 so spread_pnl_bps is 0.
        assert!(res.spread_pnl_bps.abs() < 1e-6);
        assert!(res.funding_pnl_bps > 0.0);
    }

    proptest! {
        #[test]
        fn prop_ranking_bounds_tier_order_and_permutation_invariance(
            raw in prop::collection::vec(
                (
                    "[A-Z]{2,5}",
                    -0.002f64..0.002f64,
                    -0.002f64..0.002f64,
                    prop::option::of(0.1f64..10.0f64),
                    prop::option::of(1.0f64..30.0f64),
                    0.0f64..240.0f64,
                ),
                1..20
            )
        ) {
            let params = RotationParams::default();
            // Deduplicate base_symbol so permutation comparison is exact.
            let mut seen = std::collections::HashSet::new();
            let mut candidates: Vec<CandidateInput> = Vec::new();
            for (sym, fa, fb, rtc, liq, hist) in raw {
                if seen.insert(sym.clone()) {
                    candidates.push(mk_candidate(&sym, fa, fb, rtc, liq, hist));
                }
            }

            let ranked = score_and_rank_pool(&candidates, &params, 101_000);
            for item in &ranked {
                prop_assert!(item.score.is_finite());
                prop_assert!(item.score >= 0.0 && item.score <= 100.0);
            }
            for win in ranked.windows(2) {
                prop_assert!(win[0].tier <= win[1].tier);
            }

            // Reversed input order must yield identical ranked output.
            let mut reversed = candidates;
            reversed.reverse();
            let ranked_rev = score_and_rank_pool(&reversed, &params, 101_000);
            prop_assert_eq!(ranked, ranked_rev);
        }
    }

    #[test]
    fn missing_quote_ts_fails_freshness_and_unsorted_backtest_matches_sorted() {
        let params = RotationParams::default();
        let mut c = mk_candidate("ETH", 0.0005, 0.0, Some(5.0), Some(15.0), 60.0);
        c.quote_ts_ms = 0;
        let ranked = score_and_rank_pool(&[c], &params, 100_000);
        assert_eq!(ranked[0].tier, PoolTier::Filtered);
        assert!(ranked[0].gates.iter().any(|g| g.key == "quote_fresh" && g.status == GateStatus::Fail));

        let sorted: Vec<BacktestSample> = (0..40)
            .map(|i| BacktestSample {
                ts_ms: 1_000_000 + i * 60_000,
                mid_a: 100.0 + (i % 3) as f64 * 0.01,
                mid_b: 100.0,
                funding_1h_a: -0.0002,
                funding_1h_b: 0.0002,
            })
            .collect();
        let mut reversed = sorted.clone();
        reversed.reverse();
        let a = backtest_24h_rotation(&sorted, &params, 1.0, 1.0);
        let b = backtest_24h_rotation(&reversed, &params, 1.0, 1.0);
        assert!(a.eligible);
        assert_eq!(a.eligible, b.eligible);
        assert_eq!(a.trades, b.trades);
        assert!((a.net_pnl_bps - b.net_pnl_bps).abs() < 1e-9);
    }
}
