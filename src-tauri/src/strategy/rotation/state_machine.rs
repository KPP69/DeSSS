//! Pure 7-state finite state machine for `费率对冲轮换`.
//!
//! Zero I/O, zero network, zero side effects — every transition is a deterministic pure
//! function `(RotationState, RotationEvent, &RotationParams) -> (RotationState, Vec<RotationCommand>)`.
//!
//! Core safety invariants:
//! - Never auto-disables a strategy on error, rescue, or close (redline).
//! - Unhedged single-leg detection always transitions to `Reconciling` before resuming.
//! - Venue trading-bound errors (e.g. Arcus price band) transition to `Paused` for
//!   `ARCUS_BOUND_PAUSE_MINUTES` (`30` min) rather than spinning in a hot retry loop.

use serde::{Deserialize, Serialize};

use crate::strategy::funding::DirectionChoice;
use crate::strategy::rotation::corridor::CorridorPlan;
use crate::strategy::rotation::params::RotationParams;

/// Hedge size imbalance tolerance (`2%`) below which two legs are considered hedged.
pub const HEDGED_SIZE_TOLERANCE: f64 = 0.02;

/// Minimum hold duration (seconds) before early floating take-profit may trigger.
pub const TAKE_PROFIT_MIN_HOLD_SEC: i64 = 120;

/// Pause duration (minutes) when a venue returns a trading price-bound error.
pub const TRADING_BOUND_PAUSE_MINUTES: i64 = 30;

/// 7-state lifecycle for one rotation strategy instance.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum RotationPhase {
    /// Flat on both legs; scanning `信号数据` for the best tradable symbol.
    #[default]
    Idle,
    /// Waiting on entry timing gate or executing open legs.
    Opening,
    /// Both legs hedged and active; monitoring corridor, protective TP/SL, funding, and hold time.
    Holding,
    /// Waiting on exit timing gate or executing close legs.
    Closing,
    /// Single-leg imbalance or orphan detected; flattening excess before returning to `Cooldown`.
    Reconciling,
    /// Temporarily paused (e.g. venue trading bound hit) until `resume_at_ms`.
    Paused,
    /// Post-close cooldown until `resume_at_ms` before scanning for the next cycle.
    Cooldown,
}

impl RotationPhase {
    pub fn label_cn(self) -> &'static str {
        match self {
            Self::Idle => "扫描中",
            Self::Opening => "建仓中",
            Self::Holding => "持仓监控",
            Self::Closing => "平仓中",
            Self::Reconciling => "单腿修复",
            Self::Paused => "暂停保护",
            Self::Cooldown => "冷却中",
        }
    }
}

/// Persisted runtime snapshot for one rotation strategy instance (stored in `rotation_state`).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RotationState {
    pub phase: RotationPhase,
    pub active_symbol: Option<String>,
    pub direction: Option<DirectionChoice>,
    pub anchor_px: Option<f64>,
    pub safe_leverage: Option<f64>,
    pub target_qty: Option<f64>,
    pub opened_at_ms: Option<i64>,
    pub wait_started_ms: Option<i64>,
    pub resume_at_ms: Option<i64>,
    pub last_reason: Option<String>,
    pub cycle_count: u64,
}

/// Live position summary observed from both legs.
#[derive(Clone, Copy, Debug, Default)]
pub struct ObservedLegs {
    /// Signed quantity on Leg A (+long, -short, 0 flat).
    pub qty_a: f64,
    /// Signed quantity on Leg B (+long, -short, 0 flat).
    pub qty_b: f64,
    /// Combined unrealized PnL (USD) across both legs.
    pub unrealized_pnl_usd: f64,
    /// Current mark price of the active symbol.
    pub mark_px: f64,
    /// Estimated round-trip execution cost in USD (fees + depth).
    pub est_round_trip_cost_usd: f64,
}

impl ObservedLegs {
    pub fn both_flat(&self, step_size: f64) -> bool {
        let eps = step_size.max(1e-9);
        self.qty_a.abs() < eps && self.qty_b.abs() < eps
    }

    /// True if both legs are non-zero, opposite sign, and within `HEDGED_SIZE_TOLERANCE`.
    pub fn is_hedged(&self, step_size: f64) -> bool {
        let eps = step_size.max(1e-9);
        if self.qty_a.abs() < eps || self.qty_b.abs() < eps {
            return false;
        }
        if self.qty_a.signum() == self.qty_b.signum() {
            return false;
        }
        let max_q = self.qty_a.abs().max(self.qty_b.abs());
        let diff = (self.qty_a.abs() - self.qty_b.abs()).abs();
        diff / max_q <= HEDGED_SIZE_TOLERANCE
    }
}

/// Events fed into the pure rotation state machine.
#[derive(Clone, Debug)]
pub enum RotationEvent {
    /// A best candidate symbol was selected while `Idle`.
    CandidateSelected {
        now_ms: i64,
        symbol: String,
        direction: DirectionChoice,
        anchor_px: f64,
        safe_leverage: f64,
        target_qty: f64,
    },
    /// Open execution succeeded and both legs are hedged.
    OpenCompleted {
        now_ms: i64,
        anchor_px: f64,
        filled_qty: f64,
    },
    /// Open execution aborted with both legs flat (no fill or clean rollback).
    OpenAborted { now_ms: i64, reason: String },
    /// Periodic holding tick with live positions, corridor plan, and current net APR.
    HoldingTick {
        now_ms: i64,
        legs: ObservedLegs,
        step_size: f64,
        corridor: Option<CorridorPlan>,
        current_net_apr_pct: Option<f64>,
        better_candidate_available: bool,
    },
    /// Close execution finished and both legs are flat.
    CloseCompleted { now_ms: i64, reason: String },
    /// Single-leg imbalance or orphan detected in any active phase.
    ImbalanceDetected { now_ms: i64, reason: String },
    /// Reconcile finished flattening excess leg.
    ReconcileCompleted { now_ms: i64, reason: String },
    /// Venue rejected order with a trading price-bound error.
    TradingBoundHit { now_ms: i64, reason: String },
    /// Timer tick (checks `Paused` / `Cooldown` expiry).
    TimerTick { now_ms: i64 },
}

/// High-level commands returned by the pure transition function for `exec.rs` to perform.
#[derive(Clone, Debug, PartialEq)]
pub enum RotationCommand {
    /// Emit a Chinese status log under source `"策略"`.
    Log(String),
    /// Begin open execution for `(symbol, direction, target_qty, safe_leverage)`.
    StartOpen {
        symbol: String,
        direction: DirectionChoice,
        target_qty: f64,
        safe_leverage: f64,
    },
    /// Synchronize protective TP/SL orders on both legs.
    SyncProtect,
    /// Begin close execution for the active symbol (`urgent == true` bypasses exit timing wait).
    StartClose { reason: String, urgent: bool },
    /// Flatten excess single-leg exposure.
    ReconcileOrphan { reason: String },
    /// Record a completed cycle to `rotation_cycles`.
    RecordCycle { reason: String },
}

/// Pure transition function: `(state, event, params) -> (next_state, commands)`.
pub fn step(
    state: &RotationState,
    event: RotationEvent,
    params: &RotationParams,
) -> (RotationState, Vec<RotationCommand>) {
    let mut next = state.clone();
    let mut cmds = Vec::new();

    match event {
        RotationEvent::TradingBoundHit { now_ms, reason } => {
            next.phase = RotationPhase::Paused;
            next.resume_at_ms = Some(now_ms + TRADING_BOUND_PAUSE_MINUTES * 60_000);
            next.last_reason = Some(reason.clone());
            cmds.push(RotationCommand::Log(format!(
                "触发交易所价格边界保护，暂停 {} 分钟: {reason}",
                TRADING_BOUND_PAUSE_MINUTES
            )));
        }

        RotationEvent::ImbalanceDetected { now_ms, reason } => {
            next.phase = RotationPhase::Reconciling;
            next.wait_started_ms = Some(now_ms);
            next.last_reason = Some(reason.clone());
            cmds.push(RotationCommand::ReconcileOrphan { reason });
        }

        RotationEvent::ReconcileCompleted { now_ms, reason } => {
            next.phase = RotationPhase::Cooldown;
            next.active_symbol = None;
            next.direction = None;
            next.anchor_px = None;
            next.target_qty = None;
            next.opened_at_ms = None;
            next.resume_at_ms = Some(now_ms + (params.cooldown_seconds.max(0.0) * 1000.0) as i64);
            next.last_reason = Some(reason.clone());
            cmds.push(RotationCommand::Log(format!("单腿修复完成，进入冷却: {reason}")));
        }

        RotationEvent::TimerTick { now_ms } => {
            if matches!(next.phase, RotationPhase::Paused | RotationPhase::Cooldown) {
                if let Some(resume_at) = next.resume_at_ms {
                    if now_ms >= resume_at {
                        let prev = next.phase;
                        next.phase = RotationPhase::Idle;
                        next.resume_at_ms = None;
                        next.last_reason = Some(format!("{}结束，恢复扫描", prev.label_cn()));
                    }
                } else {
                    next.phase = RotationPhase::Idle;
                }
            }
        }

        RotationEvent::CandidateSelected {
            now_ms,
            symbol,
            direction,
            anchor_px,
            safe_leverage,
            target_qty,
        } => {
            if next.phase == RotationPhase::Idle {
                next.phase = RotationPhase::Opening;
                next.active_symbol = Some(symbol.clone());
                next.direction = Some(direction);
                next.anchor_px = Some(anchor_px);
                next.safe_leverage = Some(safe_leverage);
                next.target_qty = Some(target_qty);
                next.wait_started_ms = Some(now_ms);
                next.last_reason = Some(format!("锁定最优标的 {symbol} ({})", direction.label_cn()));
                cmds.push(RotationCommand::StartOpen {
                    symbol,
                    direction,
                    target_qty,
                    safe_leverage,
                });
            }
        }

        RotationEvent::OpenCompleted {
            now_ms,
            anchor_px,
            filled_qty,
        } => {
            if next.phase == RotationPhase::Opening {
                next.phase = RotationPhase::Holding;
                next.anchor_px = Some(anchor_px);
                next.target_qty = Some(filled_qty);
                next.opened_at_ms = Some(now_ms);
                next.wait_started_ms = None;
                next.last_reason = Some("双腿建仓完成，进入持仓监控".into());
                if params.protect_orders {
                    cmds.push(RotationCommand::SyncProtect);
                }
            }
        }

        RotationEvent::OpenAborted { now_ms, reason } => {
            if next.phase == RotationPhase::Opening {
                next.phase = RotationPhase::Cooldown;
                next.active_symbol = None;
                next.direction = None;
                next.anchor_px = None;
                next.target_qty = None;
                next.wait_started_ms = None;
                next.resume_at_ms =
                    Some(now_ms + (params.cooldown_seconds.max(10.0) * 1000.0) as i64);
                next.last_reason = Some(reason.clone());
                cmds.push(RotationCommand::Log(format!("建仓中止，进入冷却: {reason}")));
            }
        }

        RotationEvent::HoldingTick {
            now_ms,
            legs,
            step_size,
            corridor,
            current_net_apr_pct,
            better_candidate_available,
        } => {
            if next.phase != RotationPhase::Holding {
                return (next, cmds);
            }
            // 1. Check live position integrity first.
            if legs.both_flat(step_size) {
                next.phase = RotationPhase::Cooldown;
                next.active_symbol = None;
                next.direction = None;
                next.anchor_px = None;
                next.target_qty = None;
                next.opened_at_ms = None;
                next.cycle_count += 1;
                next.resume_at_ms =
                    Some(now_ms + (params.cooldown_seconds.max(0.0) * 1000.0) as i64);
                next.last_reason = Some("持仓已归零（可能触发保护单），进入冷却".into());
                cmds.push(RotationCommand::RecordCycle {
                    reason: "保护单或外部已平仓".into(),
                });
                return (next, cmds);
            }
            if !legs.is_hedged(step_size) {
                next.phase = RotationPhase::Reconciling;
                next.wait_started_ms = Some(now_ms);
                let reason = format!(
                    "持仓失衡 (A={:.6}, B={:.6})，触发单腿修复",
                    legs.qty_a, legs.qty_b
                );
                next.last_reason = Some(reason.clone());
                cmds.push(RotationCommand::ReconcileOrphan { reason });
                return (next, cmds);
            }

            let held_sec = next
                .opened_at_ms
                .map(|t| (now_ms - t).max(0) / 1000)
                .unwrap_or(0);
            let min_hold_sec = (params.hold_minutes * 60.0) as i64;
            let max_hold_sec = (params.hold_minutes_max * 60.0) as i64;

            // 2. Urgent corridor breach exit.
            if let Some(plan) = corridor {
                if crate::strategy::rotation::corridor::is_close_corridor_breached(
                    legs.mark_px,
                    &plan,
                ) {
                    next.phase = RotationPhase::Closing;
                    next.wait_started_ms = Some(now_ms);
                    let reason = format!(
                        "价格触及平仓走廊 (mark={:.4}, [{:.4}, {:.4}])",
                        legs.mark_px, plan.lower_close_px, plan.upper_close_px
                    );
                    next.last_reason = Some(reason.clone());
                    cmds.push(RotationCommand::StartClose {
                        reason,
                        urgent: true,
                    });
                    return (next, cmds);
                }
            }

            // 3. Max hold timeout exit.
            if held_sec >= max_hold_sec {
                next.phase = RotationPhase::Closing;
                next.wait_started_ms = Some(now_ms);
                let reason = format!("达到轮换周期上限 ({:.0} 分钟)", params.hold_minutes_max);
                next.last_reason = Some(reason.clone());
                cmds.push(RotationCommand::StartClose {
                    reason,
                    urgent: false,
                });
                return (next, cmds);
            }

            // 4. Early floating take-profit (only after TAKE_PROFIT_MIN_HOLD_SEC = 120s).
            if params.take_profit_min_usd > 0.0 && held_sec >= TAKE_PROFIT_MIN_HOLD_SEC {
                let notional = legs.qty_a.abs() * legs.mark_px;
                let buffer_usd = notional * (params.tp_buffer_bps / 10_000.0);
                let net_floating = legs.unrealized_pnl_usd - legs.est_round_trip_cost_usd - buffer_usd;
                if net_floating >= params.take_profit_min_usd {
                    next.phase = RotationPhase::Closing;
                    next.wait_started_ms = Some(now_ms);
                    let reason = format!(
                        "触发浮盈止盈 (净浮盈 {:.2} USD >= {:.2} USD)",
                        net_floating, params.take_profit_min_usd
                    );
                    next.last_reason = Some(reason.clone());
                    cmds.push(RotationCommand::StartClose {
                        reason,
                        urgent: false,
                    });
                    return (next, cmds);
                }
            }

            // 5. Min hold elapsed + funding degraded or better candidate available.
            if held_sec >= min_hold_sec {
                let apr_dropped = current_net_apr_pct
                    .map(|apr| apr < params.min_apr_pct)
                    .unwrap_or(false);
                if apr_dropped || better_candidate_available {
                    next.phase = RotationPhase::Closing;
                    next.wait_started_ms = Some(now_ms);
                    let reason = if apr_dropped {
                        "已满最短持仓且净年化低于门槛，轮换平仓".to_string()
                    } else {
                        "已满最短持仓且发现更优标的，轮换平仓".to_string()
                    };
                    next.last_reason = Some(reason.clone());
                    cmds.push(RotationCommand::StartClose {
                        reason,
                        urgent: false,
                    });
                    return (next, cmds);
                }
            }

            // 6. Otherwise stay Holding and keep protective orders synced.
            if params.protect_orders {
                cmds.push(RotationCommand::SyncProtect);
            }
        }

        RotationEvent::CloseCompleted { now_ms, reason } => {
            if next.phase == RotationPhase::Closing {
                next.phase = RotationPhase::Cooldown;
                next.active_symbol = None;
                next.direction = None;
                next.anchor_px = None;
                next.target_qty = None;
                next.opened_at_ms = None;
                next.wait_started_ms = None;
                next.cycle_count += 1;
                next.resume_at_ms =
                    Some(now_ms + (params.cooldown_seconds.max(0.0) * 1000.0) as i64);
                next.last_reason = Some(reason.clone());
                cmds.push(RotationCommand::RecordCycle { reason });
            }
        }
    }

    (next, cmds)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn full_happy_cycle_idle_open_hold_close_cooldown_idle() {
        let params = RotationParams::default();
        let s0 = RotationState::default();
        assert_eq!(s0.phase, RotationPhase::Idle);

        let (s1, c1) = step(
            &s0,
            RotationEvent::CandidateSelected {
                now_ms: 1_000,
                symbol: "BTC".into(),
                direction: DirectionChoice::LongAShortB,
                anchor_px: 100_000.0,
                safe_leverage: 10.0,
                target_qty: 0.1,
            },
            &params,
        );
        assert_eq!(s1.phase, RotationPhase::Opening);
        assert!(matches!(c1[0], RotationCommand::StartOpen { .. }));

        let (s2, c2) = step(
            &s1,
            RotationEvent::OpenCompleted {
                now_ms: 2_000,
                anchor_px: 100_000.0,
                filled_qty: 0.1,
            },
            &params,
        );
        assert_eq!(s2.phase, RotationPhase::Holding);
        assert!(c2.contains(&RotationCommand::SyncProtect));

        // Exceed max hold (120 min = 7_200_000 ms)
        let (s3, c3) = step(
            &s2,
            RotationEvent::HoldingTick {
                now_ms: 2_000 + 7_201_000,
                legs: ObservedLegs {
                    qty_a: 0.1,
                    qty_b: -0.1,
                    unrealized_pnl_usd: 5.0,
                    mark_px: 100_100.0,
                    est_round_trip_cost_usd: 1.0,
                },
                step_size: 0.001,
                corridor: None,
                current_net_apr_pct: Some(50.0),
                better_candidate_available: false,
            },
            &params,
        );
        assert_eq!(s3.phase, RotationPhase::Closing);
        assert!(matches!(c3[0], RotationCommand::StartClose { urgent: false, .. }));

        let (s4, _) = step(
            &s3,
            RotationEvent::CloseCompleted {
                now_ms: 7_210_000,
                reason: "周期到期".into(),
            },
            &params,
        );
        assert_eq!(s4.phase, RotationPhase::Cooldown);
        assert_eq!(s4.cycle_count, 1);
        assert!(s4.active_symbol.is_none());

        let (s5, _) = step(
            &s4,
            RotationEvent::TimerTick {
                now_ms: 7_210_000 + 61_000,
            },
            &params,
        );
        assert_eq!(s5.phase, RotationPhase::Idle);
    }

    #[test]
    fn imbalance_forces_reconciling_and_trading_bound_pauses_30_min() {
        let params = RotationParams::default();
        let holding = RotationState {
            phase: RotationPhase::Holding,
            active_symbol: Some("ETH".into()),
            opened_at_ms: Some(1_000),
            ..Default::default()
        };
        let (s_rec, c_rec) = step(
            &holding,
            RotationEvent::HoldingTick {
                now_ms: 10_000,
                legs: ObservedLegs {
                    qty_a: 1.0,
                    qty_b: 0.0,
                    unrealized_pnl_usd: 0.0,
                    mark_px: 3000.0,
                    est_round_trip_cost_usd: 1.0,
                },
                step_size: 0.001,
                corridor: None,
                current_net_apr_pct: Some(20.0),
                better_candidate_available: false,
            },
            &params,
        );
        assert_eq!(s_rec.phase, RotationPhase::Reconciling);
        assert!(matches!(c_rec[0], RotationCommand::ReconcileOrphan { .. }));

        let (s_pause, _) = step(
            &s_rec,
            RotationEvent::TradingBoundHit {
                now_ms: 20_000,
                reason: "price outside trading bound".into(),
            },
            &params,
        );
        assert_eq!(s_pause.phase, RotationPhase::Paused);
        assert_eq!(s_pause.resume_at_ms, Some(20_000 + 30 * 60_000));
    }

    proptest! {
        #[test]
        fn cycle_count_is_monotonically_non_decreasing_and_idle_clears_symbol(
            steps in prop::collection::vec(0u8..7u8, 1..40),
        ) {
            let params = RotationParams::default();
            let mut state = RotationState::default();
            let mut now = 1_000_000i64;
            for code in steps {
                now += 65_000;
                let prev_cycles = state.cycle_count;
                let ev = match code {
                    0 => RotationEvent::CandidateSelected {
                        now_ms: now,
                        symbol: "BTC".into(),
                        direction: DirectionChoice::LongAShortB,
                        anchor_px: 100_000.0,
                        safe_leverage: 10.0,
                        target_qty: 0.05,
                    },
                    1 => RotationEvent::OpenCompleted {
                        now_ms: now,
                        anchor_px: 100_000.0,
                        filled_qty: 0.05,
                    },
                    2 => RotationEvent::OpenAborted { now_ms: now, reason: "abort".into() },
                    3 => RotationEvent::CloseCompleted { now_ms: now, reason: "done".into() },
                    4 => RotationEvent::ImbalanceDetected { now_ms: now, reason: "imb".into() },
                    5 => RotationEvent::ReconcileCompleted { now_ms: now, reason: "ok".into() },
                    _ => RotationEvent::TimerTick { now_ms: now },
                };
                let (next, _) = step(&state, ev, &params);
                prop_assert!(next.cycle_count >= prev_cycles);
                if next.phase == RotationPhase::Idle {
                    prop_assert!(next.active_symbol.is_none());
                }
                state = next;
            }
        }
    }
}
