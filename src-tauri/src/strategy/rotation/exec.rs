//! Live async runner tick for `费率对冲轮换` (`kind = "rotation"`).
//!
//! Invoked by `strategy/runtime/mod.rs` for every enabled `kind == "rotation"` instance.
//! Reads live catalog/books/positions/account fees, feeds `state_machine::step`, executes
//! emitted commands via `maker.rs` & `crate::execution`, ensures `L_safe` leverage,
//! runs Rebase & exit timing gates, syncs protective TP/SL via `protect.rs`, and persists
//! `RotationState` to SQLite (`store.rs`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::core::util::{lock_recover, now_ms};
use crate::execution::{self, PlaceIntent};
use crate::strategy::funding::DirectionChoice;
use crate::strategy::rotation::corridor::{
    can_safely_rebase, compute_corridor_plan, LegMarginSpec,
};
use crate::strategy::rotation::maker::{
    execute_two_leg, LegExecSpec, TwoLegOutcome, ORPHAN_SLIPPAGE_STEPS,
};
use crate::strategy::rotation::params::{MakerLegMode, RotationParams};
use crate::strategy::rotation::protect::{
    plan_protect_sync, ExistingProtectOrder, ProtectAction, ProtectLegInput,
    PROTECT_TRIGGER_SLIPPAGE_BPS,
};
use crate::strategy::rotation::signal::{analyze_rotation_signals, RotationSignalRow};
use crate::strategy::rotation::state_machine::{
    step, ObservedLegs, RotationCommand, RotationEvent, RotationPhase, RotationState,
};
use crate::strategy::rotation::store::{
    load_rotation_state, record_rotation_cycle, save_rotation_state,
};
use crate::strategy::rotation::timing::{BasisMidlineRing, TimingDecision};
use crate::strategy::runtime::RunnerDeps;
use crate::strategy::{self, StrategyInstance};

/// In-memory cache of rotation state + basis midline rings + last persisted snapshot per strategy ID.
#[derive(Default)]
pub struct RotationRuntimeCache {
    pub states: Mutex<HashMap<String, RotationState>>,
    pub rings: Mutex<HashMap<String, BasisMidlineRing>>,
    /// Last `(RotationState, record_only)` successfully persisted to SQLite, used to skip
    /// redundant disk writes on unchanged ticks.
    pub(crate) last_persisted: Mutex<HashMap<String, (RotationState, bool)>>,
}

impl RotationRuntimeCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

/// Convert `DataEngine::cached_account_fees` `(maker_pct, taker_pct)` into `(taker_frac, maker_frac)`.
pub(crate) fn account_fees_fraction(
    db: &crate::data_engine::DataEngine,
    account_id: &str,
) -> Option<(f64, f64)> {
    db.cached_account_fees(account_id)
        .map(|(maker_pct, taker_pct)| (taker_pct / 100.0, maker_pct / 100.0))
}

/// Resolve venue-native `(leg_a_symbol, leg_b_symbol)` for the active base symbol.
fn resolve_leg_symbols(inst: &StrategyInstance, base_symbol: &str) -> (String, String) {
    let sym_a = if !inst.leg_a.symbol.trim().is_empty() {
        inst.leg_a.symbol.clone()
    } else {
        base_symbol.to_string()
    };
    let sym_b = if !inst.leg_b.symbol.trim().is_empty() {
        inst.leg_b.symbol.clone()
    } else {
        base_symbol.to_string()
    };
    (sym_a, sym_b)
}

/// Map `RotationPhase` to the canonical frontend `statusPhase` keys used by `StrategyList.tsx`.
fn canonical_status_phase(phase: RotationPhase) -> &'static str {
    match phase {
        RotationPhase::Idle | RotationPhase::Cooldown => "monitoring",
        RotationPhase::Opening | RotationPhase::Closing => "trading",
        RotationPhase::Holding => "holding",
        RotationPhase::Reconciling => "reconciling",
        RotationPhase::Paused => "paused",
    }
}

/// Evaluate one tick of a `费率对冲轮换` strategy instance.
pub async fn tick_rotation_strategy(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
) {
    let params: RotationParams = inst.rotation_params.clone().unwrap_or_default();
    let ts = now_ms();
    let fees_a = account_fees_fraction(&deps.db, &inst.leg_a.account_id);
    let fees_b = account_fees_fraction(&deps.db, &inst.leg_b.account_id);
    let (taker_a, maker_a) = fees_a.unwrap_or((0.00045, 0.00015));
    let (taker_b, maker_b) = fees_b.unwrap_or((0.00045, 0.00015));

    // Load cached or SQLite-persisted state (offloaded to blocking pool on cold start).
    let cached = lock_recover(&cache.states).get(&inst.id).cloned();
    let mut state = match cached {
        Some(s) => s,
        None => {
            let db = Arc::clone(&deps.db);
            let id = inst.id.clone();
            let loaded = tokio::task::spawn_blocking(move || load_rotation_state(&db, &id))
                .await
                .unwrap_or_default();
            lock_recover(&cache.states).insert(inst.id.clone(), loaded.clone());
            loaded
        }
    };

    // Advance Paused / Cooldown timers first.
    let (s_timer, _) = step(&state, RotationEvent::TimerTick { now_ms: ts }, &params);
    state = s_timer;
    update_stats_phase(deps, &inst.id, &state, ts);

    match state.phase {
        RotationPhase::Paused | RotationPhase::Cooldown => {
            persist_and_cache(deps, cache, inst, &state, ts).await;
        }

        RotationPhase::Idle => {
            let report = analyze_rotation_signals(
                &deps.exec.catalog,
                &deps.exec.bus,
                &inst.leg_a.exchange_id,
                &inst.leg_b.exchange_id,
                &params,
                fees_a,
                fees_b,
                ts,
            );

            // Pre-warm BasisMidlineRing for Top-10 candidates even before any row becomes tradable.
            {
                let mut rings = lock_recover(&cache.rings);
                for row in report.rows.iter().take(10) {
                    if let Some(b) = row.basis_bps {
                        let key = format!("{}:{}", inst.id, row.symbol);
                        let ring = rings
                            .entry(key)
                            .or_insert_with(|| BasisMidlineRing::new(params.basis_window_hours));
                        ring.push(ts, b);
                    }
                }
            }

            // Subscribe Top-5 candidates' public orderbooks (non-blocking, idempotent).
            {
                let owner = format!("strategy:{}", inst.id);
                let mut wanted_keys = Vec::with_capacity(10);
                for row in report.rows.iter().take(5) {
                    wanted_keys.push((inst.leg_a.exchange_id.clone(), row.leg_a_symbol.clone()));
                    wanted_keys.push((inst.leg_b.exchange_id.clone(), row.leg_b_symbol.clone()));
                }
                deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
            }

            let Some(best) = report.rows.iter().find(|r| r.tradable) else {
                update_stats_note(deps, &inst.id, "暂无满足门槛的可交易标的", ts);
                persist_and_cache(deps, cache, inst, &state, ts).await;
                return;
            };

            // Evaluate rolling basis ring for the candidate symbol (push only if outside Top-10).
            let best_in_top10 = report
                .rows
                .iter()
                .take(10)
                .any(|r| r.symbol == best.symbol);
            let ring_key = format!("{}:{}", inst.id, best.symbol);
            let timing_decision = {
                let mut rings = lock_recover(&cache.rings);
                let ring = rings
                    .entry(ring_key)
                    .or_insert_with(|| BasisMidlineRing::new(params.basis_window_hours));
                if !best_in_top10 {
                    if let Some(b) = best.basis_bps {
                        ring.push(ts, b);
                    }
                }
                let dir_long_a = best.direction == "longAShortB";
                ring.evaluate_entry(
                    ts,
                    state.wait_started_ms.unwrap_or(ts),
                    best.basis_bps.unwrap_or(0.0),
                    dir_long_a,
                    params.entry_edge_bps,
                    params.timing_timeout_min,
                )
            };

            match timing_decision {
                TimingDecision::Wait {
                    edge_bps,
                    needed_bps,
                } => {
                    update_stats_note(
                        deps,
                        &inst.id,
                        &format!(
                            "候选 {} 等待基差 ({:.2}/{:.2} bps)",
                            best.symbol, edge_bps, needed_bps
                        ),
                        ts,
                    );
                    persist_and_cache(deps, cache, inst, &state, ts).await;
                    return;
                }
                TimingDecision::Blocked { reason, .. } => {
                    update_stats_note(deps, &inst.id, reason, ts);
                    persist_and_cache(deps, cache, inst, &state, ts).await;
                    return;
                }
                TimingDecision::Execute { .. } | TimingDecision::TimeoutExecute { .. } => {}
            }

            if inst.record_only {
                update_stats_note(
                    deps,
                    &inst.id,
                    &format!(
                        "[演练] 最优 {} ({}) 净年化 {:.1}% / 走廊 {:.2}%",
                        best.symbol, best.direction_label, best.net_apr_pct, best.corridor_pct
                    ),
                    ts,
                );
                persist_and_cache(deps, cache, inst, &state, ts).await;
                return;
            }

            let direction = if best.direction == "longAShortB" {
                DirectionChoice::LongAShortB
            } else {
                DirectionChoice::ShortALongB
            };
            let (next_state, cmds) = step(
                &state,
                RotationEvent::CandidateSelected {
                    now_ms: ts,
                    symbol: best.symbol.clone(),
                    direction,
                    anchor_px: best.mark_px,
                    safe_leverage: best.safe_leverage,
                    target_qty: best.target_qty,
                },
                &params,
            );
            state = next_state;
            let _ = strategy::update_active_symbol(
                &deps.db,
                &inst.id,
                Some(best.symbol.clone()),
                Some(best.leg_a_symbol.clone()),
                Some(best.leg_b_symbol.clone()),
            );
            persist_and_cache(deps, cache, inst, &state, ts).await;

            for cmd in cmds {
                if let RotationCommand::StartOpen {
                    symbol,
                    direction,
                    target_qty,
                    safe_leverage,
                } = cmd
                {
                    // Ensure safe leverage L_safe on both legs before placing open orders.
                    let lev_u32 = safe_leverage.round().max(1.0) as u32;
                    tokio::join!(
                        execution::ensure_leverage(
                            &deps.exec,
                            &inst.leg_a.account_id,
                            &best.leg_a_symbol,
                            lev_u32,
                        ),
                        execution::ensure_leverage(
                            &deps.exec,
                            &inst.leg_b.account_id,
                            &best.leg_b_symbol,
                            lev_u32,
                        ),
                    );

                    let leg_a = LegExecSpec {
                        account_id: inst.leg_a.account_id.clone(),
                        exchange_id: inst.leg_a.exchange_id.clone(),
                        symbol: best.leg_a_symbol.clone(),
                        side: direction.leg_a_side().to_string(),
                        mark_px: best.mark_px,
                        reduce_only: false,
                        taker_fee: taker_a,
                        maker_fee: maker_a,
                    };
                    let leg_b = LegExecSpec {
                        account_id: inst.leg_b.account_id.clone(),
                        exchange_id: inst.leg_b.exchange_id.clone(),
                        symbol: best.leg_b_symbol.clone(),
                        side: direction.leg_b_side().to_string(),
                        mark_px: best.mark_px,
                        reduce_only: false,
                        taker_fee: taker_b,
                        maker_fee: maker_b,
                    };
                    let origin = format!("strategy:{}", inst.id);
                    let outcome = execute_two_leg(
                        &deps.exec,
                        &leg_a,
                        &leg_b,
                        target_qty,
                        params.maker_leg_mode,
                        params.maker_timeout_sec,
                        params.order_slippage_bps,
                        &origin,
                    )
                    .await;
                    let ev = match outcome {
                        TwoLegOutcome::Hedged { filled_qty, avg_px } => {
                            RotationEvent::OpenCompleted {
                                now_ms: now_ms(),
                                anchor_px: avg_px,
                                filled_qty,
                            }
                        }
                        TwoLegOutcome::NoFill { reason } | TwoLegOutcome::RolledBack { reason } => {
                            let _ =
                                strategy::update_active_symbol(&deps.db, &inst.id, None, None, None);
                            RotationEvent::OpenAborted {
                                now_ms: now_ms(),
                                reason: format!("{symbol}: {reason}"),
                            }
                        }
                        TwoLegOutcome::TradingBound { reason } => RotationEvent::TradingBoundHit {
                            now_ms: now_ms(),
                            reason,
                        },
                        TwoLegOutcome::Imbalanced { reason } => RotationEvent::ImbalanceDetected {
                            now_ms: now_ms(),
                            reason,
                        },
                    };
                    let (s_after, after_cmds) = step(&state, ev, &params);
                    state = s_after;
                    persist_and_cache(deps, cache, inst, &state, now_ms()).await;
                    for ac in after_cmds {
                        if matches!(ac, RotationCommand::SyncProtect) {
                            sync_protect_orders(deps, inst, &state, &params).await;
                        }
                    }
                }
            }
        }

        RotationPhase::Holding => {
            let Some(base_sym) = state.active_symbol.clone() else {
                state.phase = RotationPhase::Idle;
                persist_and_cache(deps, cache, inst, &state, ts).await;
                return;
            };
            let (sym_a, sym_b) = resolve_leg_symbols(inst, &base_sym);
            let owner = format!("strategy:{}", inst.id);
            deps.exec.streams.replace_wanted_for(
                &owner,
                vec![
                    (inst.leg_a.exchange_id.clone(), sym_a.clone()),
                    (inst.leg_b.exchange_id.clone(), sym_b.clone()),
                ],
            );
            let step_size = deps
                .exec
                .catalog
                .get_exact(&inst.leg_a.exchange_id, &sym_a)
                .and_then(|i| i.step_size)
                .unwrap_or(0.0001);

            // Live signal refresh for current APR, migration payback detection, and basis ring feed.
            let report = analyze_rotation_signals(
                &deps.exec.catalog,
                &deps.exec.bus,
                &inst.leg_a.exchange_id,
                &inst.leg_b.exchange_id,
                &params,
                fees_a,
                fees_b,
                ts,
            );
            let cur_row = report
                .rows
                .iter()
                .find(|r| r.symbol.eq_ignore_ascii_case(&base_sym));
            let rt_fee_bps = cur_row.map(|r| r.round_trip_fee_bps).unwrap_or_else(|| {
                fallback_round_trip_fee_bps(
                    params.maker_leg_mode,
                    (taker_a, maker_a),
                    (taker_b, maker_b),
                )
            });
            let depth_cost_bps = cur_row.and_then(|r| r.depth_cost_bps);
            let mut legs = observe_legs(
                deps,
                inst,
                &sym_a,
                &sym_b,
                rt_fee_bps,
                depth_cost_bps,
                state.accrued_funding_usd,
            );

            // Hourly accrued funding accounting (idempotent per 1h bucket, signed for held direction).
            let notional_usd = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
            accrue_hourly_funding(&mut state, ts, notional_usd, legs.mark_px, cur_row);
            legs.accrued_funding_usd = state.accrued_funding_usd;

            let current_gross_apr_pct = cur_row.map(|r| {
                if direction_matches(state.direction, &r.direction) {
                    r.gross_apr_pct
                } else {
                    -r.gross_apr_pct
                }
            });
            let current_net_apr_pct = cur_row.map(|r| {
                if direction_matches(state.direction, &r.direction) {
                    r.net_apr_pct
                } else {
                    -r.gross_apr_pct
                }
            });
            let next_funding_time_ms = cur_row.and_then(|r| r.next_funding_time_ms);
            let switch_migration_justified = is_switch_migration_justified(
                &base_sym,
                state.direction,
                cur_row,
                &report.rows,
                params.hold_minutes_max,
            );

            // Feed basis midline ring while holding so exit timing gate is warm when needed.
            if let Some(b) = cur_row.and_then(|r| r.basis_bps) {
                let ring_key = format!("{}:{}", inst.id, base_sym);
                let mut rings = lock_recover(&cache.rings);
                let ring = rings
                    .entry(ring_key)
                    .or_insert_with(|| BasisMidlineRing::new(params.basis_window_hours));
                ring.push(ts, b);
            }

            // Safe Rebase check: re-center corridor anchor if price drifted >= 1% and both
            // legs' native liquidation prices remain safely outside `min_corridor_pct`.
            if let Some(anchor) = state.anchor_px {
                let (liq_a, liq_b) = observe_liq_prices(deps, inst, &sym_a, &sym_b);
                if can_safely_rebase(anchor, legs.mark_px, liq_a, liq_b, params.min_corridor_pct) {
                    state.anchor_px = Some(legs.mark_px);
                }
            }

            let corridor = build_corridor_for_holding(deps, inst, &state, &sym_a, &sym_b, &params);

            let (s_next, cmds) = step(
                &state,
                RotationEvent::HoldingTick {
                    now_ms: ts,
                    legs,
                    step_size,
                    corridor,
                    current_gross_apr_pct,
                    current_net_apr_pct,
                    next_funding_time_ms,
                    switch_migration_justified,
                },
                &params,
            );
            state = s_next;
            persist_and_cache(deps, cache, inst, &state, ts).await;

            for cmd in cmds {
                match cmd {
                    RotationCommand::SyncProtect => {
                        sync_protect_orders(deps, inst, &state, &params).await;
                    }
                    RotationCommand::StartClose { reason, urgent } => {
                        if !urgent {
                            let long_a = state.direction == Some(DirectionChoice::LongAShortB);
                            let ring_key = format!("{}:{}", inst.id, base_sym);
                            let exit_dec = {
                                let rings = lock_recover(&cache.rings);
                                rings.get(&ring_key).map(|ring| {
                                    ring.evaluate_exit(
                                        ts,
                                        state.wait_started_ms.unwrap_or(ts),
                                        long_a,
                                        params.exit_edge_bps,
                                        params.timing_timeout_min,
                                    )
                                })
                            };
                            if let Some(TimingDecision::Wait {
                                edge_bps,
                                needed_bps,
                            }) = exit_dec
                            {
                                update_stats_note(
                                    deps,
                                    &inst.id,
                                    &format!(
                                        "等待平仓基差 ({:.2}/{:.2} bps): {reason}",
                                        edge_bps, needed_bps
                                    ),
                                    ts,
                                );
                                persist_and_cache(deps, cache, inst, &state, ts).await;
                                return;
                            }
                        }
                        run_close(
                            deps,
                            cache,
                            inst,
                            &mut state,
                            &params,
                            &base_sym,
                            &sym_a,
                            &sym_b,
                            (taker_a, maker_a),
                            (taker_b, maker_b),
                            &reason,
                            urgent,
                        )
                        .await;
                    }
                    RotationCommand::ReconcileOrphan { reason } => {
                        run_reconcile(deps, cache, inst, &mut state, &params, &sym_a, &sym_b, &reason)
                            .await;
                    }
                    RotationCommand::RecordCycle { reason } => {
                        let _ =
                            strategy::update_active_symbol(&deps.db, &inst.id, None, None, None);
                        let _ = record_rotation_cycle(
                            &deps.db,
                            &inst.id,
                            &base_sym,
                            state.direction.map(|d| d.label_cn()).unwrap_or("-"),
                            &reason,
                            false,
                            inst.record_only,
                            None,
                            now_ms(),
                        );
                    }
                    _ => {}
                }
            }
        }

        RotationPhase::Closing => {
            if let Some(base_sym) = state.active_symbol.clone() {
                let (sym_a, sym_b) = resolve_leg_symbols(inst, &base_sym);
                let owner = format!("strategy:{}", inst.id);
                deps.exec.streams.replace_wanted_for(
                    &owner,
                    vec![
                        (inst.leg_a.exchange_id.clone(), sym_a.clone()),
                        (inst.leg_b.exchange_id.clone(), sym_b.clone()),
                    ],
                );
                let reason = state
                    .last_reason
                    .clone()
                    .unwrap_or_else(|| "继续执行平仓".into());
                let long_a = state.direction == Some(DirectionChoice::LongAShortB);
                let ring_key = format!("{}:{}", inst.id, base_sym);
                let exit_dec = {
                    let rings = lock_recover(&cache.rings);
                    rings.get(&ring_key).map(|ring| {
                        ring.evaluate_exit(
                            ts,
                            state.wait_started_ms.unwrap_or(ts),
                            long_a,
                            params.exit_edge_bps,
                            params.timing_timeout_min,
                        )
                    })
                };
                if let Some(TimingDecision::Wait {
                    edge_bps,
                    needed_bps,
                }) = exit_dec
                {
                    update_stats_note(
                        deps,
                        &inst.id,
                        &format!(
                            "等待平仓基差 ({:.2}/{:.2} bps): {reason}",
                            edge_bps, needed_bps
                        ),
                        ts,
                    );
                    persist_and_cache(deps, cache, inst, &state, ts).await;
                    return;
                }
                run_close(
                    deps,
                    cache,
                    inst,
                    &mut state,
                    &params,
                    &base_sym,
                    &sym_a,
                    &sym_b,
                    (taker_a, maker_a),
                    (taker_b, maker_b),
                    &reason,
                    false,
                )
                .await;
            } else {
                state.phase = RotationPhase::Idle;
                persist_and_cache(deps, cache, inst, &state, ts).await;
            }
        }

        RotationPhase::Reconciling => {
            if let Some(base_sym) = state.active_symbol.clone() {
                let (sym_a, sym_b) = resolve_leg_symbols(inst, &base_sym);
                let owner = format!("strategy:{}", inst.id);
                deps.exec.streams.replace_wanted_for(
                    &owner,
                    vec![
                        (inst.leg_a.exchange_id.clone(), sym_a.clone()),
                        (inst.leg_b.exchange_id.clone(), sym_b.clone()),
                    ],
                );
                let reason = state
                    .last_reason
                    .clone()
                    .unwrap_or_else(|| "单腿修复".into());
                run_reconcile(deps, cache, inst, &mut state, &params, &sym_a, &sym_b, &reason)
                    .await;
            } else {
                state.phase = RotationPhase::Cooldown;
                persist_and_cache(deps, cache, inst, &state, ts).await;
            }
        }

        RotationPhase::Opening => {
            if let Some(base_sym) = state.active_symbol.clone() {
                let (sym_a, sym_b) = resolve_leg_symbols(inst, &base_sym);
                let legs = observe_legs(deps, inst, &sym_a, &sym_b, 0.0, None, 0.0);
                let step_size = deps
                    .exec
                    .catalog
                    .get_exact(&inst.leg_a.exchange_id, &sym_a)
                    .and_then(|i| i.step_size)
                    .unwrap_or(0.0001);
                let ev = if legs.is_hedged(step_size) {
                    RotationEvent::OpenCompleted {
                        now_ms: ts,
                        anchor_px: legs.mark_px,
                        filled_qty: legs.qty_a.abs().min(legs.qty_b.abs()),
                    }
                } else if legs.both_flat(step_size) {
                    let _ = strategy::update_active_symbol(&deps.db, &inst.id, None, None, None);
                    RotationEvent::OpenAborted {
                        now_ms: ts,
                        reason: "重启恢复时双腿均无持仓".into(),
                    }
                } else {
                    RotationEvent::ImbalanceDetected {
                        now_ms: ts,
                        reason: "重启恢复检测到单腿持仓".into(),
                    }
                };
                let (s_next, _) = step(&state, ev, &params);
                state = s_next;
            } else {
                state.phase = RotationPhase::Idle;
            }
            persist_and_cache(deps, cache, inst, &state, ts).await;
        }
    }
}

fn position_notional_usd(qty_a: f64, qty_b: f64, mark_px: f64) -> f64 {
    if !mark_px.is_finite() || mark_px <= 0.0 {
        return 0.0;
    }
    let qa = qty_a.abs();
    let qb = qty_b.abs();
    let qty = if qa > 0.0 && qb > 0.0 {
        qa.min(qb)
    } else {
        qa.max(qb)
    };
    qty * mark_px
}

fn fallback_round_trip_fee_bps(
    mode: MakerLegMode,
    fees_a: (f64, f64),
    fees_b: (f64, f64),
) -> f64 {
    let (taker_a, maker_a) = fees_a;
    let (taker_b, maker_b) = fees_b;
    let one_way = match mode {
        MakerLegMode::None => taker_a + taker_b,
        MakerLegMode::LegA => maker_a + taker_b,
        MakerLegMode::LegB => taker_a + maker_b,
        MakerLegMode::AutoLowFee => (maker_a + taker_b).min(taker_a + maker_b),
    };
    (2.0 * one_way * 10_000.0).max(0.0)
}

fn compute_est_round_trip_cost_usd(
    qty_a: f64,
    qty_b: f64,
    mark_px: f64,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
) -> f64 {
    let notional = position_notional_usd(qty_a, qty_b, mark_px);
    let total_bps =
        round_trip_fee_bps.max(0.0) + depth_cost_bps.unwrap_or(0.0).max(0.0);
    notional * (total_bps / 10_000.0)
}

fn direction_matches(state_dir: Option<DirectionChoice>, row_dir: &str) -> bool {
    match state_dir {
        Some(DirectionChoice::LongAShortB) => row_dir == "longAShortB",
        Some(DirectionChoice::ShortALongB) => row_dir == "shortALongB",
        None => true,
    }
}

fn accrue_hourly_funding(
    state: &mut RotationState,
    ts: i64,
    notional_usd: f64,
    mark_px: f64,
    cur_row: Option<&RotationSignalRow>,
) {
    let cur_bucket = ts / 3_600_000;
    let Some(last_bucket) = state.last_funding_bucket else {
        state.last_funding_bucket = Some(cur_bucket);
        return;
    };
    if cur_bucket <= last_bucket {
        return;
    }
    if let Some(row) = cur_row {
        if mark_px.is_finite() && mark_px > 0.0 && notional_usd.is_finite() && notional_usd > 0.0 {
            let hours = (cur_bucket - last_bucket).min(24) as f64;
            let sign = if direction_matches(state.direction, &row.direction) {
                1.0
            } else {
                -1.0
            };
            let delta = notional_usd * (row.gross_spread_1h_bps / 10_000.0) * hours * sign;
            if delta.is_finite() {
                state.accrued_funding_usd += delta;
            }
            state.last_funding_bucket = Some(cur_bucket);
        }
    }
}

fn is_switch_migration_justified(
    base_sym: &str,
    state_dir: Option<DirectionChoice>,
    cur_row: Option<&RotationSignalRow>,
    rows: &[RotationSignalRow],
    hold_minutes_max: f64,
) -> bool {
    let Some(best) = rows
        .iter()
        .find(|r| r.tradable && !r.symbol.eq_ignore_ascii_case(base_sym))
    else {
        return false;
    };
    let cur_spread_1h_bps = cur_row
        .map(|r| {
            if direction_matches(state_dir, &r.direction) {
                r.gross_spread_1h_bps
            } else {
                -r.gross_spread_1h_bps
            }
        })
        .unwrap_or(0.0);
    let gain_1h_bps = best.gross_spread_1h_bps - cur_spread_1h_bps;
    gain_1h_bps > 0.0 && gain_1h_bps * (hold_minutes_max / 60.0) >= best.round_trip_fee_bps
}

fn observe_legs(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
    accrued_funding_usd: f64,
) -> ObservedLegs {
    let live_states = deps.exec.sync.live_states();
    let find_pos = |acc_id: &str, sym: &str| {
        live_states
            .iter()
            .find(|a| a.account_id == acc_id)
            .and_then(|a| {
                a.positions
                    .iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .cloned()
            })
    };
    let pos_a = find_pos(&inst.leg_a.account_id, sym_a);
    let pos_b = find_pos(&inst.leg_b.account_id, sym_b);

    let qty_a = pos_a
        .as_ref()
        .map(|p| if p.side == "short" { -p.qty.abs() } else { p.qty.abs() })
        .unwrap_or(0.0);
    let qty_b = pos_b
        .as_ref()
        .map(|p| if p.side == "short" { -p.qty.abs() } else { p.qty.abs() })
        .unwrap_or(0.0);
    let upnl = pos_a.as_ref().map(|p| p.unrealized_pnl).unwrap_or(0.0)
        + pos_b.as_ref().map(|p| p.unrealized_pnl).unwrap_or(0.0);
    let mark_px = pos_a
        .as_ref()
        .map(|p| p.mark_price)
        .filter(|p| p.is_finite() && *p > 0.0)
        .or_else(|| {
            pos_b
                .as_ref()
                .map(|p| p.mark_price)
                .filter(|p| p.is_finite() && *p > 0.0)
        })
        .or_else(|| deps.exec.catalog.get_quote_px(&inst.leg_a.exchange_id, sym_a))
        .unwrap_or(0.0);

    let est_round_trip_cost_usd = compute_est_round_trip_cost_usd(
        qty_a,
        qty_b,
        mark_px,
        round_trip_fee_bps,
        depth_cost_bps,
    );
    ObservedLegs {
        qty_a,
        qty_b,
        unrealized_pnl_usd: upnl,
        mark_px,
        est_round_trip_cost_usd,
        accrued_funding_usd,
    }
}

fn observe_liq_prices(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
) -> (Option<f64>, Option<f64>) {
    let live_states = deps.exec.sync.live_states();
    let find_liq = |acc_id: &str, sym: &str| {
        live_states
            .iter()
            .find(|a| a.account_id == acc_id)
            .and_then(|a| {
                a.positions
                    .iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .and_then(|p| p.liquidation_price)
            })
    };
    (
        find_liq(&inst.leg_a.account_id, sym_a),
        find_liq(&inst.leg_b.account_id, sym_b),
    )
}

fn build_corridor_for_holding(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &RotationState,
    sym_a: &str,
    sym_b: &str,
    params: &RotationParams,
) -> Option<crate::strategy::rotation::corridor::CorridorPlan> {
    let anchor = state.anchor_px?;
    let inst_a = deps.exec.catalog.get_exact(&inst.leg_a.exchange_id, sym_a)?;
    let inst_b = deps.exec.catalog.get_exact(&inst.leg_b.exchange_id, sym_b)?;
    let long_a = state.direction == Some(DirectionChoice::LongAShortB);
    compute_corridor_plan(
        anchor,
        LegMarginSpec {
            max_leverage: inst_a.max_leverage.unwrap_or(10.0),
            maintenance_margin_fraction: inst_a.maintenance_margin_fraction,
            is_long: long_a,
        },
        LegMarginSpec {
            max_leverage: inst_b.max_leverage.unwrap_or(10.0),
            maintenance_margin_fraction: inst_b.maintenance_margin_fraction,
            is_long: !long_a,
        },
        params.min_corridor_pct,
        params.close_corridor_pct,
        params.monitor_close_fraction,
    )
}

#[allow(clippy::too_many_arguments)]
async fn run_close(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    params: &RotationParams,
    base_sym: &str,
    sym_a: &str,
    sym_b: &str,
    fees_a: (f64, f64),
    fees_b: (f64, f64),
    reason: &str,
    urgent: bool,
) {
    let legs = observe_legs(deps, inst, sym_a, sym_b, 0.0, None, 0.0);
    let step_a = deps
        .exec
        .catalog
        .get_exact(&inst.leg_a.exchange_id, sym_a)
        .and_then(|i| i.step_size)
        .unwrap_or(0.0001);
    let step_b = deps
        .exec
        .catalog
        .get_exact(&inst.leg_b.exchange_id, sym_b)
        .and_then(|i| i.step_size)
        .unwrap_or(0.0001);
    let close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
    if close_qty <= 0.0 {
        let now = now_ms();
        match decide_zero_close_qty(legs, step_a, step_b) {
            ZeroCloseQtyDecision::CompleteClose => {
                let _ = strategy::update_active_symbol(&deps.db, &inst.id, None, None, None);
                let (s_next, _) = step(
                    state,
                    RotationEvent::CloseCompleted {
                        now_ms: now,
                        reason: reason.to_string(),
                    },
                    params,
                );
                *state = s_next;
            }
            ZeroCloseQtyDecision::ImbalanceDetected => {
                let imb_reason = format!(
                    "平仓前检测到单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
                    legs.qty_a, legs.qty_b
                );
                let (s_next, _) = step(
                    state,
                    RotationEvent::ImbalanceDetected {
                        now_ms: now,
                        reason: imb_reason,
                    },
                    params,
                );
                *state = s_next;
            }
        }
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }

    let side_a = if legs.qty_a > 0.0 { "sell" } else { "buy" };
    let side_b = if legs.qty_b > 0.0 { "sell" } else { "buy" };
    let leg_a = LegExecSpec {
        account_id: inst.leg_a.account_id.clone(),
        exchange_id: inst.leg_a.exchange_id.clone(),
        symbol: sym_a.to_string(),
        side: side_a.to_string(),
        mark_px: legs.mark_px,
        reduce_only: true,
        taker_fee: fees_a.0,
        maker_fee: fees_a.1,
    };
    let leg_b = LegExecSpec {
        account_id: inst.leg_b.account_id.clone(),
        exchange_id: inst.leg_b.exchange_id.clone(),
        symbol: sym_b.to_string(),
        side: side_b.to_string(),
        mark_px: legs.mark_px,
        reduce_only: true,
        taker_fee: fees_b.0,
        maker_fee: fees_b.1,
    };

    let slip = if urgent {
        params.order_slippage_bps.max(25.0)
    } else {
        params.order_slippage_bps
    };
    let mode = if urgent {
        crate::strategy::rotation::params::MakerLegMode::None
    } else {
        params.maker_leg_mode
    };
    let origin = format!("strategy:{}:close", inst.id);
    let outcome = execute_two_leg(
        &deps.exec,
        &leg_a,
        &leg_b,
        close_qty,
        mode,
        params.maker_timeout_sec,
        slip,
        &origin,
    )
    .await;

    match outcome {
        TwoLegOutcome::Hedged { filled_qty, .. } => {
            let post_legs = observe_legs(deps, inst, sym_a, sym_b, 0.0, None, 0.0);
            let post_flat = legs_both_flat(post_legs, step_a, step_b);
            let now = now_ms();
            match decide_close_hedged(close_qty, filled_qty, post_flat) {
                CloseHedgedDecision::CompleteClose => {
                    let _ = strategy::update_active_symbol(&deps.db, &inst.id, None, None, None);
                    let _ = record_rotation_cycle(
                        &deps.db,
                        &inst.id,
                        base_sym,
                        state.direction.map(|d| d.label_cn()).unwrap_or("-"),
                        reason,
                        urgent,
                        inst.record_only,
                        None,
                        now,
                    );
                    let (s_next, _) = step(
                        state,
                        RotationEvent::CloseCompleted {
                            now_ms: now,
                            reason: reason.to_string(),
                        },
                        params,
                    );
                    *state = s_next;
                }
                CloseHedgedDecision::ContinueClosing => {
                    let note = format!(
                        "平仓部分成交 ({:.6}/{:.6})，保持平仓状态等待下一轮继续平仓",
                        filled_qty, close_qty
                    );
                    state.phase = RotationPhase::Closing;
                    state.last_reason = Some(note.clone());
                    deps.exec.bus.log("info", "策略", note.clone());
                    update_stats_note(deps, &inst.id, &note, now);
                }
            }
        }
        TwoLegOutcome::TradingBound { reason } => {
            let (s_next, _) = step(
                state,
                RotationEvent::TradingBoundHit {
                    now_ms: now_ms(),
                    reason,
                },
                params,
            );
            *state = s_next;
        }
        TwoLegOutcome::Imbalanced { reason } => {
            let (s_next, _) = step(
                state,
                RotationEvent::ImbalanceDetected {
                    now_ms: now_ms(),
                    reason,
                },
                params,
            );
            *state = s_next;
        }
        TwoLegOutcome::NoFill { .. } | TwoLegOutcome::RolledBack { .. } => {}
    }
    persist_and_cache(deps, cache, inst, state, now_ms()).await;
}

#[allow(clippy::too_many_arguments)]
async fn run_reconcile(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    params: &RotationParams,
    sym_a: &str,
    sym_b: &str,
    reason: &str,
) {
    let legs = observe_legs(deps, inst, sym_a, sym_b, 0.0, None, 0.0);
    let origin = format!("strategy:{}:reconcile", inst.id);
    if legs.qty_a.abs() > 0.0 {
        let orig_side = if legs.qty_a > 0.0 { "buy" } else { "sell" };
        let _ = execution::flatten_leg_with_steps(
            &deps.exec,
            &inst.leg_a.account_id,
            &inst.leg_a.exchange_id,
            sym_a,
            orig_side,
            legs.qty_a.abs(),
            legs.mark_px,
            &origin,
            ORPHAN_SLIPPAGE_STEPS,
        )
        .await;
    }
    if legs.qty_b.abs() > 0.0 {
        let orig_side = if legs.qty_b > 0.0 { "buy" } else { "sell" };
        let _ = execution::flatten_leg_with_steps(
            &deps.exec,
            &inst.leg_b.account_id,
            &inst.leg_b.exchange_id,
            sym_b,
            orig_side,
            legs.qty_b.abs(),
            legs.mark_px,
            &origin,
            ORPHAN_SLIPPAGE_STEPS,
        )
        .await;
    }
    let _ = strategy::update_active_symbol(&deps.db, &inst.id, None, None, None);
    let (s_next, _) = step(
        state,
        RotationEvent::ReconcileCompleted {
            now_ms: now_ms(),
            reason: reason.to_string(),
        },
        params,
    );
    *state = s_next;
    persist_and_cache(deps, cache, inst, state, now_ms()).await;
}

async fn sync_protect_orders(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &RotationState,
    params: &RotationParams,
) {
    if !params.protect_orders || inst.record_only {
        return;
    }
    let Some(base_sym) = state.active_symbol.as_deref() else {
        return;
    };
    let (sym_a, sym_b) = resolve_leg_symbols(inst, base_sym);
    let Some(corridor) = build_corridor_for_holding(deps, inst, state, &sym_a, &sym_b, params)
    else {
        return;
    };
    let legs = observe_legs(deps, inst, &sym_a, &sym_b, 0.0, None, 0.0);

    for (leg_ref, sym, qty) in [
        (&inst.leg_a, sym_a.as_str(), legs.qty_a),
        (&inst.leg_b, sym_b.as_str(), legs.qty_b),
    ] {
        if qty.abs() <= 0.0 {
            continue;
        }
        let Some(venue) = crate::venues::by_id(&leg_ref.exchange_id) else {
            continue;
        };
        let caps = venue.capabilities();
        let tick_size = deps
            .exec
            .catalog
            .get_exact(&leg_ref.exchange_id, sym)
            .and_then(|i| i.tick_size)
            .unwrap_or(0.0);
        let native_liq = deps
            .exec
            .sync
            .live_states()
            .into_iter()
            .find(|a| a.account_id == leg_ref.account_id)
            .and_then(|a| {
                a.positions
                    .into_iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .and_then(|p| p.liquidation_price)
            });

        let existing: Vec<ExistingProtectOrder> = deps
            .exec
            .orders
            .list()
            .into_iter()
            .filter(|o| {
                o.account_id == leg_ref.account_id
                    && o.symbol.eq_ignore_ascii_case(sym)
                    && !o.status.is_terminal()
                    && o.tpsl.is_some()
            })
            .filter_map(|o| {
                Some(ExistingProtectOrder {
                    order_id: o.order_id,
                    tpsl: o.tpsl?,
                    trigger_px: o.trigger_px?,
                    quantity: o.quantity,
                    is_position_tpsl: o.is_position_tpsl,
                })
            })
            .collect();

        let input = ProtectLegInput {
            is_long: qty > 0.0,
            quantity: qty.abs(),
            mark_px: legs.mark_px,
            tick_size,
            corridor_upper_px: corridor.upper_liq_px,
            corridor_lower_px: corridor.lower_liq_px,
            native_liq_px: native_liq,
            liq_buffer_pct: params.protect_liq_buffer_pct,
            caps,
        };
        let Some(action) = plan_protect_sync(&input, &existing) else {
            continue;
        };

        let origin = format!("protect:{}", inst.id);
        match action {
            ProtectAction::NoOp => {}
            ProtectAction::ReplaceAtomicPair {
                cancel_order_ids,
                targets,
            } => {
                for oid in cancel_order_ids {
                    let _ =
                        execution::cancel_order(&deps.exec, &leg_ref.account_id, &oid, sym).await;
                }
                let sl_intent = PlaceIntent {
                    account_id: leg_ref.account_id.clone(),
                    symbol: sym.to_string(),
                    side: targets.close_side.to_string(),
                    order_type: "market".to_string(),
                    quantity: targets.quantity,
                    price: targets.sl_trigger_px,
                    reduce_only: true,
                    trigger_px: Some(targets.sl_trigger_px),
                    tpsl: Some("sl".to_string()),
                    is_market: Some(true),
                    trigger_is_market: Some(true),
                    origin: origin.clone(),
                    client_order_id: None,
                    trigger_slippage_bps: Some(PROTECT_TRIGGER_SLIPPAGE_BPS as i64),
                };
                let tp_intent = PlaceIntent {
                    account_id: leg_ref.account_id.clone(),
                    symbol: sym.to_string(),
                    side: targets.close_side.to_string(),
                    order_type: "market".to_string(),
                    quantity: targets.quantity,
                    price: targets.tp_trigger_px,
                    reduce_only: true,
                    trigger_px: Some(targets.tp_trigger_px),
                    tpsl: Some("tp".to_string()),
                    is_market: Some(true),
                    trigger_is_market: Some(true),
                    origin: origin.clone(),
                    client_order_id: None,
                    trigger_slippage_bps: Some(PROTECT_TRIGGER_SLIPPAGE_BPS as i64),
                };
                let _ = execution::place_position_tpsl_pair(&deps.exec, sl_intent, tp_intent).await;
            }
            ProtectAction::SyncIndividual {
                cancel_order_ids,
                place_sl,
                place_tp,
                close_side,
                quantity,
            } => {
                for oid in cancel_order_ids {
                    let _ =
                        execution::cancel_order(&deps.exec, &leg_ref.account_id, &oid, sym).await;
                }
                for (tpsl, maybe_px) in [("sl", place_sl), ("tp", place_tp)] {
                    if let Some(trig) = maybe_px {
                        let _ = execution::place_order(
                            &deps.exec,
                            PlaceIntent {
                                account_id: leg_ref.account_id.clone(),
                                symbol: sym.to_string(),
                                side: close_side.to_string(),
                                order_type: "market".to_string(),
                                quantity,
                                price: trig,
                                reduce_only: true,
                                trigger_px: Some(trig),
                                tpsl: Some(tpsl.to_string()),
                                is_market: Some(true),
                                trigger_is_market: Some(true),
                                origin: origin.clone(),
                                client_order_id: None,
                                trigger_slippage_bps: Some(PROTECT_TRIGGER_SLIPPAGE_BPS as i64),
                            },
                        )
                        .await;
                    }
                }
            }
        }
    }
}

async fn persist_state_if_dirty(
    db: &Arc<crate::data_engine::DataEngine>,
    cache: &RotationRuntimeCache,
    strategy_id: &str,
    record_only: bool,
    state: &RotationState,
    ts: i64,
) -> bool {
    lock_recover(&cache.states).insert(strategy_id.to_string(), state.clone());
    let unchanged = {
        let persisted = lock_recover(&cache.last_persisted);
        persisted
            .get(strategy_id)
            .is_some_and(|(prev_state, prev_dry_run)| {
                prev_state == state && *prev_dry_run == record_only
            })
    };
    if unchanged {
        return false;
    }
    let db_cloned = Arc::clone(db);
    let id_owned = strategy_id.to_string();
    let state_owned = state.clone();
    let res = tokio::task::spawn_blocking(move || {
        save_rotation_state(&db_cloned, &id_owned, &state_owned, record_only, ts)
    })
    .await;
    match res {
        Ok(Ok(())) => {
            lock_recover(&cache.last_persisted)
                .insert(strategy_id.to_string(), (state.clone(), record_only));
            true
        }
        Ok(Err(err)) => {
            tracing::warn!("[rotation] persist state failed for {strategy_id}: {err}");
            false
        }
        Err(err) => {
            tracing::warn!("[rotation] persist task join error for {strategy_id}: {err}");
            false
        }
    }
}

async fn persist_and_cache(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &RotationState,
    ts: i64,
) {
    let _ = persist_state_if_dirty(&deps.db, cache, &inst.id, inst.record_only, state, ts).await;
}

fn update_stats_phase(deps: &RunnerDeps, id: &str, state: &RotationState, ts: i64) {
    let mut map = lock_recover(&deps.stats);
    let st = map.entry(id.to_string()).or_default();
    st.last_eval_ms = Some(ts);
    st.status_phase = Some(canonical_status_phase(state.phase).to_string());
    if let Some(r) = &state.last_reason {
        st.status_note = Some(r.clone());
    }
}

/// Minimum filled fraction of `close_qty` required to consider a close complete
/// without keeping `RotationPhase::Closing` for the next tick.
const CLOSE_COMPLETE_FILL_RATIO: f64 = 0.98;

#[derive(Debug, PartialEq, Eq)]
enum ZeroCloseQtyDecision {
    CompleteClose,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
enum CloseHedgedDecision {
    CompleteClose,
    ContinueClosing,
}

/// True when both legs are flat relative to their respective venue step sizes.
fn legs_both_flat(legs: ObservedLegs, step_a: f64, step_b: f64) -> bool {
    let eps_a = step_a.max(1e-9);
    let eps_b = step_b.max(1e-9);
    legs.qty_a.abs() < eps_a && legs.qty_b.abs() < eps_b
}

/// Decide how `run_close` should proceed when `close_qty <= 0.0`.
fn decide_zero_close_qty(legs: ObservedLegs, step_a: f64, step_b: f64) -> ZeroCloseQtyDecision {
    if legs_both_flat(legs, step_a, step_b) {
        ZeroCloseQtyDecision::CompleteClose
    } else {
        ZeroCloseQtyDecision::ImbalanceDetected
    }
}

/// Decide whether a hedged close fill completed the close or must keep `Closing`.
fn decide_close_hedged(
    close_qty: f64,
    filled_qty: f64,
    post_legs_both_flat: bool,
) -> CloseHedgedDecision {
    if filled_qty >= close_qty * CLOSE_COMPLETE_FILL_RATIO || post_legs_both_flat {
        CloseHedgedDecision::CompleteClose
    } else {
        CloseHedgedDecision::ContinueClosing
    }
}

fn update_stats_note(deps: &RunnerDeps, id: &str, note: &str, ts: i64) {
    let mut map = lock_recover(&deps.stats);
    let st = map.entry(id.to_string()).or_default();
    st.last_eval_ms = Some(ts);
    st.status_note = Some(note.to_string());
}

#[cfg(test)]
mod tests {
    use super::*;

    fn closing_state() -> RotationState {
        RotationState {
            phase: RotationPhase::Closing,
            active_symbol: Some("BTC".into()),
            direction: Some(DirectionChoice::LongAShortB),
            anchor_px: Some(100_000.0),
            safe_leverage: Some(5.0),
            target_qty: Some(1.0),
            opened_at_ms: Some(1_000),
            wait_started_ms: Some(2_000),
            resume_at_ms: None,
            last_reason: Some("closing".into()),
            cycle_count: 0,
            accrued_funding_usd: 0.0,
            last_funding_bucket: None,
        }
    }

    #[test]
    fn zero_close_qty_with_one_open_leg_triggers_imbalance_and_preserves_active_symbol() {
        let legs = ObservedLegs {
            qty_a: 1.0,
            qty_b: 0.0,
            ..Default::default()
        };
        assert_eq!(
            decide_zero_close_qty(legs, 0.001, 0.001),
            ZeroCloseQtyDecision::ImbalanceDetected
        );

        let params = RotationParams::default();
        let st = closing_state();
        let (next, _) = step(
            &st,
            RotationEvent::ImbalanceDetected {
                now_ms: 3_000,
                reason: "orphan leg".into(),
            },
            &params,
        );
        assert_eq!(next.phase, RotationPhase::Reconciling);
        assert_eq!(next.active_symbol.as_deref(), Some("BTC"));
    }

    #[test]
    fn partial_close_fill_does_not_complete_close() {
        assert_eq!(
            decide_close_hedged(10.0, 1.0, false),
            CloseHedgedDecision::ContinueClosing
        );
        assert_eq!(
            decide_close_hedged(10.0, 9.79, false),
            CloseHedgedDecision::ContinueClosing
        );
        assert_eq!(
            decide_close_hedged(10.0, 9.8, false),
            CloseHedgedDecision::CompleteClose
        );
        assert_eq!(
            decide_close_hedged(10.0, 1.0, true),
            CloseHedgedDecision::CompleteClose
        );
    }

    #[test]
    fn zero_close_qty_when_both_flat_completes_close_cleanly() {
        let legs = ObservedLegs {
            qty_a: 0.0,
            qty_b: 0.0,
            ..Default::default()
        };
        assert_eq!(
            decide_zero_close_qty(legs, 0.001, 0.001),
            ZeroCloseQtyDecision::CompleteClose
        );

        // Sub-step dust on each leg is treated as flat using per-leg step sizes.
        let dust = ObservedLegs {
            qty_a: 0.0005,
            qty_b: -0.005,
            ..Default::default()
        };
        assert_eq!(
            decide_zero_close_qty(dust, 0.001, 0.01),
            ZeroCloseQtyDecision::CompleteClose
        );

        let params = RotationParams::default();
        let st = closing_state();
        let (next, _) = step(
            &st,
            RotationEvent::CloseCompleted {
                now_ms: 3_000,
                reason: "done".into(),
            },
            &params,
        );
        assert_eq!(next.phase, RotationPhase::Cooldown);
        assert_eq!(next.active_symbol, None);
    }

    #[tokio::test]
    async fn persist_state_if_dirty_skips_unchanged_and_persists_changes_async() {
        let root = std::env::temp_dir()
            .join(format!("deun_rot_exec_dirty_test_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = crate::portable::PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let db = Arc::new(crate::data_engine::DataEngine::open(paths).unwrap());
        let cache = RotationRuntimeCache::new();
        let mut st = closing_state();

        let read_updated_at = |engine: &crate::data_engine::DataEngine, id: &str| -> i64 {
            engine
                .transaction(|conn| {
                    conn.query_row(
                        "SELECT updated_at_ms FROM rotation_state WHERE strategy_id = ?1",
                        rusqlite::params![id],
                        |r| r.get::<_, i64>(0),
                    )
                    .map_err(|e| e.to_string())
                })
                .unwrap()
        };

        // First persist must write to SQLite.
        assert!(persist_state_if_dirty(&db, &cache, "rot-dirty", false, &st, 1_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 1_000);
        assert_eq!(load_rotation_state(&db, "rot-dirty"), st);

        // Identical state + record_only must skip SQLite write (timestamp stays 1_000).
        assert!(!persist_state_if_dirty(&db, &cache, "rot-dirty", false, &st, 2_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 1_000);

        // Mutating a state field must trigger an async SQLite write.
        st.anchor_px = Some(101_500.0);
        assert!(persist_state_if_dirty(&db, &cache, "rot-dirty", false, &st, 3_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 3_000);
        assert_eq!(load_rotation_state(&db, "rot-dirty"), st);

        // Toggling record_only must also trigger a SQLite write.
        assert!(persist_state_if_dirty(&db, &cache, "rot-dirty", true, &st, 4_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 4_000);

        // Unchanged after toggle must skip again.
        assert!(!persist_state_if_dirty(&db, &cache, "rot-dirty", true, &st, 5_000).await);
        assert_eq!(read_updated_at(&db, "rot-dirty"), 4_000);

        let _ = std::fs::remove_dir_all(&root);
    }

    fn sample_signal_row(
        symbol: &str,
        direction: &str,
        tradable: bool,
        gross_spread_1h_bps: f64,
        round_trip_fee_bps: f64,
    ) -> RotationSignalRow {
        RotationSignalRow {
            symbol: symbol.into(),
            leg_a_symbol: symbol.into(),
            leg_b_symbol: format!("{symbol}-USD"),
            direction: direction.into(),
            direction_label: "多A空B".into(),
            tradable,
            block_reasons: vec![],
            rank_score: 100.0,
            rate_a_1h_bps: 0.0,
            rate_b_1h_bps: gross_spread_1h_bps,
            gross_spread_1h_bps,
            gross_apr_pct: gross_spread_1h_bps * 87.6,
            net_apr_pct: gross_spread_1h_bps * 87.6,
            next_apr_pct: None,
            next_funding_time_ms: None,
            round_trip_fee_bps,
            breakeven_hours: None,
            floor_rate_warning: false,
            mark_px: 100.0,
            safe_leverage: 10.0,
            corridor_pct: 5.0,
            close_corridor_pct: 2.0,
            upper_liq_px: 105.0,
            lower_liq_px: 95.0,
            target_notional_usd: 1_000.0,
            target_qty: 10.0,
            basis_bps: Some(0.0),
            depth_cost_bps: Some(2.0),
            volume_24h_usd: Some(1_000_000.0),
            maker_leg_label: "自动低费腿".into(),
        }
    }

    #[test]
    fn compute_est_round_trip_cost_uses_min_hedged_notional_and_includes_depth() {
        // Hedged: min(1.0, 1.05) * 10_000 = 10_000 USD; (12 + 3) bps = 15 USD.
        let cost = compute_est_round_trip_cost_usd(1.0, -1.05, 10_000.0, 12.0, Some(3.0));
        assert!((cost - 15.0).abs() < 1e-9);

        // Single leg: max(1.0, 0.0) * 10_000 = 10_000 USD; 12 bps = 12 USD.
        let single = compute_est_round_trip_cost_usd(1.0, 0.0, 10_000.0, 12.0, None);
        assert!((single - 12.0).abs() < 1e-9);
    }

    #[test]
    fn accrue_hourly_funding_is_idempotent_per_bucket_and_respects_direction_sign() {
        let mut st = RotationState {
            phase: RotationPhase::Holding,
            direction: Some(DirectionChoice::LongAShortB),
            ..Default::default()
        };
        let row_pos = sample_signal_row("BTC", "longAShortB", true, 2.0, 12.0);
        let row_neg = sample_signal_row("BTC", "shortALongB", true, 3.0, 12.0);

        let hour0 = 100 * 3_600_000;
        // First tick initializes bucket without retroactive credit.
        accrue_hourly_funding(&mut st, hour0 + 10_000, 10_000.0, 100.0, Some(&row_pos));
        assert_eq!(st.last_funding_bucket, Some(100));
        assert!((st.accrued_funding_usd - 0.0).abs() < 1e-9);

        // Repeated tick in the same hour bucket is a strict no-op.
        accrue_hourly_funding(&mut st, hour0 + 1_800_000, 10_000.0, 100.0, Some(&row_pos));
        assert!((st.accrued_funding_usd - 0.0).abs() < 1e-9);

        // Next hour bucket (+1h): +10_000 * (2 / 10_000) * 1 = +2.0 USD.
        accrue_hourly_funding(&mut st, hour0 + 3_600_000, 10_000.0, 100.0, Some(&row_pos));
        assert_eq!(st.last_funding_bucket, Some(101));
        assert!((st.accrued_funding_usd - 2.0).abs() < 1e-9);

        // Same bucket 101 again -> idempotent.
        accrue_hourly_funding(&mut st, hour0 + 3_700_000, 10_000.0, 100.0, Some(&row_pos));
        assert!((st.accrued_funding_usd - 2.0).abs() < 1e-9);

        // Opposite direction in bucket 103 (+2h): -10_000 * (3 / 10_000) * 2 = -6.0 USD => net -4.0 USD.
        accrue_hourly_funding(
            &mut st,
            hour0 + 3 * 3_600_000,
            10_000.0,
            100.0,
            Some(&row_neg),
        );
        assert_eq!(st.last_funding_bucket, Some(103));
        assert!((st.accrued_funding_usd - (-4.0)).abs() < 1e-9);
    }

    #[test]
    fn switch_migration_payback_rejects_apr_noise_and_accepts_payback_positive_candidate() {
        let cur = sample_signal_row("BTC", "longAShortB", true, 1.0, 12.0);
        // +5% APR noise = +0.057 bps/h; over 2h = 0.114 bps << 12 bps fee -> MUST reject.
        let noise = sample_signal_row("ETH", "longAShortB", true, 1.057, 12.0);
        assert!(!is_switch_migration_justified(
            "BTC",
            Some(DirectionChoice::LongAShortB),
            Some(&cur),
            &[noise],
            120.0,
        ));

        // +5.99 bps/h over 2h = 11.98 bps < 12.0 bps -> reject.
        let just_short = sample_signal_row("ETH", "longAShortB", true, 6.99, 12.0);
        assert!(!is_switch_migration_justified(
            "BTC",
            Some(DirectionChoice::LongAShortB),
            Some(&cur),
            &[just_short],
            120.0,
        ));

        // +6.0 bps/h over 2h = 12.0 bps >= 12.0 bps -> accept!
        let payback_ok = sample_signal_row("ETH", "longAShortB", true, 7.0, 12.0);
        assert!(is_switch_migration_justified(
            "BTC",
            Some(DirectionChoice::LongAShortB),
            Some(&cur),
            &[payback_ok],
            120.0,
        ));
    }
}
