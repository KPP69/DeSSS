//! Live async runner tick for `费率对冲轮换` (`kind = "rotation"`).
//!
//! Invoked by `strategy/runtime/mod.rs` for every enabled `kind == "rotation"` instance.
//! Reads live catalog/books/positions/account fees, feeds `state_machine::step`, executes
//! emitted commands via `maker.rs` & `crate::execution`, ensures `L_safe` leverage,
//! runs Rebase & exit timing gates, syncs protective TP/SL via `protect.rs`, and persists
//! `RotationState` to SQLite (`store.rs`).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::core::book::basis_bps;
use crate::core::util::{lock_recover, now_ms};
use crate::execution::{self, PlaceIntent};
use crate::strategy::funding::DirectionChoice;
use crate::strategy::rotation::corridor::{
    can_safely_rebase, compute_corridor_plan, cross_corridor_fraction, is_close_corridor_breached,
    CorridorPlan, LegMarginSpec,
};
use crate::strategy::rotation::maker::{
    execute_two_leg_with_cancel, LegExecSpec, TwoLegOutcome, ORPHAN_SLIPPAGE_STEPS,
};
use crate::strategy::rotation::params::{MakerLegMode, RotationParams};
use crate::strategy::rotation::protect::{
    plan_protect_sync, ExistingProtectOrder, ProtectAction, ProtectLegInput,
    PROTECT_TRIGGER_SLIPPAGE_BPS,
};
use crate::strategy::rotation::signal::{analyze_rotation_signals_with_pin, RotationSignalRow};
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
    /// Top candidate symbol currently waited on in `Idle` (used to reset `wait_started_ms` on change).
    pub(crate) wait_candidates: Mutex<HashMap<String, String>>,
    /// Last observed non-flat `(unrealized_pnl_usd, est_round_trip_cost_usd)` per strategy ID,
    /// used as fallback when an external or exchange-side TP/SL close flattens both legs.
    pub(crate) last_non_flat_pnl: Mutex<HashMap<String, (f64, f64)>>,
}

impl RotationRuntimeCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Evict all cached state, persistence tracking, wait candidate, PnL fallback, and basis rings for `strategy_id`.
    pub fn evict(&self, strategy_id: &str) {
        lock_recover(&self.states).remove(strategy_id);
        lock_recover(&self.last_persisted).remove(strategy_id);
        lock_recover(&self.wait_candidates).remove(strategy_id);
        lock_recover(&self.last_non_flat_pnl).remove(strategy_id);
        let prefix = format!("{strategy_id}:");
        lock_recover(&self.rings).retain(|k, _| !k.starts_with(&prefix));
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
/// Prefers persisted `state.leg_*_symbol`, falling back to `inst.leg_*.symbol`, then `base_symbol`.
fn resolve_leg_symbols(
    state: &RotationState,
    inst: &StrategyInstance,
    base_symbol: &str,
) -> (String, String) {
    let sym_a = state
        .leg_a_symbol
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            let s = inst.leg_a.symbol.trim();
            (!s.is_empty()).then(|| s.to_string())
        })
        .unwrap_or_else(|| base_symbol.to_string());
    let sym_b = state
        .leg_b_symbol
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            let s = inst.leg_b.symbol.trim();
            (!s.is_empty()).then(|| s.to_string())
        })
        .unwrap_or_else(|| base_symbol.to_string());
    (sym_a, sym_b)
}

fn clear_active_symbol_and_invalidate(deps: &RunnerDeps, strategy_id: &str) {
    let _ = strategy::update_active_symbol(
        &deps.db,
        strategy_id,
        None,
        Some(String::new()),
        Some(String::new()),
    );
    crate::strategy::runtime::invalidate_strategy_cache(&deps.db);
}

fn any_leg_in_grace(deps: &RunnerDeps, inst: &StrategyInstance) -> bool {
    let rec = deps.exec.sync.reconcile_state();
    rec.in_grace(&inst.leg_a.account_id) || rec.in_grace(&inst.leg_b.account_id)
}

fn leg_step_sizes(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
) -> (f64, f64) {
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
    (step_a, step_b)
}

/// Confirm both legs' live positions via authoritative REST (`crate::reconcile::fetch_pair_positions_authoritative`).
/// Fails closed (`None`) if either adapter is unavailable or REST fails.
async fn fetch_authoritative_observed_legs(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    base: &ObservedLegs,
) -> Option<ObservedLegs> {
    let adapter_a = deps.exec.sync.adapter(&inst.leg_a.account_id)?;
    let adapter_b = deps.exec.sync.adapter(&inst.leg_b.account_id)?;
    let (pos_list_a, pos_list_b) =
        crate::reconcile::fetch_pair_positions_authoritative(&adapter_a, &adapter_b).await?;
    let pos_a = pos_list_a.iter().find(|p| p.symbol.eq_ignore_ascii_case(sym_a));
    let pos_b = pos_list_b.iter().find(|p| p.symbol.eq_ignore_ascii_case(sym_b));
    let qty_a = pos_a
        .map(|p| if p.side == "short" { -p.qty.abs() } else { p.qty.abs() })
        .unwrap_or(0.0);
    let qty_b = pos_b
        .map(|p| if p.side == "short" { -p.qty.abs() } else { p.qty.abs() })
        .unwrap_or(0.0);
    let upnl = pos_a.map(|p| p.unrealized_pnl).unwrap_or(0.0)
        + pos_b.map(|p| p.unrealized_pnl).unwrap_or(0.0);
    let mark_px = pos_a
        .map(|p| p.mark_price)
        .filter(|p| p.is_finite() && *p > 0.0)
        .or_else(|| {
            pos_b
                .map(|p| p.mark_price)
                .filter(|p| p.is_finite() && *p > 0.0)
        })
        .unwrap_or(base.mark_px);
    Some(ObservedLegs {
        qty_a,
        qty_b,
        unrealized_pnl_usd: upnl,
        mark_px,
        est_round_trip_cost_usd: base.est_round_trip_cost_usd,
        accrued_funding_usd: base.accrued_funding_usd,
    })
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
            deps.exec
                .streams
                .release_all_for(&format!("strategy:{}", inst.id), "轮换暂停/冷却");
            persist_and_cache(deps, cache, inst, &state, ts).await;
        }

        RotationPhase::Idle => {
            let report = analyze_rotation_signals_with_pin(
                &deps.exec.catalog,
                &deps.exec.bus,
                Some(&deps.exec.streams),
                &inst.leg_a.exchange_id,
                &inst.leg_b.exchange_id,
                &params,
                fees_a,
                fees_b,
                ts,
                None,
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

            // Subscribe Top-5 overall + Top-5 tradable candidates' public orderbooks
            // (non-blocking, idempotent) so `best` ranked outside Top-5 is never unsubscribed
            // on the next Idle tick (which would otherwise thrash WS subscriptions and deadlock
            // the pre-open depth gate).
            {
                let owner = format!("strategy:{}", inst.id);
                let wanted_keys = idle_wanted_stream_keys(
                    &report.rows,
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                );
                deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
            }

            let Some(best) = report.rows.iter().find(|r| r.tradable) else {
                state.wait_started_ms = None;
                lock_recover(&cache.wait_candidates).remove(&inst.id);
                update_stats_note(deps, &inst.id, "暂无满足门槛的可交易标的", ts);
                persist_and_cache(deps, cache, inst, &state, ts).await;
                return;
            };

            // Track entry wait start timestamp; reset if the top candidate symbol changed.
            let candidate_changed = {
                let mut wc = lock_recover(&cache.wait_candidates);
                let changed = wc.get(&inst.id).map(|s| s.as_str()) != Some(best.symbol.as_str());
                wc.insert(inst.id.clone(), best.symbol.clone());
                changed
            };
            if candidate_changed || state.wait_started_ms.is_none() {
                state.wait_started_ms = Some(ts);
            }
            let wait_since = state.wait_started_ms.unwrap_or(ts);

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
                    wait_since,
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

            if let Err(note) = check_pre_open_depth(best.depth_cost_bps, &best.symbol) {
                let owner = format!("strategy:{}", inst.id);
                deps.exec.streams.ensure_wanted_for(
                    &owner,
                    vec![
                        (inst.leg_a.exchange_id.clone(), best.leg_a_symbol.clone()),
                        (inst.leg_b.exchange_id.clone(), best.leg_b_symbol.clone()),
                    ],
                );
                update_stats_note(deps, &inst.id, &note, ts);
                persist_and_cache(deps, cache, inst, &state, ts).await;
                return;
            }

            let live_states = deps.exec.sync.live_states();
            let avail_a = live_states
                .iter()
                .find(|a| a.account_id == inst.leg_a.account_id)
                .and_then(|a| a.available_usd);
            let avail_b = live_states
                .iter()
                .find(|a| a.account_id == inst.leg_b.account_id)
                .and_then(|a| a.available_usd);
            if let Err(note) = check_pre_open_margin(avail_a, avail_b, params.margin_per_leg_usd) {
                update_stats_note(deps, &inst.id, &note, ts);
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
                    leg_a_symbol: best.leg_a_symbol.clone(),
                    leg_b_symbol: best.leg_b_symbol.clone(),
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
            crate::strategy::runtime::invalidate_strategy_cache(&deps.db);
            persist_and_cache(deps, cache, inst, &state, ts).await;

            for cmd in cmds {
                if let RotationCommand::StartOpen {
                    symbol,
                    direction,
                    target_qty,
                    safe_leverage,
                } = cmd
                {
                    // Ensure safe leverage L_safe on both legs before placing open orders;
                    // fail closed on any leverage error by aborting the open cleanly.
                    let lev_u32 = safe_leverage.round().max(1.0) as u32;
                    let (lev_a_res, lev_b_res) = tokio::join!(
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
                    if let Err(err) = lev_a_res.and(lev_b_res) {
                        clear_active_symbol_and_invalidate(deps, &inst.id);
                        let (s_after, _) = step(
                            &state,
                            RotationEvent::OpenAborted {
                                now_ms: now_ms(),
                                reason: format!("{symbol}: 杠杆设置失败 ({err})"),
                            },
                            &params,
                        );
                        state = s_after;
                        persist_and_cache(deps, cache, inst, &state, now_ms()).await;
                        continue;
                    }

                    let mark_px_a = deps
                        .exec
                        .catalog
                        .get_quote_px(&inst.leg_a.exchange_id, &best.leg_a_symbol)
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .unwrap_or(best.mark_px);
                    let mark_px_b = deps
                        .exec
                        .catalog
                        .get_quote_px(&inst.leg_b.exchange_id, &best.leg_b_symbol)
                        .filter(|p| p.is_finite() && *p > 0.0)
                        .unwrap_or(best.mark_px);
                    let leg_a = LegExecSpec {
                        account_id: inst.leg_a.account_id.clone(),
                        exchange_id: inst.leg_a.exchange_id.clone(),
                        symbol: best.leg_a_symbol.clone(),
                        side: direction.leg_a_side().to_string(),
                        mark_px: mark_px_a,
                        reduce_only: false,
                        taker_fee: taker_a,
                        maker_fee: maker_a,
                    };
                    let leg_b = LegExecSpec {
                        account_id: inst.leg_b.account_id.clone(),
                        exchange_id: inst.leg_b.exchange_id.clone(),
                        symbol: best.leg_b_symbol.clone(),
                        side: direction.leg_b_side().to_string(),
                        mark_px: mark_px_b,
                        reduce_only: false,
                        taker_fee: taker_b,
                        maker_fee: maker_b,
                    };
                    let origin = format!("strategy:{}", inst.id);
                    let cancel_flag = deps.get_or_create_cancel_flag(&inst.id);
                    let outcome = execute_two_leg_with_cancel(
                        &deps.exec,
                        &leg_a,
                        &leg_b,
                        target_qty,
                        params.maker_leg_mode,
                        params.maker_timeout_sec,
                        params.order_slippage_bps,
                        &origin,
                        Some(&cancel_flag),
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
                            clear_active_symbol_and_invalidate(deps, &inst.id);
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
            let (sym_a, sym_b) = resolve_leg_symbols(&state, inst, &base_sym);
            let owner = format!("strategy:{}", inst.id);
            deps.exec.streams.replace_wanted_for(
                &owner,
                vec![
                    (inst.leg_a.exchange_id.clone(), sym_a.clone()),
                    (inst.leg_b.exchange_id.clone(), sym_b.clone()),
                ],
            );
            let (step_a, step_b) = leg_step_sizes(deps, inst, &sym_a, &sym_b);

            // Live signal refresh for current APR, migration payback detection, and basis ring feed.
            // Pin the active held symbol so pool_limit truncation never drops it.
            let report = analyze_rotation_signals_with_pin(
                &deps.exec.catalog,
                &deps.exec.bus,
                Some(&deps.exec.streams),
                &inst.leg_a.exchange_id,
                &inst.leg_b.exchange_id,
                &params,
                fees_a,
                fees_b,
                ts,
                state.active_symbol.as_deref(),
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

            // Gate Holding -> Reconciling / Cooldown transitions on grace window & authoritative REST.
            if legs.both_flat(step_a, step_b) || !legs.is_hedged(step_a, step_b) {
                if any_leg_in_grace(deps, inst) {
                    return;
                }
                let Some(auth_legs) =
                    fetch_authoritative_observed_legs(deps, inst, &sym_a, &sym_b, &legs).await
                else {
                    return;
                };
                legs = auth_legs;
            }

            // Safe Rebase check: ONLY after confirming both legs are actively hedged,
            // re-center corridor anchor if price drifted >= 1% and both legs' native
            // liquidation prices remain safely outside `min_corridor_pct`.
            if !legs.both_flat(step_a, step_b) && legs.is_hedged(step_a, step_b) {
                if let Some(anchor) = state.anchor_px {
                    let (liq_a, liq_b) = observe_liq_prices(deps, inst, &sym_a, &sym_b);
                    if can_safely_rebase(anchor, legs.mark_px, liq_a, liq_b, params.min_corridor_pct)
                    {
                        state.anchor_px = Some(legs.mark_px);
                    }
                }
            }

            let corridor = build_corridor_for_holding(deps, inst, &state, &sym_a, &sym_b, &params);

            // Accrue funding ONLY after confirming the position is still open (authoritative when flat).
            if !legs.both_flat(step_a, step_b) {
                let notional_usd = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                accrue_hourly_funding(&mut state, ts, notional_usd, legs.mark_px, cur_row);
                legs.accrued_funding_usd = state.accrued_funding_usd;
                lock_recover(&cache.last_non_flat_pnl).insert(
                    inst.id.clone(),
                    (legs.unrealized_pnl_usd, legs.est_round_trip_cost_usd),
                );
            }

            let prev_direction = state.direction;
            let prev_opened_at = state.opened_at_ms;
            let prev_funding = state.accrued_funding_usd;
            let prev_notional = position_notional_usd(
                state.target_qty.unwrap_or(0.0),
                state.target_qty.unwrap_or(0.0),
                state.anchor_px.unwrap_or(legs.mark_px),
            );
            let cached_pnl = lock_recover(&cache.last_non_flat_pnl)
                .get(&inst.id)
                .copied();
            let prev_upnl = if legs.both_flat(step_a, step_b) && legs.unrealized_pnl_usd == 0.0 {
                cached_pnl.map(|(u, _)| u).unwrap_or(0.0)
            } else {
                legs.unrealized_pnl_usd
            };
            let prev_fee = if legs.both_flat(step_a, step_b) && legs.est_round_trip_cost_usd <= 0.0 {
                cached_pnl
                    .map(|(_, f)| f)
                    .filter(|f| *f > 0.0)
                    .unwrap_or_else(|| (prev_notional * (rt_fee_bps.max(0.0) / 10_000.0)).max(0.0))
            } else {
                legs.est_round_trip_cost_usd
            };
            let (s_next, cmds) = step(
                &state,
                RotationEvent::HoldingTick {
                    now_ms: ts,
                    legs,
                    step_a,
                    step_b,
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
                        lock_recover(&cache.last_non_flat_pnl).remove(&inst.id);
                        clear_active_symbol_and_invalidate(deps, &inst.id);
                        cancel_both_legs_open_orders(deps, inst, &sym_a, &sym_b).await;
                        record_completed_rotation_cycle(
                            &deps.db,
                            inst,
                            &base_sym,
                            prev_direction,
                            &reason,
                            false,
                            prev_opened_at,
                            prev_notional,
                            prev_fee,
                            prev_upnl,
                            prev_funding,
                            now_ms(),
                        );
                    }
                    _ => {}
                }
            }
        }

        RotationPhase::Closing => {
            if let Some(base_sym) = state.active_symbol.clone() {
                let (sym_a, sym_b) = resolve_leg_symbols(&state, inst, &base_sym);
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
                let mut urgent = state.close_urgent;
                if !urgent {
                    let (step_a, step_b) = leg_step_sizes(deps, inst, &sym_a, &sym_b);
                    let legs = observe_legs(
                        deps,
                        inst,
                        &sym_a,
                        &sym_b,
                        0.0,
                        None,
                        state.accrued_funding_usd,
                    );
                    if legs.both_flat(step_a, step_b) || !legs.is_hedged(step_a, step_b) {
                        if any_leg_in_grace(deps, inst) {
                            return;
                        }
                        let Some(auth_legs) = fetch_authoritative_observed_legs(
                            deps,
                            inst,
                            &sym_a,
                            &sym_b,
                            &legs,
                        )
                        .await
                        else {
                            return;
                        };
                        match decide_pre_close_legs(auth_legs, step_a, step_b) {
                            PreCloseLegsDecision::ProceedTwoLegClose => {}
                            PreCloseLegsDecision::CompleteClose => {
                                let prev_direction = state.direction;
                                let prev_opened_at = state.opened_at_ms;
                                let prev_funding = state.accrued_funding_usd;
                                let prev_notional = position_notional_usd(
                                    state.target_qty.unwrap_or(0.0),
                                    state.target_qty.unwrap_or(0.0),
                                    state.anchor_px.unwrap_or(auth_legs.mark_px),
                                );
                                let cached_pnl = lock_recover(&cache.last_non_flat_pnl)
                                    .remove(&inst.id);
                                let fallback_fee_bps = fallback_round_trip_fee_bps(
                                    params.maker_leg_mode,
                                    (taker_a, maker_a),
                                    (taker_b, maker_b),
                                );
                                let prev_upnl = cached_pnl.map(|(u, _)| u).unwrap_or(0.0);
                                let prev_fee = cached_pnl
                                    .map(|(_, f)| f)
                                    .filter(|f| *f > 0.0)
                                    .unwrap_or_else(|| {
                                        (prev_notional * (fallback_fee_bps.max(0.0) / 10_000.0))
                                            .max(0.0)
                                    });
                                let now = now_ms();
                                clear_active_symbol_and_invalidate(deps, &inst.id);
                                cancel_both_legs_open_orders(deps, inst, &sym_a, &sym_b).await;
                                record_completed_rotation_cycle(
                                    &deps.db,
                                    inst,
                                    &base_sym,
                                    prev_direction,
                                    &reason,
                                    urgent,
                                    prev_opened_at,
                                    prev_notional,
                                    prev_fee,
                                    prev_upnl,
                                    prev_funding,
                                    now,
                                );
                                let (s_next, _) = step(
                                    &state,
                                    RotationEvent::CloseCompleted {
                                        now_ms: now,
                                        reason: reason.clone(),
                                    },
                                    &params,
                                );
                                state = s_next;
                                persist_and_cache(deps, cache, inst, &state, now).await;
                                return;
                            }
                            PreCloseLegsDecision::ImbalanceDetected => {
                                let now = now_ms();
                                let imb_reason = format!(
                                    "平仓等待期检测到双腿不对称/单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
                                    auth_legs.qty_a, auth_legs.qty_b
                                );
                                let (s_next, _) = step(
                                    &state,
                                    RotationEvent::ImbalanceDetected {
                                        now_ms: now,
                                        reason: imb_reason,
                                    },
                                    &params,
                                );
                                state = s_next;
                                persist_and_cache(deps, cache, inst, &state, now).await;
                                return;
                            }
                        }
                    }

                    let corridor =
                        build_corridor_for_holding(deps, inst, &state, &sym_a, &sym_b, &params);
                    if should_escalate_closing_to_urgent(urgent, legs.mark_px, corridor.as_ref()) {
                        urgent = true;
                        state.close_urgent = true;
                        state.last_reason =
                            Some(format!("平仓等待期触及平仓走廊，升级紧急平仓: {reason}"));
                        persist_and_cache(deps, cache, inst, &state, ts).await;
                    }
                }
                if !urgent {
                    let long_a = state.direction == Some(DirectionChoice::LongAShortB);
                    let ring_key = format!("{}:{}", inst.id, base_sym);
                    let live_basis = match (
                        deps.exec.catalog.get_quote_px(&inst.leg_a.exchange_id, &sym_a),
                        deps.exec.catalog.get_quote_px(&inst.leg_b.exchange_id, &sym_b),
                    ) {
                        (Some(pa), Some(pb)) if pa > 0.0 && pb > 0.0 => basis_bps(pa, pb),
                        _ => None,
                    };
                    let exit_dec = {
                        let mut rings = lock_recover(&cache.rings);
                        if let Some(b) = live_basis {
                            let ring = rings
                                .entry(ring_key.clone())
                                .or_insert_with(|| BasisMidlineRing::new(params.basis_window_hours));
                            ring.push(ts, b);
                        }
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
                        sync_protect_orders(deps, inst, &state, &params).await;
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
            } else {
                state.phase = RotationPhase::Idle;
                persist_and_cache(deps, cache, inst, &state, ts).await;
            }
        }

        RotationPhase::Reconciling => {
            if let Some(base_sym) = state.active_symbol.clone() {
                let (sym_a, sym_b) = resolve_leg_symbols(&state, inst, &base_sym);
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
                if any_leg_in_grace(deps, inst) {
                    return;
                }
                let (sym_a, sym_b) = resolve_leg_symbols(&state, inst, &base_sym);
                let (step_a, step_b) = leg_step_sizes(deps, inst, &sym_a, &sym_b);
                let base_legs = observe_legs(deps, inst, &sym_a, &sym_b, 0.0, None, 0.0);
                let auth_legs =
                    fetch_authoritative_observed_legs(deps, inst, &sym_a, &sym_b, &base_legs).await;
                if auth_legs.is_some() {
                    cancel_both_legs_open_orders(deps, inst, &sym_a, &sym_b).await;
                }
                let ev = match decide_opening_recovery(false, auth_legs, step_a, step_b) {
                    OpeningRecoveryDecision::Wait => return,
                    OpeningRecoveryDecision::OpenCompleted {
                        anchor_px,
                        filled_qty,
                    } => RotationEvent::OpenCompleted {
                        now_ms: ts,
                        anchor_px,
                        filled_qty,
                    },
                    OpeningRecoveryDecision::OpenAborted => {
                        clear_active_symbol_and_invalidate(deps, &inst.id);
                        RotationEvent::OpenAborted {
                            now_ms: ts,
                            reason: "重启恢复时双腿均无持仓".into(),
                        }
                    }
                    OpeningRecoveryDecision::ImbalanceDetected => {
                        RotationEvent::ImbalanceDetected {
                            now_ms: ts,
                            reason: "重启恢复检测到单腿持仓".into(),
                        }
                    }
                };
                let (s_next, cmds) = step(&state, ev, &params);
                state = s_next;
                persist_and_cache(deps, cache, inst, &state, ts).await;
                if cmds.iter().any(|c| matches!(c, RotationCommand::SyncProtect)) {
                    sync_protect_orders(deps, inst, &state, &params).await;
                }
                return;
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
    // Strictly monotonic per-hour bucket: never accrue twice in the same hour
    // even if `next_funding_time_ms` transiently flips between None and Some.
    if cur_bucket <= last_bucket {
        return;
    }
    if let Some(row) = cur_row {
        if mark_px.is_finite() && mark_px > 0.0 && notional_usd.is_finite() && notional_usd > 0.0 {
            let hours = (cur_bucket - last_bucket).clamp(1, 24) as f64;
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
) -> Option<CorridorPlan> {
    let anchor = state.anchor_px?;
    let inst_a = deps.exec.catalog.get_exact(&inst.leg_a.exchange_id, sym_a)?;
    let inst_b = deps.exec.catalog.get_exact(&inst.leg_b.exchange_id, sym_b)?;
    let long_a = state.direction == Some(DirectionChoice::LongAShortB);
    let spec_a = LegMarginSpec {
        max_leverage: inst_a.max_leverage.unwrap_or(10.0),
        maintenance_margin_fraction: inst_a.maintenance_margin_fraction,
        is_long: long_a,
    };
    let spec_b = LegMarginSpec {
        max_leverage: inst_b.max_leverage.unwrap_or(10.0),
        maintenance_margin_fraction: inst_b.maintenance_margin_fraction,
        is_long: !long_a,
    };
    build_corridor_with_locked_leverage(anchor, state.safe_leverage, spec_a, spec_b, params)
}

fn build_corridor_with_locked_leverage(
    anchor: f64,
    locked_safe_leverage: Option<f64>,
    spec_a: LegMarginSpec,
    spec_b: LegMarginSpec,
    params: &RotationParams,
) -> Option<CorridorPlan> {
    if !anchor.is_finite() || anchor <= 0.0 {
        return None;
    }
    if let Some(locked_lev) = locked_safe_leverage.filter(|l| l.is_finite() && *l >= 1.0) {
        let corridor_fraction = cross_corridor_fraction(locked_lev, spec_a, spec_b);
        let corridor_pct = corridor_fraction * 100.0;
        let close_abs = (params.close_corridor_pct.max(0.1) / 100.0).min(0.80);
        let close_frac = params.monitor_close_fraction.clamp(0.1, 0.95);
        let close_trigger_fraction = (corridor_fraction * close_frac)
            .min(close_abs)
            .max(0.001)
            .min(corridor_fraction.max(0.001));
        return Some(CorridorPlan {
            safe_leverage: locked_lev,
            corridor_fraction,
            corridor_pct,
            close_trigger_fraction,
            upper_liq_px: anchor * (1.0 + corridor_fraction),
            lower_liq_px: (anchor * (1.0 - corridor_fraction)).max(f64::EPSILON),
            upper_close_px: anchor * (1.0 + close_trigger_fraction),
            lower_close_px: (anchor * (1.0 - close_trigger_fraction)).max(f64::EPSILON),
            meets_min_corridor: corridor_pct + 1e-9 >= params.min_corridor_pct,
        });
    }
    compute_corridor_plan(
        anchor,
        spec_a,
        spec_b,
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
    let mut legs = observe_legs(
        deps,
        inst,
        sym_a,
        sym_b,
        0.0,
        None,
        state.accrued_funding_usd,
    );
    let (step_a, step_b) = leg_step_sizes(deps, inst, sym_a, sym_b);
    let mut close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
    if close_qty <= 0.0 || !legs.is_hedged(step_a, step_b) {
        // Gate Closing -> Cooldown / Reconciling transitions on grace window & authoritative REST.
        if any_leg_in_grace(deps, inst) {
            return;
        }
        let Some(auth_legs) =
            fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &legs).await
        else {
            return;
        };
        legs = auth_legs;
        close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
        match decide_pre_close_legs(legs, step_a, step_b) {
            PreCloseLegsDecision::ProceedTwoLegClose => {}
            PreCloseLegsDecision::CompleteClose => {
                cancel_both_legs_open_orders(deps, inst, sym_a, sym_b).await;
                let prev_direction = state.direction;
                let prev_opened_at = state.opened_at_ms;
                let prev_funding = state.accrued_funding_usd;
                let prev_notional = position_notional_usd(
                    state.target_qty.unwrap_or(0.0),
                    state.target_qty.unwrap_or(0.0),
                    state.anchor_px.unwrap_or(legs.mark_px),
                );
                let cached_pnl = lock_recover(&cache.last_non_flat_pnl).remove(&inst.id);
                let fallback_fee_bps =
                    fallback_round_trip_fee_bps(params.maker_leg_mode, fees_a, fees_b);
                let prev_upnl = cached_pnl.map(|(u, _)| u).unwrap_or(0.0);
                let prev_fee = cached_pnl
                    .map(|(_, f)| f)
                    .filter(|f| *f > 0.0)
                    .unwrap_or_else(|| {
                        (prev_notional * (fallback_fee_bps.max(0.0) / 10_000.0)).max(0.0)
                    });
                let now = now_ms();
                clear_active_symbol_and_invalidate(deps, &inst.id);
                record_completed_rotation_cycle(
                    &deps.db,
                    inst,
                    base_sym,
                    prev_direction,
                    reason,
                    urgent,
                    prev_opened_at,
                    prev_notional,
                    prev_fee,
                    prev_upnl,
                    prev_funding,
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
                persist_and_cache(deps, cache, inst, state, now).await;
                return;
            }
            PreCloseLegsDecision::ImbalanceDetected => {
                cancel_both_legs_open_orders(deps, inst, sym_a, sym_b).await;
                let now = now_ms();
                let imb_reason = format!(
                    "平仓前检测到双腿不对称/单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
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
                persist_and_cache(deps, cache, inst, state, now).await;
                return;
            }
        }
    }

    // Both legs confirmed hedged; cancel resting non-protect orders before submitting close.
    cancel_both_legs_open_orders(deps, inst, sym_a, sym_b).await;

    let side_a = if legs.qty_a > 0.0 { "sell" } else { "buy" };
    let side_b = if legs.qty_b > 0.0 { "sell" } else { "buy" };
    let (mark_px_a, mark_px_b) =
        resolve_leg_mark_prices(deps, inst, sym_a, sym_b, legs.mark_px);
    let leg_a = LegExecSpec {
        account_id: inst.leg_a.account_id.clone(),
        exchange_id: inst.leg_a.exchange_id.clone(),
        symbol: sym_a.to_string(),
        side: side_a.to_string(),
        mark_px: mark_px_a,
        reduce_only: true,
        taker_fee: fees_a.0,
        maker_fee: fees_a.1,
    };
    let leg_b = LegExecSpec {
        account_id: inst.leg_b.account_id.clone(),
        exchange_id: inst.leg_b.exchange_id.clone(),
        symbol: sym_b.to_string(),
        side: side_b.to_string(),
        mark_px: mark_px_b,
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
    let cancel_flag = deps.get_or_create_cancel_flag(&inst.id);
    let outcome = execute_two_leg_with_cancel(
        &deps.exec,
        &leg_a,
        &leg_b,
        close_qty,
        mode,
        params.maker_timeout_sec,
        slip,
        &origin,
        Some(&cancel_flag),
    )
    .await;

    match outcome {
        TwoLegOutcome::Hedged { filled_qty, .. } => {
            let mut post_legs = observe_legs(deps, inst, sym_a, sym_b, 0.0, None, 0.0);
            let mut post_flat = legs_both_flat(post_legs, step_a, step_b);
            let mut auth_confirmed =
                post_flat && filled_qty >= close_qty * CLOSE_COMPLETE_FILL_RATIO;
            if !auth_confirmed && !any_leg_in_grace(deps, inst) {
                if let Some(auth_legs) =
                    fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &post_legs).await
                {
                    post_legs = auth_legs;
                    post_flat = post_legs.both_flat(step_a, step_b);
                    auth_confirmed = true;
                }
            }
            let now = now_ms();
            let decision = if !auth_confirmed {
                CloseHedgedDecision::ContinueClosing
            } else {
                decide_close_hedged(post_legs, step_a, step_b, post_flat)
            };
            match decision {
                CloseHedgedDecision::CompleteClose => {
                    lock_recover(&cache.last_non_flat_pnl).remove(&inst.id);
                    let prev_direction = state.direction;
                    let prev_opened_at = state.opened_at_ms;
                    let prev_funding = state.accrued_funding_usd;
                    let close_notional = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                    let est_fee = compute_est_round_trip_cost_usd(
                        legs.qty_a,
                        legs.qty_b,
                        legs.mark_px,
                        fallback_round_trip_fee_bps(mode, fees_a, fees_b),
                        None,
                    );
                    clear_active_symbol_and_invalidate(deps, &inst.id);
                    cancel_both_legs_open_orders(deps, inst, sym_a, sym_b).await;
                    record_completed_rotation_cycle(
                        &deps.db,
                        inst,
                        base_sym,
                        prev_direction,
                        reason,
                        urgent,
                        prev_opened_at,
                        close_notional,
                        est_fee,
                        legs.unrealized_pnl_usd,
                        prev_funding,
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
                        "平仓部分成交或未确认归零 ({:.6}/{:.6})，保持平仓状态等待下一轮继续平仓",
                        filled_qty, close_qty
                    );
                    state.phase = RotationPhase::Closing;
                    state.last_reason = Some(note.clone());
                    deps.exec.bus.log("info", "策略", note.clone());
                    update_stats_note(deps, &inst.id, &note, now);
                    sync_protect_orders(deps, inst, state, params).await;
                }
                CloseHedgedDecision::ImbalanceDetected => {
                    let imb_reason = format!(
                        "平仓后检测到单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
                        post_legs.qty_a, post_legs.qty_b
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
        }
        TwoLegOutcome::TradingBound { reason } => {
            sync_protect_orders(deps, inst, state, params).await;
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
        TwoLegOutcome::NoFill { .. } | TwoLegOutcome::RolledBack { .. } => {
            sync_protect_orders(deps, inst, state, params).await;
        }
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
    if any_leg_in_grace(deps, inst) {
        return;
    }
    let (step_a, step_b) = leg_step_sizes(deps, inst, sym_a, sym_b);
    let base_legs = observe_legs(deps, inst, sym_a, sym_b, 0.0, None, 0.0);
    let Some(legs) = fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &base_legs).await
    else {
        return;
    };
    if legs.is_hedged(step_a, step_b) {
        let now = now_ms();
        state.phase = RotationPhase::Holding;
        state.resume_at_ms = None;
        state.close_urgent = false;
        state.wait_started_ms = None;
        state.last_reason = None;
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[轮动对账] 策略 {} 权威查仓确认双腿仍保持对冲（A={:.6}, B={:.6}），恢复持仓监控而非单腿强平",
                inst.display_tag(),
                legs.qty_a,
                legs.qty_b
            ),
        );
        persist_and_cache(deps, cache, inst, state, now).await;
        sync_protect_orders(deps, inst, state, params).await;
        return;
    }
    cancel_both_legs_open_orders(deps, inst, sym_a, sym_b).await;

    let (mark_px_a, mark_px_b) =
        resolve_leg_mark_prices(deps, inst, sym_a, sym_b, legs.mark_px);
    let origin = format!("strategy:{}:reconcile", inst.id);
    let eps_a = step_a.max(1e-9);
    let eps_b = step_b.max(1e-9);

    let res_a = if legs.qty_a.abs() >= eps_a {
        let orig_side = if legs.qty_a > 0.0 { "buy" } else { "sell" };
        execution::flatten_leg_with_steps(
            &deps.exec,
            &inst.leg_a.account_id,
            &inst.leg_a.exchange_id,
            sym_a,
            orig_side,
            legs.qty_a.abs(),
            mark_px_a,
            &origin,
            ORPHAN_SLIPPAGE_STEPS,
        )
        .await
        .map(|_| ())
    } else {
        Ok(())
    };

    let res_b = if legs.qty_b.abs() >= eps_b {
        let orig_side = if legs.qty_b > 0.0 { "buy" } else { "sell" };
        execution::flatten_leg_with_steps(
            &deps.exec,
            &inst.leg_b.account_id,
            &inst.leg_b.exchange_id,
            sym_b,
            orig_side,
            legs.qty_b.abs(),
            mark_px_b,
            &origin,
            ORPHAN_SLIPPAGE_STEPS,
        )
        .await
        .map(|_| ())
    } else {
        Ok(())
    };

    let now = now_ms();
    if let Some(bound_err) = [res_a.as_ref().err(), res_b.as_ref().err()]
        .into_iter()
        .flatten()
        .find(|e| crate::core::error::is_trading_bound_error(e))
        .cloned()
    {
        let (s_next, _) = step(
            state,
            RotationEvent::TradingBoundHit {
                now_ms: now,
                reason: bound_err,
            },
            params,
        );
        *state = s_next;
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }
    if let Err(err) = res_a.and(res_b) {
        let note = format!("单腿修复平仓失败，保持修复状态重试: {err}");
        state.phase = RotationPhase::Reconciling;
        state.last_reason = Some(note.clone());
        update_stats_note(deps, &inst.id, &note, now);
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }

    // Verify post-flatten authoritative REST positions are flat on both legs before completing.
    let post_flat = fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &legs)
        .await
        .is_some_and(|post| post.both_flat(step_a, step_b));
    if !post_flat {
        let note = "单腿修复后 REST 核验尚未归零或查仓失败，保持修复状态等待重试".to_string();
        state.phase = RotationPhase::Reconciling;
        state.last_reason = Some(note.clone());
        update_stats_note(deps, &inst.id, &note, now);
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }

    clear_active_symbol_and_invalidate(deps, &inst.id);
    let (s_next, _) = step(
        state,
        RotationEvent::ReconcileCompleted {
            now_ms: now,
            reason: reason.to_string(),
        },
        params,
    );
    *state = s_next;
    persist_and_cache(deps, cache, inst, state, now).await;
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
    let (sym_a, sym_b) = resolve_leg_symbols(state, inst, base_sym);
    let Some(corridor) = build_corridor_for_holding(deps, inst, state, &sym_a, &sym_b, params)
    else {
        return;
    };
    let legs = observe_legs(deps, inst, &sym_a, &sym_b, 0.0, None, 0.0);
    let (mark_a, mark_b) = resolve_leg_mark_prices(deps, inst, &sym_a, &sym_b, legs.mark_px);

    for (leg_ref, sym, qty, leg_mark_px) in [
        (&inst.leg_a, sym_a.as_str(), legs.qty_a, mark_a),
        (&inst.leg_b, sym_b.as_str(), legs.qty_b, mark_b),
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

        let existing =
            collect_confirmed_protect_orders(deps.exec.orders.list(), &leg_ref.account_id, sym);

        let input = ProtectLegInput {
            is_long: qty > 0.0,
            quantity: qty.abs(),
            mark_px: leg_mark_px,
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
                let mut all_cancels_settled = true;
                for oid in cancel_order_ids {
                    if oid.is_empty() {
                        continue;
                    }
                    match execution::cancel_order(&deps.exec, &leg_ref.account_id, &oid, sym).await {
                        Ok(info) if info.status.is_terminal() => {}
                        Ok(info) => {
                            all_cancels_settled = false;
                            tracing::warn!(
                                "[rotation] sync_protect_orders cancel not terminal for {} ({}/{} {}): {:?}",
                                inst.id,
                                leg_ref.exchange_id,
                                sym,
                                oid,
                                info.status
                            );
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[保护单] 策略 {} 撤销旧保护单尚未终态 ({}/{} {} 状态 {:?})，延后下一轮补挂新组",
                                    inst.display_tag(),
                                    leg_ref.exchange_id,
                                    sym,
                                    oid,
                                    info.status
                                ),
                            );
                        }
                        Err(err) => {
                            all_cancels_settled = false;
                            tracing::warn!(
                                "[rotation] sync_protect_orders cancel failed for {} ({}/{} {}): {err}",
                                inst.id,
                                leg_ref.exchange_id,
                                sym,
                                oid
                            );
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[保护单] 策略 {} 撤销旧保护单失败 ({}/{} {}): {err}，延后下一轮重试",
                                    inst.display_tag(),
                                    leg_ref.exchange_id,
                                    sym,
                                    oid
                                ),
                            );
                        }
                    }
                }
                if !all_cancels_settled {
                    continue;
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
                if let Err(err) =
                    execution::place_position_tpsl_pair(&deps.exec, sl_intent, tp_intent).await
                {
                    tracing::warn!(
                        "[rotation] sync_protect_orders atomic tpsl pair failed for {} ({}/{}): {err}",
                        inst.id,
                        leg_ref.exchange_id,
                        sym
                    );
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[保护单] 策略 {} 下达原子止盈止损保护单失败 ({}/{}): {err}",
                            inst.display_tag(),
                            leg_ref.exchange_id,
                            sym
                        ),
                    );
                }
            }
            ProtectAction::SyncIndividual {
                cancel_order_ids,
                place_sl,
                place_tp,
                close_side,
                quantity,
            } => {
                // Place replacement triggers BEFORE canceling stale triggers so the position
                // is never left naked if replacement placement fails.
                let mut sl_ok = place_sl.is_none();
                let mut tp_ok = place_tp.is_none();
                for (tpsl, maybe_px) in [("sl", place_sl), ("tp", place_tp)] {
                    if let Some(trig) = maybe_px {
                        match execution::place_order(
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
                        .await
                        {
                            Ok(_) => {
                                if tpsl == "sl" {
                                    sl_ok = true;
                                } else {
                                    tp_ok = true;
                                }
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "[rotation] sync_protect_orders place {tpsl} failed for {} ({}/{}): {err}",
                                    inst.id,
                                    leg_ref.exchange_id,
                                    sym
                                );
                                deps.exec.bus.log(
                                    "warn",
                                    "策略",
                                    format!(
                                        "[保护单] 策略 {} 下达 {tpsl} 保护单失败 ({}/{}): {err}",
                                        inst.display_tag(),
                                        leg_ref.exchange_id,
                                        sym
                                    ),
                                );
                            }
                        }
                    }
                }
                for oid in cancel_order_ids {
                    if oid.is_empty() {
                        continue;
                    }
                    let leg_tpsl = existing
                        .iter()
                        .find(|o| o.order_id == oid)
                        .map(|o| o.tpsl.as_str());
                    let allow_cancel = match leg_tpsl {
                        Some("sl") => sl_ok,
                        Some("tp") => tp_ok,
                        _ => sl_ok && tp_ok,
                    };
                    if !allow_cancel {
                        continue;
                    }
                    if let Err(err) =
                        execution::cancel_order(&deps.exec, &leg_ref.account_id, &oid, sym).await
                    {
                        tracing::warn!(
                            "[rotation] sync_protect_orders cancel failed for {} ({}/{} {}): {err}",
                            inst.id,
                            leg_ref.exchange_id,
                            sym,
                            oid
                        );
                        deps.exec.bus.log(
                            "warn",
                            "策略",
                            format!(
                                "[保护单] 策略 {} 撤销旧保护单失败 ({}/{} {}): {err}",
                                inst.display_tag(),
                                leg_ref.exchange_id,
                                sym,
                                oid
                            ),
                        );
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

/// Require both legs' live WS orderbooks to be fresh and evaluated (`depth_cost_bps.is_some()`)
/// before transitioning from `Idle` into `StartOpen` -> `execute_two_leg`.
fn idle_wanted_stream_keys(
    rows: &[crate::strategy::rotation::signal::RotationSignalRow],
    ex_a: &str,
    ex_b: &str,
) -> Vec<(String, String)> {
    let mut wanted_keys = Vec::with_capacity(20);
    let mut push_row = |row: &crate::strategy::rotation::signal::RotationSignalRow| {
        let ka = (ex_a.to_string(), row.leg_a_symbol.clone());
        if !wanted_keys.contains(&ka) {
            wanted_keys.push(ka);
        }
        let kb = (ex_b.to_string(), row.leg_b_symbol.clone());
        if !wanted_keys.contains(&kb) {
            wanted_keys.push(kb);
        }
    };
    for row in rows.iter().take(5) {
        push_row(row);
    }
    for row in rows.iter().filter(|r| r.tradable).take(5) {
        push_row(row);
    }
    wanted_keys
}

fn check_pre_open_depth(depth_cost_bps: Option<f64>, symbol: &str) -> Result<(), String> {
    match depth_cost_bps {
        Some(v) if v.is_finite() => Ok(()),
        _ => Err(format!("候选 {symbol} 等待双腿实时盘口深度就绪后再开仓")),
    }
}

/// Filter live orders for `sync_protect_orders`:
/// - Exclude terminal orders and `OrderStatus::Unresolved` (never treat unconfirmed orders as live protection).
/// - Fall back to `client_order_id` whenever `order_id` is empty so cancel calls always carry an identifier.
fn collect_confirmed_protect_orders(
    orders: Vec<crate::core::types::OrderInfo>,
    account_id: &str,
    sym: &str,
) -> Vec<ExistingProtectOrder> {
    orders
        .into_iter()
        .filter(|o| {
            o.account_id == account_id
                && o.symbol.eq_ignore_ascii_case(sym)
                && !o.status.is_terminal()
                && o.status != crate::core::types::OrderStatus::Unresolved
                && o.tpsl.is_some()
        })
        .filter_map(|o| {
            let cancel_id = if o.order_id.is_empty() {
                o.client_order_id
            } else {
                o.order_id
            };
            Some(ExistingProtectOrder {
                order_id: cancel_id,
                tpsl: o.tpsl?,
                trigger_px: o.trigger_px?,
                quantity: o.quantity,
                is_position_tpsl: o.is_position_tpsl,
            })
        })
        .collect()
}

/// Minimum free-margin safety multiplier (`1.05x`) required on BOTH legs before opening.
const PRE_OPEN_MARGIN_BUFFER: f64 = 1.05;

/// Validate that BOTH legs report a finite `available_usd >= margin_per_leg_usd * 1.05`.
/// Fails closed with a clear status note when either leg's available balance is unknown or insufficient.
fn check_pre_open_margin(
    avail_a: Option<f64>,
    avail_b: Option<f64>,
    margin_per_leg_usd: f64,
) -> Result<(), String> {
    let required = margin_per_leg_usd * PRE_OPEN_MARGIN_BUFFER;
    if !required.is_finite() || required <= 0.0 {
        return Err("单腿保证金配置无效，暂不开仓".to_string());
    }
    let check_leg = |label: &str, avail: Option<f64>| -> Result<(), String> {
        match avail {
            Some(v) if v.is_finite() && v >= required => Ok(()),
            Some(v) if v.is_finite() => Err(format!(
                "{label} 可用保证金不足 ({v:.2} < {required:.2} USD)，保持扫描"
            )),
            _ => Err(format!(
                "{label} 可用保证金尚未就绪，等待余额同步后再开仓"
            )),
        }
    };
    check_leg("A 腿", avail_a)?;
    check_leg("B 腿", avail_b)?;
    Ok(())
}

/// True when a non-urgent `Closing` wait must immediately escalate to urgent close
/// because the live mark price has breached the soft close corridor.
fn should_escalate_closing_to_urgent(
    urgent: bool,
    mark_px: f64,
    corridor: Option<&crate::strategy::rotation::corridor::CorridorPlan>,
) -> bool {
    !urgent && corridor.is_some_and(|plan| is_close_corridor_breached(mark_px, plan))
}

/// Resolve distinct per-leg mark prices (`live position mark_price` -> `catalog` -> `fallback_px`).
fn resolve_leg_mark_prices(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    fallback_px: f64,
) -> (f64, f64) {
    let live_states = deps.exec.sync.live_states();
    let find_mark = |acc_id: &str, ex_id: &str, sym: &str| -> f64 {
        live_states
            .iter()
            .find(|a| a.account_id == acc_id)
            .and_then(|a| {
                a.positions
                    .iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .map(|p| p.mark_price)
            })
            .filter(|p| p.is_finite() && *p > 0.0)
            .or_else(|| {
                deps.exec
                    .catalog
                    .get_quote_px(ex_id, sym)
                    .filter(|p| p.is_finite() && *p > 0.0)
            })
            .unwrap_or(fallback_px)
    };
    (
        find_mark(&inst.leg_a.account_id, &inst.leg_a.exchange_id, sym_a),
        find_mark(&inst.leg_b.account_id, &inst.leg_b.exchange_id, sym_b),
    )
}

/// Best-effort cancel all open orders on both legs for the active rotation symbol.
async fn cancel_both_legs_open_orders(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
) {
    let _ = tokio::join!(
        execution::cancel_open_orders_for_leg(&deps.exec, &inst.leg_a.account_id, sym_a),
        execution::cancel_open_orders_for_leg(&deps.exec, &inst.leg_b.account_id, sym_b),
    );
}

/// Persist a completed rotation cycle to BOTH `rotation_cycles` and `strategy_records`
/// (with `strategy_kind = "rotation"` and net PnL including `accrued_funding_usd`) so
/// completed automatic cycles appear in UI 「策略记录」.
#[allow(clippy::too_many_arguments)]
fn record_completed_rotation_cycle(
    db: &crate::data_engine::DataEngine,
    inst: &StrategyInstance,
    symbol: &str,
    direction: Option<DirectionChoice>,
    reason: &str,
    urgent: bool,
    opened_at_ms: Option<i64>,
    notional_usd: f64,
    fee_usd: f64,
    realized_price_pnl_usd: f64,
    accrued_funding_usd: f64,
    now_ms: i64,
) {
    let plan = direction.map(|d| d.label_cn()).unwrap_or("-");
    let safe_notional = if notional_usd.is_finite() && notional_usd > 0.0 {
        notional_usd
    } else {
        0.0
    };
    let safe_fee = if fee_usd.is_finite() && fee_usd > 0.0 {
        fee_usd
    } else {
        0.0
    };
    let safe_price_pnl = if realized_price_pnl_usd.is_finite() {
        realized_price_pnl_usd
    } else {
        0.0
    };
    let safe_funding = if accrued_funding_usd.is_finite() {
        accrued_funding_usd
    } else {
        0.0
    };
    let net_pnl_usd = safe_price_pnl + safe_funding - safe_fee;
    let return_pct = if safe_notional > 0.0 {
        net_pnl_usd / safe_notional * 100.0
    } else {
        0.0
    };
    let detail_json = serde_json::json!({
        "notionalUsd": safe_notional,
        "feeUsd": safe_fee,
        "pricePnlUsd": safe_price_pnl,
        "accruedFundingUsd": safe_funding,
        "netPnlUsd": net_pnl_usd,
        "returnPct": return_pct,
    })
    .to_string();

    let _ = record_rotation_cycle(
        db,
        &inst.id,
        symbol,
        plan,
        reason,
        urgent,
        inst.record_only,
        Some(&detail_json),
        now_ms,
    );

    if !inst.record_only {
        let rec = crate::data_engine::StrategyRecord {
            id: uuid::Uuid::new_v4().to_string(),
            strategy_id: inst.id.clone(),
            strategy_kind: "rotation".to_string(),
            symbol: symbol.to_string(),
            exchange_a: inst.leg_a.exchange_id.clone(),
            exchange_b: inst.leg_b.exchange_id.clone(),
            opened_at: opened_at_ms.unwrap_or(inst.created_at).min(now_ms),
            closed_at: now_ms,
            notional_usd: safe_notional,
            fee_usd: safe_fee,
            net_pnl_usd,
            return_pct,
            close_reason: reason.to_string(),
        };
        if let Err(e) = db.save_strategy_record(&rec) {
            tracing::warn!(
                "[rotation] failed to save strategy_record for {}: {e}",
                inst.id
            );
        }
    }
}

/// Minimum filled fraction of `close_qty` required to consider a close complete
/// without keeping `RotationPhase::Closing` for the next tick.
const CLOSE_COMPLETE_FILL_RATIO: f64 = 0.98;

#[derive(Debug, PartialEq)]
enum OpeningRecoveryDecision {
    Wait,
    OpenCompleted { anchor_px: f64, filled_qty: f64 },
    OpenAborted,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
enum ZeroCloseQtyDecision {
    CompleteClose,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
enum PreCloseLegsDecision {
    ProceedTwoLegClose,
    CompleteClose,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
enum CloseHedgedDecision {
    CompleteClose,
    ContinueClosing,
    ImbalanceDetected,
}

/// Decide how `RotationPhase::Opening` crash-recovery should proceed after gating on
/// startup grace window and authoritative REST positions.
fn decide_opening_recovery(
    in_grace: bool,
    auth_legs: Option<ObservedLegs>,
    step_a: f64,
    step_b: f64,
) -> OpeningRecoveryDecision {
    if in_grace {
        return OpeningRecoveryDecision::Wait;
    }
    let Some(legs) = auth_legs else {
        return OpeningRecoveryDecision::Wait;
    };
    if legs.is_hedged(step_a, step_b) {
        OpeningRecoveryDecision::OpenCompleted {
            anchor_px: legs.mark_px,
            filled_qty: legs.qty_a.abs().min(legs.qty_b.abs()),
        }
    } else if legs.both_flat(step_a, step_b) {
        OpeningRecoveryDecision::OpenAborted
    } else {
        OpeningRecoveryDecision::ImbalanceDetected
    }
}

/// True when both legs are flat relative to their respective venue step sizes.
fn legs_both_flat(legs: ObservedLegs, step_a: f64, step_b: f64) -> bool {
    legs.both_flat(step_a, step_b)
}

/// Decide how `run_close` should proceed when `close_qty <= 0.0`.
fn decide_zero_close_qty(legs: ObservedLegs, step_a: f64, step_b: f64) -> ZeroCloseQtyDecision {
    if legs_both_flat(legs, step_a, step_b) {
        ZeroCloseQtyDecision::CompleteClose
    } else {
        ZeroCloseQtyDecision::ImbalanceDetected
    }
}

/// Decide how `run_close` should proceed after authoritative REST confirmation when
/// `close_qty <= 0.0` or `!legs.is_hedged(step_a, step_b)`.
fn decide_pre_close_legs(legs: ObservedLegs, step_a: f64, step_b: f64) -> PreCloseLegsDecision {
    let close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
    if close_qty <= 0.0 {
        return match decide_zero_close_qty(legs, step_a, step_b) {
            ZeroCloseQtyDecision::CompleteClose => PreCloseLegsDecision::CompleteClose,
            ZeroCloseQtyDecision::ImbalanceDetected => PreCloseLegsDecision::ImbalanceDetected,
        };
    }
    if legs.both_flat(step_a, step_b) {
        PreCloseLegsDecision::CompleteClose
    } else if !legs.is_hedged(step_a, step_b) {
        PreCloseLegsDecision::ImbalanceDetected
    } else {
        PreCloseLegsDecision::ProceedTwoLegClose
    }
}

/// Decide whether a hedged close fill completed the close, must keep `Closing`,
/// or left residual single-leg exposure that must route to `Reconciling`.
fn decide_close_hedged(
    post_legs: ObservedLegs,
    step_a: f64,
    step_b: f64,
    post_legs_both_flat: bool,
) -> CloseHedgedDecision {
    if post_legs_both_flat {
        return CloseHedgedDecision::CompleteClose;
    }
    if post_legs.both_flat(step_a, step_b) {
        return CloseHedgedDecision::ContinueClosing;
    }
    let residual_asymmetry = (post_legs.qty_a.abs() - post_legs.qty_b.abs()).abs();
    let step_tol = step_a.max(step_b).max(1e-9);
    if residual_asymmetry > step_tol || !post_legs.is_hedged(step_a, step_b) {
        CloseHedgedDecision::ImbalanceDetected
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
            leg_a_symbol: Some("BTC".into()),
            leg_b_symbol: Some("BTC-USD".into()),
            close_urgent: false,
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
        let hedged_remaining = ObservedLegs {
            qty_a: 5.0,
            qty_b: -5.0,
            ..Default::default()
        };
        assert_eq!(
            decide_close_hedged(hedged_remaining, 0.001, 0.001, false),
            CloseHedgedDecision::ContinueClosing
        );
        let flat = ObservedLegs {
            qty_a: 0.0,
            qty_b: 0.0,
            ..Default::default()
        };
        // Local flat without authoritative confirmation must not complete close or falsely alarm.
        assert_eq!(
            decide_close_hedged(flat, 0.001, 0.001, false),
            CloseHedgedDecision::ContinueClosing
        );
        assert_eq!(
            decide_close_hedged(flat, 0.001, 0.001, true),
            CloseHedgedDecision::CompleteClose
        );
    }

    #[test]
    fn opening_crash_recovery_skips_when_in_grace_or_rest_unavailable() {
        let flat = ObservedLegs {
            qty_a: 0.0,
            qty_b: 0.0,
            mark_px: 100_000.0,
            ..Default::default()
        };
        let hedged = ObservedLegs {
            qty_a: 1.0,
            qty_b: -1.0,
            mark_px: 100_000.0,
            ..Default::default()
        };
        let orphan = ObservedLegs {
            qty_a: 1.0,
            qty_b: 0.0,
            mark_px: 100_000.0,
            ..Default::default()
        };

        // Grace window active: never declare flat, hedged, or imbalanced.
        assert_eq!(
            decide_opening_recovery(true, Some(flat), 0.001, 0.001),
            OpeningRecoveryDecision::Wait
        );
        assert_eq!(
            decide_opening_recovery(true, Some(orphan), 0.001, 0.001),
            OpeningRecoveryDecision::Wait
        );

        // Authoritative REST returned None: fail closed and wait.
        assert_eq!(
            decide_opening_recovery(false, None, 0.001, 0.001),
            OpeningRecoveryDecision::Wait
        );

        // Authoritative REST confirmed states.
        assert_eq!(
            decide_opening_recovery(false, Some(hedged), 0.001, 0.001),
            OpeningRecoveryDecision::OpenCompleted {
                anchor_px: 100_000.0,
                filled_qty: 1.0,
            }
        );
        assert_eq!(
            decide_opening_recovery(false, Some(flat), 0.001, 0.001),
            OpeningRecoveryDecision::OpenAborted
        );
        assert_eq!(
            decide_opening_recovery(false, Some(orphan), 0.001, 0.001),
            OpeningRecoveryDecision::ImbalanceDetected
        );
    }

    #[test]
    fn asymmetric_legs_in_close_route_to_imbalance_and_never_complete_close() {
        let asymmetric = ObservedLegs {
            qty_a: 10.0,
            qty_b: -1.0,
            mark_px: 100.0,
            ..Default::default()
        };
        assert_eq!(
            decide_pre_close_legs(asymmetric, 0.001, 0.001),
            PreCloseLegsDecision::ImbalanceDetected
        );
        assert_eq!(
            decide_close_hedged(asymmetric, 0.001, 0.001, false),
            CloseHedgedDecision::ImbalanceDetected
        );

        // After closing min(|10|, |-1|) = 1.0, 9.0 residual on leg A must also route to Reconciling.
        let residual_orphan = ObservedLegs {
            qty_a: 9.0,
            qty_b: 0.0,
            mark_px: 100.0,
            ..Default::default()
        };
        assert_eq!(
            decide_close_hedged(residual_orphan, 0.001, 0.001, false),
            CloseHedgedDecision::ImbalanceDetected
        );

        // Symmetric hedged legs proceed normally to two-leg close.
        let hedged = ObservedLegs {
            qty_a: 10.0,
            qty_b: -10.0,
            mark_px: 100.0,
            ..Default::default()
        };
        assert_eq!(
            decide_pre_close_legs(hedged, 0.001, 0.001),
            PreCloseLegsDecision::ProceedTwoLegClose
        );

        // Verify state machine preserves active_symbol when routing to Reconciling.
        let params = RotationParams::default();
        let st = closing_state();
        let (next, _) = step(
            &st,
            RotationEvent::ImbalanceDetected {
                now_ms: 4_000,
                reason: "asymmetric close".into(),
            },
            &params,
        );
        assert_eq!(next.phase, RotationPhase::Reconciling);
        assert_eq!(next.active_symbol.as_deref(), Some("BTC"));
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

    #[test]
    fn closing_timing_wait_escalates_to_urgent_on_corridor_breach() {
        let plan = compute_corridor_plan(
            100.0,
            LegMarginSpec {
                max_leverage: 20.0,
                maintenance_margin_fraction: Some(0.01),
                is_long: true,
            },
            LegMarginSpec {
                max_leverage: 20.0,
                maintenance_margin_fraction: Some(0.01),
                is_long: false,
            },
            3.0,
            1.5,
            0.5,
        )
        .unwrap();

        // Inside soft close corridor -> stay non-urgent.
        assert!(!should_escalate_closing_to_urgent(false, 100.0, Some(&plan)));
        // Breaching upper or lower close corridor -> escalate to urgent immediately.
        assert!(should_escalate_closing_to_urgent(
            false,
            plan.upper_close_px + 0.01,
            Some(&plan)
        ));
        assert!(should_escalate_closing_to_urgent(
            false,
            plan.lower_close_px - 0.01,
            Some(&plan)
        ));
        // Already urgent or missing corridor -> no escalation needed.
        assert!(!should_escalate_closing_to_urgent(
            true,
            plan.upper_close_px + 0.01,
            Some(&plan)
        ));
        assert!(!should_escalate_closing_to_urgent(false, 120.0, None));
    }

    #[test]
    fn pre_open_margin_check_blocks_missing_or_insufficient_available_usd() {
        // Missing available_usd on either leg must fail closed.
        assert!(check_pre_open_margin(None, Some(2_000.0), 1_000.0).is_err());
        assert!(check_pre_open_margin(Some(2_000.0), None, 1_000.0).is_err());
        assert!(check_pre_open_margin(None, None, 1_000.0).is_err());

        // Non-finite values must fail closed.
        assert!(check_pre_open_margin(Some(f64::NAN), Some(2_000.0), 1_000.0).is_err());
        assert!(check_pre_open_margin(Some(2_000.0), Some(f64::INFINITY), 1_000.0).is_err());

        // Strictly below 1.05x margin_per_leg_usd must fail closed.
        assert!(check_pre_open_margin(Some(1_049.99), Some(2_000.0), 1_000.0).is_err());
        assert!(check_pre_open_margin(Some(2_000.0), Some(1_049.99), 1_000.0).is_err());

        // At or above 1.05x on both legs must pass.
        assert!(check_pre_open_margin(Some(1_050.0), Some(1_050.0), 1_000.0).is_ok());
        assert!(check_pre_open_margin(Some(5_000.0), Some(2_500.0), 1_000.0).is_ok());
    }

    #[test]
    fn record_completed_rotation_cycle_writes_both_rotation_cycles_and_strategy_records() {
        use crate::core::types::LegRef;
        use crate::strategy::rotation::store::list_rotation_cycles;
        use crate::strategy::SpreadParams;

        let root = std::env::temp_dir()
            .join(format!("deun_rot_exec_record_test_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = crate::portable::PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let db = crate::data_engine::DataEngine::open(paths).unwrap();
        let inst = StrategyInstance {
            id: "rot-rec-1".into(),
            kind: "rotation".into(),
            mode: "auto".into(),
            active_symbol: Some("SOL".into()),
            leg_a: LegRef {
                account_id: "acc-a".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "SOL".into(),
            },
            leg_b: LegRef {
                account_id: "acc-b".into(),
                exchange_id: "lighter".into(),
                symbol: "SOL-USD".into(),
            },
            params: SpreadParams::default(),
            rotation_params: Some(RotationParams::default()),
            enabled: true,
            record_only: false,
            created_at: 1_700_000_000_000,
        };

        record_completed_rotation_cycle(
            &db,
            &inst,
            "SOL",
            Some(DirectionChoice::ShortALongB),
            "达到轮换周期上限",
            false,
            Some(1_700_000_000_000),
            10_000.0,
            2.0,
            5.0,
            3.5,
            1_700_003_600_000,
        );

        let cycles = list_rotation_cycles(&db, &inst.id, 10);
        assert_eq!(cycles.len(), 1);
        assert_eq!(cycles[0].symbol, "SOL");
        assert_eq!(cycles[0].plan, "空A多B");
        assert_eq!(cycles[0].reason.as_deref(), Some("达到轮换周期上限"));

        let records = db.list_strategy_records(10).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].strategy_id, "rot-rec-1");
        assert_eq!(records[0].strategy_kind, "rotation");
        assert_eq!(records[0].symbol, "SOL");
        assert_eq!(records[0].close_reason, "达到轮换周期上限");
        assert!((records[0].net_pnl_usd - 6.5).abs() < 1e-9);
        assert!((records[0].return_pct - 0.065).abs() < 1e-9);

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn pre_open_depth_check_requires_fresh_evaluated_depth() {
        assert!(check_pre_open_depth(None, "BTC").is_err());
        assert!(check_pre_open_depth(Some(f64::NAN), "BTC").is_err());
        assert!(check_pre_open_depth(Some(f64::INFINITY), "BTC").is_err());
        assert!(check_pre_open_depth(Some(1.5), "BTC").is_ok());
        assert!(check_pre_open_depth(Some(0.0), "BTC").is_ok());
    }

    #[test]
    fn collect_confirmed_protect_orders_excludes_unresolved_and_falls_back_to_client_order_id() {
        use crate::core::types::{OrderInfo, OrderStatus};

        let mk = |order_id: &str, client_order_id: &str, status: OrderStatus, tpsl: &str| OrderInfo {
            order_id: order_id.into(),
            client_order_id: client_order_id.into(),
            exchange_id: "arcus".into(),
            account_id: "acc-1".into(),
            symbol: "BTC-USD".into(),
            side: "sell".into(),
            order_type: "market".into(),
            status,
            price: Some(95_000.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            error: None,
            trigger_px: Some(95_000.0),
            tpsl: Some(tpsl.into()),
            reduce_only: true,
            is_position_tpsl: true,
            origin: "protect:rot-1".into(),
            created_at: 1_000,
            updated_at: 1_000,
        };

        let orders = vec![
            mk("ord-open", "cli-open", OrderStatus::Open, "sl"),
            mk("", "cli-empty-oid", OrderStatus::Submitted, "tp"),
            mk("ord-unres", "cli-unres", OrderStatus::Unresolved, "sl"),
            mk("ord-term", "cli-term", OrderStatus::Canceled, "tp"),
        ];

        let confirmed = collect_confirmed_protect_orders(orders, "acc-1", "BTC-USD");
        assert_eq!(confirmed.len(), 2);
        assert_eq!(confirmed[0].order_id, "ord-open");
        assert_eq!(confirmed[0].tpsl, "sl");
        assert_eq!(confirmed[1].order_id, "cli-empty-oid");
        assert_eq!(confirmed[1].tpsl, "tp");
    }

    #[test]
    fn idle_wanted_stream_keys_includes_tradable_best_outside_top_five() {
        let make_row = |sym: &str, tradable: bool| {
            crate::strategy::rotation::signal::RotationSignalRow {
                symbol: sym.to_string(),
                leg_a_symbol: format!("{sym}-A"),
                leg_b_symbol: format!("{sym}-B"),
                direction: "long_a_short_b".to_string(),
                direction_label: "A多/B空".to_string(),
                tradable,
                block_reasons: if tradable {
                    Vec::new()
                } else {
                    vec!["blocked".to_string()]
                },
                rank_score: 80.0,
                rate_a_1h_bps: 0.0,
                rate_b_1h_bps: 0.0,
                gross_spread_1h_bps: 1.0,
                gross_apr_pct: 100.0,
                net_apr_pct: 80.0,
                next_apr_pct: None,
                next_funding_time_ms: None,
                round_trip_fee_bps: 4.0,
                breakeven_hours: Some(4.0),
                floor_rate_warning: false,
                mark_px: 100.0,
                safe_leverage: 3.0,
                corridor_pct: 20.0,
                close_corridor_pct: 18.0,
                upper_liq_px: 120.0,
                lower_liq_px: 80.0,
                target_notional_usd: 100.0,
                target_qty: 1.0,
                basis_bps: Some(0.0),
                depth_cost_bps: None,
                volume_24h_usd: None,
                maker_leg_label: "A".to_string(),
            }
        };
        let rows = vec![
            make_row("S0", false),
            make_row("S1", false),
            make_row("S2", false),
            make_row("S3", false),
            make_row("S4", false),
            make_row("S5", false),
            make_row("BEST", true),
        ];
        let keys = idle_wanted_stream_keys(&rows, "arcus", "lighter");
        assert!(keys.contains(&("arcus".to_string(), "BEST-A".to_string())));
        assert!(keys.contains(&("lighter".to_string(), "BEST-B".to_string())));
        assert!(keys.contains(&("arcus".to_string(), "S0-A".to_string())));
        assert!(!keys.contains(&("arcus".to_string(), "S5-A".to_string())));
    }

    #[test]
    fn build_corridor_for_holding_honors_locked_safe_leverage() {
        let params = RotationParams {
            min_corridor_pct: 10.0,
            close_corridor_pct: 8.0,
            monitor_close_fraction: 0.85,
            ..RotationParams::default()
        };
        let spec_a = LegMarginSpec {
            max_leverage: 20.0,
            maintenance_margin_fraction: Some(0.01),
            is_long: true,
        };
        let spec_b = LegMarginSpec {
            max_leverage: 20.0,
            maintenance_margin_fraction: Some(0.01),
            is_long: false,
        };
        // Lock a lower leverage (3x) than what compute_corridor_plan would derive for 10% min corridor.
        let locked = build_corridor_with_locked_leverage(100.0, Some(3.0), spec_a, spec_b, &params)
            .expect("locked corridor plan");
        let expected_frac = cross_corridor_fraction(3.0, spec_a, spec_b);
        assert_eq!(locked.safe_leverage, 3.0);
        assert!((locked.corridor_fraction - expected_frac).abs() < 1e-12);
        assert!((locked.upper_liq_px - 100.0 * (1.0 + expected_frac)).abs() < 1e-9);
        assert!((locked.lower_liq_px - 100.0 * (1.0 - expected_frac)).abs() < 1e-9);

        // Falling back when safe_leverage is None matches compute_corridor_plan.
        let fallback = build_corridor_with_locked_leverage(100.0, None, spec_a, spec_b, &params)
            .expect("fallback corridor plan");
        let computed = compute_corridor_plan(
            100.0,
            spec_a,
            spec_b,
            params.min_corridor_pct,
            params.close_corridor_pct,
            params.monitor_close_fraction,
        )
        .expect("computed plan");
        assert_eq!(fallback.safe_leverage, computed.safe_leverage);
        assert!((fallback.corridor_fraction - computed.corridor_fraction).abs() < 1e-12);
    }
}
