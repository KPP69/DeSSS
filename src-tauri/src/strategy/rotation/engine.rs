//! Runtime execution engine for funding-rate hedge rotation (`rotation`).
//!
//! State machine per tick (serialized by `strategy_round_lock`):
//! - Step A: Holding check & orphan/imbalance rescue (`rescue::check_holding_orphan`)
//! - Step B: Active holding maintenance (4-order paired SL/TP protection lifecycle,
//!   exit triggers, after-hours price-band rollback protection, round close)
//! - Step C: Flat-state stale protection cleanup redline, cooldown, full-pool scan
//!   & basis recording, period-anomaly guard, timing gate, Maker+IOC open

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::core::error::is_price_band_error;
use crate::core::precision::is_flat;
use crate::bus::EventBus;
use crate::core::types::{AccountLive, LivePosition, Order};
use crate::data_engine::DataEngine;
use crate::execution::{self, PlaceIntent};
use crate::market::catalog::MarketCatalog;
use crate::market::sync::SyncManager;

use super::funding::{
    choose_direction, detect_funding_period_anomaly, evaluate_funding_exit,
    holding_net_funding_1h, FundingExitDecision,
};
use super::maker::{execute_rotation_open, ioc_price, DEFAULT_MAKER_WAIT_MS};
use super::protect::{needs_protection_refresh, plan_paired_protection, PairedProtectPlan};
use super::ranking::{
    backtest_24h_rotation, score_and_rank_pool, BacktestSample, CandidateInput, PoolTier,
    RankedCandidate,
};
use super::risk::{
    book_mid_px, position_liq_distance_pct, resolve_mmf, size_for_safety_and_depth, SizingInput,
};
use super::state::{load_state, save_state, RotationState};
use super::timing::{
    effective_take_profit_bps, evaluate_entry_timing, should_take_profit, TimingDecision,
};
use super::{HedgeDirection, RotationParams};

use crate::strategy::guard::{fresh_unresolved, has_inflight_order, live_of, net_qty, spec_for};
use crate::strategy::rescue::{self, RescuePolicy};
use crate::strategy::round_tracker::{record_round_close, record_round_open};
use crate::strategy::runtime::{
    invalidate_strategy_cache, log, record_strategy_outcome, set_status_note, set_status_phase,
    RunnerDeps,
};
use crate::strategy::spread::premium;
use crate::strategy::{update_active_symbol, LegRef, StrategyInstance};

/// Initial protection verification delay after opening (2s).
const PROTECT_FIRST_VERIFY_MS: i64 = 2_000;
/// Periodic protection verification interval (5m).
const PROTECT_VERIFY_INTERVAL_MS: i64 = 5 * 60_000;
/// Maximum common symbols subscribed concurrently for rotation pool monitoring.
const MAX_ROTATION_STREAMS: usize = 30;
/// 60s heartbeat throttle for `[监控中]` logs.
const HEARTBEAT_LOG_INTERVAL_MS: i64 = 60_000;

/// Full-pool analysis snapshot returned by `analyze_rotation_pool` IPC.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RotationPoolAnalysis {
    pub strategy_id: String,
    pub exchange_a: String,
    pub exchange_b: String,
    pub active_symbol: Option<String>,
    pub period_anomaly: bool,
    pub total_common: usize,
    pub tradable_count: usize,
    pub watchlist_count: usize,
    pub filtered_count: usize,
    pub candidates: Vec<RankedCandidate>,
}

struct BasisHistoryStats {
    history_minutes: f64,
    smooth_60s_bps: Option<f64>,
    mean_4h_bps: Option<f64>,
    backtest_samples: Vec<BacktestSample>,
}

fn load_basis_history(
    db: &DataEngine,
    pair_key: &str,
    now_ms: i64,
    funding_1h_a: f64,
    funding_1h_b: f64,
) -> BasisHistoryStats {
    let since_24h = now_ms - 24 * 3_600_000;
    let since_4h = now_ms - 4 * 3_600_000;
    let mut rows_out: Vec<(i64, f64, f64, f64, f64, f64)> = Vec::new();
    {
        let conn = db.lock();
        if let Ok(mut stmt) = conn.prepare(
            "SELECT minute_ts, bid_a, ask_a, bid_b, ask_b, premium_close
             FROM premium_minutes
             WHERE pair_key = ?1 AND minute_ts >= ?2
             ORDER BY minute_ts ASC",
        ) {
            if let Ok(mapped) = stmt.query_map(rusqlite::params![pair_key, since_24h], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, f64>(1)?,
                    r.get::<_, f64>(2)?,
                    r.get::<_, f64>(3)?,
                    r.get::<_, f64>(4)?,
                    r.get::<_, f64>(5)?,
                ))
            }) {
                for item in mapped.flatten() {
                    rows_out.push(item);
                }
            }
        };
    }

    if rows_out.is_empty() {
        return BasisHistoryStats {
            history_minutes: 0.0,
            smooth_60s_bps: None,
            mean_4h_bps: None,
            backtest_samples: Vec::new(),
        };
    }

    let first_ts = rows_out[0].0;
    let last_ts = rows_out[rows_out.len() - 1].0;
    let span_min = (((last_ts - first_ts).max(0) as f64) / 60_000.0).max(rows_out.len() as f64);
    let smooth_60s_bps = rows_out
        .last()
        .map(|r| r.5)
        .filter(|v| v.is_finite());

    let mut sum_4h = 0.0;
    let mut cnt_4h = 0usize;
    let mut backtest_samples = Vec::with_capacity(rows_out.len());
    for (ts, bid_a, ask_a, bid_b, ask_b, prem) in rows_out {
        if ts >= since_4h && prem.is_finite() {
            sum_4h += prem;
            cnt_4h += 1;
        }
        let mid_a = (bid_a + ask_a) * 0.5;
        let mid_b = (bid_b + ask_b) * 0.5;
        if mid_a.is_finite() && mid_a > 0.0 && mid_b.is_finite() && mid_b > 0.0 {
            backtest_samples.push(BacktestSample {
                ts_ms: ts,
                mid_a,
                mid_b,
                funding_1h_a,
                funding_1h_b,
            });
        }
    }

    let mean_4h_bps = if cnt_4h > 0 {
        let m = sum_4h / cnt_4h as f64;
        if m.is_finite() { Some(m) } else { None }
    } else {
        None
    };

    BasisHistoryStats {
        history_minutes: span_min,
        smooth_60s_bps,
        mean_4h_bps,
        backtest_samples,
    }
}

fn other_cross_exposure(
    live: Option<&AccountLive>,
    catalog: &MarketCatalog,
    exchange_id: &str,
    exclude_symbol: &str,
) -> (f64, f64) {
    let Some(acc) = live else {
        return (0.0, 0.0);
    };
    let mut total_notional = 0.0;
    let mut total_mm = 0.0;
    for p in &acc.positions {
        if p.symbol == exclude_symbol || p.is_isolated == Some(true) {
            continue;
        }
        if !p.qty.is_finite() || p.qty <= 0.0 || !p.mark_price.is_finite() || p.mark_price <= 0.0 {
            continue;
        }
        let notional = p.qty * p.mark_price;
        let info = catalog.get_exact(exchange_id, &p.symbol);
        let mmf = resolve_mmf(
            info.as_ref().and_then(|m| m.maintenance_margin_fraction),
            info.as_ref().and_then(|m| m.max_leverage),
        )
        .unwrap_or(0.05);
        total_notional += notional;
        total_mm += notional * mmf;
    }
    (total_notional, total_mm)
}

fn venue_supports_post_only(exchange_id: &str) -> bool {
    crate::venues::all()
        .iter()
        .find(|v| v.id() == exchange_id)
        .map(|v| v.capabilities().trading)
        .unwrap_or(true)
}

fn venue_supports_trigger_orders(exchange_id: &str) -> bool {
    crate::venues::all()
        .iter()
        .find(|v| v.id() == exchange_id)
        .map(|v| v.capabilities().trigger_orders)
        .unwrap_or(true)
}

/// Build the full ranked rotation pool snapshot (shared by `run_tick` and `analyze_rotation_pool`).
pub fn analyze_pool_for_strategy(
    db: &DataEngine,
    catalog: &MarketCatalog,
    bus: &EventBus,
    sync: &SyncManager,
    inst: &StrategyInstance,
    now_ms: i64,
    include_backtest: bool,
) -> RotationPoolAnalysis {
    let params = inst.rotation_params.clone().unwrap_or_default();
    let max_diff = inst.params.effective_max_price_diff_bps();
    let common = catalog.rank_common_symbols_with_max_diff(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        "rotation",
        max_diff,
    );

    let live_a = sync.get_live(&inst.leg_a.account_id);
    let live_b = sync.get_live(&inst.leg_b.account_id);
    let equity_a = live_a
        .as_ref()
        .map(|l| l.equity_usd)
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(params.margin_per_leg_usd);
    let equity_b = live_b
        .as_ref()
        .map(|l| l.equity_usd)
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(params.margin_per_leg_usd);

    let mut funding_pairs: Vec<(f64, f64)> = Vec::with_capacity(common.len());
    let mut pair_infos = Vec::with_capacity(common.len());
    for row in &common {
        let info_a = catalog.get_market_info(&inst.leg_a.exchange_id, &row.symbol_a);
        let info_b = catalog.get_market_info(&inst.leg_b.exchange_id, &row.symbol_b);
        let fa = info_a
            .as_ref()
            .and_then(|m| m.funding_1h)
            .unwrap_or(f64::NAN);
        let fb = info_b
            .as_ref()
            .and_then(|m| m.funding_1h)
            .unwrap_or(f64::NAN);
        if fa.is_finite() && fb.is_finite() {
            funding_pairs.push((fa, fb));
        }
        pair_infos.push((row, info_a, info_b, fa, fb));
    }

    let period_anomaly = detect_funding_period_anomaly(&funding_pairs);
    let mut candidate_inputs = Vec::with_capacity(pair_infos.len());
    let mut backtests_by_sym: std::collections::HashMap<String, super::ranking::Backtest24hSummary> =
        std::collections::HashMap::new();

    for (row, info_a, info_b, fa, fb) in pair_infos {
        let book_a = bus.get_book(&inst.leg_a.exchange_id, &row.symbol_a);
        let book_b = bus.get_book(&inst.leg_b.exchange_id, &row.symbol_b);
        let quote_ts_ms = match (&book_a, &book_b) {
            (Some(ba), Some(bb)) => ba.ts.min(bb.ts),
            _ => 0,
        };

        let leg_a_ref = LegRef {
            account_id: inst.leg_a.account_id.clone(),
            exchange_id: inst.leg_a.exchange_id.clone(),
            symbol: row.symbol_a.clone(),
        };
        let leg_b_ref = LegRef {
            account_id: inst.leg_b.account_id.clone(),
            exchange_id: inst.leg_b.exchange_id.clone(),
            symbol: row.symbol_b.clone(),
        };
        let pk = premium::pair_key(&leg_a_ref, &leg_b_ref);
        let hist = load_basis_history(db, &pk, now_ms, fa, fb);

        if include_backtest {
            let bt = backtest_24h_rotation(
                &hist.backtest_samples,
                &params,
                params.fee_bps_a,
                params.fee_bps_b,
            );
            backtests_by_sym.insert(row.base_symbol.clone(), bt);
        }

        let dir_opt = choose_direction(fa, fb).map(|s| s.direction);
        let sized = match (&book_a, &book_b, dir_opt) {
            (Some(ba), Some(bb), Some(dir)) => {
                let step_a = info_a.as_ref().and_then(|m| m.step_size).unwrap_or(0.0);
                let step_b = info_b.as_ref().and_then(|m| m.step_size).unwrap_or(0.0);
                let min_not_a = info_a.as_ref().and_then(|m| m.min_notional).unwrap_or(0.0);
                let min_not_b = info_b.as_ref().and_then(|m| m.min_notional).unwrap_or(0.0);
                let max_lev_a = info_a
                    .as_ref()
                    .and_then(|m| m.max_leverage)
                    .unwrap_or(1.0);
                let max_lev_b = info_b
                    .as_ref()
                    .and_then(|m| m.max_leverage)
                    .unwrap_or(1.0);
                let mmf_a = info_a.as_ref().and_then(|m| m.maintenance_margin_fraction);
                let mmf_b = info_b.as_ref().and_then(|m| m.maintenance_margin_fraction);
                let (oth_not_a, oth_mm_a) = other_cross_exposure(
                    live_a.as_ref(),
                    catalog,
                    &inst.leg_a.exchange_id,
                    &row.symbol_a,
                );
                let (oth_not_b, oth_mm_b) = other_cross_exposure(
                    live_b.as_ref(),
                    catalog,
                    &inst.leg_b.exchange_id,
                    &row.symbol_b,
                );
                size_for_safety_and_depth(&SizingInput {
                    book_a: ba,
                    book_b: bb,
                    direction: dir,
                    step_a,
                    step_b,
                    min_notional_a: min_not_a,
                    min_notional_b: min_not_b,
                    equity_a,
                    equity_b,
                    mmf_a,
                    mmf_b,
                    max_lev_a,
                    max_lev_b,
                    other_cross_notional_a: oth_not_a,
                    other_cross_mm_a: oth_mm_a,
                    other_cross_notional_b: oth_not_b,
                    other_cross_mm_b: oth_mm_b,
                    params: &params,
                })
            }
            _ => None,
        };

        candidate_inputs.push(CandidateInput {
            base_symbol: row.base_symbol.clone(),
            symbol_a: row.symbol_a.clone(),
            symbol_b: row.symbol_b.clone(),
            funding_1h_a: fa,
            funding_1h_b: fb,
            round_trip_cost_bps: sized.as_ref().map(|s| s.round_trip_cost_bps),
            min_liq_distance_pct: sized.as_ref().map(|s| s.min_liq_distance_pct),
            sized_qty: sized.as_ref().map(|s| s.qty),
            sized_notional_usd: sized.as_ref().map(|s| s.notional_usd),
            history_minutes: hist.history_minutes,
            smooth_60s_bps: hist.smooth_60s_bps,
            mean_4h_bps: hist.mean_4h_bps,
            quote_ts_ms,
            funding_anomaly: period_anomaly,
        });
    }

    let mut candidates = score_and_rank_pool(&candidate_inputs, &params, now_ms);
    if include_backtest {
        for c in &mut candidates {
            c.backtest_24h = backtests_by_sym.remove(&c.base_symbol);
        }
    }

    let tradable_count = candidates
        .iter()
        .filter(|c| c.tier == PoolTier::Tradable)
        .count();
    let watchlist_count = candidates
        .iter()
        .filter(|c| c.tier == PoolTier::Watchlist)
        .count();
    let filtered_count = candidates
        .iter()
        .filter(|c| c.tier == PoolTier::Filtered)
        .count();

    RotationPoolAnalysis {
        strategy_id: inst.id.clone(),
        exchange_a: inst.leg_a.exchange_id.clone(),
        exchange_b: inst.leg_b.exchange_id.clone(),
        active_symbol: inst.active_symbol.clone(),
        period_anomaly,
        total_common: common.len(),
        tradable_count,
        watchlist_count,
        filtered_count,
        candidates,
    }
}

fn find_pos<'a>(live: &'a AccountLive, sym: &str) -> Option<&'a LivePosition> {
    if sym.is_empty() {
        return None;
    }
    live.positions
        .iter()
        .find(|p| p.symbol == sym && p.qty.is_finite() && p.qty > 0.0)
}

fn infer_active_symbols(
    inst: &StrategyInstance,
    state: &RotationState,
    live_a: &AccountLive,
    live_b: &AccountLive,
) -> Option<(String, String, String)> {
    if let Some(ref base) = state.active_symbol {
        if !base.is_empty() && !state.symbol_a.is_empty() && !state.symbol_b.is_empty() {
            return Some((base.clone(), state.symbol_a.clone(), state.symbol_b.clone()));
        }
    }
    if let Some(ref base) = inst.active_symbol {
        if !base.is_empty() && !inst.leg_a.symbol.is_empty() && !inst.leg_b.symbol.is_empty() {
            return Some((base.clone(), inst.leg_a.symbol.clone(), inst.leg_b.symbol.clone()));
        }
    }
    // Fallback: detect any matching common position across live_a / live_b.
    for pa in &live_a.positions {
        if pa.qty <= 0.0 {
            continue;
        }
        let base_a = crate::core::symbol::normalize_base_symbol(&pa.symbol);
        if let Some(pb) = live_b.positions.iter().find(|p| {
            p.qty > 0.0 && crate::core::symbol::normalize_base_symbol(&p.symbol) == base_a
        }) {
            return Some((base_a, pa.symbol.clone(), pb.symbol.clone()));
        }
    }
    None
}

async fn cancel_protection_orders(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &mut RotationState,
    sym_a: &str,
    sym_b: &str,
) -> usize {
    let mut canceled = 0usize;
    let mut seen_a: HashSet<String> = HashSet::new();
    let mut seen_b: HashSet<String> = HashSet::new();

    let mut targets_a: Vec<(String, String)> = Vec::new();
    for oid in state.protection_oids_a.drain(..) {
        if seen_a.insert(oid.clone()) && !sym_a.is_empty() {
            targets_a.push((oid, sym_a.to_string()));
        }
    }
    let mut targets_b: Vec<(String, String)> = Vec::new();
    for oid in state.protection_oids_b.drain(..) {
        if seen_b.insert(oid.clone()) && !sym_b.is_empty() {
            targets_b.push((oid, sym_b.to_string()));
        }
    }

    // Also discover any resting trigger orders on the adapters matching symbol (or any symbol when flat).
    for (acc_id, filter_sym, seen, targets) in [
        (&inst.leg_a.account_id, sym_a, &mut seen_a, &mut targets_a),
        (&inst.leg_b.account_id, sym_b, &mut seen_b, &mut targets_b),
    ] {
        if let Some(adapter) = deps.exec.sync.adapter(acc_id) {
            if let Ok(open_orders) = adapter.get_open_orders(acc_id).await {
                for o in open_orders {
                    if o.trigger_px.is_none() {
                        continue;
                    }
                    if !filter_sym.is_empty() && o.symbol != filter_sym {
                        continue;
                    }
                    let id = if !o.order_id.is_empty() {
                        o.order_id.clone()
                    } else {
                        o.client_order_id.clone()
                    };
                    if !id.is_empty() && seen.insert(id.clone()) {
                        targets.push((id, o.symbol));
                    }
                }
            }
        }
    }

    for (oid, sym) in targets_a {
        if execution::cancel_order(&deps.exec, &inst.leg_a.account_id, &oid, &sym)
            .await
            .is_ok()
        {
            canceled += 1;
        }
    }
    for (oid, sym) in targets_b {
        if execution::cancel_order(&deps.exec, &inst.leg_b.account_id, &oid, &sym)
            .await
            .is_ok()
        {
            canceled += 1;
        }
    }
    state.protection_plan = None;
    state.last_protect_verify_ms = None;
    canceled
}

async fn has_any_trigger_orders(
    deps: &RunnerDeps,
    account_id: &str,
    filter_sym: &str,
) -> Result<Vec<Order>, String> {
    let Some(adapter) = deps.exec.sync.adapter(account_id) else {
        return Err("账户适配器未连接".to_string());
    };
    let orders = adapter
        .get_open_orders(account_id)
        .await
        .map_err(|e| format!("{e}"))?;
    Ok(orders
        .into_iter()
        .filter(|o| {
            o.trigger_px.is_some() && (filter_sym.is_empty() || o.symbol == filter_sym)
        })
        .collect())
}

#[allow(clippy::too_many_arguments)]
async fn place_paired_protection(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &mut RotationState,
    direction: HedgeDirection,
    qty: f64,
    plan: &PairedProtectPlan,
    now: i64,
) -> bool {
    if !venue_supports_trigger_orders(&inst.leg_a.exchange_id)
        || !venue_supports_trigger_orders(&inst.leg_b.exchange_id)
    {
        return false;
    }
    let origin = format!("strategy:{}", inst.id);
    let (close_a, close_b) = direction.close_sides();

    let mk_trigger = |acc: &str, sym: &str, side: &str, trigger_px: f64, tpsl: &str| PlaceIntent {
        account_id: acc.to_string(),
        symbol: sym.to_string(),
        side: side.to_string(),
        order_type: "trigger".to_string(),
        quantity: qty,
        price: trigger_px,
        reduce_only: true,
        trigger_px: Some(trigger_px),
        tpsl: Some(tpsl.to_string()),
        is_market: Some(true),
        trigger_is_market: Some(true),
        origin: origin.clone(),
    };

    let (pair_a, pair_b) = tokio::join!(
        execution::place_tpsl_pair(
            &deps.exec,
            mk_trigger(
                &inst.leg_a.account_id,
                &inst.leg_a.symbol,
                close_a,
                plan.leg_a_sl_px,
                "sl"
            ),
            mk_trigger(
                &inst.leg_a.account_id,
                &inst.leg_a.symbol,
                close_a,
                plan.leg_a_tp_px,
                "tp"
            )
        ),
        execution::place_tpsl_pair(
            &deps.exec,
            mk_trigger(
                &inst.leg_b.account_id,
                &inst.leg_b.symbol,
                close_b,
                plan.leg_b_sl_px,
                "sl"
            ),
            mk_trigger(
                &inst.leg_b.account_id,
                &inst.leg_b.symbol,
                close_b,
                plan.leg_b_tp_px,
                "tp"
            )
        ),
    );

    let mut oids_a = Vec::new();
    let mut oids_b = Vec::new();
    let mut ok_count = 0usize;
    if let Ok(infos) = pair_a {
        for info in infos {
            let oid = if !info.order_id.is_empty() {
                info.order_id
            } else {
                info.client_order_id
            };
            oids_a.push(oid);
            ok_count += 1;
        }
    }
    if let Ok(infos) = pair_b {
        for info in infos {
            let oid = if !info.order_id.is_empty() {
                info.order_id
            } else {
                info.client_order_id
            };
            oids_b.push(oid);
            ok_count += 1;
        }
    }

    state.protection_oids_a = oids_a;
    state.protection_oids_b = oids_b;
    if ok_count == 4 {
        state.protection_plan = Some(plan.clone());
        state.last_protect_verify_ms = None; // triggers initial 2s verification
        log(
            deps,
            "info",
            format!(
                "[保护单] 策略 {} 已下发成对 4 单离线保护（止损距离 {:.2}%，A SL={:.4}/TP={:.4}，B SL={:.4}/TP={:.4}）",
                inst.display_tag(),
                plan.sl_pct,
                plan.leg_a_sl_px,
                plan.leg_a_tp_px,
                plan.leg_b_sl_px,
                plan.leg_b_tp_px,
            ),
        );
        let _ = now;
        true
    } else {
        log(
            deps,
            "warn",
            format!(
                "[保护单] 策略 {} 成对 4 单保护仅成功 {ok_count}/4 笔，将在下次核验重试",
                inst.display_tag()
            ),
        );
        false
    }
}

fn emit_throttled_heartbeat(deps: &RunnerDeps, inst: &StrategyInstance, note: String, now: i64) {
    let should_log = {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.last_eval_ms = Some(now);
        entry.status_phase = Some("monitoring".to_string());
        entry.status_note = Some(note.clone());
        if entry
            .last_ready_log_ms
            .is_none_or(|ts| now.saturating_sub(ts) >= HEARTBEAT_LOG_INTERVAL_MS)
        {
            entry.last_ready_log_ms = Some(now);
            true
        } else {
            false
        }
    };
    if should_log {
        log(
            deps,
            "info",
            format!("[监控中] 策略 {} {note}", inst.display_tag()),
        );
    }
}

/// Entry point called by `strategy::runtime` for each tick of a `rotation` strategy.
pub async fn run_tick(deps: &RunnerDeps, inst: &StrategyInstance, now: i64) {
    run_tick_with_maker_wait(deps, inst, now, DEFAULT_MAKER_WAIT_MS).await;
}

/// Testable entry point allowing E2E simulations to customize `maker_wait_ms`.
pub(crate) async fn run_tick_with_maker_wait(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
    maker_wait_ms: u64,
) {
    let params = inst.rotation_params.clone().unwrap_or_default();
    let mut state = load_state(&deps.db, &inst.id, now);

    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.entry(inst.id.clone()).or_default().last_eval_ms = Some(now);
    }

    let (Some(live_a), Some(live_b)) = (
        live_of(&deps.exec, &inst.leg_a.account_id),
        live_of(&deps.exec, &inst.leg_b.account_id),
    ) else {
        set_status_phase(deps, &inst.id, "paused");
        set_status_note(deps, &inst.id, Some("等待双边账户快照".to_string()));
        return;
    };

    if live_a.status != "connected" || live_b.status != "connected" || live_a.degraded || live_b.degraded {
        set_status_phase(deps, &inst.id, "paused");
        set_status_note(deps, &inst.id, Some("账户连接降级，暂停轮换".to_string()));
        return;
    }

    if has_inflight_order(&deps.exec, &inst.id) || fresh_unresolved(&deps.exec, &inst.id, now).is_some() {
        set_status_phase(deps, &inst.id, "paused");
        set_status_note(deps, &inst.id, Some("存在在途或待确认委托，暂缓本轮轮换".to_string()));
        return;
    }

    // =========================================================================
    // Step A: Holding check & orphan/imbalance rescue
    // =========================================================================
    if let Some((base_sym, sym_a, sym_b)) = infer_active_symbols(inst, &state, &live_a, &live_b) {
        let mut active_inst = inst.clone();
        active_inst.active_symbol = Some(base_sym.clone());
        active_inst.leg_a.symbol = sym_a.clone();
        active_inst.leg_b.symbol = sym_b.clone();

        let net_a = net_qty(&live_a, &sym_a);
        let net_b = net_qty(&live_b, &sym_b);
        let step_a = spec_for(&deps.exec, &active_inst.leg_a)
            .map(|s| s.step_size)
            .unwrap_or(0.0);
        let step_b = spec_for(&deps.exec, &active_inst.leg_b)
            .map(|s| s.step_size)
            .unwrap_or(0.0);
        let open_a = !is_flat(net_a, step_a);
        let open_b = !is_flat(net_b, step_b);

        if open_a || open_b {
            let eff_lev = crate::strategy::runtime::auto_leverage_for_pair(deps, &active_inst);
            let policy = RescuePolicy {
                base_slippage_bps: params.hedge_slippage_bps.max(1.0),
                leverage_a: eff_lev,
                leverage_b: eff_lev,
            };
            // Single-sided, same-direction, or imbalanced -> delegate to holding orphan rescue.
            let opposite_and_balanced = open_a
                && open_b
                && (net_a * net_b < 0.0)
                && (net_a.abs() - net_b.abs()).abs() <= step_a.max(step_b).max(1e-9);
            if !opposite_and_balanced {
                let _ = rescue::check_holding_orphan(
                    deps,
                    &active_inst,
                    &active_inst.leg_a,
                    &active_inst.leg_b,
                    policy,
                )
                .await;
                return;
            }

            // =================================================================
            // Step B: Active hedged holding maintenance
            // =================================================================
            let direction = if net_a > 0.0 {
                HedgeDirection::LongAShortB
            } else {
                HedgeDirection::ShortALongB
            };
            state.active_symbol = Some(base_sym.clone());
            state.symbol_a = sym_a.clone();
            state.symbol_b = sym_b.clone();
            state.direction = Some(direction);
            state.opened_at_ms.get_or_insert(now);

            set_status_phase(deps, &inst.id, "holding");
            set_status_note(
                deps,
                &inst.id,
                Some(format!("持仓中：{base_sym}（{}）", direction.label_zh())),
            );

            // Ensure books are pinned for the active symbol.
            deps.exec.streams.replace_wanted_for(
                &format!("strategy:{}", inst.id),
                vec![
                    (active_inst.leg_a.exchange_id.clone(), sym_a.clone()),
                    (active_inst.leg_b.exchange_id.clone(), sym_b.clone()),
                ],
            );

            let pos_a = find_pos(&live_a, &sym_a);
            let pos_b = find_pos(&live_b, &sym_b);
            let info_a = deps
                .exec
                .catalog
                .get_market_info(&active_inst.leg_a.exchange_id, &sym_a);
            let info_b = deps
                .exec
                .catalog
                .get_market_info(&active_inst.leg_b.exchange_id, &sym_b);

            let (oth_not_a, oth_mm_a) = other_cross_exposure(
                Some(&live_a),
                &deps.exec.catalog,
                &active_inst.leg_a.exchange_id,
                &sym_a,
            );
            let (oth_not_b, oth_mm_b) = other_cross_exposure(
                Some(&live_b),
                &deps.exec.catalog,
                &active_inst.leg_b.exchange_id,
                &sym_b,
            );
            let liq_dist_a = pos_a.and_then(|p| {
                position_liq_distance_pct(
                    p,
                    Some(live_a.equity_usd),
                    info_a.as_ref().and_then(|m| m.maintenance_margin_fraction),
                    info_a.as_ref().and_then(|m| m.max_leverage),
                    oth_not_a,
                    oth_mm_a,
                )
            });
            let liq_dist_b = pos_b.and_then(|p| {
                position_liq_distance_pct(
                    p,
                    Some(live_b.equity_usd),
                    info_b.as_ref().and_then(|m| m.maintenance_margin_fraction),
                    info_b.as_ref().and_then(|m| m.max_leverage),
                    oth_not_b,
                    oth_mm_b,
                )
            });
            let min_liq_pct = match (liq_dist_a, liq_dist_b) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };

            let mark_a = pos_a
                .map(|p| p.mark_price)
                .filter(|v| v.is_finite() && *v > 0.0)
                .or_else(|| {
                    deps.exec
                        .bus
                        .get_book(&active_inst.leg_a.exchange_id, &sym_a)
                        .and_then(|b| book_mid_px(&b))
                })
                .unwrap_or(0.0);
            let mark_b = pos_b
                .map(|p| p.mark_price)
                .filter(|v| v.is_finite() && *v > 0.0)
                .or_else(|| {
                    deps.exec
                        .bus
                        .get_book(&active_inst.leg_b.exchange_id, &sym_b)
                        .and_then(|b| book_mid_px(&b))
                })
                .unwrap_or(0.0);

            // 1. Offline paired 4-order protection lifecycle.
            if params.auto_protect_enabled && !inst.record_only && mark_a > 0.0 && mark_b > 0.0 {
                let tick_a = spec_for(&deps.exec, &active_inst.leg_a)
                    .map(|s| s.tick_size)
                    .unwrap_or(0.01);
                let tick_b = spec_for(&deps.exec, &active_inst.leg_b)
                    .map(|s| s.tick_size)
                    .unwrap_or(0.01);
                let target_plan = min_liq_pct.and_then(|ml| {
                    plan_paired_protection(
                        direction,
                        mark_a,
                        mark_b,
                        tick_a,
                        tick_b,
                        pos_a.and_then(|p| p.liquidation_px),
                        pos_b.and_then(|p| p.liquidation_px),
                        ml,
                    )
                });

                if !state.has_recorded_protection() {
                    let retry_ready = state
                        .last_protect_verify_ms
                        .is_none_or(|t| now.saturating_sub(t) >= 30_000);
                    if retry_ready {
                        if let Some(ref plan) = target_plan {
                            place_paired_protection(
                                deps,
                                &active_inst,
                                &mut state,
                                direction,
                                net_a.abs().min(net_b.abs()),
                                plan,
                                now,
                            )
                            .await;
                            if !state.has_recorded_protection() {
                                state.last_protect_verify_ms = Some(now);
                            }
                            let _ = save_state(&deps.db, &inst.id, &state);
                        }
                    }
                } else {
                    let opened_at = state.opened_at_ms.unwrap_or(now);
                    let partial_missing = state.protection_oids_a.len() < 2
                        || state.protection_oids_b.len() < 2;
                    let verify_interval = if partial_missing {
                        15_000
                    } else {
                        PROTECT_VERIFY_INTERVAL_MS
                    };
                    let need_verify = match state.last_protect_verify_ms {
                        None => {
                            partial_missing
                                || now.saturating_sub(opened_at) >= PROTECT_FIRST_VERIFY_MS
                        }
                        Some(last_v) => now.saturating_sub(last_v) >= verify_interval,
                    };
                    if need_verify {
                        let open_a =
                            has_any_trigger_orders(deps, &active_inst.leg_a.account_id, &sym_a)
                                .await;
                        let open_b =
                            has_any_trigger_orders(deps, &active_inst.leg_b.account_id, &sym_b)
                                .await;
                        state.last_protect_verify_ms = Some(now);
                        let missing_orders = match (&open_a, &open_b) {
                            (Ok(oa), Ok(ob)) => oa.len() < 2 || ob.len() < 2,
                            _ => false,
                        };
                        let drifted = target_plan.as_ref().is_some_and(|tp| {
                            needs_protection_refresh(state.protection_plan.as_ref(), tp, 0.5)
                        });
                        if (missing_orders || drifted) && target_plan.is_some() {
                            log(
                                deps,
                                "warn",
                                format!(
                                    "[保护单] 策略 {} 检测到保护单{}，先撤旧单再重挂 4 单",
                                    active_inst.display_tag(),
                                    if missing_orders { "缺失" } else { "触发价漂移超 0.5%" }
                                ),
                            );
                            cancel_protection_orders(deps, &active_inst, &mut state, &sym_a, &sym_b)
                                .await;
                            if let Some(ref plan) = target_plan {
                                place_paired_protection(
                                    deps,
                                    &active_inst,
                                    &mut state,
                                    direction,
                                    net_a.abs().min(net_b.abs()),
                                    plan,
                                    now,
                                )
                                .await;
                            }
                        }
                        let _ = save_state(&deps.db, &inst.id, &state);
                    }
                }
            }

            // 2. Exit condition evaluation.
            let mut exit_reason: Option<&'static str> = None;
            let mut exit_detail = String::new();

            // 2a) Active take-profit
            let notional = net_a.abs().min(net_b.abs()) * ((mark_a + mark_b) * 0.5);
            if notional > 0.0 {
                let unr_usd = pos_a.map(|p| p.unrealized_pnl).unwrap_or(0.0)
                    + pos_b.map(|p| p.unrealized_pnl).unwrap_or(0.0);
                let fee_round_trip = 2.0 * (params.fee_bps_a + params.fee_bps_b);
                let net_unr_bps = (unr_usd / notional) * 10_000.0 - fee_round_trip;
                let tp_bps = effective_take_profit_bps(&params, fee_round_trip.max(0.0));
                if should_take_profit(net_unr_bps, tp_bps) {
                    exit_reason = Some("rotation_take_profit");
                    exit_detail = format!("净浮盈 {net_unr_bps:.2} bps 达到止盈阈值 {tp_bps:.2} bps");
                }
            }

            // 2b) Negative funding exit
            if exit_reason.is_none() {
                if let (Some(fa), Some(fb)) = (
                    info_a.as_ref().and_then(|m| m.funding_1h),
                    info_b.as_ref().and_then(|m| m.funding_1h),
                ) {
                    if let Some(net_1h) = holding_net_funding_1h(direction, fa, fb) {
                        if net_1h < 0.0 {
                            state.negative_funding_since_ms.get_or_insert(now);
                        } else {
                            state.negative_funding_since_ms = None;
                        }
                    }
                    let dec = evaluate_funding_exit(
                        direction,
                        fa,
                        fb,
                        state.negative_funding_since_ms,
                        now,
                        params.exit_negative_funding_hours,
                    );
                    if let FundingExitDecision::ExitNegativeFunding {
                        net_apr_pct,
                        negative_elapsed_hours,
                    } = dec
                    {
                        exit_reason = Some("rotation_negative_funding");
                        exit_detail = format!(
                            "净费率转负（{net_apr_pct:.1}% 年化）已持续 {negative_elapsed_hours:.2}h"
                        );
                    }
                    let _ = save_state(&deps.db, &inst.id, &state);
                }
            }

            // 2c) Liquidation safety corridor emergency
            if exit_reason.is_none() {
                let emergency_floor = (params.min_liq_distance_pct * 0.6)
                    .clamp(0.3, params.min_liq_distance_pct * 0.85);
                if let Some(ml) = min_liq_pct {
                    if ml < emergency_floor {
                        exit_reason = Some("rotation_liq_guard");
                        exit_detail = format!(
                            "强平距离 {ml:.2}% 低于紧急警戒线 {emergency_floor:.2}%"
                        );
                    }
                }
            }

            if let Some(reason_code) = exit_reason {
                if inst.record_only {
                    return;
                }
                if reason_code != "rotation_liq_guard"
                    && state.is_price_band_paused(&base_sym, now)
                {
                    set_status_phase(deps, &inst.id, "paused");
                    set_status_note(
                        deps,
                        &inst.id,
                        Some(format!("{base_sym} 盘后价带冷却中，暂缓平仓")),
                    );
                    return;
                }
                execute_rotation_close(
                    deps,
                    &active_inst,
                    &params,
                    &mut state,
                    direction,
                    &base_sym,
                    net_a.abs().min(net_b.abs()),
                    mark_a,
                    mark_b,
                    reason_code,
                    &exit_detail,
                    now,
                    &live_a,
                    &live_b,
                )
                .await;
            }
            return;
        } else if state.active_symbol.is_some() {
            // Positions disappeared externally (e.g. protection order fired or manual close):
            // clear active_symbol so Step C cleans up residual protection orders and resumes scan.
            state.clear_active_position(Some(now));
            let _ = save_state(&deps.db, &inst.id, &state);
            let _ = update_active_symbol(
                &deps.db,
                &inst.id,
                None,
                Some(String::new()),
                Some(String::new()),
            );
            invalidate_strategy_cache(&deps.db);
        }
    }

    // =========================================================================
    // Step C: Flat-state stale protection cleanup, cooldown, scan & entry
    // =========================================================================
    if !inst.record_only {
        let should_poll_remote = state.has_recorded_protection()
            || state
                .last_protect_verify_ms
                .is_none_or(|t| now.saturating_sub(t) >= 30_000);
        let has_remote_triggers = if should_poll_remote {
            let stale_a = has_any_trigger_orders(deps, &inst.leg_a.account_id, "").await;
            let stale_b = has_any_trigger_orders(deps, &inst.leg_b.account_id, "").await;
            state.last_protect_verify_ms = Some(now);
            let _ = save_state(&deps.db, &inst.id, &state);
            stale_a.as_ref().is_ok_and(|v| !v.is_empty())
                || stale_b.as_ref().is_ok_and(|v| !v.is_empty())
        } else {
            false
        };

        if state.has_recorded_protection() || has_remote_triggers {
            let sym_a_hint = state.symbol_a.clone();
            let sym_b_hint = state.symbol_b.clone();
            let canceled =
                cancel_protection_orders(deps, inst, &mut state, &sym_a_hint, &sym_b_hint).await;
            let _ = save_state(&deps.db, &inst.id, &state);

            // Re-verify that zero trigger orders remain before ever opening a new position.
            let verify_a = has_any_trigger_orders(deps, &inst.leg_a.account_id, "").await;
            let verify_b = has_any_trigger_orders(deps, &inst.leg_b.account_id, "").await;
            let still_dirty = match (&verify_a, &verify_b) {
                (Ok(va), Ok(vb)) => !va.is_empty() || !vb.is_empty(),
                _ => true,
            };
            log(
                deps,
                "warn",
                format!(
                    "[保护单] 策略 {} 空仓期检测到残留保护单，已撤销 {canceled} 笔（{}），本轮不开新仓",
                    inst.display_tag(),
                    if still_dirty { "待复核清零" } else { "已清零" }
                ),
            );
            set_status_phase(deps, &inst.id, "monitoring");
            set_status_note(deps, &inst.id, Some("清理残留保护单中".to_string()));
            return;
        }
    }

    // Cooldown check.
    if let Some(exit_ts) = state.last_exit_ms {
        let cooldown_ms = (params.cooldown_sec.max(0.0) * 1_000.0) as i64;
        let elapsed = now.saturating_sub(exit_ts);
        if cooldown_ms > 0 && elapsed < cooldown_ms {
            let rem_sec = ((cooldown_ms - elapsed) as f64 / 1_000.0).ceil() as i64;
            set_status_phase(deps, &inst.id, "monitoring");
            set_status_note(deps, &inst.id, Some(format!("冷却中 {rem_sec}s")));
            return;
        }
    }

    // Discover common symbols, pin streams, and record minute basis samples.
    let max_diff = inst.params.effective_max_price_diff_bps();
    let common = deps.exec.catalog.rank_common_symbols_with_max_diff(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        "rotation",
        max_diff,
    );
    if common.is_empty() {
        set_status_phase(deps, &inst.id, "paused");
        set_status_note(deps, &inst.id, Some("两所暂无共有标的".to_string()));
        return;
    }

    let mut stream_keys = Vec::with_capacity(common.len().min(MAX_ROTATION_STREAMS) * 2);
    for row in common.iter().take(MAX_ROTATION_STREAMS) {
        stream_keys.push((inst.leg_a.exchange_id.clone(), row.symbol_a.clone()));
        stream_keys.push((inst.leg_b.exchange_id.clone(), row.symbol_b.clone()));
    }
    deps.exec
        .streams
        .replace_wanted_for(&format!("strategy:{}", inst.id), stream_keys);

    // Sample minute basis into `premium_minutes` for every pair with live books.
    for row in common.iter().take(MAX_ROTATION_STREAMS) {
        if let (Some(ba), Some(bb)) = (
            deps.exec.bus.get_book(&inst.leg_a.exchange_id, &row.symbol_a),
            deps.exec.bus.get_book(&inst.leg_b.exchange_id, &row.symbol_b),
        ) {
            let pk = format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, row.symbol_a, inst.leg_b.exchange_id, row.symbol_b
            );
            premium::sample_nonblocking(&deps.recorder, &deps.db, &pk, &ba, &bb, now);
        }
    }

    // Full-pool ranking & period-anomaly guard.
    let analysis = analyze_pool_for_strategy(
        &deps.db,
        &deps.exec.catalog,
        &deps.exec.bus,
        &deps.exec.sync,
        inst,
        now,
        false,
    );
    if analysis.period_anomaly {
        set_status_phase(deps, &inst.id, "paused");
        set_status_note(deps, &inst.id, Some("费率周期异常，暂停开仓".to_string()));
        log(
            deps,
            "warn",
            format!(
                "[费率异常] 策略 {} 检测到两所费率周期或批量数据异常，暂停本轮开仓",
                inst.display_tag()
            ),
        );
        return;
    }

    // Pick #1 Tradable candidate not paused by after-hours price band.
    let top_candidate = analysis
        .candidates
        .iter()
        .find(|c| c.tier == PoolTier::Tradable && !state.is_price_band_paused(&c.base_symbol, now));

    if inst.record_only {
        let note = match top_candidate {
            Some(c) => format!(
                "演练监控：优选 {}（年化 {:.1}%，{} 个可交易）",
                c.base_symbol, c.net_funding_apr_pct, analysis.tradable_count
            ),
            None => format!(
                "演练监控：扫描 {} 个共有标的，暂无达标机会",
                analysis.total_common
            ),
        };
        set_status_phase(deps, &inst.id, "recording");
        set_status_note(deps, &inst.id, Some(note));
        return;
    }

    let Some(best) = top_candidate else {
        emit_throttled_heartbeat(
            deps,
            inst,
            format!(
                "扫描 {} 个标的（可交易 0 / 观察 {} / 过滤 {}）",
                analysis.total_common, analysis.watchlist_count, analysis.filtered_count
            ),
            now,
        );
        return;
    };

    let (Some(direction), Some(qty)) = (best.direction, best.sized_qty) else {
        return;
    };

    // Timing gate (skip immediately when history < 30m).
    let pk = format!(
        "{}|{}|{}|{}",
        inst.leg_a.exchange_id, best.symbol_a, inst.leg_b.exchange_id, best.symbol_b
    );
    let info_a = deps
        .exec
        .catalog
        .get_market_info(&inst.leg_a.exchange_id, &best.symbol_a);
    let info_b = deps
        .exec
        .catalog
        .get_market_info(&inst.leg_b.exchange_id, &best.symbol_b);
    let fa = info_a.as_ref().and_then(|m| m.funding_1h).unwrap_or(0.0);
    let fb = info_b.as_ref().and_then(|m| m.funding_1h).unwrap_or(0.0);
    let hist = load_basis_history(&deps.db, &pk, now, fa, fb);

    let waited_min = if state.basis_wait_symbol.as_deref() == Some(best.base_symbol.as_str()) {
        state
            .basis_wait_started_ms
            .map(|t| (now.saturating_sub(t) as f64) / 60_000.0)
            .unwrap_or(0.0)
    } else {
        0.0
    };

    match evaluate_entry_timing(
        direction,
        hist.history_minutes,
        hist.smooth_60s_bps,
        hist.mean_4h_bps,
        waited_min,
        &params,
    ) {
        TimingDecision::WaitForBasis {
            favor_bps,
            target_bps,
            waited_min,
        } => {
            if state.basis_wait_symbol.as_deref() != Some(best.base_symbol.as_str()) {
                state.basis_wait_symbol = Some(best.base_symbol.clone());
                state.basis_wait_started_ms = Some(now);
                let _ = save_state(&deps.db, &inst.id, &state);
            }
            emit_throttled_heartbeat(
                deps,
                inst,
                format!(
                    "等待基差择时：{}（当前优势 {favor_bps:.1} / 目标 {target_bps:.1} bps，已等 {waited_min:.0}m）",
                    best.base_symbol
                ),
                now,
            );
            return;
        }
        TimingDecision::EnterImmediateNoHistory
        | TimingDecision::EnterBasisFavorable { .. }
        | TimingDecision::EnterWaitExpired { .. } => {}
    }

    let (Some(book_a), Some(book_b)) = (
        deps.exec.bus.get_book(&inst.leg_a.exchange_id, &best.symbol_a),
        deps.exec.bus.get_book(&inst.leg_b.exchange_id, &best.symbol_b),
    ) else {
        return;
    };

    let mut open_inst = inst.clone();
    open_inst.active_symbol = Some(best.base_symbol.clone());
    open_inst.leg_a.symbol = best.symbol_a.clone();
    open_inst.leg_b.symbol = best.symbol_b.clone();
    let eff_lev = crate::strategy::runtime::auto_leverage_for_pair(deps, &open_inst);
    open_inst.params.leverage_a = eff_lev;
    open_inst.params.leverage_b = eff_lev;

    let post_only_a = venue_supports_post_only(&open_inst.leg_a.exchange_id);
    let post_only_b = venue_supports_post_only(&open_inst.leg_b.exchange_id);

    match execute_rotation_open(
        deps,
        &open_inst,
        &params,
        direction,
        qty,
        eff_lev,
        &book_a,
        &book_b,
        post_only_a,
        post_only_b,
        maker_wait_ms,
    )
    .await
    {
        Ok(outcome) => {
            record_strategy_outcome(deps, &open_inst, true, "");
            let _ = update_active_symbol(
                &deps.db,
                &inst.id,
                Some(best.base_symbol.clone()),
                Some(best.symbol_a.clone()),
                Some(best.symbol_b.clone()),
            );
            invalidate_strategy_cache(&deps.db);

            state.active_symbol = Some(best.base_symbol.clone());
            state.symbol_a = best.symbol_a.clone();
            state.symbol_b = best.symbol_b.clone();
            state.direction = Some(direction);
            state.opened_at_ms = Some(now);
            state.basis_wait_symbol = None;
            state.basis_wait_started_ms = None;
            state.negative_funding_since_ms = None;

            let (side_a, _) = direction.leg_sides();
            record_round_open(
                deps,
                &open_inst,
                side_a,
                outcome.filled_qty,
                outcome.avg_px_a,
                outcome.avg_px_b,
                now,
            );

            log(
                deps,
                "info",
                format!(
                    "[开仓] 策略 {} 选中 {}（{}，年化 {:.1}%，{} 成交 {}，A={:.4} / B={:.4}）",
                    open_inst.display_tag(),
                    best.base_symbol,
                    direction.label_zh(),
                    best.net_funding_apr_pct,
                    if outcome.used_maker { "Maker+IOC" } else { "双边IOC" },
                    crate::core::util::fmt_num(outcome.filled_qty),
                    outcome.avg_px_a,
                    outcome.avg_px_b,
                ),
            );

            // Immediately place offline paired 4-order protection if enabled.
            if params.auto_protect_enabled {
                let tick_a = spec_for(&deps.exec, &open_inst.leg_a)
                    .map(|s| s.tick_size)
                    .unwrap_or(0.01);
                let tick_b = spec_for(&deps.exec, &open_inst.leg_b)
                    .map(|s| s.tick_size)
                    .unwrap_or(0.01);
                if let Some(ml) = best.min_liq_distance_pct {
                    if let Some(plan) = plan_paired_protection(
                        direction,
                        outcome.avg_px_a,
                        outcome.avg_px_b,
                        tick_a,
                        tick_b,
                        None,
                        None,
                        ml,
                    ) {
                        place_paired_protection(
                            deps,
                            &open_inst,
                            &mut state,
                            direction,
                            outcome.filled_qty,
                            &plan,
                            now,
                        )
                        .await;
                    }
                }
            }

            let _ = save_state(&deps.db, &inst.id, &state);
            set_status_phase(deps, &inst.id, "holding");
            set_status_note(
                deps,
                &inst.id,
                Some(format!("持仓中：{}（{}）", best.base_symbol, direction.label_zh())),
            );
        }
        Err(e) => {
            log(
                deps,
                "warn",
                format!("[费率轮换] 策略 {} 开仓 {} 失败：{e}", open_inst.display_tag(), best.base_symbol),
            );
            record_strategy_outcome(deps, &open_inst, false, &e);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_rotation_close(
    deps: &RunnerDeps,
    active_inst: &StrategyInstance,
    params: &RotationParams,
    state: &mut RotationState,
    direction: HedgeDirection,
    base_sym: &str,
    qty: f64,
    mark_a: f64,
    mark_b: f64,
    reason_code: &str,
    reason_detail: &str,
    now: i64,
    pre_live_a: &AccountLive,
    pre_live_b: &AccountLive,
) {
    let origin = format!("strategy:{}", active_inst.id);
    // 1. Always cancel protection orders first to avoid double-execution on close.
    let canceled = cancel_protection_orders(
        deps,
        active_inst,
        state,
        &active_inst.leg_a.symbol,
        &active_inst.leg_b.symbol,
    )
    .await;
    if canceled > 0 {
        log(
            deps,
            "info",
            format!(
                "[保护单] 策略 {} 平仓前已撤销 {canceled} 笔保护单",
                active_inst.display_tag()
            ),
        );
    }

    let (close_a, close_b) = direction.close_sides();
    let (open_a, open_b) = direction.leg_sides();
    let book_a = deps
        .exec
        .bus
        .get_book(&active_inst.leg_a.exchange_id, &active_inst.leg_a.symbol);
    let book_b = deps
        .exec
        .bus
        .get_book(&active_inst.leg_b.exchange_id, &active_inst.leg_b.symbol);
    let slip = params.leg_slippage_bps.max(1.0);
    let px_a = book_a
        .as_ref()
        .and_then(|b| ioc_price(b, close_a, slip))
        .unwrap_or_else(|| {
            if close_a == "buy" {
                mark_a * (1.0 + slip / 10_000.0)
            } else {
                mark_a * (1.0 - slip / 10_000.0)
            }
        });
    let px_b = book_b
        .as_ref()
        .and_then(|b| ioc_price(b, close_b, slip))
        .unwrap_or_else(|| {
            if close_b == "buy" {
                mark_b * (1.0 + slip / 10_000.0)
            } else {
                mark_b * (1.0 - slip / 10_000.0)
            }
        });

    let (ra, rb) = tokio::join!(
        execution::place_order(
            &deps.exec,
            PlaceIntent {
                account_id: active_inst.leg_a.account_id.clone(),
                symbol: active_inst.leg_a.symbol.clone(),
                side: close_a.to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: px_a,
                reduce_only: true,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin: origin.clone(),
            },
        ),
        execution::place_order(
            &deps.exec,
            PlaceIntent {
                account_id: active_inst.leg_b.account_id.clone(),
                symbol: active_inst.leg_b.symbol.clone(),
                side: close_b.to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: px_b,
                reduce_only: true,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin: origin.clone(),
            },
        ),
    );

    let fill_a = ra.as_ref().map(|i| i.filled_quantity.max(0.0)).unwrap_or(0.0);
    let fill_b = rb.as_ref().map(|i| i.filled_quantity.max(0.0)).unwrap_or(0.0);
    let band_err_a = ra.as_ref().err().is_some_and(|e| is_price_band_error(e));
    let band_err_b = rb.as_ref().err().is_some_and(|e| is_price_band_error(e));

    // Critical after-hours price-band rollback guard: never leave a naked single leg.
    if (fill_a > 0.0 && band_err_b) || (fill_b > 0.0 && band_err_a) {
        let (reopen_leg, reopen_side, reopen_qty, reopen_book, reopen_mark) =
            if fill_a > 0.0 && band_err_b {
                (&active_inst.leg_a, open_a, fill_a, book_a.as_ref(), mark_a)
            } else {
                (&active_inst.leg_b, open_b, fill_b, book_b.as_ref(), mark_b)
            };
        let reopen_px = reopen_book
            .and_then(|b| ioc_price(b, reopen_side, params.hedge_slippage_bps.max(slip)))
            .unwrap_or_else(|| {
                if reopen_side == "buy" {
                    reopen_mark * (1.0 + slip / 10_000.0)
                } else {
                    reopen_mark * (1.0 - slip / 10_000.0)
                }
            });
        let reopen_res = execution::place_order(
            &deps.exec,
            PlaceIntent {
                account_id: reopen_leg.account_id.clone(),
                symbol: reopen_leg.symbol.clone(),
                side: reopen_side.to_string(),
                order_type: "ioc".to_string(),
                quantity: reopen_qty,
                price: reopen_px,
                reduce_only: false,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin,
            },
        )
        .await;
        state.pause_price_band(base_sym, now);
        let _ = save_state(&deps.db, &active_inst.id, state);
        match reopen_res {
            Ok(info) if info.filled_quantity > 0.0 => {
                log(
                    deps,
                    "warn",
                    format!(
                        "[盘后价带] 策略 {} 平仓 {} 触发盘后价格带限制，已立即按原方向回补 {} 恢复对冲，并暂停该标的 30 分钟",
                        active_inst.display_tag(),
                        base_sym,
                        crate::core::util::fmt_num(info.filled_quantity),
                    ),
                );
            }
            other => {
                set_status_phase(deps, &active_inst.id, "paused");
                set_status_note(
                    deps,
                    &active_inst.id,
                    Some(format!("{base_sym} 盘后价带回补未成交，请人工核对敞口")),
                );
                log(
                    deps,
                    "error",
                    format!(
                        "[盘后价带] 策略 {} 平仓 {} 触发盘后价格带限制，原方向回补失败（{:?}），已暂停该标的 30 分钟，请核对单腿敞口",
                        active_inst.display_tag(),
                        base_sym,
                        other.err(),
                    ),
                );
            }
        }
        return;
    }

    if band_err_a || band_err_b {
        state.pause_price_band(base_sym, now);
        let _ = save_state(&deps.db, &active_inst.id, state);
        log(
            deps,
            "warn",
            format!(
                "[盘后价带] 策略 {} 平仓 {} 遭遇盘后价格带限制，暂停该标的 30 分钟",
                active_inst.display_tag(),
                base_sym,
            ),
        );
        return;
    }

    // Reconcile any partial close imbalance.
    let eff_lev = crate::strategy::runtime::auto_leverage_for_pair(deps, active_inst);
    let policy = RescuePolicy {
        base_slippage_bps: params.hedge_slippage_bps.max(1.0),
        leverage_a: eff_lev,
        leverage_b: eff_lev,
    };
    if !matches!(
        rescue::plan_pair_settlement(&ra, &rb, true, qty, qty),
        rescue::PairSettlementPlan::Aligned
    ) {
        rescue::reconcile_pair_immediately(
            deps,
            active_inst,
            &active_inst.leg_a,
            &active_inst.leg_b,
            &ra,
            &rb,
            policy,
        )
        .await;
    }

    if fill_a <= 0.0 && fill_b <= 0.0 {
        log(
            deps,
            "warn",
            format!(
                "[平仓] 策略 {} 平仓 {} 双腿均未成交（A={:?} / B={:?}），保留持仓等待下轮重试",
                active_inst.display_tag(),
                base_sym,
                ra.as_ref().err(),
                rb.as_ref().err(),
            ),
        );
        return;
    }

    let exit_px_a = ra
        .as_ref()
        .ok()
        .and_then(|i| i.average_fill_price.or(i.price))
        .unwrap_or(mark_a);
    let exit_px_b = rb
        .as_ref()
        .ok()
        .and_then(|i| i.average_fill_price.or(i.price))
        .unwrap_or(mark_b);
    let closed_qty = fill_a.max(fill_b);

    record_round_close(
        deps,
        active_inst,
        Some(closed_qty),
        exit_px_a,
        exit_px_b,
        reason_code,
        now,
        Some(pre_live_a),
        Some(pre_live_b),
    );

    state.clear_active_position(Some(now));
    let _ = save_state(&deps.db, &active_inst.id, state);
    let _ = update_active_symbol(
        &deps.db,
        &active_inst.id,
        None,
        Some(String::new()),
        Some(String::new()),
    );
    invalidate_strategy_cache(&deps.db);

    log(
        deps,
        "info",
        format!(
            "[平仓] 策略 {} 已平仓 {}（{}，A={:.4} / B={:.4}），进入 {}s 冷却",
            active_inst.display_tag(),
            base_sym,
            reason_detail,
            exit_px_a,
            exit_px_b,
            params.cooldown_sec as i64,
        ),
    );
}
