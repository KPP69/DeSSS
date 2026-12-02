//! Strategy runner: one task, 200ms rounds. Each round loads the
//! enabled spread instances from settings, evaluates them against
//! the live books, and places both legs concurrently when a signal
//! fires. The runner never invents state: books come from the bus
//! snapshot, positions from the live snapshots, specs from the
//! catalog. A round that cannot verify its inputs is skipped, and a
//! skip is logged only when its reason changes.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use futures_util::future::join_all;

use crate::core::precision::{is_flat, to_decimal};
use crate::core::types::{OrderInfo, OrderStatus, ShutdownBarrier};
use crate::core::util::now_ms;
use crate::data_engine::{DataEngine, StrategyRecord};
use crate::execution::maker::{self, MakerHedgeOutcome, MakerHedgeParams};
use crate::execution::{self, ExecDeps, PlaceIntent as ExecIntent};

use super::guard::{self, find_book, live_of, net_qty, spec_for, ReadyResult, POSITION_STALE_MS};
use super::instant::{self, InstantDir};
use super::premium::{self, RecorderState};
use super::rescue;
use super::spread::{self, BookSnapshot, MarketSpec, PlaceIntent as SpreadIntent, SpreadState};
use super::{
    load_strategies, set_strategy_enabled, update_active_symbol, LegRef, StrategyInstance,
    StrategyStatsMap,
};

/// A protection order younger than this is left alone by the cleanup
/// below: it may predate the position snapshot, which can lag a fresh
/// fill by up to one 10s poll. Split from POSITION_STALE_MS in Phase
/// 3.3 — the two numbers mean different things now.
const PROTECTION_STALE_MS: i64 = 15_000;
/// Warm-up: an exchange with no successful runner request inside
/// this window gets one light read before any order is placed.
const WARMUP_IDLE_MS: i64 = 60_000;
/// Aggressive IOC slippage buffer for profit-target closes (10 bps).
const PROFIT_CLOSE_SLIPPAGE_BPS: f64 = 10.0;
const ROUND_MS: u64 = 200;

/// Per-DB in-memory strategy list cache (B5): avoids SQLite reads on the
/// 200ms hot path while keeping parallel test DBs isolated by `db_path`.
static STRATEGY_CACHE: OnceLock<RwLock<HashMap<PathBuf, Vec<StrategyInstance>>>> = OnceLock::new();

fn strategy_cache() -> &'static RwLock<HashMap<PathBuf, Vec<StrategyInstance>>> {
    STRATEGY_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Invalidate the cached strategy list for `db` after any mutation
/// (`save_strategy`, `set_strategy_enabled`, `delete_strategy`,
/// `disable_all_strategies`, `disable_instance`, `update_active_symbol`).
pub fn invalidate_strategy_cache(db: &DataEngine) {
    if let Ok(mut map) = strategy_cache().write() {
        map.remove(&db.paths.db_path);
    }
}

fn cached_strategies(db: &DataEngine) -> Result<Vec<StrategyInstance>, String> {
    if let Ok(map) = strategy_cache().read() {
        if let Some(list) = map.get(&db.paths.db_path) {
            return Ok(list.clone());
        }
    }
    let list = load_strategies(db)?;
    if let Ok(mut map) = strategy_cache().write() {
        map.insert(db.paths.db_path.clone(), list.clone());
    }
    Ok(list)
}

/// Open trade round tracked per strategy instance for Phase 4
/// `strategy_records` PnL accounting.
#[derive(Clone, Debug)]
pub struct OpenRound {
    pub opened_at: i64,
    pub symbol: String,
    pub exchange_a: String,
    pub exchange_b: String,
    pub entry_px_a: f64,
    pub entry_px_b: f64,
    pub qty: f64,
    pub side_a: String,
    pub notional_usd: f64,
    pub entry_fee_usd: f64,
}

pub struct RunnerDeps {
    pub exec: ExecDeps,
    pub db: Arc<DataEngine>,
    pub stats: StrategyStatsMap,
    /// Armed spread state per instance (memory only, restart resets).
    pub states: Arc<Mutex<HashMap<String, SpreadState>>>,
    /// Last successful runner request per exchange id (warm-up).
    pub last_success: Arc<Mutex<HashMap<String, i64>>>,
    /// Premium recorder (calibration): per-pair minute aggregations.
    pub recorder: RecorderState,
    /// Instant instances currently executing a maker-hedge cycle.
    pub active_instant: Arc<Mutex<HashSet<String>>>,
    /// Active open trade rounds for `strategy_records` PnL tracking.
    pub open_rounds: Arc<Mutex<HashMap<String, OpenRound>>>,
    /// Graceful shutdown barrier (drained on `RunEvent::Exit`).
    pub shutdown: Arc<ShutdownBarrier>,
    /// Stable Top-5 auto-mode recording candidate pool per strategy id (N34/N35).
    pub auto_pools: Arc<Mutex<HashMap<String, Vec<String>>>>,
}

impl RunnerDeps {
    pub fn new(exec: ExecDeps, db: Arc<DataEngine>, stats: StrategyStatsMap) -> Self {
        Self {
            exec,
            db,
            stats,
            states: Default::default(),
            last_success: Default::default(),
            recorder: Default::default(),
            active_instant: Default::default(),
            open_rounds: Default::default(),
            shutdown: ShutdownBarrier::new(),
            auto_pools: Default::default(),
        }
    }
}

pub(crate) fn record_round_open(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    side_a: &str,
    qty: f64,
    px_a: f64,
    px_b: f64,
    now: i64,
) {
    if qty <= 0.0 || px_a <= 0.0 || px_b <= 0.0 {
        return;
    }
    let fee_a = inst.params.effective_fee_a() / 10_000.0;
    let fee_b = inst.params.effective_fee_b() / 10_000.0;
    let notional_usd = qty * (px_a + px_b) * 0.5;
    let entry_fee_usd = qty * px_a * fee_a + qty * px_b * fee_b;
    let symbol = inst
        .active_symbol
        .clone()
        .unwrap_or_else(|| crate::core::symbol::normalize_base_symbol(&inst.leg_a.symbol));
    let mut rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
    rounds.insert(
        inst.id.clone(),
        OpenRound {
            opened_at: now,
            symbol,
            exchange_a: inst.leg_a.exchange_id.clone(),
            exchange_b: inst.leg_b.exchange_id.clone(),
            entry_px_a: px_a,
            entry_px_b: px_b,
            qty,
            side_a: side_a.to_string(),
            notional_usd,
            entry_fee_usd,
        },
    );
}

pub(crate) fn record_round_close(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    exit_px_a: f64,
    exit_px_b: f64,
    close_reason: &str,
    now: i64,
) {
    let open = {
        let mut rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
        rounds.remove(&inst.id)
    };
    let Some(open) = open else {
        return;
    };
    let px_a = if exit_px_a > 0.0 {
        exit_px_a
    } else {
        open.entry_px_a
    };
    let px_b = if exit_px_b > 0.0 {
        exit_px_b
    } else {
        open.entry_px_b
    };
    let pnl_a = if open.side_a == "buy" {
        (px_a - open.entry_px_a) * open.qty
    } else {
        (open.entry_px_a - px_a) * open.qty
    };
    let pnl_b = if open.side_a == "buy" {
        (open.entry_px_b - px_b) * open.qty
    } else {
        (px_b - open.entry_px_b) * open.qty
    };
    let fee_a = inst.params.effective_fee_a() / 10_000.0;
    let fee_b = inst.params.effective_fee_b() / 10_000.0;
    let exit_fee_usd = open.qty * px_a * fee_a + open.qty * px_b * fee_b;
    let fee_usd = open.entry_fee_usd + exit_fee_usd;
    let net_pnl_usd = pnl_a + pnl_b - fee_usd;
    let return_pct = if open.notional_usd > 0.0 {
        net_pnl_usd / open.notional_usd * 100.0
    } else {
        0.0
    };
    let rec = StrategyRecord {
        id: uuid::Uuid::new_v4().to_string(),
        strategy_id: inst.id.clone(),
        strategy_kind: inst.kind.clone(),
        symbol: open.symbol,
        exchange_a: open.exchange_a,
        exchange_b: open.exchange_b,
        opened_at: open.opened_at,
        closed_at: now,
        notional_usd: open.notional_usd,
        fee_usd,
        net_pnl_usd,
        return_pct,
        close_reason: close_reason.to_string(),
    };
    let _ = deps.db.save_strategy_record(&rec);
}

struct ActiveInstantGuard {
    set: Arc<Mutex<HashSet<String>>>,
    id: String,
}

impl Drop for ActiveInstantGuard {
    fn drop(&mut self) {
        let mut s = self.set.lock().unwrap_or_else(|e| e.into_inner());
        s.remove(&self.id);
    }
}

fn log(deps: &RunnerDeps, level: &str, message: String) {
    deps.exec.bus.log(level, "strategy", message);
}

/// The production loop: one round every 200ms, forever. Spawned once
/// from `lib.rs` via `tauri::async_runtime::spawn`. An `interval`
/// (not sleep-after-round) keeps the period fixed at 200ms even when
/// a round runs slow; `Delay` drops missed ticks instead of bursting
/// to catch up.
pub async fn run(deps: RunnerDeps) {
    let mut tick = tokio::time::interval(Duration::from_millis(ROUND_MS));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if deps.shutdown.is_stopping() {
            break;
        }
        tick.tick().await;
        if deps.shutdown.is_stopping() {
            break;
        }
        run_round(&deps, now_ms()).await;
    }
}

/// One round over all enabled spread instances. Testable directly:
/// the tests drive this with a fake adapter and injected books.
pub async fn run_round(deps: &RunnerDeps, now: i64) {
    if deps.shutdown.is_stopping() {
        return;
    }
    let instances = match cached_strategies(&deps.db) {
        Ok(v) => v,
        Err(e) => {
            log(deps, "error", format!("策略配置读取失败：{e}"));
            return;
        }
    };
    let enabled: Vec<StrategyInstance> = instances
        .into_iter()
        .filter(|s| s.enabled && (s.kind == "spread" || s.kind == "spread_instant"))
        .collect();
    // Run instances concurrently so a slow maker-hedge wait on one
    // instant strategy never starves other instances in the round.
    join_all(enabled.into_iter().map(|inst| async move {
        let Some(_inflight) = deps.shutdown.enter() else {
            return;
        };
        let Some(effective) = resolve_auto_instance(deps, &inst, now) else {
            return;
        };
        if rescue::check_holding_orphan(deps, &effective, &effective.leg_a, &effective.leg_b).await
        {
            return;
        }
        maybe_take_profit(deps, &effective, now).await;
        match effective.kind.as_str() {
            "spread_instant" => run_instant_instance(deps, &effective, now).await,
            _ => run_instance(deps, &effective, now).await,
        }
    }))
    .await;
}

fn set_status_note(deps: &RunnerDeps, inst_id: &str, note: Option<String>) {
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    stats.entry(inst_id.to_string()).or_default().status_note = note;
}

/// Track per-strategy consecutive order failures and auto-disable ONLY
/// this strategy when `max_consecutive_failures` is reached.
fn record_strategy_outcome(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    success: bool,
    reason: &str,
) {
    let tripped = {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        if success {
            entry.consecutive_failures = 0;
            false
        } else {
            entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
            let limit = inst.params.max_consecutive_failures;
            limit > 0 && entry.consecutive_failures >= limit
        }
    };
    if tripped {
        disable_instance(
            deps,
            inst,
            &format!(
                "连续 {} 次下单失败自动停用（最近错误：{reason}）",
                inst.params.max_consecutive_failures
            ),
        );
    }
}

/// Resolve an auto-mode strategy's active symbol, rolling midline (for
/// `spread`), and auto-leverage. Manual-mode strategies pass straight
/// through unchanged.
/// Maintain a stable Top-N recording pool with hysteresis (N34/N35):
/// keep existing pool entries that remain valid (prioritizing those with
/// recorded minutes > 0), then backfill from `ranked_bases` up to `max_len`.
pub(crate) fn update_auto_recording_pool(
    pool: &mut Vec<String>,
    ranked_bases: &[String],
    progress: &HashMap<String, usize>,
    max_len: usize,
) {
    let valid: HashSet<&str> = ranked_bases.iter().map(|s| s.as_str()).collect();
    pool.retain(|s| valid.contains(s.as_str()));
    let mut kept_with_progress = Vec::new();
    let mut kept_zero = Vec::new();
    for s in pool.drain(..) {
        if progress.get(&s).copied().unwrap_or(0) > 0 {
            kept_with_progress.push(s);
        } else {
            kept_zero.push(s);
        }
    }
    for s in kept_with_progress.into_iter().chain(kept_zero) {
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
    let eff_avail = (avail_usd - consumed_this_fill_usd.max(0.0)).max(0.0);
    let reserve = remaining_pairs.max(0.0) * margin_per_leg_usd.max(0.0) + 1.0;
    (eff_avail - reserve).max(0.0)
}

/// After an open/add fill, top up any isolated-only leg (Entropy / HL `onlyIsolated`)
/// so its effective liquidation buffer matches cross-margin legs (N37).
async fn top_up_isolated_legs_after_open(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    side_a: &str,
    side_b: &str,
    new_abs_qty: f64,
    px_a: f64,
    px_b: f64,
) {
    let eff_lev = if inst.params.leverage_b > 0.0 {
        inst.params.leverage_a.min(inst.params.leverage_b)
    } else {
        inst.params.leverage_a
    };
    let per_pair = inst.params.margin_per_leg_usd * eff_lev;
    let pairs_open = if per_pair > 0.0 && px_a > 0.0 {
        (new_abs_qty * px_a / per_pair).min(inst.params.pairs)
    } else {
        inst.params.pairs
    };
    let remaining_pairs = (inst.params.pairs - pairs_open).max(0.0);
    for (leg, side, _px) in [
        (&inst.leg_a, side_a, px_a),
        (&inst.leg_b, side_b, px_b),
    ] {
        let Some(adapter) = deps.exec.sync.adapter(&leg.account_id) else {
            continue;
        };
        if !adapter.is_isolated_symbol(&leg.symbol).await {
            continue;
        }
        let Some(avail_usd) = deps
            .exec
            .sync
            .live_map()
            .read()
            .ok()
            .and_then(|m| m.get(&leg.account_id).and_then(|s| s.available_usd))
        else {
            continue;
        };
        let top_up = isolated_margin_top_up_usd(
            avail_usd,
            remaining_pairs,
            inst.params.margin_per_leg_usd,
            inst.params.margin_per_leg_usd,
        );
        if top_up < 1.0 {
            continue;
        }
        let is_buy = side == "buy";
        if let Err(e) = adapter
            .update_isolated_margin(&leg.symbol, is_buy, top_up)
            .await
        {
            log(
                deps,
                "warn",
                format!(
                    "策略 {} {} 逐仓补足保证金 ${top_up:.2} 失败：{e}",
                    inst.id, leg.symbol
                ),
            );
        } else {
            log(
                deps,
                "info",
                format!(
                    "策略 {} {} 逐仓自动补足保证金 ${top_up:.2}（剩余可加 {remaining_pairs:.1} 组）",
                    inst.id, leg.symbol
                ),
            );
        }
    }
}

fn resolve_auto_instance(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
) -> Option<StrategyInstance> {
    if inst.mode != "auto" {
        return Some(inst.clone());
    }
    // Check whether an existing auto-locked symbol still holds a position.
    // Never treat unreadable / disconnected / degraded / stale accounts as flat!
    if inst.active_symbol.is_some()
        && !inst.leg_a.symbol.is_empty()
        && !inst.leg_b.symbol.is_empty()
    {
        let (Some(live_a), Some(live_b)) = (
            live_of(&deps.exec, &inst.leg_a.account_id),
            live_of(&deps.exec, &inst.leg_b.account_id),
        ) else {
            skip(deps, inst, "自动模式：账户快照不可读，保持标的锁定");
            return None;
        };
        if live_a.status != "connected"
            || live_b.status != "connected"
            || live_a.degraded
            || live_b.degraded
            || now - live_a.ts > guard::position_stale_ms(&inst.leg_a.exchange_id)
            || now - live_b.ts > guard::position_stale_ms(&inst.leg_b.exchange_id)
        {
            skip(deps, inst, "自动模式：账户未就绪或持仓陈旧，保持标的锁定");
            return None;
        }
        let step_a = spec_for(&deps.exec, &inst.leg_a)
            .map(|s| s.step_size)
            .unwrap_or(0.0);
        let step_b = spec_for(&deps.exec, &inst.leg_b)
            .map(|s| s.step_size)
            .unwrap_or(0.0);
        let holding_a = !is_flat(net_qty(&live_a, &inst.leg_a.symbol), step_a);
        let holding_b = !is_flat(net_qty(&live_b, &inst.leg_b.symbol), step_b);
        if holding_a || holding_b {
            let mut locked = inst.clone();
            let auto_lev = {
                let lev_a = deps
                    .exec
                    .catalog
                    .get_exact(&locked.leg_a.exchange_id, &locked.leg_a.symbol)
                    .and_then(|r| r.max_leverage);
                let lev_b = deps
                    .exec
                    .catalog
                    .get_exact(&locked.leg_b.exchange_id, &locked.leg_b.symbol)
                    .and_then(|r| r.max_leverage);
                match (lev_a, lev_b) {
                    (Some(a), Some(b)) => a.min(b).max(1.0),
                    (Some(a), None) => a.max(1.0),
                    (None, Some(b)) => b.max(1.0),
                    (None, None) => 1.0,
                }
            };
            locked.params.leverage_a = auto_lev;
            locked.params.leverage_b = auto_lev;
            if locked.kind == "spread" {
                let pk = premium::pair_key(&locked.leg_a, &locked.leg_b);
                if let Some((mid, _)) = premium::rolling_midline(&deps.db, &pk, 24, 30) {
                    locked.params.midline_bps = mid;
                }
            }
            set_status_note(
                deps,
                &inst.id,
                locked
                    .active_symbol
                    .as_ref()
                    .map(|s| format!("持仓锁定：{s}")),
            );
            return Some(locked);
        }
        // Confirmed flat on both healthy legs: release lock.
        let _ = update_active_symbol(&deps.db, &inst.id, None, None, None);
        invalidate_strategy_cache(&deps.db);
    }

    let ranked = deps.exec.catalog.rank_common_symbols(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        &inst.kind,
    );
    if ranked.is_empty() {
        set_status_note(deps, &inst.id, Some("暂无共同标的".to_string()));
        skip(deps, inst, "自动模式：双边交易所暂无共同标的");
        return None;
    }

    let apply_candidate = |base: &StrategyInstance,
                           cand: &crate::market::catalog::CommonSymbolRank,
                           midline: Option<f64>| {
        let mut out = base.clone();
        out.active_symbol = Some(cand.base_symbol.clone());
        out.leg_a.symbol = cand.symbol_a.clone();
        out.leg_b.symbol = cand.symbol_b.clone();
        if let Some(m) = midline {
            out.params.midline_bps = m;
        }
        let auto_lev = cand.max_leverage.unwrap_or(1).max(1) as f64;
        out.params.leverage_a = auto_lev;
        out.params.leverage_b = auto_lev;
        out
    };

    // Guard against async `Unresolved` fills escaping the auto lock:
    // if either account already holds a non-flat position on any ranked
    // common symbol, lock onto that symbol immediately instead of re-ranking.
    if let (Some(live_a), Some(live_b)) = (
        live_of(&deps.exec, &inst.leg_a.account_id),
        live_of(&deps.exec, &inst.leg_b.account_id),
    ) {
        if let Some(existing) = ranked.iter().find(|cand| {
            !is_flat(net_qty(&live_a, &cand.symbol_a), 0.0)
                || !is_flat(net_qty(&live_b, &cand.symbol_b), 0.0)
        }) {
            let pk = format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, existing.symbol_a, inst.leg_b.exchange_id, existing.symbol_b
            );
            let mid = if inst.kind == "spread" {
                premium::rolling_midline(&deps.db, &pk, 24, 30).map(|(m, _)| m)
            } else {
                None
            };
            let locked = apply_candidate(inst, existing, mid);
            let _ = update_active_symbol(
                &deps.db,
                &inst.id,
                locked.active_symbol.clone(),
                Some(locked.leg_a.symbol.clone()),
                Some(locked.leg_b.symbol.clone()),
            );
            invalidate_strategy_cache(&deps.db);
            set_status_note(
                deps,
                &inst.id,
                Some(format!("持仓锁定：{}", existing.base_symbol)),
            );
            return Some(locked);
        }
    }

    if inst.kind == "spread" {
        // N34/N35: maintain a stable Top-5 recording pool with hysteresis so
        // symbols already making progress are never evicted by transient rank
        // jitter, and release WS streams cleanly via `replace_wanted_for`.
        let ranked_by_base: HashMap<&str, _> = ranked
            .iter()
            .map(|c| (c.base_symbol.as_str(), c))
            .collect();
        let ranked_bases: Vec<String> = ranked.iter().map(|c| c.base_symbol.clone()).collect();
        let progress_map: HashMap<String, usize> = ranked
            .iter()
            .map(|cand| {
                let pk = format!(
                    "{}|{}|{}|{}",
                    inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
                );
                (
                    cand.base_symbol.clone(),
                    premium::recent_minute_count(&deps.db, &pk, 24),
                )
            })
            .collect();
        let pool_bases = {
            let mut pools = deps.auto_pools.lock().unwrap_or_else(|e| e.into_inner());
            let pool = pools.entry(inst.id.clone()).or_default();
            update_auto_recording_pool(pool, &ranked_bases, &progress_map, 5);
            pool.clone()
        };
        let top5: Vec<_> = pool_bases
            .iter()
            .filter_map(|b| ranked_by_base.get(b.as_str()).copied())
            .collect();
        if top5.is_empty() {
            return None;
        }
        let owner = format!("strategy:{}", inst.id);
        let mut top5_keys = Vec::with_capacity(top5.len() * 2);
        for cand in &top5 {
            top5_keys.push((inst.leg_a.exchange_id.clone(), cand.symbol_a.clone()));
            top5_keys.push((inst.leg_b.exchange_id.clone(), cand.symbol_b.clone()));
        }
        deps.exec.streams.replace_wanted_for(&owner, top5_keys);

        let mut chosen: Option<StrategyInstance> = None;
        for cand in &top5 {
            let la = LegRef {
                account_id: inst.leg_a.account_id.clone(),
                exchange_id: inst.leg_a.exchange_id.clone(),
                symbol: cand.symbol_a.clone(),
            };
            let lb = LegRef {
                account_id: inst.leg_b.account_id.clone(),
                exchange_id: inst.leg_b.exchange_id.clone(),
                symbol: cand.symbol_b.clone(),
            };
            let pk = premium::pair_key(&la, &lb);
            if let (Some(ba), Some(bb)) = (find_book(&deps.exec, &la), find_book(&deps.exec, &lb)) {
                if now - ba.ts <= guard::BOOK_STALE_MS && now - bb.ts <= guard::BOOK_STALE_MS {
                    let mut rec = deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
                    let _ = rec.sample(&deps.db, &pk, &ba, &bb, now);
                }
            }
            if chosen.is_none() {
                if let Some((mid, _)) = premium::rolling_midline(&deps.db, &pk, 24, 30) {
                    chosen = Some(apply_candidate(inst, cand, Some(mid)));
                }
            }
        }
        if let Some(sel) = chosen {
            // Once selected, narrow the strategy's WS pin to just the chosen pair.
            deps.exec.streams.replace_wanted_for(
                &owner,
                vec![
                    (sel.leg_a.exchange_id.clone(), sel.leg_a.symbol.clone()),
                    (sel.leg_b.exchange_id.clone(), sel.leg_b.symbol.clone()),
                ],
            );
            set_status_note(
                deps,
                &inst.id,
                sel.active_symbol
                    .as_ref()
                    .map(|s| format!("自动优选：{s}")),
            );
            return Some(sel);
        }
        // Stable tie-breaking by pool order so equal-minute coins never flicker logs (N35).
        let (best_sym, best_mins) = top5
            .iter()
            .enumerate()
            .map(|(idx, cand)| {
                let pk = format!(
                    "{}|{}|{}|{}",
                    inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
                );
                (
                    idx,
                    cand.base_symbol.as_str(),
                    premium::recent_minute_count(&deps.db, &pk, 24),
                )
            })
            .max_by(|(idx_a, _, mins_a), (idx_b, _, mins_b)| {
                mins_a.cmp(mins_b).then_with(|| idx_b.cmp(idx_a))
            })
            .map(|(_, sym, mins)| (sym, mins))
            .unwrap_or((top5[0].base_symbol.as_str(), 0));
        let note = format!("录制中 {best_sym} {best_mins}/30 分钟");
        set_status_note(deps, &inst.id, Some(note.clone()));
        skip(deps, inst, &note);
        return None;
    }

    // `spread_instant` auto mode: pick top ranked common symbol directly.
    let top = &ranked[0];
    let sel = apply_candidate(inst, top, None);
    set_status_note(
        deps,
        &inst.id,
        sel.active_symbol
            .as_ref()
            .map(|s| format!("自动优选：{s}")),
    );
    Some(sel)
}

/// Skip this round for one instance, logging only when the reason
/// changed since the last skip.
fn skip(deps: &RunnerDeps, inst: &StrategyInstance, reason: &str) {
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    let entry = stats.entry(inst.id.clone()).or_default();
    if entry.last_skip.as_deref() != Some(reason) {
        entry.last_skip = Some(reason.to_string());
        drop(stats);
        log(deps, "info", format!("策略 {} 跳过本轮：{reason}", inst.id));
    }
}

fn clear_skip(deps: &RunnerDeps, inst: &StrategyInstance) {
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(entry) = stats.get_mut(&inst.id) {
        entry.last_skip = None;
    }
}

fn note_success(deps: &RunnerDeps, exchange_id: &str, now: i64) {
    if let Ok(mut m) = deps.last_success.lock() {
        m.insert(exchange_id.to_string(), now);
    }
}

fn recent_success(deps: &RunnerDeps, exchange_id: &str, now: i64) -> bool {
    deps.last_success
        .lock()
        .ok()
        .and_then(|m| m.get(exchange_id).copied())
        .map(|t| now - t <= WARMUP_IDLE_MS)
        .unwrap_or(false)
}

fn to_exec_intent(
    leg: &LegRef,
    intent: &SpreadIntent,
    origin: &str,
    reduce_only: bool,
) -> ExecIntent {
    ExecIntent {
        account_id: leg.account_id.clone(),
        symbol: leg.symbol.clone(),
        side: intent.side.clone(),
        order_type: intent.order_type.clone(),
        quantity: intent.quantity,
        price: intent.price,
        reduce_only,
        // Entry / balance intents only — protection orders are built
        // by place_protection, which sets the trigger fields.
        trigger_px: None,
        tpsl: None,
        is_market: None,
        trigger_is_market: None,
        origin: origin.to_string(),
    }
}

/// (3.1.2) Place the TP/SL pair for one leg after an opening
/// fill. `fill_px` is the leg's average fill price, `qty` the matched
/// quantity. A side is placed only when its bps > 0 and no strategy
/// trigger order with the same tpsl and (nearly) the same trigger
/// price is already open for the leg — placing twice would double
/// the protection. The orders are reduce-only, positionTpsl (the
/// adapter derives the grouping from the trigger variant), market
/// after trigger; the D8 stop-loss buffer is applied inside
/// place_order. Returns false when any protection order failed: the
/// position is then unprotected, which is logged and recorded, but
/// does not disable the instance (the position still needs managing).
#[allow(clippy::too_many_arguments)]
async fn place_protection(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg: &LegRef,
    spec: &MarketSpec,
    fill_px: f64,
    qty: f64,
    is_long: bool,
    origin: &str,
) -> bool {
    let mut ok = true;
    let (tp, sl) =
        spread::protection_triggers(fill_px, is_long, inst.params.tp_bps, inst.params.sl_bps);
    // The protection order closes the position: opposite side.
    let side = if is_long { "sell" } else { "buy" };
    for (trigger_px, tpsl) in [(tp, "tp"), (sl, "sl")] {
        let Some(trigger_px) = trigger_px else {
            continue;
        };
        let tol = spec.tick_size.max(trigger_px * 1e-9);
        let exists = deps.exec.orders.list().iter().any(|o| {
            o.origin == origin
                && o.account_id == leg.account_id
                && o.symbol == leg.symbol
                && o.tpsl.as_deref() == Some(tpsl)
                && !o.status.is_terminal()
                && o.trigger_px
                    .map(|t| (t - trigger_px).abs() <= tol)
                    .unwrap_or(false)
        });
        if exists {
            log(
                deps,
                "info",
                format!("策略 {} {} 腿已有 {tpsl} 保护单，跳过", inst.id, leg.symbol),
            );
            continue;
        }
        let intent = ExecIntent {
            account_id: leg.account_id.clone(),
            symbol: leg.symbol.clone(),
            side: side.to_string(),
            order_type: "trigger".to_string(),
            quantity: qty,
            price: trigger_px,
            reduce_only: true,
            trigger_px: Some(trigger_px),
            tpsl: Some(tpsl.to_string()),
            is_market: Some(true),
            trigger_is_market: Some(true),
            origin: origin.to_string(),
        };
        match execution::place_order(&deps.exec, intent).await {
            Ok(info) => log(
                deps,
                "info",
                format!(
                    "策略 {} {} 腿挂 {tpsl} 保护单：trigger {trigger_px}（oid {}）",
                    inst.id, leg.symbol, info.order_id
                ),
            ),
            Err(e) => {
                ok = false;
                let msg = format!("{} 腿挂 {tpsl} 保护单失败：{e}", leg.symbol);
                {
                    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                    if let Some(entry) = stats.get_mut(&inst.id) {
                        entry.last_error = Some(msg.clone());
                    }
                }
                log(deps, "error", format!("策略 {} {msg}", inst.id));
            }
        }
    }
    ok
}

/// (3.1.2, item 4 fallback) Cancel stale strategy protection: a leg
/// whose position is gone must not keep trigger orders — they could
/// fire against a later position. The exchange is reported to cancel
/// positionTpsl orders when the position closes, but the official
/// docs do not state it, so the runner cancels explicitly (belt and
/// braces; cancelling an already-gone order is a benign error,
/// logged, never fatal). Only orders older than PROTECTION_STALE_MS
/// are touched: a younger order may predate the position snapshot,
/// which can lag a fresh fill by up to one 10s poll.
async fn cleanup_protection(deps: &RunnerDeps, inst: &StrategyInstance, now: i64) {
    let origin = format!("strategy:{}", inst.id);
    for leg in [&inst.leg_a, &inst.leg_b] {
        let Some(live) = live_of(&deps.exec, &leg.account_id) else {
            continue;
        };
        let Some(spec) = spec_for(&deps.exec, leg) else {
            continue;
        };
        if net_qty(&live, &leg.symbol).abs() >= spec.step_size {
            continue;
        }
        for o in deps.exec.orders.list() {
            if o.origin != origin
                || o.account_id != leg.account_id
                || o.symbol != leg.symbol
                || o.trigger_px.is_none()
                || o.status.is_terminal()
                || now - o.created_at <= PROTECTION_STALE_MS
            {
                continue;
            }
            let cancel_ref = if o.order_id.is_empty() {
                o.client_order_id.as_str()
            } else {
                o.order_id.as_str()
            };
            match execution::cancel_order(&deps.exec, &leg.account_id, cancel_ref, &leg.symbol)
                .await
            {
                Ok(_) => log(
                    deps,
                    "info",
                    format!(
                        "策略 {} 清除 {} 腿过期保护单 {}",
                        inst.id, leg.symbol, o.client_order_id
                    ),
                ),
                Err(e) => log(
                    deps,
                    "info",
                    format!(
                        "策略 {} 清除 {} 腿保护单 {} 失败（可能已撤销）：{e}",
                        inst.id, leg.symbol, o.client_order_id
                    ),
                ),
            }
        }
    }
}

fn filled_of(r: &Result<OrderInfo, String>) -> f64 {
    r.as_ref().map(|info| info.filled_quantity).unwrap_or(0.0)
}

/// Disable one instance (persisted) with an error log and a
/// last-error the page shows. A disabled instance never trades
/// again until the user re-enables it. An instant instance that
/// stops with a residual position warns once (v1 never auto-closes).
pub(crate) fn disable_instance(deps: &RunnerDeps, inst: &StrategyInstance, reason: &str) {
    if let Some(w) = super::residual_position_warn(&deps.exec.sync, &deps.exec.catalog, inst) {
        log(deps, "warn", w);
    }
    if let Err(e) = set_strategy_enabled(&deps.db, &inst.id, false) {
        log(
            deps,
            "error",
            format!("策略 {} 停用失败（{}）：{e}", inst.id, reason),
        );
        return;
    }
    invalidate_strategy_cache(&deps.db);
    deps.exec
        .streams
        .release_all_for(&format!("strategy:{}", inst.id));
    deps.exec.streams.release_pinned(vec![
        (inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone()),
        (inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone()),
    ]);
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.last_error = Some(reason.to_string());
    }
    log(deps, "error", format!("策略 {} 已停用：{reason}", inst.id));
}

/// Profit target (software-side, §四): each round, when a pair
/// position is open, compare the pair's unrealized PnL / occupied
/// margin against `profit_target_pct`. On reaching it, close
/// `profit_close_pct` of each leg with a reduce-only IOC order.
/// Each pair fires only once (`stats.profit_taken`); the flag resets
/// when the pair goes flat. This does not survive a program restart —
/// price TP/SL is the exchange's job (the protection orders).
async fn maybe_take_profit(deps: &RunnerDeps, inst: &StrategyInstance, now: i64) {
    let p = &inst.params;
    if p.profit_target_pct <= 0.0 {
        return;
    }
    let Some(live_a) = live_of(&deps.exec, &inst.leg_a.account_id) else {
        return;
    };
    let Some(live_b) = live_of(&deps.exec, &inst.leg_b.account_id) else {
        return;
    };
    if live_a.status != "connected" || live_b.status != "connected" {
        return;
    }
    if live_a.degraded || live_b.degraded {
        return;
    }
    if now - live_a.ts > POSITION_STALE_MS || now - live_b.ts > POSITION_STALE_MS {
        return;
    }
    let reset_taken = |deps: &RunnerDeps| {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(e) = stats.get_mut(&inst.id) {
            e.profit_taken = false;
        }
    };
    let Some(spec_a) = spec_for(&deps.exec, &inst.leg_a) else {
        return;
    };
    let Some(spec_b) = spec_for(&deps.exec, &inst.leg_b) else {
        return;
    };
    let pos_a = live_a
        .positions
        .iter()
        .find(|x| x.symbol == inst.leg_a.symbol);
    let pos_b = live_b
        .positions
        .iter()
        .find(|x| x.symbol == inst.leg_b.symbol);
    let (Some(pa), Some(pb)) = (pos_a, pos_b) else {
        reset_taken(deps);
        return;
    };
    // A sub-step residual on either leg counts as flat.
    let qty_a = net_qty(&live_a, &inst.leg_a.symbol);
    let qty_b = net_qty(&live_b, &inst.leg_b.symbol);
    if qty_a.abs() < spec_a.step_size || qty_b.abs() < spec_b.step_size {
        reset_taken(deps);
        return;
    }
    let taken = {
        let stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.get(&inst.id).map(|e| e.profit_taken).unwrap_or(false)
    };
    if taken {
        return;
    }
    if p.leverage_a <= 0.0 || p.leverage_b <= 0.0 {
        return;
    }
    if pa.mark_price <= 0.0 || pb.mark_price <= 0.0 {
        return;
    }
    let pnl = pa.unrealized_pnl + pb.unrealized_pnl;
    let margin =
        qty_a.abs() * pa.mark_price / p.leverage_a + qty_b.abs() * pb.mark_price / p.leverage_b;
    if margin <= 0.0 {
        return;
    }
    let ret_pct = pnl / margin * 100.0;
    if ret_pct < p.profit_target_pct {
        return;
    }
    // Close `profit_close_pct` of each leg, reduce-only IOC, priced
    // aggressively off the opposite top price with a small slippage buffer.
    let origin = format!("strategy:{}", inst.id);
    let mut legs_needed = 0usize;
    let mut legs_ok = 0usize;
    let slip = PROFIT_CLOSE_SLIPPAGE_BPS / 10_000.0;
    for (leg, qty, spec, is_a) in [
        (&inst.leg_a, qty_a, &spec_a, true),
        (&inst.leg_b, qty_b, &spec_b, false),
    ] {
        let close_qty =
            (qty.abs() * p.profit_close_pct / 100.0 / spec.step_size).floor() * spec.step_size;
        if close_qty <= 0.0 {
            continue;
        }
        legs_needed += 1;
        let book = find_book(&deps.exec, leg);
        let base_price = if qty > 0.0 {
            book.and_then(|b| b.bids.first().map(|l| l.0))
        } else {
            book.and_then(|b| b.asks.first().map(|l| l.0))
        }
        .unwrap_or(if is_a { pa.mark_price } else { pb.mark_price });
        let price = if qty > 0.0 {
            base_price * (1.0 - slip)
        } else {
            base_price * (1.0 + slip)
        };
        let intent = SpreadIntent {
            side: if qty > 0.0 {
                "sell".into()
            } else {
                "buy".into()
            },
            order_type: "ioc".into(),
            quantity: close_qty,
            price,
        };
        match execution::place_order(&deps.exec, to_exec_intent(leg, &intent, &origin, true)).await
        {
            Ok(_) => legs_ok += 1,
            Err(e) => {
                log(
                    deps,
                    "error",
                    format!("策略 {} 收益目标平仓失败（{}）：{e}", inst.id, leg.symbol),
                );
            }
        }
    }
    if legs_needed > 0 && legs_ok == legs_needed {
        {
            let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
            stats.entry(inst.id.clone()).or_default().profit_taken = true;
        }
        log(
            deps,
            "info",
            format!(
                "策略 {} 收益目标达成（{ret_pct:.2}% ≥ {:.2}%），已按 {:.0}% 平仓",
                inst.id, p.profit_target_pct, p.profit_close_pct
            ),
        );
    }
}

/// First-order check (M1 follow-up): the order just placed must be
/// found on the exchange, under its cloid, on the intended coin.
/// The live open-orders list is tried first; a filled (or
/// list-lagging) order falls back to a direct cloid query. Any
/// mismatch — or any failure to verify — is an error: the caller
/// cancels and disables.
async fn verify_coin(deps: &RunnerDeps, leg: &LegRef, info: &OrderInfo) -> Result<(), String> {
    let Some(adapter) = deps.exec.sync.adapter(&leg.account_id) else {
        return Err("账户未连接".to_string());
    };
    if let Ok(orders) = adapter.get_open_orders(&leg.account_id).await {
        if let Some(o) = orders
            .iter()
            .find(|o| o.client_order_id == info.client_order_id)
        {
            if o.symbol == leg.symbol {
                return Ok(());
            }
            return Err(format!(
                "订单 coin 不符：期望 {}，实际 {}",
                leg.symbol, o.symbol
            ));
        }
    }
    match adapter
        .query_order_by_cloid(&leg.account_id, &info.client_order_id)
        .await
    {
        Ok(q) if q.symbol == leg.symbol => Ok(()),
        Ok(q) => Err(format!(
            "订单 coin 不符：期望 {}，实际 {}",
            leg.symbol, q.symbol
        )),
        // IOC orders on REST-only venues (e.g. Arcus) vanish from open-orders
        // immediately upon fill; if already confirmed Filled with matching
        // symbol, treat `unknownOid` as verified instead of false-disabling.
        Err(e)
            if info.status == OrderStatus::Filled
                && info.symbol == leg.symbol
                && e.to_string().contains("unknownOid") =>
        {
            Ok(())
        }
        Err(e) => Err(format!("首单校验查询失败：{e}")),
    }
}

async fn run_instance(deps: &RunnerDeps, inst: &StrategyInstance, now: i64) {
    // (3.1.2) clear stale protection first, even on a stale-book
    // round: it needs no book, only the live position snapshot.
    // A record-only instance never holds protection, so this is a
    // no-op for it.
    cleanup_protection(deps, inst, now).await;
    let last_trade_ts = deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&inst.id)
        .and_then(|s| s.last_trade_ts);
    if inst.params.cooldown_sec > 0.0 {
        if let Some(lt) = last_trade_ts {
            if now - lt < (inst.params.cooldown_sec * 1000.0) as i64 {
                return skip(deps, inst, "策略冷却中");
            }
        }
    }
    let guard::ReadyContext {
        book_a,
        book_b,
        live_a,
        live_b,
        spec_a,
        spec_b,
    } = match guard::check_ready(&deps.exec, inst, now, last_trade_ts) {
        ReadyResult::Skip(reason) => return skip(deps, inst, &reason),
        ReadyResult::RecordOnly { book_a, book_b } => {
            let pair_key = premium::pair_key(&inst.leg_a, &inst.leg_b);
            let mut rec = deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(e) = rec.sample(&deps.db, &pair_key, &book_a, &book_b, now) {
                log(deps, "error", format!("溢价采样失败：{e}"));
            }
            return;
        }
        ReadyResult::Ready(ctx) => ctx,
    };
    // (D7) clear AFTER the gate — before it, last_skip was wiped every round.
    clear_skip(deps, inst);
    let net = net_qty(&live_a, &inst.leg_a.symbol);
    let snap_a = BookSnapshot::from_order_book(&book_a);
    let snap_b = BookSnapshot::from_order_book(&book_b);
    let mut state = {
        let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
        states.remove(&inst.id).unwrap_or_default()
    };
    let intents = spread::evaluate(
        &snap_a,
        &snap_b,
        &spec_a,
        &spec_b,
        &inst.params,
        &mut state,
        net,
        now,
    );
    {
        let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
        states.insert(inst.id.clone(), state);
    }
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.last_eval_ms = Some(now);
    }
    let Some(intents) = intents else {
        // No signal: a clean evaluation clears a stale last error.
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = stats.get_mut(&inst.id) {
            entry.last_error = None;
        }
        return;
    };
    let origin = format!("strategy:{}", inst.id);
    // (e) warm-up: no successful request to this exchange in 60s.
    for leg in [&inst.leg_a, &inst.leg_b] {
        if recent_success(deps, &leg.exchange_id, now) {
            continue;
        }
        let Some(adapter) = deps.exec.sync.adapter(&leg.account_id) else {
            return skip(deps, inst, "下单前账户未连接");
        };
        match adapter.get_open_orders(&leg.account_id).await {
            Ok(_) => note_success(deps, &leg.exchange_id, now),
            Err(e) => {
                return skip(deps, inst, &format!("{} 预热失败：{e}", leg.exchange_id));
            }
        }
    }
    let (ia, ib) = (&intents[0], &intents[1]);
    // (17) Margin check: the required margin per leg (notional /
    // leverage) must fit the account's available margin — never
    // silently shrink the order. Two distinct rejections: an
    // unknown available margin (the venue does not report it) is
    // "无法获取", never a 0; a known-but-short margin is
    // "所需 …，可用 …".
    let margin_a = ia.quantity * ia.price / inst.params.leverage_a;
    let margin_b = ib.quantity * ib.price / inst.params.leverage_b;
    if inst.params.leverage_a <= 0.0 || inst.params.leverage_b <= 0.0 {
        return skip(deps, inst, "杠杆配置无效");
    }
    match live_a.available_usd {
        None => {
            return skip(deps, inst, "无法获取 A 腿可用保证金，请确认账户已连接");
        }
        Some(avail) if margin_a > avail => {
            return skip(
                deps,
                inst,
                &format!("A 腿所需保证金 {margin_a:.2}，可用 {avail:.2}"),
            );
        }
        _ => {}
    }
    match live_b.available_usd {
        None => {
            return skip(deps, inst, "无法获取 B 腿可用保证金，请确认账户已连接");
        }
        Some(avail) if margin_b > avail => {
            return skip(
                deps,
                inst,
                &format!("B 腿所需保证金 {margin_b:.2}，可用 {avail:.2}"),
            );
        }
        _ => {}
    }
    let dir_label = if ia.side == "sell" {
        "卖A买B"
    } else {
        "买A卖B"
    };
    // Ensure per-leg leverage is configured on the exchange before opening.
    tokio::join!(
        execution::ensure_leverage(
            &deps.exec,
            &inst.leg_a.account_id,
            &inst.leg_a.symbol,
            inst.params.leverage_a.round().max(1.0) as u32,
        ),
        execution::ensure_leverage(
            &deps.exec,
            &inst.leg_b.account_id,
            &inst.leg_b.symbol,
            inst.params.leverage_b.round().max(1.0) as u32,
        ),
    );
    // (c) both legs concurrently: the order of the two sends is not
    // guaranteed, and must not matter.
    let (ra, rb) = tokio::join!(
        execution::place_order(&deps.exec, to_exec_intent(&inst.leg_a, ia, &origin, false)),
        execution::place_order(&deps.exec, to_exec_intent(&inst.leg_b, ib, &origin, false)),
    );
    for (leg, r) in [(&inst.leg_a, &ra), (&inst.leg_b, &rb)] {
        if let Ok(info) = r {
            if matches!(
                info.status,
                crate::core::types::OrderStatus::Open
                    | crate::core::types::OrderStatus::Filled
                    | crate::core::types::OrderStatus::PartiallyFilled
            ) {
                note_success(deps, &leg.exchange_id, now);
            }
        }
    }
    let fill_a = filled_of(&ra);
    let fill_b = filled_of(&rb);
    if let (Err(ea), Err(eb)) = (&ra, &rb) {
        let err_msg = format!("下单失败：A {ea} / B {eb}");
        {
            let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
            let entry = stats.entry(inst.id.clone()).or_default();
            entry.last_error = Some(err_msg.clone());
        }
        log(deps, "error", format!("策略 {} {err_msg}", inst.id));
        record_strategy_outcome(deps, inst, false, &err_msg);
        return;
    }
    if ra.is_err() || rb.is_err() {
        let err_msg = format!(
            "单腿下单失败：A={:?} / B={:?}",
            ra.as_ref().err(),
            rb.as_ref().err()
        );
        record_strategy_outcome(deps, inst, false, &err_msg);
    } else {
        record_strategy_outcome(deps, inst, true, "");
    }
    if fill_a > 0.0 || fill_b > 0.0 {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.entry(inst.id.clone()).or_default().last_trade_ts = Some(book_a.ts.max(book_b.ts));
    }
    if inst.mode == "auto" && (fill_a > 0.0 || fill_b > 0.0) {
        let _ = update_active_symbol(
            &deps.db,
            &inst.id,
            inst.active_symbol.clone(),
            Some(inst.leg_a.symbol.clone()),
            Some(inst.leg_b.symbol.clone()),
        );
        invalidate_strategy_cache(&deps.db);
    }
    let (prem_sell, prem_buy) = spread::premiums(&snap_a, &snap_b);
    let prem = if ia.side == "sell" {
        prem_sell
    } else {
        prem_buy
    }
    .unwrap_or(0.0);
    log(
        deps,
        "info",
        format!(
            "策略 {} 下单：{dir_label} {} @ A {} / B {}，溢价 {prem:.1} bps，{origin}",
            inst.id, ia.quantity, ia.price, ib.price
        ),
    );
    // (d) first-order check first: never balance (or trust) an order
    // that landed on the wrong coin.
    let mut coin_bad = false;
    for (leg, r) in [(&inst.leg_a, &ra), (&inst.leg_b, &rb)] {
        let Ok(info) = r else { continue };
        if let Err(e) = verify_coin(deps, leg, info).await {
            coin_bad = true;
            if let Some(adapter) = deps.exec.sync.adapter(&leg.account_id) {
                let _ = adapter
                    .cancel_order(&leg.account_id, &info.client_order_id, &leg.symbol)
                    .await;
            }
            log(
                deps,
                "error",
                format!("策略 {} 首单校验失败（{}）：{e}", inst.id, leg.symbol),
            );
        }
    }
    if coin_bad {
        disable_instance(deps, inst, "首单校验失败，订单 coin 与腿品种不符");
        return;
    }
    // Balance the fills: the leg that filled more is flattened down
    // to the matched quantity with an aggressive reduce-only IOC off
    // the latest live book.
    let matched = fill_a.min(fill_b);
    let legs: [(&LegRef, &SpreadIntent, f64, &MarketSpec); 2] = [
        (&inst.leg_a, ia, fill_a - matched, &spec_a),
        (&inst.leg_b, ib, fill_b - matched, &spec_b),
    ];
    for (leg, intent, excess, spec) in legs {
        if excess <= 0.0 {
            continue;
        }
        if excess < spec.step_size {
            log(
                deps,
                "info",
                format!("策略 {} 未匹配余量 {excess} 小于一步长，暂不补平", inst.id),
            );
            continue;
        }
        match rescue::rescue_orphan_with_base(
            &deps.exec,
            leg,
            &intent.side,
            excess,
            intent.price,
            &origin,
            inst.params.hedge_slippage_bps,
        )
        .await
        {
            Ok(info) => {
                log(
                    deps,
                    "info",
                    format!(
                        "策略 {} 补平：{} {} x {excess} @ {}",
                        inst.id,
                        leg.symbol,
                        info.side,
                        info.price.unwrap_or(0.0)
                    ),
                );
            }
            Err(e) => {
                disable_instance(deps, inst, &format!("补平失败：{e}"));
                return;
            }
        }
    }
    // Phase 4: record completed round in `strategy_records` when closing,
    // or track open round when opening from flat.
    if matched > 0.0 {
        let px_a = ra
            .as_ref()
            .ok()
            .and_then(|i| i.average_fill_price.or(i.price))
            .unwrap_or(ia.price);
        let px_b = rb
            .as_ref()
            .ok()
            .and_then(|i| i.average_fill_price.or(i.price))
            .unwrap_or(ib.price);
        let closing = !is_flat(net, spec_a.step_size)
            && ((net > 0.0 && ia.side == "sell") || (net < 0.0 && ia.side == "buy"));
        if is_flat(net, spec_a.step_size) {
            record_round_open(deps, inst, &ia.side, matched, px_a, px_b, now);
        } else if closing {
            record_round_close(deps, inst, px_a, px_b, "signal_close", now);
        }
        if !closing {
            let new_abs_qty = if is_flat(net, spec_a.step_size) {
                matched
            } else {
                net.abs() + matched
            };
            top_up_isolated_legs_after_open(
                deps,
                inst,
                &ia.side,
                &ib.side,
                new_abs_qty,
                px_a,
                px_b,
            )
            .await;
        }
    }
    // (3.1.2) protection: an opening fire (net was flat) that
    // matched on both legs gets a TP/SL pair per leg, from each leg's
    // average fill price. A closing fire gets none — its position is
    // going away. A leg without an average fill price is skipped.
    let mut protection_ok = true;
    if matched > 0.0 && net.abs() < spec_a.step_size {
        for (leg, intent, r, spec) in [
            (&inst.leg_a, ia, &ra, &spec_a),
            (&inst.leg_b, ib, &rb, &spec_b),
        ] {
            let Some(fill_px) = r.as_ref().ok().and_then(|i| i.average_fill_price) else {
                log(
                    deps,
                    "info",
                    format!("策略 {} {} 腿无成交价，跳过保护单", inst.id, leg.symbol),
                );
                continue;
            };
            if !place_protection(
                deps,
                inst,
                leg,
                spec,
                fill_px,
                matched,
                intent.side == "buy",
                &origin,
            )
            .await
            {
                protection_ok = false;
            }
        }
    }
    // A clean signal round clears a stale last error — but not when
    // protection just failed: that error is current, not stale.
    if protection_ok {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = stats.get_mut(&inst.id) {
            entry.last_error = None;
        }
    }
}

/// Instant spread (kind "spread_instant"): leg_a is the maker leg,
/// leg_b the market leg. A signal fires when the net-of-fees edge
/// exceeds `enter_bps`; the maker executor then posts on the maker
/// leg and IOC-hedges on the market leg. A rejected maker order or
/// a no-fill cancel abandons the signal — never a market order.
/// The net-exposure check runs every round: |maker + market| over
/// 2 × size_base disables the instance.
async fn run_instant_instance(deps: &RunnerDeps, inst: &StrategyInstance, now: i64) {
    let Some(p) = inst.instant_params.as_ref() else {
        return;
    };
    {
        let mut active = deps
            .active_instant
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !active.insert(inst.id.clone()) {
            return;
        }
    }
    let _guard = ActiveInstantGuard {
        set: deps.active_instant.clone(),
        id: inst.id.clone(),
    };
    let last_trade_ts = deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&inst.id)
        .and_then(|s| s.last_trade_ts);
    let cooldown_sec = if p.cooldown_sec > 0.0 {
        p.cooldown_sec
    } else {
        inst.params.cooldown_sec
    };
    if cooldown_sec > 0.0 {
        if let Some(lt) = last_trade_ts {
            if now - lt < (cooldown_sec * 1000.0) as i64 {
                return skip(deps, inst, "策略冷却中");
            }
        }
    }
    let guard::ReadyContext {
        book_a,
        book_b,
        live_a,
        live_b,
        spec_a,
        spec_b: _,
    } = match guard::check_ready(&deps.exec, inst, now, last_trade_ts) {
        ReadyResult::Skip(reason) => return skip(deps, inst, &reason),
        ReadyResult::RecordOnly { book_a, book_b } => {
            let pair_key = premium::pair_key(&inst.leg_a, &inst.leg_b);
            let mut rec = deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(e) = rec.sample(&deps.db, &pair_key, &book_a, &book_b, now) {
                log(deps, "error", format!("溢价采样失败：{e}"));
            }
            return;
        }
        ReadyResult::Ready(ctx) => ctx,
    };
    let snap_a = BookSnapshot::from_order_book(&book_a);
    let snap_b = BookSnapshot::from_order_book(&book_b);
    let ref_px = snap_a
        .best_bid()
        .or_else(|| snap_a.best_ask())
        .unwrap_or(0.0);
    let size_base = if p.size_base > 0.0 {
        p.size_base
    } else if ref_px > 0.0 && inst.params.leverage_a > 0.0 && spec_a.step_size > 0.0 {
        let raw = inst.params.margin_per_leg_usd * inst.params.leverage_a / ref_px;
        (raw / spec_a.step_size).floor() * spec_a.step_size
    } else {
        0.0
    };
    if size_base <= 0.0 {
        return skip(deps, inst, "计算下单数量为 0，请增大保证金或单次数量");
    }
    let max_position_base = if p.max_position_base > 0.0 {
        p.max_position_base
    } else {
        inst.params.pairs * size_base
    };
    // (9) Net exposure: a residual over 2 × size_base disables.
    let net = net_qty(&live_a, &inst.leg_a.symbol) + net_qty(&live_b, &inst.leg_b.symbol);
    if net.abs() > 2.0 * size_base {
        return disable_instance(
            deps,
            inst,
            &format!("净敞口超限：{net}（上限 {}）", 2.0 * size_base),
        );
    }
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.entry(inst.id.clone()).or_default().last_eval_ms = Some(now);
    }
    let Some((dir, maker_price)) =
        instant::evaluate_with_size(&snap_a, &snap_b, spec_a.tick_size, p, size_base)
    else {
        return;
    };
    let is_long = dir == InstantDir::Long;
    // (6) Position gate on the maker leg.
    let pos_a = net_qty(&live_a, &inst.leg_a.symbol);
    if is_long && pos_a >= max_position_base {
        return skip(deps, inst, "挂单腿仓位已达上限");
    }
    if !is_long && pos_a <= -max_position_base {
        return skip(deps, inst, "挂单腿仓位已达上限");
    }
    // (16) Pairs cap: the maker leg holds at most `pairs` units of
    // size_base in one direction.
    let pairs_cap = inst.params.pairs * size_base;
    if is_long && pos_a >= pairs_cap {
        return skip(deps, inst, "挂单腿已达配对上限");
    }
    if !is_long && pos_a <= -pairs_cap {
        return skip(deps, inst, "挂单腿已达配对上限");
    }
    // (17) Margin check for both legs (maker price is known; the
    // hedge leg is estimated at its current best price). Never
    // silently shrink the order. Unknown available margin is
    // "无法获取", never a 0; a known-but-short margin is
    // "所需 …，可用 …".
    if inst.params.leverage_a <= 0.0 || inst.params.leverage_b <= 0.0 {
        return skip(deps, inst, "杠杆配置无效");
    }
    let maker_margin = size_base * maker_price / inst.params.leverage_a;
    match live_a.available_usd {
        None => {
            return skip(deps, inst, "无法获取挂单腿可用保证金，请确认账户已连接");
        }
        Some(avail) if maker_margin > avail => {
            return skip(
                deps,
                inst,
                &format!("挂单腿所需保证金 {maker_margin:.2}，可用 {avail:.2}"),
            );
        }
        _ => {}
    }
    let hedge_price = if is_long {
        snap_b.best_bid().unwrap_or(maker_price)
    } else {
        snap_b.best_ask().unwrap_or(maker_price)
    };
    let hedge_margin = size_base * hedge_price / inst.params.leverage_b;
    match live_b.available_usd {
        None => {
            return skip(deps, inst, "无法获取市价腿可用保证金，请确认账户已连接");
        }
        Some(avail) if hedge_margin > avail => {
            return skip(
                deps,
                inst,
                &format!("市价腿所需保证金 {hedge_margin:.2}，可用 {avail:.2}"),
            );
        }
        _ => {}
    }
    tokio::join!(
        execution::ensure_leverage(
            &deps.exec,
            &inst.leg_a.account_id,
            &inst.leg_a.symbol,
            inst.params.leverage_a.round().max(1.0) as u32,
        ),
        execution::ensure_leverage(
            &deps.exec,
            &inst.leg_b.account_id,
            &inst.leg_b.symbol,
            inst.params.leverage_b.round().max(1.0) as u32,
        ),
    );
    let qty = if is_long { size_base } else { -size_base };
    let origin = format!("strategy:{}", inst.id);
    let hedge_prot_bps = if p.hedge_slippage_bps > 0.0 {
        p.hedge_slippage_bps
    } else {
        p.slippage_bps
    };
    let outcome = maker::place_maker_then_hedge(
        &deps.exec,
        MakerHedgeParams {
            maker: inst.leg_a.clone(),
            hedge: inst.leg_b.clone(),
            qty: to_decimal(qty),
            maker_price: to_decimal(maker_price),
            hedge_protection_bps: hedge_prot_bps,
            fill_timeout: Duration::from_millis(p.fill_timeout_ms as u64),
        },
        &origin,
    )
    .await;
    match outcome {
        MakerHedgeOutcome::FilledAndHedged { maker_filled, .. }
        | MakerHedgeOutcome::CanceledPartial { maker_filled, .. } => {
            clear_skip(deps, inst);
            record_strategy_outcome(deps, inst, true, "");
            {
                let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                stats.entry(inst.id.clone()).or_default().last_trade_ts =
                    Some(book_a.ts.max(book_b.ts));
            }
            use rust_decimal::prelude::ToPrimitive;
            let filled_f = maker_filled.to_f64().unwrap_or(0.0);
            if filled_f > 0.0 {
                let side_a = if is_long { "buy" } else { "sell" };
                let closing = !is_flat(pos_a, spec_a.step_size)
                    && ((pos_a > 0.0 && !is_long) || (pos_a < 0.0 && is_long));
                if is_flat(pos_a, spec_a.step_size) {
                    record_round_open(deps, inst, side_a, filled_f, maker_price, hedge_price, now);
                } else if closing {
                    record_round_close(
                        deps,
                        inst,
                        maker_price,
                        hedge_price,
                        "instant_close",
                        now,
                    );
                }
                if !closing {
                    let side_b = if is_long { "sell" } else { "buy" };
                    let new_abs_qty = if is_flat(pos_a, spec_a.step_size) {
                        filled_f
                    } else {
                        pos_a.abs() + filled_f
                    };
                    top_up_isolated_legs_after_open(
                        deps,
                        inst,
                        side_a,
                        side_b,
                        new_abs_qty,
                        maker_price,
                        hedge_price,
                    )
                    .await;
                }
            }
            if inst.mode == "auto" {
                let _ = update_active_symbol(
                    &deps.db,
                    &inst.id,
                    inst.active_symbol.clone(),
                    Some(inst.leg_a.symbol.clone()),
                    Some(inst.leg_b.symbol.clone()),
                );
                invalidate_strategy_cache(&deps.db);
            }
            let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = stats.get_mut(&inst.id) {
                entry.last_error = None;
            }
        }
        // (8) Rejected maker / no-fill cancel: abandon the signal,
        // never downgrade to market. `skip` logs once per reason.
        MakerHedgeOutcome::CanceledNoFill => {
            skip(deps, inst, "挂单未成交，已放弃本轮信号");
        }
        MakerHedgeOutcome::Failed {
            stage: maker::Stage::Hedge | maker::Stage::ReduceOnly,
            err,
        } => {
            disable_instance(deps, inst, &format!("执行失败：{err}"));
        }
        MakerHedgeOutcome::Failed { stage: _, err } => {
            skip(deps, inst, &format!("执行失败：{err}"));
            record_strategy_outcome(deps, inst, false, &err);
        }
    }
}

/// Manually flatten both legs of a strategy instance via the escalating
/// IOC rescue ladder (`reduce_only = true`), clearing any auto-mode lock
/// and saving a `StrategyRecord` with `close_reason = "manual_strategy_close"`.
pub async fn close_strategy_positions_core(
    exec: &ExecDeps,
    db: &DataEngine,
    strategy_id: &str,
) -> Result<String, String> {
    let list = load_strategies(db)?;
    let inst = list
        .into_iter()
        .find(|s| s.id == strategy_id)
        .ok_or_else(|| format!("策略不存在：{strategy_id}"))?;

    let leg_a = &inst.leg_a;
    let leg_b = &inst.leg_b;
    let base_slip = if inst.kind == "spread_instant" {
        inst.instant_params
            .as_ref()
            .map(|p| {
                if p.hedge_slippage_bps > 0.0 {
                    p.hedge_slippage_bps
                } else {
                    p.slippage_bps
                }
            })
            .unwrap_or(inst.params.hedge_slippage_bps)
    } else {
        inst.params.hedge_slippage_bps
    };

    let live_a = live_of(exec, &leg_a.account_id);
    let live_b = live_of(exec, &leg_b.account_id);
    let step_a = spec_for(exec, leg_a).map(|s| s.step_size).unwrap_or(0.0);
    let step_b = spec_for(exec, leg_b).map(|s| s.step_size).unwrap_or(0.0);

    let net_a = live_a
        .as_ref()
        .map(|l| net_qty(l, &leg_a.symbol))
        .unwrap_or(0.0);
    let net_b = live_b
        .as_ref()
        .map(|l| net_qty(l, &leg_b.symbol))
        .unwrap_or(0.0);

    let open_a = !is_flat(net_a, step_a);
    let open_b = !is_flat(net_b, step_b);
    if !open_a && !open_b {
        if inst.mode == "auto" && inst.active_symbol.is_some() {
            let _ = update_active_symbol(db, strategy_id, None, None, None);
            invalidate_strategy_cache(db);
        }
        return Ok("当前无持仓需要平仓".to_string());
    }

    let mark_and_pnl = |live: &Option<crate::core::types::AccountLive>, sym: &str| -> (f64, f64) {
        live.as_ref()
            .and_then(|l| l.positions.iter().find(|p| p.symbol == sym))
            .map(|p| (p.mark_price, p.unrealized_pnl))
            .unwrap_or((0.0, 0.0))
    };
    let (mark_a, upnl_a) = mark_and_pnl(&live_a, &leg_a.symbol);
    let (mark_b, upnl_b) = mark_and_pnl(&live_b, &leg_b.symbol);
    let origin = format!("strategy:{strategy_id}");

    let fut_a = async {
        if open_a {
            let side = if net_a > 0.0 { "buy" } else { "sell" };
            Some(
                rescue::rescue_orphan_with_base(
                    exec,
                    leg_a,
                    side,
                    net_a.abs(),
                    mark_a,
                    &origin,
                    base_slip,
                )
                .await,
            )
        } else {
            None
        }
    };
    let fut_b = async {
        if open_b {
            let side = if net_b > 0.0 { "buy" } else { "sell" };
            Some(
                rescue::rescue_orphan_with_base(
                    exec,
                    leg_b,
                    side,
                    net_b.abs(),
                    mark_b,
                    &origin,
                    base_slip,
                )
                .await,
            )
        } else {
            None
        }
    };
    let (ra, rb) = tokio::join!(fut_a, fut_b);

    let mut closed_legs = 0usize;
    let mut errors: Vec<String> = Vec::new();
    let mut notional_usd = 0.0_f64;
    let mut fee_usd = 0.0_f64;
    let mut realized_pnl = 0.0_f64;

    if let Some(res) = ra {
        match res {
            Ok(info) => {
                closed_legs += 1;
                let px = info.average_fill_price.or(info.price).unwrap_or(mark_a);
                let qty = if info.filled_quantity > 0.0 {
                    info.filled_quantity
                } else {
                    net_a.abs()
                };
                notional_usd += qty * px;
                fee_usd += qty * px * (inst.params.effective_fee_a() / 10_000.0);
                realized_pnl += upnl_a;
            }
            Err(e) => errors.push(format!("A 腿（{}）平仓失败：{e}", leg_a.symbol)),
        }
    }
    if let Some(res) = rb {
        match res {
            Ok(info) => {
                closed_legs += 1;
                let px = info.average_fill_price.or(info.price).unwrap_or(mark_b);
                let qty = if info.filled_quantity > 0.0 {
                    info.filled_quantity
                } else {
                    net_b.abs()
                };
                notional_usd += qty * px;
                fee_usd += qty * px * (inst.params.effective_fee_b() / 10_000.0);
                realized_pnl += upnl_b;
            }
            Err(e) => errors.push(format!("B 腿（{}）平仓失败：{e}", leg_b.symbol)),
        }
    }

    if inst.mode == "auto" && errors.is_empty() && inst.active_symbol.is_some() {
        let _ = update_active_symbol(db, strategy_id, None, None, None);
        invalidate_strategy_cache(db);
    }

    if closed_legs > 0 {
        let now = now_ms();
        let net_pnl_usd = realized_pnl - fee_usd;
        let return_pct = if notional_usd > 0.0 {
            net_pnl_usd / notional_usd * 100.0
        } else {
            0.0
        };
        let symbol = inst
            .active_symbol
            .clone()
            .unwrap_or_else(|| leg_a.symbol.clone());
        let rec = StrategyRecord {
            id: uuid::Uuid::new_v4().to_string(),
            strategy_id: inst.id.clone(),
            strategy_kind: inst.kind.clone(),
            symbol,
            exchange_a: leg_a.exchange_id.clone(),
            exchange_b: leg_b.exchange_id.clone(),
            opened_at: inst.created_at.min(now),
            closed_at: now,
            notional_usd,
            fee_usd,
            net_pnl_usd,
            return_pct,
            close_reason: "manual_strategy_close".to_string(),
        };
        let _ = db.save_strategy_record(&rec);
    }

    if !errors.is_empty() {
        let msg = errors.join("；");
        exec.bus.log(
            "error",
            "strategy",
            format!("策略 {strategy_id} 手动平仓部分/全部失败：{msg}"),
        );
        return Err(msg);
    }

    let summary = format!("已平仓 {closed_legs} 条腿");
    exec.bus.log(
        "info",
        "strategy",
        format!("策略 {strategy_id} 手动平仓完成：{summary}"),
    );
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::{LivePosition, OrderBook, OrderStatus};
    use crate::data_engine::realtime::RealtimeEngine;
    use crate::strategy::testkit::{self, FakeStrategyAdapter};

    fn book(
        exchange_id: &str,
        symbol: &str,
        bids: &[(f64, f64)],
        asks: &[(f64, f64)],
        ts: i64,
    ) -> OrderBook {
        testkit::order_book(exchange_id, symbol, bids, asks, ts)
    }

    /// Full runner harness: temp db with accounts + catalog rows,
    /// fake adapters on both legs, live states, and injected books
    /// with a wide (firing) spread. Returns the deps, the instance
    /// id, and the two fakes (for assertions).
    struct Harness {
        deps: RunnerDeps,
        inst_id: String,
        fake_a: std::sync::Arc<FakeStrategyAdapter>,
        fake_b: std::sync::Arc<FakeStrategyAdapter>,
        streams: Arc<RealtimeEngine>,
    }

    async fn harness(now: i64) -> Harness {
        let env = testkit::pair_env(now, testkit::input());
        // Wide books: A bid 91000 / B ask 90000 → fires.
        for b in [
            book("hyperliquid", "BTC", &[(91000.0, 1.0)], &[(91010.0, 1.0)], now),
            book("entropy", "io:BTC", &[(89990.0, 1.0)], &[(90000.0, 1.0)], now),
        ] {
            env.exec
                .streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        let streams = env.exec.streams.clone();
        let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));
        Harness {
            deps,
            inst_id: env.instance.id,
            fake_a: env.fake_a,
            fake_b: env.fake_b,
            streams,
        }
    }

    /// Flip every still-open strategy order of one instance to a
    /// terminal status, as the exchange would after a fill / cancel.
    fn set_strategy_orders_status(deps: &RunnerDeps, inst_id: &str, status: OrderStatus) {
        let origin = format!("strategy:{inst_id}");
        for mut o in deps.exec.orders.list() {
            if o.origin == origin && !o.status.is_terminal() {
                o.status = status;
                deps.exec.orders.apply_query(&o);
            }
        }
    }

    /// Flip non-terminal strategy orders to Unresolved and backdate
    /// their update time by `age_ms` (D7: controls the gate's age cap).
    fn set_strategy_orders_unresolved_aged(deps: &RunnerDeps, inst_id: &str, age_ms: i64) {
        let origin = format!("strategy:{inst_id}");
        for mut o in deps.exec.orders.list() {
            if o.origin == origin && !o.status.is_terminal() {
                o.status = OrderStatus::Unresolved;
                o.updated_at -= age_ms;
                deps.exec.orders.apply_query(&o);
            }
        }
    }

    fn placed_accounts(fake: &FakeStrategyAdapter) -> Vec<String> {
        fake.placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|r| r.account_id.clone())
            .collect()
    }

    #[tokio::test]
    async fn both_legs_placed_concurrently_with_strategy_origin() {
        let now = now_ms();
        let h = harness(now).await;
        run_round(&h.deps, now).await;
        // Both legs were placed (join: no guaranteed order).
        assert_eq!(placed_accounts(&h.fake_a), vec!["acc-a"]);
        assert_eq!(placed_accounts(&h.fake_b), vec!["acc-b"]);
        // The stored records carry the strategy origin.
        let records = h.deps.exec.orders.list();
        assert_eq!(records.len(), 2);
        assert!(records
            .iter()
            .all(|o| o.origin == format!("strategy:{}", h.inst_id)));
        // Opposite sides, same quantity.
        let a = records.iter().find(|o| o.account_id == "acc-a").unwrap();
        let b = records.iter().find(|o| o.account_id == "acc-b").unwrap();
        assert_eq!(a.side, "sell");
        assert_eq!(b.side, "buy");
        assert!((a.quantity - b.quantity).abs() < 1e-12);
        // No reduce-only orders, no cancels, instance stays enabled.
        assert!(h
            .fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .all(|r| !r.reduce_only));
        assert!(
            crate::strategy::load_strategies(&h.deps.db)
                .unwrap()
                .into_iter()
                .next()
                .unwrap()
                .enabled
        );
    }

    #[tokio::test]
    async fn second_leg_failure_flattens_the_first_with_reduce_only() {
        let now = now_ms();
        let h = harness(now).await;
        // Leg B rejects; leg A fills in full.
        h.fake_b
            .fail_accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-b".to_string());
        h.fake_a
            .fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-a".to_string(), 1.0);
        run_round(&h.deps, now).await;
        // Leg A placed twice: the spread sell, then a reduce-only buy
        // for the same quantity.
        let placed = h
            .fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(placed.len(), 2);
        assert_eq!(placed[0].side, "sell");
        assert!(!placed[0].reduce_only);
        assert_eq!(placed[1].side, "buy");
        assert!(placed[1].reduce_only);
        assert!((placed[1].quantity - placed[0].quantity).abs() < 1e-12);
        // Leg B placed once and failed; the instance stays enabled
        // (the flatten succeeded).
        assert_eq!(placed_accounts(&h.fake_b), vec!["acc-b"]);
        assert!(
            crate::strategy::load_strategies(&h.deps.db)
                .unwrap()
                .into_iter()
                .next()
                .unwrap()
                .enabled
        );
    }

    #[tokio::test]
    async fn coin_mismatch_cancels_and_disables() {
        let now = now_ms();
        let h = harness(now).await;
        // Leg A's open-orders read reports the wrong coin.
        h.fake_a
            .wrong_coin_accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-a".to_string());
        run_round(&h.deps, now).await;
        // The mismatched order was canceled by cloid.
        let cancels = h
            .fake_a
            .cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(cancels.len(), 1);
        assert!(cancels[0].0.starts_with("0x"));
        assert_eq!(cancels[0].1, "BTC");
        // The instance is disabled and the error is recorded.
        let inst = crate::strategy::load_strategies(&h.deps.db)
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        assert!(!inst.enabled);
        let stats = h.deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let st = stats.get(&h.inst_id).unwrap();
        assert!(st.last_error.as_deref().unwrap().contains("首单校验失败"));
    }

    #[tokio::test]
    async fn stale_book_skips_the_round_without_placing() {
        let now = now_ms();
        let h = harness(now).await;
        // Re-inject leg B's book 6s old: stale.
        let old = book(
            "entropy",
            "io:BTC",
            &[(89990.0, 1.0)],
            &[(90000.0, 1.0)],
            now - 6_000,
        );
        h.streams
            .inject_book(&("entropy".to_string(), "io:BTC".to_string()), old);
        run_round(&h.deps, now).await;
        assert!(placed_accounts(&h.fake_a).is_empty());
        assert!(placed_accounts(&h.fake_b).is_empty());
        // A second identical skip logs nothing new (same reason);
        // the run is still a skip, not a placement.
        run_round(&h.deps, now).await;
        assert!(placed_accounts(&h.fake_a).is_empty());
    }

    #[tokio::test]
    async fn record_only_samples_without_placing() {
        let now = now_ms();
        let h = harness(now).await;
        // Flip the saved instance to record-only via a re-save.
        let mut input = testkit::input();
        input.id = Some(h.inst_id.clone());
        input.record_only = true;
        crate::strategy::save_strategy(&h.deps.db, &h.deps.exec.sync, input)
            .expect("save record-only");
        invalidate_strategy_cache(&h.deps.db);
        // The harness books are wide enough to fire — a normal
        // instance would place on both legs.
        run_round(&h.deps, now).await;
        assert!(placed_accounts(&h.fake_a).is_empty());
        assert!(placed_accounts(&h.fake_b).is_empty());
        // The recorder sampled once for the pair.
        let pair = crate::strategy::premium::pair_key(
            &LegRef {
                account_id: "acc-a".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
            },
            &LegRef {
                account_id: "acc-b".to_string(),
                exchange_id: "entropy".to_string(),
                symbol: "io:BTC".to_string(),
            },
        );
        let rec = h.deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(rec.samples_for(&pair), 1);
    }

    #[tokio::test]
    async fn partial_fill_balances_only_the_excess() {
        let now = now_ms();
        let h = harness(now).await;
        // A fills fully, B fills half: B's excess is zero, A's
        // excess is half the quantity → one reduce-only buy on A.
        h.fake_a
            .fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-a".to_string(), 1.0);
        h.fake_b
            .fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-b".to_string(), 0.5);
        run_round(&h.deps, now).await;
        let placed_a = h
            .fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(placed_a.len(), 2);
        assert!(placed_a[1].reduce_only);
        // The reduce quantity is half the spread quantity, aligned
        // down to the leg step (0.055 / 2 = 0.0275 → 0.027).
        assert!((placed_a[1].quantity - 0.027).abs() < 1e-12);
        // B placed once, no reduce on B.
        assert_eq!(
            h.fake_b
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn inflight_order_blocks_the_next_fire() {
        let now = now_ms();
        let h = harness(now).await;
        // Orders rest Open (fraction 0): round 1 fires, round 2 must not.
        run_round(&h.deps, now).await;
        assert_eq!(
            h.fake_a
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1
        );
        run_round(&h.deps, now).await;
        assert_eq!(
            h.fake_a
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1,
            "a resting strategy order must block the next fire"
        );
        assert_eq!(
            h.fake_b
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1
        );
        // The skip is logged (deduped by skip()).
        let skip = h
            .deps
            .stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&h.inst_id)
            .and_then(|s| s.last_skip.clone());
        assert!(skip.map(|s| s.contains("在途")).unwrap_or(false));
    }

    #[tokio::test]
    async fn filled_or_canceled_order_unblocks_firing() {
        let now = now_ms();
        let h = harness(now).await;
        run_round(&h.deps, now).await;
        assert_eq!(
            h.fake_a
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1
        );
        // Filled is terminal: the gate must clear.
        set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Filled);
        run_round(&h.deps, now).await;
        assert_eq!(
            h.fake_a
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            2,
            "Filled must unblock the next fire"
        );
        // ... and Canceled too.
        set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Canceled);
        run_round(&h.deps, now).await;
        assert_eq!(
            h.fake_a
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            3,
            "Canceled must unblock the next fire"
        );
    }

    /// Re-save the harness instance with TP/SL bps set.
    fn set_protection(deps: &RunnerDeps, inst_id: &str, tp_bps: f64, sl_bps: f64) {
        let mut input = testkit::input();
        input.id = Some(inst_id.to_string());
        input.params.tp_bps = tp_bps;
        input.params.sl_bps = sl_bps;
        crate::strategy::save_strategy(&deps.db, &deps.exec.sync, input).expect("save with tp/sl");
        invalidate_strategy_cache(&deps.db);
    }

    fn fill_both(h: &Harness) {
        for (fake, acc) in [(&h.fake_a, "acc-a"), (&h.fake_b, "acc-b")] {
            fake.fill_fraction
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(acc.to_string(), 1.0);
        }
    }

    fn placed(fake: &FakeStrategyAdapter) -> Vec<crate::core::types::OrderRequest> {
        fake.placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    #[tokio::test]
    async fn protection_placed_after_matched_opening_fill() {
        let now = now_ms();
        let h = harness(now).await;
        set_protection(&h.deps, &h.inst_id, 100.0, 200.0);
        fill_both(&h);
        run_round(&h.deps, now).await;
        // A fires sell (short) @ 90982, B fires buy (long) @ 90018;
        // each leg then gets a TP + SL pair, reduce-only, trigger,
        // market after trigger, origin strategy:<id>.
        let placed_a = placed(&h.fake_a);
        assert_eq!(placed_a.len(), 3, "entry + TP + SL on A");
        assert_eq!(placed_a[0].side, "sell");
        assert!(placed_a[0].trigger_px.is_none());
        for (req, tpsl, want_trigger, want_px) in [
            (&placed_a[1], "tp", 90071.0, 90071.0),
            // SL p is the D8 buffer: trigger 92800 x 1.03 -> 95584 (A sold IOC @ 90981).
            (&placed_a[2], "sl", 92800.0, 95584.0),
        ] {
            assert_eq!(req.order_type, "trigger", "{tpsl}");
            assert!(req.reduce_only, "{tpsl} must be reduce-only");
            assert_eq!(req.is_market, Some(true), "{tpsl}");
            assert_eq!(req.tpsl.as_deref(), Some(tpsl));
            assert_eq!(req.side, "buy", "protection closes the short");
            assert_eq!(req.trigger_px, Some(want_trigger), "{tpsl} trigger");
            assert_eq!(req.price, Some(want_px), "{tpsl} limit price");
            // Entry qty is the two-leg cap min(5000/91000, 5000/90000)
            // step-aligned: 0.054.
            assert!((req.quantity - 0.054).abs() < 1e-12, "matched qty");
        }
        let placed_b = placed(&h.fake_b);
        assert_eq!(placed_b.len(), 3, "entry + TP + SL on B");
        assert_eq!(placed_b[0].side, "buy");
        for (req, tpsl, want_trigger, want_px) in [
            (&placed_b[1], "tp", 90919.0, 90919.0),
            // SL p is the D8 buffer: trigger 88218 x 0.97 -> 85572.
            (&placed_b[2], "sl", 88218.0, 85572.0),
        ] {
            assert_eq!(req.order_type, "trigger", "{tpsl}");
            assert!(req.reduce_only, "{tpsl} must be reduce-only");
            assert_eq!(req.tpsl.as_deref(), Some(tpsl));
            assert_eq!(req.side, "sell", "protection closes the long");
            assert_eq!(req.trigger_px, Some(want_trigger), "{tpsl} trigger");
            assert_eq!(req.price, Some(want_px), "{tpsl} limit price");
        }
    }

    #[tokio::test]
    async fn protection_orders_do_not_block_the_next_fire() {
        let now = now_ms();
        let h = harness(now).await;
        set_protection(&h.deps, &h.inst_id, 100.0, 200.0);
        fill_both(&h);
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 3);
        // Flip the books so the spread now favours BuyA: the open
        // short-A position may only close, and the close must fire
        // even though the protection orders are still resting.
        for b in [
            book(
                "hyperliquid",
                "BTC",
                &[(89990.0, 1.0)],
                &[(90000.0, 1.0)],
                now + 1,
            ),
            book(
                "entropy",
                "io:BTC",
                &[(91000.0, 1.0)],
                &[(91010.0, 1.0)],
                now + 1,
            ),
        ] {
            h.streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        run_round(&h.deps, now + 1).await;
        let placed_a = placed(&h.fake_a);
        assert_eq!(placed_a.len(), 4, "the close fires past resting protection");
        assert_eq!(placed_a[3].side, "buy", "the close buys back the short A");
        assert_eq!(placed_a[3].order_type, "ioc", "the close is IOC too");
        // No new protection: a closing fire gets none.
        assert_eq!(placed(&h.fake_b).len(), 4);
        assert!(
            placed(&h.fake_a)
                .iter()
                .filter(|r| r.trigger_px.is_some())
                .count()
                == 2,
            "still only the round-1 TP/SL pair"
        );
    }

    #[tokio::test]
    async fn entry_orders_are_ioc() {
        let now = now_ms();
        let h = harness(now).await;
        run_round(&h.deps, now).await;
        // Both entry legs are IOC; the prices are unchanged (the
        // protection-bps worst acceptable price).
        let placed_a = placed(&h.fake_a);
        let placed_b = placed(&h.fake_b);
        assert_eq!(placed_a.len(), 1);
        assert_eq!(placed_b.len(), 1);
        assert_eq!(placed_a[0].order_type, "ioc");
        assert_eq!(placed_b[0].order_type, "ioc");
        assert_eq!(placed_a[0].price, Some(90981.0));
        assert_eq!(placed_b[0].price, Some(90018.0));
    }

    #[tokio::test]
    async fn partial_fill_still_matches_and_hedges() {
        let now = now_ms();
        let h = harness(now).await;
        set_protection(&h.deps, &h.inst_id, 100.0, 200.0);
        // Leg A fills in full, leg B half: matched is the smaller
        // fill, the A excess is hedged, protection covers matched.
        h.fake_a
            .fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-a".to_string(), 1.0);
        h.fake_b
            .fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-b".to_string(), 0.5);
        run_round(&h.deps, now).await;
        let placed_a = placed(&h.fake_a);
        let placed_b = placed(&h.fake_b);
        assert_eq!(placed_a[0].order_type, "ioc");
        assert_eq!(placed_b[0].order_type, "ioc");
        assert_eq!(placed_a.len(), 4, "entry + hedge + TP + SL on A");
        assert_eq!(placed_b.len(), 3, "entry + TP + SL on B");
        // The orphan rescue is an aggressive reduce-only IOC order.
        // Quantities are floored to the step in the pipeline, so the
        // 0.0275 excess / matched become 0.027 (0.0005 sub-step dust).
        assert_eq!(placed_a[1].order_type, "ioc");
        assert!(placed_a[1].reduce_only);
        assert_eq!(placed_a[1].side, "buy");
        assert!(
            (placed_a[1].quantity - 0.027).abs() < 1e-12,
            "hedged excess"
        );
        // Protection covers the matched 0.027 on both legs.
        for req in [&placed_a[2], &placed_a[3], &placed_b[1], &placed_b[2]] {
            assert_eq!(req.order_type, "trigger");
            assert!((req.quantity - 0.027).abs() < 1e-12, "matched qty");
        }
    }

    #[tokio::test]
    async fn no_fill_places_no_protection_and_keeps_evaluating() {
        let now = now_ms();
        let h = harness(now).await;
        set_protection(&h.deps, &h.inst_id, 100.0, 200.0);
        run_round(&h.deps, now).await;
        // Nothing filled: no protection, no hedge, instance stays enabled.
        let placed_a = placed(&h.fake_a);
        let placed_b = placed(&h.fake_b);
        assert_eq!(placed_a.len(), 1);
        assert_eq!(placed_b.len(), 1);
        assert_eq!(placed_a[0].order_type, "ioc");
        assert_eq!(placed_b[0].order_type, "ioc");
        assert!(placed_a.iter().all(|r| r.trigger_px.is_none()));
        assert!(placed_b.iter().all(|r| r.trigger_px.is_none()));
        assert!(instance_enabled(&h.deps, &h.inst_id));
        // The exchange cancels the unfilled IOC remainder; the next
        // round evaluates and fires again.
        set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Canceled);
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 2, "round 2 fires again");
        assert_eq!(placed(&h.fake_b).len(), 2);
        assert!(instance_enabled(&h.deps, &h.inst_id));
    }

    fn instance_enabled(deps: &RunnerDeps, inst_id: &str) -> bool {
        crate::strategy::load_strategies(&deps.db)
            .expect("load")
            .into_iter()
            .find(|i| i.id == inst_id)
            .expect("instance")
            .enabled
    }

    #[tokio::test]
    async fn protection_not_placed_twice_for_the_same_fill() {
        let now = now_ms();
        let h = harness(now).await;
        set_protection(&h.deps, &h.inst_id, 100.0, 200.0);
        fill_both(&h);
        let inst = load_strategies(&h.deps.db)
            .expect("load")
            .into_iter()
            .find(|i| i.id == h.inst_id)
            .expect("instance");
        let spec = spec_for(&h.deps.exec, &inst.leg_a).expect("spec");
        let origin = format!("strategy:{}", h.inst_id);
        // Same fill, twice: the second call must find the first
        // call's orders in the store and skip.
        assert!(
            place_protection(
                &h.deps,
                &inst,
                &inst.leg_a,
                &spec,
                90982.0,
                0.055,
                false,
                &origin
            )
            .await
        );
        assert_eq!(placed(&h.fake_a).len(), 2, "TP + SL placed once");
        assert!(
            place_protection(
                &h.deps,
                &inst,
                &inst.leg_a,
                &spec,
                90982.0,
                0.055,
                false,
                &origin
            )
            .await
        );
        assert_eq!(
            placed(&h.fake_a).len(),
            2,
            "the second call must not duplicate the pair"
        );
    }

    #[tokio::test]
    async fn stale_protection_cancelled_when_position_gone() {
        let now = now_ms();
        let h = harness(now).await;
        set_protection(&h.deps, &h.inst_id, 100.0, 200.0);
        fill_both(&h);
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 3);
        // Close the position (flip the books to the BuyA side) so
        // the live snapshot goes flat again.
        for b in [
            book(
                "hyperliquid",
                "BTC",
                &[(89990.0, 1.0)],
                &[(90000.0, 1.0)],
                now + 1,
            ),
            book(
                "entropy",
                "io:BTC",
                &[(91000.0, 1.0)],
                &[(91010.0, 1.0)],
                now + 1,
            ),
        ] {
            h.streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        run_round(&h.deps, now + 1).await;
        assert_eq!(placed(&h.fake_a).len(), 4, "the close fired");
        // 20s later the books are stale, but cleanup runs first and
        // cancels the now-stale protection orders (the exchange is
        // reported to do this itself; the runner does it explicitly).
        run_round(&h.deps, now + 20_000).await;
        let cancels_a = h
            .fake_a
            .cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(cancels_a.len(), 2, "both stale protection orders on A");
        let cancels_b = h
            .fake_b
            .cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(cancels_b.len(), 2, "both stale protection orders on B");
        // The cancelled ids are the protection orders' cloids, not
        // the (Filled, terminal) entries'.
        let origin = format!("strategy:{}", h.inst_id);
        let protection_cloids: Vec<String> = h
            .deps
            .exec
            .orders
            .list()
            .iter()
            .filter(|o| o.origin == origin && o.trigger_px.is_some())
            .map(|o| o.client_order_id.clone())
            .collect();
        assert_eq!(protection_cloids.len(), 4);
        for (cloid, _) in cancels_a.iter().chain(cancels_b.iter()) {
            assert!(
                protection_cloids.contains(cloid),
                "{cloid} is a protection order"
            );
        }
    }

    #[tokio::test]
    async fn fresh_unresolved_blocks_the_next_fire() {
        let now = now_ms();
        let h = harness(now).await;
        run_round(&h.deps, now).await;
        assert_eq!(placed_accounts(&h.fake_a).len(), 1);
        set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Unresolved);
        run_round(&h.deps, now).await;
        assert_eq!(
            placed_accounts(&h.fake_a).len(),
            1,
            "a fresh Unresolved must block the next fire"
        );
        // The skip names the order and its age.
        let skip = h
            .deps
            .stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&h.inst_id)
            .and_then(|s| s.last_skip.clone())
            .unwrap_or_default();
        assert!(skip.contains("等待未确认订单"), "skip was: {skip}");
        assert!(skip.contains("（已 0 秒）"), "skip was: {skip}");
        // A third blocked round adds no second log line (same content).
        run_round(&h.deps, now).await;
        let n = h
            .deps
            .exec
            .bus
            .snapshot_logs()
            .iter()
            .filter(|l| l.message.contains("等待未确认订单"))
            .count();
        assert_eq!(n, 1, "the same Unresolved block must log once");
    }

    #[tokio::test]
    async fn aged_unresolved_does_not_block() {
        let now = now_ms();
        let h = harness(now).await;
        run_round(&h.deps, now).await;
        assert_eq!(placed_accounts(&h.fake_a).len(), 1);
        // 61s old: past the 60s cap, so the gate must let the round run.
        set_strategy_orders_unresolved_aged(&h.deps, &h.inst_id, 61_000);
        // A later `now` proves round 2 evaluated (last_eval_ms moves).
        run_round(&h.deps, now + 1_000).await;
        let entry = h
            .deps
            .stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&h.inst_id)
            .expect("stats entry")
            .clone();
        assert_eq!(entry.last_eval_ms, Some(now + 1_000));
        assert!(!entry
            .last_skip
            .unwrap_or_default()
            .contains("等待未确认订单"));
        // The identical order is still not resubmitted — that is the
        // execution duplicate guard holding the line, not the gate.
        assert_eq!(placed_accounts(&h.fake_a).len(), 1);
    }

    #[tokio::test]
    async fn unresolved_reconciled_to_failed_unblocks_immediately() {
        let now = now_ms();
        let h = harness(now).await;
        run_round(&h.deps, now).await;
        assert_eq!(placed_accounts(&h.fake_a).len(), 1);
        set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Unresolved);
        run_round(&h.deps, now).await;
        assert_eq!(
            placed_accounts(&h.fake_a).len(),
            1,
            "fresh Unresolved must block"
        );
        // Reconciliation flips it to Failed (terminal): the very next
        // round must fire again.
        set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Failed);
        run_round(&h.deps, now).await;
        assert_eq!(
            placed_accounts(&h.fake_a).len(),
            2,
            "Failed must unblock the next fire"
        );
    }

    #[tokio::test]
    async fn interval_rounds_stay_within_tolerance() {
        let now = now_ms();
        let h = harness(now).await;
        // Orders fill immediately, so the in-flight gate clears every
        // round and evaluate runs again (round 2+ is then blocked
        // from *firing* by the position state machine — already
        // short A — but last_eval_ms still updates each round).
        h.fake_a
            .fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-a".to_string(), 1.0);
        h.fake_b
            .fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-b".to_string(), 1.0);
        let stats = h.deps.stats.clone();
        let live_map = h.deps.exec.sync.live_map();
        let shutdown = h.deps.shutdown.clone();
        tokio::spawn(crate::strategy::runner::run(h.deps));
        // Observe rounds via last_eval_ms, which the runner updates
        // on every evaluation — even when the position state machine
        // blocks a re-fire after round 1 fills, so this measures the
        // loop period, not the firing rate. Feed fresh book frames
        // (advancing ts) as a live WS would so the C15 anti-stale-book
        // gate (`book.ts > last_trade_ts`) does not skip rounds 2..5.
        let mut seen: Vec<std::time::Instant> = Vec::new();
        let mut last_seen: Option<i64> = None;
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while seen.len() < 5 && std::time::Instant::now() < deadline {
            let t = now_ms();
            for b in [
                book(
                    "hyperliquid",
                    "BTC",
                    &[(91000.0, 1.0)],
                    &[(91010.0, 1.0)],
                    t,
                ),
                book(
                    "entropy",
                    "io:BTC",
                    &[(89990.0, 1.0)],
                    &[(90000.0, 1.0)],
                    t,
                ),
            ] {
                h.streams
                    .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
            }
            if let Ok(mut m) = live_map.write() {
                for v in m.values_mut() {
                    v.ts = t;
                }
            }
            let cur = stats
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .values()
                .next()
                .and_then(|s| s.last_eval_ms);
            if cur.is_some() && cur != last_seen {
                last_seen = cur;
                seen.push(std::time::Instant::now());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        shutdown.request_stop();
        assert_eq!(seen.len(), 5, "only {} rounds in 3s", seen.len());
        for w in seen.windows(2) {
            let gap = w[1].duration_since(w[0]);
            assert!(
                gap >= Duration::from_millis(150) && gap <= Duration::from_millis(250),
                "round gap {gap:?} outside 200ms ±50ms"
            );
        }
    }

    /// Flip one leg's degraded flag in the harness live map.
    fn set_live_degraded(deps: &RunnerDeps, account_id: &str, degraded: bool) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.get_mut(account_id).unwrap().degraded = degraded;
    }

    /// Move one leg's live timestamp (freshness is `now - ts`).
    fn set_live_ts(deps: &RunnerDeps, account_id: &str, ts: i64) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.get_mut(account_id).unwrap().ts = ts;
    }

    fn last_skip(deps: &RunnerDeps, inst_id: &str) -> String {
        deps.stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(inst_id)
            .and_then(|s| s.last_skip.clone())
            .unwrap_or_default()
    }

    /// Phase 3.3 §10: a degraded leg blocks new fires — the snapshot
    /// is REST fallback, not live — but the instance stays enabled,
    /// and recovery lets the next round fire again.
    #[tokio::test]
    async fn degraded_leg_blocks_new_fire_but_keeps_instance_enabled() {
        let now = now_ms();
        let h = harness(now).await;
        set_live_degraded(&h.deps, "acc-a", true);
        run_round(&h.deps, now).await;
        assert!(placed(&h.fake_a).is_empty(), "degraded leg must not fire");
        assert!(placed(&h.fake_b).is_empty());
        assert!(instance_enabled(&h.deps, &h.inst_id));
        let skip = last_skip(&h.deps, &h.inst_id);
        assert!(skip.contains("数据降级"), "skip was: {skip}");
        // Recovery: the next round fires again.
        set_live_degraded(&h.deps, "acc-a", false);
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 1);
    }

    /// WS-backed position-freshness rule: older than `POSITION_STALE_MS` (5s) skips.
    #[tokio::test]
    async fn position_snapshot_older_than_3s_skips() {
        let now = now_ms();
        let h = harness(now).await;
        set_live_ts(&h.deps, "acc-a", now - guard::POSITION_STALE_MS - 1_000);
        set_live_ts(&h.deps, "acc-b", now - guard::POSITION_STALE_MS - 1_000);
        run_round(&h.deps, now).await;
        assert!(
            placed(&h.fake_a).is_empty(),
            "stale snapshot (> POSITION_STALE_MS) must not fire"
        );
        set_live_ts(&h.deps, "acc-a", now - 2_000);
        set_live_ts(&h.deps, "acc-b", now - 2_000);
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 1, "2s-old snapshot must fire");
    }

    // ---- Instant spread (strategy group 3/3) ----

    fn set_position(deps: &RunnerDeps, account_id: &str, symbol: &str, side: &str, qty: f64) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        if let Some(live) = m.get_mut(account_id) {
            live.positions = vec![LivePosition {
                symbol: symbol.to_string(),
                side: side.to_string(),
                qty,
                entry_price: 10000.0,
                mark_price: 10000.0,
                unrealized_pnl: 0.0,
            }];
        }
    }

    /// Instant harness: an instant instance + books that fire the
    /// given direction. `long` books: maker bid 10000 / market bid
    /// 10200 (long edge ~194 bps). Short books: maker ask 10010 /
    /// market ask 9810 (short edge ~194 bps).
    async fn instant_harness(now: i64, long: bool) -> Harness {
        let env = testkit::pair_env(now, testkit::instant_input());
        // Orders fill at once (fake fraction 1.0); the maker executor
        // then hedges in the same round.
        for (fake, acc) in [(&env.fake_a, "acc-a"), (&env.fake_b, "acc-b")] {
            fake.fill_fraction
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(acc.to_string(), 1.0);
        }
        let books = if long {
            [
                book("hyperliquid", "BTC", &[(10000.0, 1.0)], &[(10010.0, 1.0)], now),
                book("entropy", "io:BTC", &[(10200.0, 1.0)], &[(10210.0, 1.0)], now),
            ]
        } else {
            [
                book("hyperliquid", "BTC", &[(10000.0, 1.0)], &[(10010.0, 1.0)], now),
                book("entropy", "io:BTC", &[(9800.0, 1.0)], &[(9810.0, 1.0)], now),
            ]
        };
        for b in books {
            env.exec
                .streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        let streams = env.exec.streams.clone();
        let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));
        Harness {
            deps,
            inst_id: env.instance.id,
            fake_a: env.fake_a,
            fake_b: env.fake_b,
            streams,
        }
    }

    /// Long signal: buys the maker leg (post-only at its best bid)
    /// and sells the market leg; both fill (fake fraction 1.0).
    #[tokio::test]
    async fn instant_long_signal_places_maker_and_hedge() {
        let now = now_ms();
        let h = instant_harness(now, true).await;
        run_round(&h.deps, now).await;
        let a = placed(&h.fake_a);
        let b = placed(&h.fake_b);
        assert_eq!(a.len(), 1, "maker leg must place once");
        assert_eq!(b.len(), 1, "market leg must hedge once");
        assert_eq!(a[0].side, "buy");
        assert_eq!(a[0].order_type, "post_only");
        assert!((a[0].quantity - 0.05).abs() < 1e-12);
        assert_eq!(b[0].side, "sell");
        assert_eq!(b[0].order_type, "ioc");
        assert!((b[0].quantity - 0.05).abs() < 1e-12);
        assert!(instance_enabled(&h.deps, &h.inst_id));
    }

    /// Maker price is one tick inside the counterparty price: long
    /// buys at ask − tick (10010 − 1 = 10009), short sells at bid +
    /// tick (10000 + 1 = 10001). Both stay post-only.
    #[tokio::test]
    async fn instant_maker_price_is_one_tick_inside() {
        let now = now_ms();
        let h = instant_harness(now, true).await;
        run_round(&h.deps, now).await;
        let a = placed(&h.fake_a);
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].side, "buy");
        assert!(
            (a[0].price.unwrap_or(0.0) - 10009.0).abs() < 1e-9,
            "long maker price must be ask - tick"
        );

        let now = now_ms();
        let h = instant_harness(now, false).await;
        run_round(&h.deps, now).await;
        let a = placed(&h.fake_a);
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].side, "sell");
        assert!(
            (a[0].price.unwrap_or(0.0) - 10001.0).abs() < 1e-9,
            "short maker price must be bid + tick"
        );
    }

    /// Position gate: maker leg already at max_position_base (0.2)
    /// long — no same-direction open. The market leg is hedged
    /// (-0.2) so the net exposure stays 0 and only the gate blocks.
    #[tokio::test]
    async fn instant_position_gate_blocks_at_cap() {
        let now = now_ms();
        let h = instant_harness(now, true).await;
        set_position(&h.deps, "acc-a", "BTC", "long", 0.2);
        set_position(&h.deps, "acc-b", "io:BTC", "short", 0.2);
        run_round(&h.deps, now).await;
        assert!(placed(&h.fake_a).is_empty(), "at cap: no maker order");
        assert!(placed(&h.fake_b).is_empty(), "at cap: no hedge order");
        assert!(instance_enabled(&h.deps, &h.inst_id));
    }

    /// Maker rejected: no market-leg call at all, instance stays enabled.
    #[tokio::test]
    async fn instant_maker_rejected_places_no_hedge() {
        let now = now_ms();
        let h = instant_harness(now, true).await;
        h.fake_a
            .fail_accounts
            .lock()
            .unwrap()
            .insert("acc-a".to_string());
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 1, "maker attempt was made");
        assert!(
            placed(&h.fake_b).is_empty(),
            "rejected maker must not hedge"
        );
        assert!(instance_enabled(&h.deps, &h.inst_id));
    }

    /// Net exposure over 2 × size_base (0.1) disables the instance.
    #[tokio::test]
    async fn instant_net_exposure_over_limit_disables() {
        let now = now_ms();
        let h = instant_harness(now, true).await;
        set_position(&h.deps, "acc-a", "BTC", "long", 0.20);
        set_position(&h.deps, "acc-b", "io:BTC", "short", 0.05);
        run_round(&h.deps, now).await;
        assert!(!instance_enabled(&h.deps, &h.inst_id), "must be disabled");
        assert!(placed(&h.fake_a).is_empty(), "disabled: no orders");
    }

    /// Reverse signal: holding a long, a short signal sells the
    /// maker leg (closes the old position), hedge buys.
    #[tokio::test]
    async fn instant_reverse_signal_sells_maker_leg() {
        let now = now_ms();
        let h = instant_harness(now, false).await;
        set_position(&h.deps, "acc-a", "BTC", "long", 0.05);
        set_position(&h.deps, "acc-b", "io:BTC", "short", 0.05);
        run_round(&h.deps, now).await;
        let a = placed(&h.fake_a);
        let b = placed(&h.fake_b);
        assert_eq!(a.len(), 1, "maker leg must place once");
        assert_eq!(a[0].side, "sell", "reverse signal sells the maker leg");
        assert_eq!(a[0].order_type, "post_only");
        assert_eq!(b.len(), 1, "market leg must hedge once");
        assert_eq!(b[0].side, "buy");
        assert!(instance_enabled(&h.deps, &h.inst_id));
    }

    fn set_available(deps: &RunnerDeps, account_id: &str, available: f64) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        if let Some(live) = m.get_mut(account_id) {
            live.available_usd = Some(available);
        }
    }

    fn set_available_none(deps: &RunnerDeps, account_id: &str) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        if let Some(live) = m.get_mut(account_id) {
            live.available_usd = None;
        }
    }

    fn set_position_pnl(
        deps: &RunnerDeps,
        account_id: &str,
        symbol: &str,
        side: &str,
        qty: f64,
        mark_price: f64,
        pnl: f64,
    ) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        if let Some(live) = m.get_mut(account_id) {
            live.positions = vec![LivePosition {
                symbol: symbol.to_string(),
                side: side.to_string(),
                qty,
                entry_price: mark_price,
                mark_price,
                unrealized_pnl: pnl,
            }];
        }
    }

    fn set_margin_params(
        deps: &RunnerDeps,
        inst_id: &str,
        margin: f64,
        lev_a: f64,
        lev_b: f64,
        pairs: f64,
        target: f64,
        close: f64,
    ) {
        let mut input = testkit::input();
        input.id = Some(inst_id.to_string());
        input.params.margin_per_leg_usd = margin;
        input.params.leverage_a = lev_a;
        input.params.leverage_b = lev_b;
        input.params.pairs = pairs;
        input.params.profit_target_pct = target;
        input.params.profit_close_pct = close;
        crate::strategy::save_strategy(&deps.db, &deps.exec.sync, input).expect("save margin");
        invalidate_strategy_cache(&deps.db);
    }

    /// §三-17 (spread): required margin above the account's available
    /// margin rejects the fire — no orders, and the skip names it.
    #[tokio::test]
    async fn spread_margin_shortfall_rejects_the_fire() {
        let now = now_ms();
        let h = harness(now).await;
        // The wide-book fire needs ~0.054 * 91000 / 1 ≈ 4914 margin;
        // leave only 100 available on leg A.
        set_available(&h.deps, "acc-a", 100.0);
        run_round(&h.deps, now).await;
        assert!(placed(&h.fake_a).is_empty(), "no A order on shortfall");
        assert!(placed(&h.fake_b).is_empty(), "no B order on shortfall");
        assert!(
            last_skip(&h.deps, &h.inst_id).contains("所需保证金"),
            "skip names the shortfall: {}",
            last_skip(&h.deps, &h.inst_id)
        );
        assert!(instance_enabled(&h.deps, &h.inst_id));
    }

    /// §三-17 (spread): an unknown available margin (None — the
    /// venue does not report it) rejects the fire with "无法获取",
    /// never with the shortfall wording.
    #[tokio::test]
    async fn spread_margin_unknown_rejects_as_unavailable() {
        let now = now_ms();
        let h = harness(now).await;
        set_available_none(&h.deps, "acc-a");
        run_round(&h.deps, now).await;
        assert!(placed(&h.fake_a).is_empty(), "no A order on unknown margin");
        assert!(placed(&h.fake_b).is_empty(), "no B order on unknown margin");
        let skip = last_skip(&h.deps, &h.inst_id);
        assert!(
            skip.contains("无法获取 A 腿可用保证金"),
            "skip says unavailable: {skip}"
        );
        assert!(
            !skip.contains("不足") && !skip.contains("所需保证金"),
            "unknown margin must not read as a shortfall: {skip}"
        );
        assert!(instance_enabled(&h.deps, &h.inst_id));
    }

    /// §三-16 (spread): at the pairs cap, adding in the same
    /// direction is blocked, but closing is still allowed.
    #[tokio::test]
    async fn spread_pairs_cap_blocks_adding_but_allows_closing() {
        let now = now_ms();
        let h = harness(now).await;
        set_margin_params(&h.deps, &h.inst_id, 5000.0, 1.0, 1.0, 2.0, 0.0, 100.0);
        // Short A 0.11 ≈ 2 pairs at mid ~91005 (0.11 * 91005 / 5000).
        // The wide books fire SellA, which would add to the short.
        set_position(&h.deps, "acc-a", "BTC", "short", 0.11);
        set_position(&h.deps, "acc-b", "io:BTC", "long", 0.11);
        run_round(&h.deps, now).await;
        assert!(
            placed(&h.fake_a).is_empty(),
            "at 2 pairs, no add in the same direction"
        );
        assert!(placed(&h.fake_b).is_empty());
        // Flip the books so the signal is BuyA (the closing
        // direction): it must still fire.
        for b in [
            book(
                "hyperliquid",
                "BTC",
                &[(89990.0, 1.0)],
                &[(90000.0, 1.0)],
                now + 1,
            ),
            book(
                "entropy",
                "io:BTC",
                &[(91000.0, 1.0)],
                &[(91010.0, 1.0)],
                now + 1,
            ),
        ] {
            h.streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        run_round(&h.deps, now + 1).await;
        assert_eq!(placed(&h.fake_a).len(), 1, "closing fire still allowed");
        assert_eq!(placed(&h.fake_a)[0].side, "buy");
    }

    /// §四-18/19: the pair's PnL / margin reaches the target, so the
    /// runner closes 50% of each leg (reduce-only IOC) — and only
    /// once per pair.
    #[tokio::test]
    async fn profit_target_closes_half_once() {
        let now = now_ms();
        let h = harness(now).await;
        fill_both(&h);
        set_margin_params(&h.deps, &h.inst_id, 100.0, 10.0, 10.0, 1.0, 5.0, 50.0);
        // Pair: A long 0.01 @ 10000 (PnL +0.5), B short 0.01 @ 10000
        // (PnL +0.5). Margin used = 0.01*10000/10 + 0.01*10000/10 = 20;
        // return = 1.0 / 20 = 5% = target.
        set_position_pnl(&h.deps, "acc-a", "BTC", "long", 0.01, 10000.0, 0.5);
        set_position_pnl(&h.deps, "acc-b", "io:BTC", "short", 0.01, 10000.0, 0.5);
        // Narrow books: no entry signal, so only the profit target acts.
        for b in [
            book(
                "hyperliquid",
                "BTC",
                &[(10000.0, 1.0)],
                &[(10010.0, 1.0)],
                now,
            ),
            book(
                "entropy",
                "io:BTC",
                &[(9990.0, 1.0)],
                &[(10000.0, 1.0)],
                now,
            ),
        ] {
            h.streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        run_round(&h.deps, now).await;
        let a = placed(&h.fake_a);
        let b = placed(&h.fake_b);
        assert_eq!(a.len(), 1, "one profit close on A");
        assert_eq!(a[0].side, "sell", "close the long");
        assert_eq!(a[0].order_type, "ioc");
        assert!(a[0].reduce_only, "reduce-only");
        assert!((a[0].quantity - 0.005).abs() < 1e-12, "50% of 0.01");
        assert_eq!(b.len(), 1, "one profit close on B");
        assert_eq!(b[0].side, "buy", "close the short");
        assert_eq!(b[0].order_type, "ioc");
        assert!(b[0].reduce_only, "reduce-only");
        assert!((b[0].quantity - 0.005).abs() < 1e-12, "50% of 0.01");
        // Second round: the same pair must not fire again.
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 1, "no repeat close on A");
        assert_eq!(placed(&h.fake_b).len(), 1, "no repeat close on B");
        assert!(instance_enabled(&h.deps, &h.inst_id));
    }

    #[tokio::test]
    async fn consecutive_failures_auto_disables_only_this_strategy() {
        let now = now_ms();
        let h = harness(now).await;
        h.fake_a
            .fail_accounts
            .lock()
            .unwrap()
            .insert("acc-a".to_string());
        h.fake_b
            .fail_accounts
            .lock()
            .unwrap()
            .insert("acc-b".to_string());
        // Default max_consecutive_failures = 3: first 2 keep enabled, 3rd disables.
        run_round(&h.deps, now).await;
        assert!(instance_enabled(&h.deps, &h.inst_id));
        run_round(&h.deps, now).await;
        assert!(instance_enabled(&h.deps, &h.inst_id));
        run_round(&h.deps, now).await;
        assert!(
            !instance_enabled(&h.deps, &h.inst_id),
            "3rd consecutive failure must auto-disable strategy"
        );
    }

    #[tokio::test]
    async fn cooldown_sec_blocks_refire_until_elapsed() {
        let now = now_ms();
        let h = harness(now).await;
        fill_both(&h);
        let mut input = testkit::input();
        input.id = Some(h.inst_id.clone());
        input.params.cooldown_sec = 5.0;
        crate::strategy::save_strategy(&h.deps.db, &h.deps.exec.sync, input)
            .expect("save cooldown");
        invalidate_strategy_cache(&h.deps.db);

        // Round 1 at `now`: fires and fills both legs, setting last_trade_ts = now.
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 1, "round 1 fires");
        assert_eq!(placed(&h.fake_b).len(), 1, "round 1 fires");

        // Advance 1s with fresh books + live snapshots: still inside 5s cooldown.
        let t1 = now + 1_000;
        for b in [
            book("hyperliquid", "BTC", &[(91000.0, 1.0)], &[(91010.0, 1.0)], t1),
            book("entropy", "io:BTC", &[(89990.0, 1.0)], &[(90000.0, 1.0)], t1),
        ] {
            h.streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        {
            let map = h.deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            for acc in ["acc-a", "acc-b"] {
                if let Some(l) = m.get_mut(acc) {
                    l.ts = t1;
                }
            }
        }
        run_round(&h.deps, t1).await;
        assert_eq!(placed(&h.fake_a).len(), 1, "blocked by cooldown at +1s");
        assert!(
            last_skip(&h.deps, &h.inst_id).contains("策略冷却中"),
            "skip reason mentions cooldown: {}",
            last_skip(&h.deps, &h.inst_id)
        );

        // Advance to +5.5s with fresh books + live snapshots: cooldown elapsed, fires again.
        let t2 = now + 5_500;
        for b in [
            book("hyperliquid", "BTC", &[(91000.0, 1.0)], &[(91010.0, 1.0)], t2),
            book("entropy", "io:BTC", &[(89990.0, 1.0)], &[(90000.0, 1.0)], t2),
        ] {
            h.streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        {
            let map = h.deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            for acc in ["acc-a", "acc-b"] {
                if let Some(l) = m.get_mut(acc) {
                    l.ts = t2;
                }
            }
        }
        run_round(&h.deps, t2).await;
        assert_eq!(placed(&h.fake_a).len(), 2, "fires again after cooldown");
        assert_eq!(placed(&h.fake_b).len(), 2, "fires again after cooldown");
    }

    #[tokio::test]
    async fn close_strategy_positions_flattens_both_legs_and_records_history() {
        let now = now_ms();
        let h = harness(now).await;
        fill_both(&h);
        set_position_pnl(&h.deps, "acc-a", "BTC", "long", 0.05, 91000.0, 12.5);
        set_position_pnl(&h.deps, "acc-b", "io:BTC", "short", 0.05, 90000.0, 7.5);

        let msg = close_strategy_positions_core(&h.deps.exec, &h.deps.db, &h.inst_id)
            .await
            .expect("manual close succeeds");
        assert!(msg.contains("2"), "summary mentions 2 legs: {msg}");

        let a = placed(&h.fake_a);
        let b = placed(&h.fake_b);
        assert_eq!(a.len(), 1, "leg A flattened");
        assert_eq!(a[0].side, "sell", "close long on A");
        assert!(a[0].reduce_only, "leg A reduce_only");
        assert_eq!(a[0].order_type, "ioc");
        assert_eq!(b.len(), 1, "leg B flattened");
        assert_eq!(b[0].side, "buy", "close short on B");
        assert!(b[0].reduce_only, "leg B reduce_only");
        assert_eq!(b[0].order_type, "ioc");

        let recs = h.deps.db.list_strategy_records(10).expect("list records");
        assert_eq!(recs.len(), 1, "one StrategyRecord persisted");
        assert_eq!(recs[0].strategy_id, h.inst_id);
        assert_eq!(recs[0].close_reason, "manual_strategy_close");
        assert!(recs[0].notional_usd > 0.0);
    }
}
