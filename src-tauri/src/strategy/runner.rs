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
use crate::core::types::{OrderInfo, ShutdownBarrier};
use crate::core::util::now_ms;
use crate::data_engine::{DataEngine, StrategyRecord};
use crate::execution::maker::{self, MakerHedgeOutcome, MakerHedgeParams};
use crate::execution::{self, ExecDeps, PlaceIntent as ExecIntent};

use super::guard::{self, find_book, live_of, net_qty, spec_for, ReadyResult};
use super::{instant_engine, spread_engine};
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
/// Warm-up: an exchange with no successful runner request inside
/// this window gets one light read before any order is placed.
const WARMUP_IDLE_MS: i64 = 60_000;
/// Aggressive IOC slippage buffer for profit-target closes (10 bps).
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

pub(crate) fn cached_strategies(db: &DataEngine) -> Result<Vec<StrategyInstance>, String> {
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

pub use super::pool::{AutoPoolCacheEntry, MarginReservationGuard, MarginReservations};
pub(crate) use super::pool::{isolated_margin_top_up_usd, update_auto_recording_pool_with_quality};
#[cfg(test)]
pub(crate) use super::pool::update_auto_recording_pool;
pub use super::round_tracker::OpenRound;
pub(crate) use super::round_tracker::{fmt_num, record_round_close, record_round_open};

type VerifiedCoinKey = (String, String, usize, u64);
type AutoLeasePair = [(String, String); 2];
type AutoLeaseMap = HashMap<String, AutoLeasePair>;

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
    /// I6: 15s TTL cache of `(ts_ms, extra_pair, top5)` per strategy so hot-path
    /// book ticks never re-rank the full market catalog or re-query SQLite.
    pub auto_pool_cache: Arc<Mutex<HashMap<String, AutoPoolCacheEntry>>>,
    /// I4: atomic per-account margin reservation pool preventing concurrent
    /// strategies from double-spending `available_usd`.
    pub margin_res: Arc<MarginReservations>,
    /// C3/P1: `(account_id, symbol, adapter_ptr, catalog_version)` tuples that have
    /// already passed first-order coin verification on the current adapter connection
    /// and catalog version (auto-invalidates on account reconnect OR catalog refresh).
    pub verified_coins: Arc<Mutex<HashSet<VerifiedCoinKey>>>,
    /// H10: in-memory RAII leases of `strategy_id -> [(acc_a, sym_a), (acc_b, sym_b)]`
    /// preventing two concurrent Auto strategies sharing an account from simultaneously
    /// selecting and entering the same symbol before `active_symbol` persists.
    pub auto_leases: Arc<Mutex<AutoLeaseMap>>,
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
            auto_pool_cache: Default::default(),
            margin_res: Default::default(),
            verified_coins: Default::default(),
            auto_leases: Default::default(),
        }
    }
}

struct AutoLeaseGuard {
    leases: Arc<Mutex<AutoLeaseMap>>,
    id: String,
}

impl Drop for AutoLeaseGuard {
    fn drop(&mut self) {
        let mut map = self.leases.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&self.id);
    }
}

fn try_acquire_auto_lease(deps: &RunnerDeps, inst: &StrategyInstance) -> Option<AutoLeaseGuard> {
    let pair = [
        (inst.leg_a.account_id.clone(), inst.leg_a.symbol.clone()),
        (inst.leg_b.account_id.clone(), inst.leg_b.symbol.clone()),
    ];
    let mut map = deps.auto_leases.lock().unwrap_or_else(|e| e.into_inner());
    let conflict = map.iter().any(|(other_id, other_pair)| {
        other_id != &inst.id
            && (other_pair.contains(&pair[0]) || other_pair.contains(&pair[1]))
    });
    if conflict {
        return None;
    }
    map.insert(inst.id.clone(), pair);
    Some(AutoLeaseGuard {
        leases: deps.auto_leases.clone(),
        id: inst.id.clone(),
    })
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
    deps.exec.bus.log(level, "策略", message);
}

/// Execute one evaluation cycle for a single strategy instance (shared by both
/// event-driven per-strategy Actors and deterministic `run_round` tests).
/// Override strategy fee parameters from the accounts' configured Maker/Taker
/// fee percentages (`1% = 100 bps`). Mean-reversion uses Taker on both legs;
/// Instant-spread uses Maker on leg A and Taker on leg B. Falls back to the
/// struct's existing values if an account row does not exist (e.g. unit tests).
fn apply_account_fees(db: &DataEngine, inst: &mut StrategyInstance) {
    let fees_a = db.cached_account_fees(&inst.leg_a.account_id);
    let fees_b = db.cached_account_fees(&inst.leg_b.account_id);
    if inst.kind == "spread_instant" {
        if let Some((maker_pct, _)) = fees_a {
            let bps = maker_pct * 100.0;
            if let Some(ip) = inst.instant_params.as_mut() {
                ip.fee_maker_bps = bps;
            }
            inst.params.fee_bps_a = bps;
            inst.params.fee_a_bps = Some(bps);
        }
        if let Some((_, taker_pct)) = fees_b {
            let bps = taker_pct * 100.0;
            if let Some(ip) = inst.instant_params.as_mut() {
                ip.fee_taker_bps = bps;
            }
            inst.params.fee_bps_b = bps;
            inst.params.fee_b_bps = Some(bps);
        }
    } else {
        if let Some((_, taker_pct)) = fees_a {
            let bps = taker_pct * 100.0;
            inst.params.fee_bps_a = bps;
            inst.params.fee_a_bps = Some(bps);
        }
        if let Some((_, taker_pct)) = fees_b {
            let bps = taker_pct * 100.0;
            inst.params.fee_bps_b = bps;
            inst.params.fee_b_bps = Some(bps);
        }
    }
}

/// Non-blocking leverage pre-warming so the very first trade on a strategy or
/// Auto-selected symbol hits `SyncManager`'s 0ms leverage cache instead of
/// stalling the order hot path for an HTTP round-trip.
fn prewarm_leverage(deps: &RunnerDeps, inst: &StrategyInstance, now_ms: i64) {
    if inst.record_only {
        return;
    }
    type AttemptMap = HashMap<(String, String), (u32, i64)>;
    static LAST_ATTEMPT: std::sync::OnceLock<Mutex<AttemptMap>> =
        std::sync::OnceLock::new();
    let table = LAST_ATTEMPT.get_or_init(|| Mutex::new(HashMap::new()));
    let legs = [
        (
            &inst.leg_a.account_id,
            &inst.leg_a.symbol,
            inst.params.leverage_a.round().max(1.0) as u32,
        ),
        (
            &inst.leg_b.account_id,
            &inst.leg_b.symbol,
            inst.params.leverage_b.round().max(1.0) as u32,
        ),
    ];
    for (account_id, symbol, lev) in legs {
        if account_id.is_empty() || symbol.is_empty() || lev == 0 {
            continue;
        }
        if deps.exec.sync.cached_leverage(account_id, symbol) == Some(lev) {
            continue;
        }
        if deps.exec.sync.adapter(account_id).is_none() {
            continue;
        }
        let key = (account_id.clone(), symbol.clone());
        {
            let mut guard = table.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(&(prev_lev, prev_ms)) = guard.get(&key) {
                if prev_lev == lev && now_ms.saturating_sub(prev_ms) < 30_000 {
                    continue;
                }
            }
            guard.insert(key, (lev, now_ms));
        }
        let exec = deps.exec.clone();
        let acc = account_id.clone();
        let sym = symbol.clone();
        tokio::spawn(async move {
            execution::ensure_leverage(&exec, &acc, &sym, lev).await;
        });
    }
}

struct ResolvedAuto {
    inst: StrategyInstance,
    precomputed_spread: Option<Vec<spread::PlaceIntent>>,
    precomputed_instant: Option<instant::InstantEvalDetail>,
}

async fn run_one_instance(deps: &RunnerDeps, inst: &StrategyInstance, now: i64) {
    let Some(_inflight) = deps.shutdown.enter() else {
        return;
    };
    let mut base = inst.clone();
    apply_account_fees(&deps.db, &mut base);
    let Some(resolved) = resolve_auto_instance(deps, &base, now) else {
        return;
    };
    let effective = resolved.inst;
    // H10: acquire atomic in-memory symbol lease for Auto strategies before
    // opening so two concurrent Auto actors sharing an account never race on
    // the same symbol prior to `active_symbol` persistence.
    let _auto_lease = if effective.mode == "auto" && effective.active_symbol.is_none() {
        match try_acquire_auto_lease(deps, &effective) {
            Some(g) => Some(g),
            None => return,
        }
    } else {
        None
    };
    prewarm_leverage(deps, &effective, now);
    if rescue::check_holding_orphan(deps, &effective, &effective.leg_a, &effective.leg_b).await {
        return;
    }
    match effective.kind.as_str() {
        "spread_instant" => {
            run_instant_instance(deps, &effective, now, resolved.precomputed_instant).await
        }
        _ => run_instance(deps, &effective, now, resolved.precomputed_spread).await,
    }
}

/// Per-strategy event-driven Actor (v4.0): wakes in `<1ms` on either leg's
/// orderbook update via `EventBus::book_notify`, with a `ROUND_MS` fallback
/// tick for auto-mode sampling, persistence timers, and idle patrol.
async fn run_strategy_actor(
    deps: Arc<RunnerDeps>,
    inst_id: String,
    mut cfg_rx: tokio::sync::watch::Receiver<Option<StrategyInstance>>,
) {
    let mut fallback = tokio::time::interval(Duration::from_millis(ROUND_MS));
    fallback.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    fallback.tick().await;
    loop {
        if deps.shutdown.is_stopping() {
            break;
        }
        let Some(inst) = cfg_rx.borrow().clone() else {
            break;
        };
        if !inst.enabled {
            break;
        }
        let notify_a = if !inst.leg_a.symbol.is_empty() {
            Some(deps.exec.bus.book_notify(&inst.leg_a.exchange_id, &inst.leg_a.symbol))
        } else {
            None
        };
        let notify_b = if !inst.leg_b.symbol.is_empty() {
            Some(deps.exec.bus.book_notify(&inst.leg_b.exchange_id, &inst.leg_b.symbol))
        } else {
            None
        };
        run_one_instance(&deps, &inst, now_ms()).await;

        // If `run_one_instance` self-disabled this strategy (e.g. rescue failure),
        // exit immediately instead of running a ghost tick before the 500ms
        // supervisor poll updates `cfg_rx` (prevents re-pinning released streams).
        let still_enabled = cached_strategies(&deps.db)
            .ok()
            .and_then(|list| list.into_iter().find(|s| s.id == inst_id))
            .is_some_and(|s| s.enabled);
        if !still_enabled {
            break;
        }

        let fut_a = async {
            if let Some(ref n) = notify_a {
                let notified = n.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                notified.await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let fut_b = async {
            if let Some(ref n) = notify_b {
                let notified = n.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                notified.await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            changed = cfg_rx.changed() => {
                if changed.is_err() || cfg_rx.borrow().is_none() {
                    break;
                }
            }
            _ = fut_a => {}
            _ = fut_b => {}
            _ = fallback.tick() => {}
        }
    }
    // Guarantee zero public-WS stream leaks on any exit path (auto-disable,
    // manual stop, delete, or app shutdown).
    deps.exec
        .streams
        .release_all_for(&format!("strategy:{inst_id}"));
}

/// Production Supervisor (v4.0): manages one independent event-driven Actor
/// per enabled strategy so a slow maker-hedge wait or orphan rescue on one
/// strategy never head-of-line blocks any other strategy.
pub async fn run(deps: RunnerDeps) {
    let deps = Arc::new(deps);
    let mut actors: HashMap<String, tokio::sync::watch::Sender<Option<StrategyInstance>>> =
        HashMap::new();
    let mut sync_tick = tokio::time::interval(Duration::from_millis(500));
    sync_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        if deps.shutdown.is_stopping() {
            break;
        }
        sync_tick.tick().await;
        if deps.shutdown.is_stopping() {
            break;
        }
        let instances = match cached_strategies(&deps.db) {
            Ok(v) => v,
            Err(e) => {
                log(&deps, "error", format!("策略配置读取失败：{e}"));
                continue;
            }
        };
        let mut active_ids = HashSet::new();
        for inst in instances {
            if !inst.enabled || (inst.kind != "spread" && inst.kind != "spread_instant") {
                continue;
            }
            active_ids.insert(inst.id.clone());
            // H9: check `!tx.is_closed()` so an actor that exited (self-disable
            // or panic) and was re-enabled within 500ms is cleanly respawned
            // instead of silently sending updates into a dead watch channel.
            let alive = actors.get(&inst.id).is_some_and(|tx| !tx.is_closed());
            if alive {
                if let Some(tx) = actors.get(&inst.id) {
                    tx.send_if_modified(|cur| {
                        // P10: derived `PartialEq` avoids 500ms JSON serialization overhead.
                        let changed = cur.as_ref().map(|prev| prev != &inst).unwrap_or(true);
                        if changed {
                            *cur = Some(inst);
                        }
                        changed
                    });
                }
            } else {
                let id = inst.id.clone();
                let (tx, rx) = tokio::sync::watch::channel(Some(inst));
                let deps_c = Arc::clone(&deps);
                let id_c = id.clone();
                tauri::async_runtime::spawn(async move {
                    run_strategy_actor(deps_c, id_c, rx).await;
                });
                actors.insert(id, tx);
            }
        }
        actors.retain(|id, tx| {
            if active_ids.contains(id) {
                true
            } else {
                let _ = tx.send(None);
                false
            }
        });
    }
    for (_, tx) in actors.drain() {
        let _ = tx.send(None);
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
        let mut base = inst.clone();
        apply_account_fees(&deps.db, &mut base);
        let Some(resolved) = resolve_auto_instance(deps, &base, now) else {
            return;
        };
        let effective = resolved.inst;
        if rescue::check_holding_orphan(deps, &effective, &effective.leg_a, &effective.leg_b).await
        {
            return;
        }

        match effective.kind.as_str() {
            "spread_instant" => {
                run_instant_instance(deps, &effective, now, resolved.precomputed_instant).await
            }
            _ => run_instance(deps, &effective, now, resolved.precomputed_spread).await,
        }
    }))
    .await;
}

fn set_status_note(deps: &RunnerDeps, inst_id: &str, note: Option<String>) {
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    stats.entry(inst_id.to_string()).or_default().status_note = note;
}

fn set_status_phase(deps: &RunnerDeps, inst_id: &str, phase: &str) {
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    stats.entry(inst_id.to_string()).or_default().status_phase = Some(phase.to_string());
}

/// Update `status_phase` / `status_note` for Auto-mode selection and emit a
/// steady 1-minute `[监控中]` heartbeat (60_000 ms throttle) without ever
/// delaying real-time execution.
fn log_auto_pool_ready(
    deps: &RunnerDeps,
    base_inst: &StrategyInstance,
    sel: &StrategyInstance,
    pool_count: usize,
    now: i64,
) {
    let new_sym = sel.active_symbol.as_deref();
    let new_note = new_sym.map(|sym| format!("自动优选：{sym}"));
    let should_log = {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(sel.id.clone()).or_default();
        entry.status_phase = Some("monitoring".to_string());
        entry.status_note = new_note;
        if new_sym.is_some()
            && entry
                .last_ready_log_ms
                .is_none_or(|ts| now.saturating_sub(ts) >= 60_000)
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
            format!(
                "[监控中] 策略 {} 实时监控中（{} 个标的）",
                base_inst.display_tag(),
                pool_count.max(1)
            ),
        );
    }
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
                    inst.display_tag(), leg.symbol
                ),
            );
        } else {
            log(
                deps,
                "info",
                format!(
                    "策略 {} {} 逐仓自动补足保证金 ${top_up:.2}（剩余可加 {remaining_pairs:.1} 组）",
                    inst.display_tag(), leg.symbol
                ),
            );
        }
    }
}

const AUTO_POOL_CACHE_TTL_MS: i64 = 15_000;

/// Compute the estimated one-way execution cost (`exec_cost_bps`) for a pair
/// using its live book mid (falling back to catalog quote) and both legs' `tick_size`.
fn pair_exec_cost_bps(
    deps: &RunnerDeps,
    ex_a: &str,
    sym_a: &str,
    ex_b: &str,
    sym_b: &str,
) -> f64 {
    let tick_a = deps
        .exec
        .catalog
        .get_exact(ex_a, sym_a)
        .and_then(|r| r.tick_size)
        .unwrap_or(0.0);
    let tick_b = deps
        .exec
        .catalog
        .get_exact(ex_b, sym_b)
        .and_then(|r| r.tick_size)
        .unwrap_or(0.0);
    let mid_from_book = |ex: &str, sym: &str| -> Option<f64> {
        let b = deps.exec.bus.get_book(ex, sym)?;
        let bid = b.bids.first().map(|l| l.0)?;
        let ask = b.asks.first().map(|l| l.0)?;
        if bid > 0.0 && ask > 0.0 {
            Some((bid + ask) * 0.5)
        } else {
            None
        }
    };
    let mid_a = mid_from_book(ex_a, sym_a)
        .or_else(|| deps.exec.catalog.get_quote_px(ex_a, sym_a))
        .unwrap_or(0.0);
    let mid_b = mid_from_book(ex_b, sym_b)
        .or_else(|| deps.exec.catalog.get_quote_px(ex_b, sym_b))
        .unwrap_or(0.0);
    premium::compute_auto_cost(tick_a, mid_a, tick_b, mid_b).1
}

/// Resolve `(open_entry_spread_bps, open_held_secs)` for an open position from
/// `deps.open_rounds`. When `open_rounds` has no record (inherited position after
/// an app restart with unknown open time), returns `(None, 3600.0)` so the
/// time-decayed `+2.0 bps` profit guard is skipped and old positions close cleanly
/// on their reversion band without ever jamming.
fn resolve_open_round_context(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    net_a: f64,
    now: i64,
) -> (Option<f64>, f64) {
    let spread_from_prices = |px_a: f64, px_b: f64| -> Option<f64> {
        if !(px_a > 0.0 && px_b > 0.0 && px_a.is_finite() && px_b.is_finite()) {
            return None;
        }
        if net_a < 0.0 {
            // Short A / Long B: entry captured A - B
            Some((px_a / px_b - 1.0) * 10_000.0)
        } else if net_a > 0.0 {
            // Long A / Short B: entry captured B - A
            Some((px_b / px_a - 1.0) * 10_000.0)
        } else {
            None
        }
    };
    if let Ok(rounds) = deps.open_rounds.lock() {
        if let Some(r) = rounds.get(&inst.id) {
            if let Some(sp) = spread_from_prices(r.entry_px_a, r.entry_px_b) {
                let held_secs = ((now - r.opened_at).max(0) as f64) / 1000.0;
                return (Some(sp), held_secs);
            }
        }
    }
    (None, 3600.0)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PairExecMode {
    FirstA,
    FirstB,
    Concurrent,
}

fn venue_async_order_ack(exchange_id: &str) -> bool {
    crate::venues::all()
        .iter()
        .find(|v| v.id() == exchange_id)
        .map(|v| v.capabilities().async_order_ack)
        .unwrap_or(false)
}

/// Capability-driven pair execution mode (zero hardcoded exchange IDs):
/// - Both async-ack (e.g. Arcus + Lighter): fall back to concurrent `tokio::join!`
///   so an async `Submitted` ack never stalls or swallows the second leg.
/// - One sync-IOC + one async-ack (e.g. Entropy + RH Lighter): always send the
///   sync-IOC leg first for an immediate 1-RTT terminal fill/reject.
/// - Both sync-IOC: delegate to `pick_thin_leg_first`.
pub(crate) fn select_pair_exec_mode(
    async_a: bool,
    async_b: bool,
    book_a: &BookSnapshot,
    book_b: &BookSnapshot,
    side_a: &str,
) -> PairExecMode {
    match (async_a, async_b) {
        (true, true) => PairExecMode::Concurrent,
        (false, true) => PairExecMode::FirstA,
        (true, false) => PairExecMode::FirstB,
        (false, false) => {
            if pick_thin_leg_first(book_a, book_b, side_a) {
                PairExecMode::FirstA
            } else {
                PairExecMode::FirstB
            }
        }
    }
}

/// Data-driven thin-leg selection (zero exchange hardcoding): returns `true`
/// when Leg A is thinner/wider and should be sent first in sequential IOC
/// execution, `false` when Leg B should be sent first.
pub(crate) fn pick_thin_leg_first(
    book_a: &BookSnapshot,
    book_b: &BookSnapshot,
    side_a: &str,
) -> bool {
    let (levels_a, levels_b) = if side_a == "sell" {
        (&book_a.bids, &book_b.asks)
    } else {
        (&book_a.asks, &book_b.bids)
    };
    let top3_usd = |levels: &[(f64, f64)]| -> f64 {
        levels
            .iter()
            .take(3)
            .map(|&(px, sz)| (px * sz).max(0.0))
            .sum()
    };
    let spread_bps = |b: &BookSnapshot| -> f64 {
        match (b.best_bid(), b.best_ask()) {
            (Some(bid), Some(ask)) if bid > 0.0 && ask >= bid => {
                (ask - bid) / ((bid + ask) * 0.5) * 10_000.0
            }
            _ => f64::INFINITY,
        }
    };
    let depth_a = top3_usd(levels_a);
    let depth_b = top3_usd(levels_b);
    if depth_a < depth_b * 0.75 {
        return true;
    }
    if depth_b < depth_a * 0.75 {
        return false;
    }
    let sp_a = spread_bps(book_a);
    let sp_b = spread_bps(book_b);
    if sp_a > sp_b + 0.5 {
        return true;
    }
    if sp_b > sp_a + 0.5 {
        return false;
    }
    true
}

/// Classify expected IOC liquidity misses ("order could not immediately match")
/// so thin-leg-first skips do NOT increment `consecutive_failures` and
/// auto-disable the strategy.
pub(crate) fn is_expected_ioc_no_match(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("could not immediately match")
        || lower.contains("immediately match")
        || lower.contains("ioc")
        || err.contains("立即成交")
        || err.contains("未成交")
}

/// Maintain the stable Top-5 auto-mode recording pool (cached for 15s to keep
/// hot-path book ticks O(1) — I6), keep all Top-5 WS streams (plus an optional
/// locked holding pair) subscribed, and sample 1m premium history for every
/// pair with fresh books.
fn sync_auto_spread_pool_and_sample(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    ranked_opt: Option<&[crate::market::catalog::CommonSymbolRank]>,
    extra_pair: Option<(&str, &str)>,
    now: i64,
) -> Vec<crate::market::catalog::CommonSymbolRank> {
    let extra_owned = extra_pair.map(|(a, b)| (a.to_string(), b.to_string()));
    let eff_pool_size = inst.params.effective_auto_pool_size();
    let eff_max_diff_bits = inst.params.effective_max_price_diff_bps().to_bits();
    let cached_hit = {
        let cache = deps
            .auto_pool_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.get(&inst.id).and_then(|e| {
            if now.saturating_sub(e.ts_ms) < AUTO_POOL_CACHE_TTL_MS
                && e.extra_pair == extra_owned
                && e.auto_pool_size == eff_pool_size
                && e.max_price_diff_bps_bits == eff_max_diff_bits
                && !e.top5.is_empty()
            {
                Some(e.top5.clone())
            } else {
                None
            }
        })
    };
    let top5 = if let Some(hit) = cached_hit {
        hit
    } else {
        let owned_ranked;
        let ranked: &[crate::market::catalog::CommonSymbolRank] = match ranked_opt {
            Some(r) => r,
            None => {
                owned_ranked = deps.exec.catalog.rank_common_symbols_with_max_diff(
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                    &inst.kind,
                    inst.params.effective_max_price_diff_bps(),
                );
                &owned_ranked
            }
        };
        if ranked.is_empty() {
            return Vec::new();
        }
        let ranked_by_base: HashMap<&str, _> = ranked
            .iter()
            .map(|c| (c.base_symbol.as_str(), c))
            .collect();
        let ranked_bases: Vec<String> = ranked.iter().map(|c| c.base_symbol.clone()).collect();
        let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
        let mut progress_map: HashMap<String, usize> = HashMap::with_capacity(ranked.len());
        let mut quality_map: HashMap<String, f64> = HashMap::with_capacity(ranked.len());
        for cand in ranked {
            let pk = format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
            );
            let mins = premium::recent_minute_count(&deps.db, &pk, 24);
            progress_map.insert(cand.base_symbol.clone(), mins);
            if mins >= 30 {
                let exec_cost = pair_exec_cost_bps(
                    deps,
                    &inst.leg_a.exchange_id,
                    &cand.symbol_a,
                    &inst.leg_b.exchange_id,
                    &cand.symbol_b,
                );
                if let Some(prof) =
                    premium::rolling_profile(&deps.db, &pk, 24, 30, fees_bps, exec_cost)
                {
                    quality_map.insert(cand.base_symbol.clone(), prof.hist_daily_bps);
                }
            }
        }
        let pool_bases = {
            let mut pools = deps.auto_pools.lock().unwrap_or_else(|e| e.into_inner());
            let pool = pools.entry(inst.id.clone()).or_default();
            update_auto_recording_pool_with_quality(
                pool,
                &ranked_bases,
                &progress_map,
                &quality_map,
                inst.params.effective_auto_pool_size(),
            );
            pool.clone()
        };
        let fresh: Vec<crate::market::catalog::CommonSymbolRank> = pool_bases
            .iter()
            .filter_map(|b| ranked_by_base.get(b.as_str()).map(|c| (*c).clone()))
            .collect();
        let owner = format!("strategy:{}", inst.id);
        let mut wanted_keys = Vec::with_capacity(fresh.len() * 2 + 2);
        for cand in &fresh {
            wanted_keys.push((inst.leg_a.exchange_id.clone(), cand.symbol_a.clone()));
            wanted_keys.push((inst.leg_b.exchange_id.clone(), cand.symbol_b.clone()));
        }
        if let Some((sym_a, sym_b)) = extra_pair {
            let ka = (inst.leg_a.exchange_id.clone(), sym_a.to_string());
            let kb = (inst.leg_b.exchange_id.clone(), sym_b.to_string());
            if !wanted_keys.contains(&ka) {
                wanted_keys.push(ka);
            }
            if !wanted_keys.contains(&kb) {
                wanted_keys.push(kb);
            }
        }
        if !wanted_keys.is_empty() {
            deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
        }
        {
            let mut cache = deps
                .auto_pool_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.insert(
                inst.id.clone(),
                AutoPoolCacheEntry {
                    ts_ms: now,
                    extra_pair: extra_owned,
                    auto_pool_size: eff_pool_size,
                    max_price_diff_bps_bits: eff_max_diff_bits,
                    top5: fresh.clone(),
                },
            );
        }
        fresh
    };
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
    }
    top5
}

fn spread_state_key(inst_id: &str, pair_key: &str) -> String {
    format!("{inst_id}|{pair_key}")
}

fn resolve_auto_instance(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
) -> Option<ResolvedAuto> {
    if inst.mode != "auto" {
        return Some(ResolvedAuto {
            inst: inst.clone(),
            precomputed_spread: None,
            precomputed_instant: None,
        });
    }
    let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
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
            || live_a.ts <= 0
            || live_b.ts <= 0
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
                let _ = sync_auto_spread_pool_and_sample(
                    deps,
                    &locked,
                    None,
                    Some((&locked.leg_a.symbol, &locked.leg_b.symbol)),
                    now,
                );
                let pk = premium::pair_key(&locked.leg_a, &locked.leg_b);
                let exec_cost = pair_exec_cost_bps(
                    deps,
                    &locked.leg_a.exchange_id,
                    &locked.leg_a.symbol,
                    &locked.leg_b.exchange_id,
                    &locked.leg_b.symbol,
                );
                if let Some(prof) =
                    premium::rolling_profile(&deps.db, &pk, 24, 30, fees_bps, exec_cost)
                {
                    locked.params.midline_bps = prof.midline_bps;
                    locked.params.upper_bps = prof.upper_bps;
                    locked.params.lower_bps = prof.lower_bps;
                    locked.params.min_open_net_bps = prof.auto_floor_bps;
                } else if let Some((mid, _)) = premium::rolling_midline(&deps.db, &pk, 24, 30) {
                    locked.params.midline_bps = mid;
                    locked.params.min_open_net_bps = exec_cost + 1.0;
                }
                let net_a = net_qty(&live_a, &locked.leg_a.symbol);
                let (entry_sp, held_secs) =
                    resolve_open_round_context(deps, &locked, net_a, now);
                locked.params.open_entry_spread_bps = entry_sp;
                locked.params.open_held_secs = held_secs;
            }
            set_status_note(
                deps,
                &inst.id,
                locked
                    .active_symbol
                    .as_ref()
                    .map(|s| format!("持仓锁定：{s}")),
            );
            set_status_phase(deps, &inst.id, "holding");
            return Some(ResolvedAuto {
                inst: locked,
                precomputed_spread: None,
                precomputed_instant: None,
            });
        }
        // Confirmed flat on both healthy legs: release lock.
        let _ = update_active_symbol(&deps.db, &inst.id, None, None, None);
        invalidate_strategy_cache(&deps.db);
    }

    let ranked = deps.exec.catalog.rank_common_symbols_with_max_diff(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        &inst.kind,
        inst.params.effective_max_price_diff_bps(),
    );
    if ranked.is_empty() {
        set_status_note(deps, &inst.id, Some("暂无共同标的".to_string()));
        skip(deps, inst, "自动模式：双边交易所暂无共同标的");
        return None;
    }

    let apply_candidate = |base: &StrategyInstance,
                           cand: &crate::market::catalog::CommonSymbolRank,
                           profile: Option<premium::RollingProfile>| {
        let mut out = base.clone();
        out.active_symbol = Some(cand.base_symbol.clone());
        out.leg_a.symbol = cand.symbol_a.clone();
        out.leg_b.symbol = cand.symbol_b.clone();
        if let Some(prof) = profile {
            out.params.midline_bps = prof.midline_bps;
            out.params.upper_bps = prof.upper_bps;
            out.params.lower_bps = prof.lower_bps;
            out.params.min_open_net_bps = prof.auto_floor_bps;
        }
        let auto_lev = cand.max_leverage.unwrap_or(1).max(1) as f64;
        out.params.leverage_a = auto_lev;
        out.params.leverage_b = auto_lev;
        out
    };

    // Guard against async `Unresolved` fills escaping the auto lock:
    // if either account already holds a non-flat position on any ranked
    // common symbol, lock onto that symbol immediately instead of re-ranking.
    let live_a_opt = live_of(&deps.exec, &inst.leg_a.account_id);
    let live_b_opt = live_of(&deps.exec, &inst.leg_b.account_id);
    if let (Some(live_a), Some(live_b)) = (&live_a_opt, &live_b_opt) {
        if let Some(existing) = ranked.iter().find(|cand| {
            !is_flat(net_qty(live_a, &cand.symbol_a), 0.0)
                || !is_flat(net_qty(live_b, &cand.symbol_b), 0.0)
        }) {
            let pk = format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, existing.symbol_a, inst.leg_b.exchange_id, existing.symbol_b
            );
            let prof = if inst.kind == "spread" {
                let exec_cost = pair_exec_cost_bps(
                    deps,
                    &inst.leg_a.exchange_id,
                    &existing.symbol_a,
                    &inst.leg_b.exchange_id,
                    &existing.symbol_b,
                );
                premium::rolling_profile(&deps.db, &pk, 24, 30, fees_bps, exec_cost)
            } else {
                None
            };
            let mut locked = apply_candidate(inst, existing, prof);
            if inst.kind == "spread" {
                let net_a = net_qty(live_a, &locked.leg_a.symbol);
                let (entry_sp, held_secs) =
                    resolve_open_round_context(deps, &locked, net_a, now);
                locked.params.open_entry_spread_bps = entry_sp;
                locked.params.open_held_secs = held_secs;
            }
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
            set_status_phase(deps, &inst.id, "holding");
            return Some(ResolvedAuto {
                inst: locked,
                precomputed_spread: None,
                precomputed_instant: None,
            });
        }
    }

    // I4 / H10: exclude `(account_id, symbol)` pairs already claimed by other
    // enabled strategies (both persisted and in-flight Auto leases).
    let mut claimed: HashSet<(String, String)> = cached_strategies(&deps.db)
        .unwrap_or_default()
        .into_iter()
        .filter(|s| {
            s.id != inst.id
                && s.enabled
                && (s.mode != "auto" || s.active_symbol.is_some())
        })
        .flat_map(|s| {
            [
                (s.leg_a.account_id, s.leg_a.symbol),
                (s.leg_b.account_id, s.leg_b.symbol),
            ]
        })
        .collect();
    if let Ok(leases) = deps.auto_leases.lock() {
        for (other_id, pair) in leases.iter() {
            if other_id != &inst.id {
                claimed.insert(pair[0].clone());
                claimed.insert(pair[1].clone());
            }
        }
    }

    if inst.kind == "spread" {
        let pool = sync_auto_spread_pool_and_sample(deps, inst, Some(&ranked), None, now);
        if pool.is_empty() {
            return None;
        }
        // Single-pass executable selection: evaluate every ready (>= 30m)
        // unclaimed pool candidate using its own rolling p90 bands, real
        // fees, multi-level walk_depth, per-symbol persist_sec state, and
        // margin affordability. Rank immediately executable candidates by
        // 70% real executable net edge + 30% historical daily net yield.
        let max_diff = inst.params.effective_max_price_diff_bps();
        let mut best_exec: Option<(
            f64,
            usize,
            String,
            spread::SpreadState,
            StrategyInstance,
            spread::EvaluateDetail,
            premium::RollingProfile,
        )> = None;
        let mut best_idle: Option<(f64, usize, StrategyInstance)> = None;
        let mut ready_count: usize = 0;

        for (idx, cand) in pool.iter().enumerate() {
            if claimed.contains(&(inst.leg_a.account_id.clone(), cand.symbol_a.clone()))
                || claimed.contains(&(inst.leg_b.account_id.clone(), cand.symbol_b.clone()))
            {
                continue;
            }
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
            let exec_cost = pair_exec_cost_bps(
                deps,
                &inst.leg_a.exchange_id,
                &cand.symbol_a,
                &inst.leg_b.exchange_id,
                &cand.symbol_b,
            );
            let Some(prof) =
                premium::rolling_profile(&deps.db, &pk, 24, 30, fees_bps, exec_cost)
            else {
                continue;
            };
            ready_count += 1;
            // Hard qualification gate: unqualified pairs are excluded from BOTH
            // `best_exec` AND `best_idle` so they can never sneak into `run_instance`.
            if !prof.qualified {
                continue;
            }
            let candidate_inst = apply_candidate(inst, cand, Some(prof));
            let idle_better = match &best_idle {
                None => true,
                Some((b_hist, b_idx, _)) => {
                    prof.hist_daily_bps > *b_hist + 1e-6
                        || ((prof.hist_daily_bps - *b_hist).abs() <= 1e-6 && idx < *b_idx)
                }
            };
            if idle_better {
                best_idle = Some((prof.hist_daily_bps, idx, candidate_inst.clone()));
            }

            let (Some(ba), Some(bb)) = (find_book(&deps.exec, &la), find_book(&deps.exec, &lb))
            else {
                continue;
            };
            if !guard::book_is_fresh(&deps.exec, &la, &ba, now)
                || !guard::book_is_fresh(&deps.exec, &lb, &bb, now)
            {
                continue;
            }
            let (Some(spec_a), Some(spec_b)) = (spec_for(&deps.exec, &la), spec_for(&deps.exec, &lb))
            else {
                continue;
            };
            let sa = BookSnapshot::from_order_book(&ba);
            let sb = BookSnapshot::from_order_book(&bb);
            if let (Some(ma), Some(mb)) = (sa.mid(), sb.mid()) {
                if let Some(dev_bps) = crate::market::catalog::MarketCatalog::price_deviation_bps(ma, mb) {
                    if dev_bps > max_diff {
                        continue;
                    }
                }
            }
            let skey = spread_state_key(&inst.id, &pk);
            let mut st_probe = {
                let states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
                states.get(&skey).cloned().unwrap_or_default()
            };
            let Some(detail) = spread::evaluate_detailed(
                &sa,
                &sb,
                &spec_a,
                &spec_b,
                &candidate_inst.params,
                &mut st_probe,
                0.0,
                now,
            ) else {
                let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
                states.insert(skey, st_probe);
                continue;
            };
            // Pre-check margin affordability so an unaffordable symbol never
            // steals the slot from an affordable executable candidate.
            if let (Some(live_a), Some(live_b)) = (&live_a_opt, &live_b_opt) {
                let ia = &detail.intents[0];
                let ib = &detail.intents[1];
                let margin_a = ia.quantity * ia.price / candidate_inst.params.leverage_a.max(1.0);
                let margin_b = ib.quantity * ib.price / candidate_inst.params.leverage_b.max(1.0);
                if let Some(avail_a) = live_a.available_usd {
                    if margin_a > avail_a {
                        continue;
                    }
                }
                if let Some(avail_b) = live_b.available_usd {
                    if margin_b > avail_b {
                        continue;
                    }
                }
            }
            let hist_component = (prof.hist_daily_bps / 20.0).min(20.0);
            let score = detail.exec_net_bps * 0.7 + hist_component * 0.3;
            let is_better = match &best_exec {
                None => true,
                Some((b_score, b_idx, _, _, _, _, _)) => {
                    score > *b_score + 1e-6
                        || ((score - *b_score).abs() <= 1e-6 && idx < *b_idx)
                }
            };
            if is_better {
                best_exec = Some((score, idx, skey, st_probe, candidate_inst, detail, prof));
            }
        }

        if let Some((_, _, win_skey, win_state_cleared, sel, detail, prof)) = best_exec {
            {
                let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
                states.insert(win_skey, win_state_cleared);
            }
            log_auto_pool_ready(deps, inst, &sel, pool.len(), now);
            set_status_note(
                deps,
                &inst.id,
                sel.active_symbol.as_ref().map(|sym| {
                    format!(
                        "自动执行：{sym}（净 {:.1}bps ≥ 底 {:.1}bps | 轨 {:.1}/+{:.1}/-{:.1} | 日化 {:.0}bps）",
                        detail.exec_net_bps,
                        prof.auto_floor_bps,
                        prof.midline_bps,
                        prof.upper_bps,
                        prof.lower_bps,
                        prof.hist_daily_bps
                    )
                }),
            );
            return Some(ResolvedAuto {
                inst: sel,
                precomputed_spread: Some(detail.intents),
                precomputed_instant: None,
            });
        }

        if let Some((_, _, sel)) = best_idle {
            log_auto_pool_ready(deps, inst, &sel, pool.len(), now);
            return Some(ResolvedAuto {
                inst: sel,
                precomputed_spread: None,
                precomputed_instant: None,
            });
        }

        if ready_count > 0 {
            let note = format!("监控中（{ready_count} 个已录，0 个达标）");
            set_status_phase(deps, &inst.id, "monitoring");
            set_status_note(deps, &inst.id, Some(note));
            log_auto_pool_ready(deps, inst, inst, pool.len(), now);
            return None;
        }

        // Stable tie-breaking by pool order so equal-minute coins never flicker logs (N35).
        let (best_sym, best_mins) = pool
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
            .unwrap_or((pool[0].base_symbol.as_str(), 0));
        let _ = best_sym;
        let note = format!("录制中（{} 个标的）{best_mins}/30 分钟", pool.len());
        {
            let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
            let entry = stats.entry(inst.id.clone()).or_default();
            entry.status_phase = Some("recording".to_string());
            entry.status_note = Some(note.clone());
            entry.last_ready_log_ms = None;
        }
        skip(deps, inst, &note);
        return None;
    }

    // `spread_instant` auto mode: maintain a pool of up to `auto_pool_size`
    // unclaimed common symbols, keep their WS books subscribed, and evaluate
    // every fresh candidate with fees + hedge depth + margin upfront.
    let pool_limit = inst.params.effective_auto_pool_size();
    let instant_pool: Vec<&crate::market::catalog::CommonSymbolRank> = ranked
        .iter()
        .filter(|cand| {
            !claimed.contains(&(inst.leg_a.account_id.clone(), cand.symbol_a.clone()))
                && !claimed.contains(&(inst.leg_b.account_id.clone(), cand.symbol_b.clone()))
        })
        .take(pool_limit)
        .collect();
    if instant_pool.is_empty() {
        set_status_note(deps, &inst.id, Some("所有共同标的已被占用".to_string()));
        skip(deps, inst, "自动模式：所有共同标的已被其他策略占用");
        return None;
    }
    {
        let owner = format!("strategy:{}", inst.id);
        let mut wanted_keys = Vec::with_capacity(instant_pool.len() * 2);
        for cand in &instant_pool {
            wanted_keys.push((inst.leg_a.exchange_id.clone(), cand.symbol_a.clone()));
            wanted_keys.push((inst.leg_b.exchange_id.clone(), cand.symbol_b.clone()));
        }
        if !wanted_keys.is_empty() {
            deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
        }
    }

    let mut best_instant: Option<(f64, usize, StrategyInstance, instant::InstantEvalDetail)> = None;
    if let Some(ip) = inst.instant_params.as_ref() {
        for (idx, cand) in instant_pool.iter().enumerate() {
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
            let (Some(ba), Some(bb)) = (find_book(&deps.exec, &la), find_book(&deps.exec, &lb))
            else {
                continue;
            };
            if !guard::book_is_fresh(&deps.exec, &la, &ba, now)
                || !guard::book_is_fresh(&deps.exec, &lb, &bb, now)
            {
                continue;
            }
            let (Some(spec_a), Some(spec_b)) = (
                spec_for(&deps.exec, &la),
                spec_for(&deps.exec, &lb),
            ) else {
                continue;
            };
            let candidate_inst = apply_candidate(inst, cand, None);
            let sa = BookSnapshot::from_order_book(&ba);
            let sb = BookSnapshot::from_order_book(&bb);
            let ref_px = sa.best_bid().or_else(|| sa.best_ask()).unwrap_or(0.0);
            let eff_lev = candidate_inst
                .params
                .leverage_a
                .min(candidate_inst.params.leverage_b);
            let size_base = if ip.size_base > 0.0 {
                spread::align_qty(ip.size_base, spec_a.step_size, spec_b.step_size)
            } else if ref_px > 0.0
                && eff_lev > 0.0
                && spec_a.step_size > 0.0
                && spec_b.step_size > 0.0
            {
                let raw = candidate_inst.params.margin_per_leg_usd * eff_lev / ref_px;
                spread::align_qty(raw, spec_a.step_size, spec_b.step_size)
            } else {
                0.0
            };
            if size_base <= 0.0 {
                continue;
            }
            let Some(detail) =
                instant::evaluate_with_size_detailed(&sa, &sb, spec_a.tick_size, ip, size_base)
            else {
                continue;
            };
            if let (Some(live_a), Some(live_b)) = (&live_a_opt, &live_b_opt) {
                let maker_margin =
                    size_base * detail.maker_price / candidate_inst.params.leverage_a.max(1.0);
                let hedge_px = if detail.dir == InstantDir::Long {
                    sb.best_bid().unwrap_or(detail.maker_price)
                } else {
                    sb.best_ask().unwrap_or(detail.maker_price)
                };
                let hedge_margin =
                    size_base * hedge_px / candidate_inst.params.leverage_b.max(1.0);
                if let Some(avail_a) = live_a.available_usd {
                    if maker_margin > avail_a {
                        continue;
                    }
                }
                if let Some(avail_b) = live_b.available_usd {
                    if hedge_margin > avail_b {
                        continue;
                    }
                }
            }
            let is_better = match &best_instant {
                None => true,
                Some((b_edge, b_idx, _, _)) => {
                    detail.exec_net_bps > *b_edge + 1e-6
                        || ((detail.exec_net_bps - *b_edge).abs() <= 1e-6 && idx < *b_idx)
                }
            };
            if is_better {
                best_instant = Some((detail.exec_net_bps, idx, candidate_inst, detail));
            }
        }
    }

    if let Some((edge, _, sel, detail)) = best_instant {
        log_auto_pool_ready(deps, inst, &sel, instant_pool.len(), now);
        set_status_note(
            deps,
            &inst.id,
            sel.active_symbol
                .as_ref()
                .map(|sym| format!("自动执行：{sym}（净 {edge:.1}bps）")),
        );
        return Some(ResolvedAuto {
            inst: sel,
            precomputed_spread: None,
            precomputed_instant: Some(detail),
        });
    }

    let sel = apply_candidate(inst, instant_pool[0], None);
    log_auto_pool_ready(deps, inst, &sel, instant_pool.len(), now);
    Some(ResolvedAuto {
        inst: sel,
        precomputed_spread: None,
        precomputed_instant: None,
    })
}
/// Skip this round for one instance, logging only when the reason
/// changed since the last skip.
fn skip(deps: &RunnerDeps, inst: &StrategyInstance, reason: &str) {
    let is_recording = reason.starts_with("录制中");
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    let entry = stats.entry(inst.id.clone()).or_default();
    entry.status_phase = Some(if is_recording { "recording" } else { "paused" }.to_string());
    if !is_recording {
        entry.status_note = Some(reason.to_string());
    }
    if entry.last_skip.as_deref() != Some(reason) {
        entry.last_skip = Some(reason.to_string());
        drop(stats);
        let tag = if is_recording { "[录制中]" } else { "[暂停]" };
        log(deps, "info", format!("{tag} 策略 {} 跳过本轮：{reason}", inst.display_tag()));
    }
}

fn clear_skip(deps: &RunnerDeps, inst: &StrategyInstance) {
    let prev = {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.get_mut(&inst.id).and_then(|entry| {
            if entry.status_phase.as_deref() == Some("paused") {
                entry.status_phase = Some("monitoring".to_string());
            }
            entry.last_skip.take()
        })
    };
    if let Some(prev_reason) = prev {
        if !prev_reason.starts_with("录制中") {
            log(
                deps,
                "info",
                format!(
                    "[监控中] 策略 {} 已恢复正常监控（此前：{prev_reason}）",
                    inst.display_tag()
                ),
            );
        }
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
            format!("策略 {} 停用失败（{}）：{e}", inst.display_tag(), reason),
        );
        return;
    }
    invalidate_strategy_cache(&deps.db);
    deps.exec
        .streams
        .release_all_for(&format!("strategy:{}", inst.id));
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.last_error = Some(reason.to_string());
    }
    log(deps, "error", format!("策略 {} 已停用：{reason}", inst.display_tag()));
}


/// First-order check (C3/P1): verify that the first order for `(account_id, symbol)`
/// landed on the intended coin, then cache the verified pair so steady-state trades
/// pay 0 extra REST RTT before orphan rescue.
async fn verify_coin(deps: &RunnerDeps, leg: &LegRef, info: &OrderInfo) -> Result<(), String> {
    let Some(adapter) = deps.exec.sync.adapter(&leg.account_id) else {
        return Err("账户未连接".to_string());
    };
    let cache_key = (
        leg.account_id.clone(),
        leg.symbol.clone(),
        Arc::as_ptr(&adapter) as *const () as usize,
        deps.exec.catalog.catalog_version(),
    );
    if info.symbol == leg.symbol
        && deps
            .verified_coins
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&cache_key)
    {
        return Ok(());
    }
    if let Ok(orders) = adapter.get_open_orders(&leg.account_id).await {
        if let Some(o) = orders
            .iter()
            .find(|o| o.client_order_id == info.client_order_id)
        {
            if o.symbol == leg.symbol {
                deps.verified_coins
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(cache_key);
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
        Ok(q) if q.symbol == leg.symbol => {
            deps.verified_coins
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(cache_key);
            Ok(())
        }
        Ok(q) => Err(format!(
            "订单 coin 不符：期望 {}，实际 {}",
            leg.symbol, q.symbol
        )),
        // IOC orders on REST-only venues (e.g. Arcus) vanish from open-orders
        // immediately upon fill/partial-fill; if already terminal with a fill and
        // matching symbol, treat `unknownOid` as verified instead of false-disabling.
        Err(e)
            if info.status.is_terminal()
                && info.filled_quantity > 0.0
                && info.symbol == leg.symbol
                && e.to_string().contains("unknownOid") =>
        {
            deps.verified_coins
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(cache_key);
            Ok(())
        }
        Err(e) => Err(format!("首单校验查询失败：{e}")),
    }
}

async fn run_instance(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
    precomputed_intents: Option<Vec<spread::PlaceIntent>>,
) {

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
    } = match spread_engine::check_ready(&deps.exec, inst, now, last_trade_ts) {
        ReadyResult::Skip(reason) => return skip(deps, inst, &reason),
        ReadyResult::RecordOnly { book_a, book_b } => {
            let pair_key = premium::pair_key(&inst.leg_a, &inst.leg_b);
            let mut rec = deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(e) = rec.sample(&deps.db, &pair_key, &book_a, &book_b, now) {
                log(deps, "error", format!("溢价采样失败：{e}"));
            }
            return;
        }
        ReadyResult::Ready(ctx) => *ctx,
    };
    let net = net_qty(&live_a, &inst.leg_a.symbol);
    let snap_a = BookSnapshot::from_order_book(&book_a);
    let snap_b = BookSnapshot::from_order_book(&book_b);
    if let (Some(ma), Some(mb)) = (snap_a.mid(), snap_b.mid()) {
        if let Some(dev_bps) = crate::market::catalog::MarketCatalog::price_deviation_bps(ma, mb) {
            let max_diff = inst.params.effective_max_price_diff_bps();
            if dev_bps > max_diff && net.abs() < spec_a.step_size {
                return skip(
                    deps,
                    inst,
                    &format!(
                        "双边价差异常（{dev_bps:.1} bps > 上限 {max_diff:.0} bps，A={ma} / B={mb}），拒绝开仓"
                    ),
                );
            }
        }
    }
    clear_skip(deps, inst);
    let intents = if let Some(pre) = precomputed_intents {
        Some(pre)
    } else {
        let skey = spread_state_key(&inst.id, &premium::pair_key(&inst.leg_a, &inst.leg_b));
        let mut state = {
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.remove(&skey).unwrap_or_default()
        };
        let mut eval_params = inst.params.clone();
        if inst.mode != "auto" && !is_flat(net, spec_a.step_size) && eval_params.open_entry_spread_bps.is_none() {
            let (entry_sp, held_secs) =
                resolve_open_round_context(deps, inst, net, now);
            eval_params.open_entry_spread_bps = entry_sp;
            eval_params.open_held_secs = held_secs;
        }
        let out = spread::evaluate(
            &snap_a,
            &snap_b,
            &spec_a,
            &spec_b,
            &eval_params,
            &mut state,
            net,
            now,
        );
        {
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.insert(skey, state);
        }
        out
    };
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
    let is_closing = !is_flat(net, spec_a.step_size)
        && ((net > 0.0 && ia.side == "sell") || (net < 0.0 && ia.side == "buy"));
    // (17) Margin check applies ONLY to opening/adding orders: closing releases
    // margin (and must still fire when N37 has moved idle USD into isolated margin).
    let _margin_guard = if !is_closing {
        if inst.params.leverage_a <= 0.0 || inst.params.leverage_b <= 0.0 {
            return skip(deps, inst, "杠杆配置无效");
        }
        let margin_a = ia.quantity * ia.price / inst.params.leverage_a;
        let margin_b = ib.quantity * ib.price / inst.params.leverage_b;
        let Some(avail_a) = live_a.available_usd else {
            return skip(deps, inst, "无法获取 A 腿可用保证金，请确认账户已连接");
        };
        let Some(avail_b) = live_b.available_usd else {
            return skip(deps, inst, "无法获取 B 腿可用保证金，请确认账户已连接");
        };
        match deps.margin_res.try_reserve_pair(
            &inst.leg_a.account_id,
            margin_a,
            avail_a,
            &inst.leg_b.account_id,
            margin_b,
            avail_b,
        ) {
            Ok(guard) => Some(guard),
            Err(reason) => return skip(deps, inst, &reason),
        }
    } else {
        None
    };
    clear_skip(deps, inst);
    let dir_label = if ia.side == "sell" {
        "卖A买B"
    } else {
        "买A卖B"
    };
    if !is_closing {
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
    }
    // (c) Capability-driven pair IOC execution (closing orders send `reduce_only: true`):
    // - Sync + Sync: thin-leg-first sequential IOC.
    // - Sync + Async-ack: always send sync-IOC leg first for 1-RTT terminal fill/reject.
    // - Async-ack + Async-ack (e.g. Arcus + Lighter): fall back to concurrent `tokio::join!`
    //   so an async `Submitted` ack never stalls or swallows the second leg.
    let exec_mode = select_pair_exec_mode(
        venue_async_order_ack(&inst.leg_a.exchange_id),
        venue_async_order_ack(&inst.leg_b.exchange_id),
        &snap_a,
        &snap_b,
        &ia.side,
    );
    let first_leg_label = match exec_mode {
        PairExecMode::FirstA => "A",
        PairExecMode::FirstB => "B",
        PairExecMode::Concurrent => "并发",
    };
    let (ra, rb) = match exec_mode {
        PairExecMode::Concurrent => {
            tokio::join!(
                execution::place_order(&deps.exec, to_exec_intent(&inst.leg_a, ia, &origin, is_closing)),
                execution::place_order(&deps.exec, to_exec_intent(&inst.leg_b, ib, &origin, is_closing)),
            )
        }
        PairExecMode::FirstA => {
        let first_res =
            execution::place_order(&deps.exec, to_exec_intent(&inst.leg_a, ia, &origin, is_closing))
                .await;
        match first_res {
            Err(e) => {
                if is_expected_ioc_no_match(&e) {
                    log(
                        deps,
                        "info",
                        format!(
                            "[跳过] 策略 {} 先发薄腿（A {}）未成交，未发厚腿（零敞口）：{e}",
                            inst.display_tag(),
                            inst.leg_a.symbol
                        ),
                    );
                } else {
                    let err_msg = format!("先发薄腿失败：A {e}");
                    {
                        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                        stats.entry(inst.id.clone()).or_default().last_error =
                            Some(err_msg.clone());
                    }
                    log(deps, "error", format!("策略 {} {err_msg}", inst.display_tag()));
                    record_strategy_outcome(deps, inst, false, &err_msg);
                }
                return;
            }
            Ok(info) if !info.status.is_terminal() => {
                let st_a = info.status.label_zh();
                let mut coin_bad = false;
                if let Err(e) = verify_coin(deps, &inst.leg_a, &info).await {
                    coin_bad = true;
                    if let Some(adapter) = deps.exec.sync.adapter(&inst.leg_a.account_id) {
                        let _ = adapter
                            .cancel_order(
                                &inst.leg_a.account_id,
                                &info.client_order_id,
                                &inst.leg_a.symbol,
                            )
                            .await;
                    }
                    log(
                        deps,
                        "error",
                        format!(
                            "策略 {} 首单校验失败（{}）：{e}",
                            inst.display_tag(),
                            inst.leg_a.symbol
                        ),
                    );
                }
                set_status_phase(deps, &inst.id, "reconciling");
                set_status_note(deps, &inst.id, Some(format!("对账中（先发A={st_a}）")));
                log(
                    deps,
                    "warn",
                    format!(
                        "[对账中] 策略 {} 先发薄腿非终态（A={st_a}），暂不发厚腿，立即主动对账确认",
                        inst.display_tag()
                    ),
                );
                let needs_async_reconcile = matches!(
                    info.status,
                    crate::core::types::OrderStatus::Submitted
                        | crate::core::types::OrderStatus::Unresolved
                        | crate::core::types::OrderStatus::Pending
                );
                if needs_async_reconcile {
                    let r_a = Ok(info);
                    let r_b: Result<crate::core::types::OrderInfo, String> =
                        Err("未发送厚腿".to_string());
                    rescue::reconcile_pair_immediately(
                        deps,
                        inst,
                        &inst.leg_a,
                        &inst.leg_b,
                        &r_a,
                        &r_b,
                    )
                    .await;
                }
                if coin_bad {
                    disable_instance(deps, inst, "首单校验失败，订单 coin 与腿品种不符");
                }
                return;
            }
            Ok(info) if info.filled_quantity <= 0.0 => {
                log(
                    deps,
                    "info",
                    format!(
                        "[跳过] 策略 {} 先发薄腿（A {}）0 成交（{}），未发厚腿（零敞口）",
                        inst.display_tag(),
                        inst.leg_a.symbol,
                        info.status.label_zh()
                    ),
                );
                return;
            }
            Ok(info) => {
                let hedge_qty =
                    spread::align_qty(info.filled_quantity, spec_a.step_size, spec_b.step_size);
                let b_too_small = hedge_qty <= 0.0
                    || (!is_closing
                        && spec_b
                            .min_notional
                            .is_some_and(|m| hedge_qty * ib.price < m));
                let second_res = if b_too_small {
                    Err("先发薄腿部分成交量低于对冲腿最小名义价值，转孤腿平仓".to_string())
                } else {
                    let mut ib_adj = ib.clone();
                    ib_adj.quantity = hedge_qty;
                    execution::place_order(
                        &deps.exec,
                        to_exec_intent(&inst.leg_b, &ib_adj, &origin, is_closing),
                    )
                    .await
                };
                (Ok(info), second_res)
            }
        }
        }
        PairExecMode::FirstB => {
        let first_res =
            execution::place_order(&deps.exec, to_exec_intent(&inst.leg_b, ib, &origin, is_closing))
                .await;
        match first_res {
            Err(e) => {
                if is_expected_ioc_no_match(&e) {
                    log(
                        deps,
                        "info",
                        format!(
                            "[跳过] 策略 {} 先发薄腿（B {}）未成交，未发厚腿（零敞口）：{e}",
                            inst.display_tag(),
                            inst.leg_b.symbol
                        ),
                    );
                } else {
                    let err_msg = format!("先发薄腿失败：B {e}");
                    {
                        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                        stats.entry(inst.id.clone()).or_default().last_error =
                            Some(err_msg.clone());
                    }
                    log(deps, "error", format!("策略 {} {err_msg}", inst.display_tag()));
                    record_strategy_outcome(deps, inst, false, &err_msg);
                }
                return;
            }
            Ok(info) if !info.status.is_terminal() => {
                let st_b = info.status.label_zh();
                let mut coin_bad = false;
                if let Err(e) = verify_coin(deps, &inst.leg_b, &info).await {
                    coin_bad = true;
                    if let Some(adapter) = deps.exec.sync.adapter(&inst.leg_b.account_id) {
                        let _ = adapter
                            .cancel_order(
                                &inst.leg_b.account_id,
                                &info.client_order_id,
                                &inst.leg_b.symbol,
                            )
                            .await;
                    }
                    log(
                        deps,
                        "error",
                        format!(
                            "策略 {} 首单校验失败（{}）：{e}",
                            inst.display_tag(),
                            inst.leg_b.symbol
                        ),
                    );
                }
                set_status_phase(deps, &inst.id, "reconciling");
                set_status_note(deps, &inst.id, Some(format!("对账中（先发B={st_b}）")));
                log(
                    deps,
                    "warn",
                    format!(
                        "[对账中] 策略 {} 先发薄腿非终态（B={st_b}），暂不发厚腿，立即主动对账确认",
                        inst.display_tag()
                    ),
                );
                let needs_async_reconcile = matches!(
                    info.status,
                    crate::core::types::OrderStatus::Submitted
                        | crate::core::types::OrderStatus::Unresolved
                        | crate::core::types::OrderStatus::Pending
                );
                if needs_async_reconcile {
                    let r_a: Result<crate::core::types::OrderInfo, String> =
                        Err("未发送厚腿".to_string());
                    let r_b = Ok(info);
                    rescue::reconcile_pair_immediately(
                        deps,
                        inst,
                        &inst.leg_a,
                        &inst.leg_b,
                        &r_a,
                        &r_b,
                    )
                    .await;
                }
                if coin_bad {
                    disable_instance(deps, inst, "首单校验失败，订单 coin 与腿品种不符");
                }
                return;
            }
            Ok(info) if info.filled_quantity <= 0.0 => {
                log(
                    deps,
                    "info",
                    format!(
                        "[跳过] 策略 {} 先发薄腿（B {}）0 成交（{}），未发厚腿（零敞口）",
                        inst.display_tag(),
                        inst.leg_b.symbol,
                        info.status.label_zh()
                    ),
                );
                return;
            }
            Ok(info) => {
                let hedge_qty =
                    spread::align_qty(info.filled_quantity, spec_a.step_size, spec_b.step_size);
                let a_too_small = hedge_qty <= 0.0
                    || (!is_closing
                        && spec_a
                            .min_notional
                            .is_some_and(|m| hedge_qty * ia.price < m));
                let second_res = if a_too_small {
                    Err("先发薄腿部分成交量低于对冲腿最小名义价值，转孤腿平仓".to_string())
                } else {
                    let mut ia_adj = ia.clone();
                    ia_adj.quantity = hedge_qty;
                    execution::place_order(
                        &deps.exec,
                        to_exec_intent(&inst.leg_a, &ia_adj, &origin, is_closing),
                    )
                    .await
                };
                (second_res, Ok(info))
            }
        }
        }
    };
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
        log(deps, "error", format!("策略 {} {err_msg}", inst.display_tag()));
        record_strategy_outcome(deps, inst, false, &err_msg);
        return;
    }
    // I-3: Defer single-leg failure accounting / auto-disable until AFTER
    // orphan rescue finishes so public WS books remain live during rescue.
    let single_leg_err: Option<String> = if ra.is_err() || rb.is_err() {
        Some(format!(
            "单腿下单失败：A={:?} / B={:?}",
            ra.as_ref().err(),
            rb.as_ref().err()
        ))
    } else {
        None
    };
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
    set_status_phase(deps, &inst.id, "trading");
    let id_a = ra
        .as_ref()
        .map(|i| {
            let k = if !i.order_id.is_empty() { i.order_id.as_str() } else { i.client_order_id.as_str() };
            crate::core::util::short_id(k)
        })
        .unwrap_or_else(|_| "ERR".to_string());
    let id_b = rb
        .as_ref()
        .map(|i| {
            let k = if !i.order_id.is_empty() { i.order_id.as_str() } else { i.client_order_id.as_str() };
            crate::core::util::short_id(k)
        })
        .unwrap_or_else(|_| "ERR".to_string());
    let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
    let net_edge_l1 = if ia.side == "sell" {
        prem - inst.params.midline_bps - fees_bps
    } else {
        prem + inst.params.midline_bps - fees_bps
    };
    log(
        deps,
        "info",
        format!(
            "[交易中] 策略 {} 下单：{dir_label} {} @ A {} / B {}，溢价 {prem:.1} bps（净 {net_edge_l1:.1} / 中轴 {:.1} / 底 {:.1} / 先发 {first_leg_label} | A:{id_a} / B:{id_b}）",
            inst.display_tag(),
            fmt_num(ia.quantity),
            fmt_num(ia.price),
            fmt_num(ib.price),
            inst.params.midline_bps,
            inst.params.min_open_net_bps,
        ),
    );
    // (d) first-order check concurrently on both legs (C3/P1): cancel any
    // mismatched order immediately, but NEVER `return` before orphan rescue
    // below flattens any single-leg exposure!
    let mut coin_bad = false;
    let (va, vb) = tokio::join!(
        async {
            match &ra {
                Ok(info) => verify_coin(deps, &inst.leg_a, info).await.err(),
                Err(_) => None,
            }
        },
        async {
            match &rb {
                Ok(info) => verify_coin(deps, &inst.leg_b, info).await.err(),
                Err(_) => None,
            }
        },
    );
    for (leg, r, verr) in [(&inst.leg_a, &ra, va), (&inst.leg_b, &rb, vb)] {
        if let (Ok(info), Some(e)) = (r, verr) {
            coin_bad = true;
            if let Some(adapter) = deps.exec.sync.adapter(&leg.account_id) {
                let _ = adapter
                    .cancel_order(&leg.account_id, &info.client_order_id, &leg.symbol)
                    .await;
            }
            log(
                deps,
                "error",
                format!("策略 {} 首单校验失败（{}）：{e}", inst.display_tag(), leg.symbol),
            );
        }
    }
    // Never counter-flatten when either leg is still non-terminal
    // (Submitted / Pending / Open / Unresolved): async sequencers like Lighter
    // or Arcus (HTTP 202) may still fill milliseconds later, so flattening the
    // other leg immediately would create a naked single-leg position.
    let non_terminal_a = ra
        .as_ref()
        .is_ok_and(|info| !info.status.is_terminal());
    let non_terminal_b = rb
        .as_ref()
        .is_ok_and(|info| !info.status.is_terminal());
    if non_terminal_a || non_terminal_b {
        let st_a = ra
            .as_ref()
            .map(|i| i.status.label_zh())
            .unwrap_or("错误");
        let st_b = rb
            .as_ref()
            .map(|i| i.status.label_zh())
            .unwrap_or("错误");
        set_status_phase(deps, &inst.id, "reconciling");
        set_status_note(deps, &inst.id, Some(format!("对账中（A={st_a} / B={st_b}）")));
        log(
            deps,
            "warn",
            format!(
                "[对账中] 策略 {} 存在非终态订单（A={st_a} / B={st_b}），立即主动对账确认",
                inst.display_tag()
            ),
        );
        let needs_async_reconcile = [&ra, &rb].into_iter().any(|r| {
            r.as_ref().is_ok_and(|i| {
                matches!(
                    i.status,
                    crate::core::types::OrderStatus::Submitted
                        | crate::core::types::OrderStatus::Unresolved
                        | crate::core::types::OrderStatus::Pending
                )
            })
        });
        if needs_async_reconcile {
            rescue::reconcile_pair_immediately(deps, inst, &inst.leg_a, &inst.leg_b, &ra, &rb).await;
        }
        if coin_bad {
            disable_instance(deps, inst, "首单校验失败，订单 coin 与腿品种不符");
        }
        return;
    }
    // Balance the fills:
    // - Opening (`!is_closing`): reverse-flatten the leg that filled MORE
    //   (`reduce_only: true` closes the newly opened excess).
    // - Closing (`is_closing`): chase-close the leg that filled LESS in its
    //   original closing direction (`reduce_only: true` closes its remaining
    //   position; reversing the already-closed leg would try to re-open a
    //   position and get rejected with `Reduce only order would increase position`).
    let mut matched = fill_a.min(fill_b);
    let mut rescue_fill_a: Option<(f64, f64)> = None;
    let mut rescue_fill_b: Option<(f64, f64)> = None;
    let flip = |side: &str| if side == "sell" { "buy" } else { "sell" };
    // (is_leg_a, leg, orig_side, excess, fallback_px, spec)
    let rescue_plan: [(bool, &LegRef, &str, f64, f64, &MarketSpec); 2] = if is_closing {
        [
            (false, &inst.leg_b, flip(&ib.side), fill_a - matched, ib.price, &spec_b),
            (true, &inst.leg_a, flip(&ia.side), fill_b - matched, ia.price, &spec_a),
        ]
    } else {
        [
            (true, &inst.leg_a, ia.side.as_str(), fill_a - matched, ia.price, &spec_a),
            (false, &inst.leg_b, ib.side.as_str(), fill_b - matched, ib.price, &spec_b),
        ]
    };
    for (is_leg_a, leg, orig_side, excess, fallback_px, spec) in rescue_plan {
        if excess <= 0.0 {
            continue;
        }
        if excess < spec.step_size {
            log(
                deps,
                "info",
                format!("策略 {} 未匹配余量 {excess} 小于一步长，暂不补平", inst.display_tag()),
            );
            continue;
        }
        match rescue::rescue_orphan_with_base(
            &deps.exec,
            leg,
            orig_side,
            excess,
            fallback_px,
            &origin,
            inst.params.hedge_slippage_bps,
        )
        .await
        {
            Ok(info) => {
                let r_px = info.average_fill_price.or(info.price).unwrap_or(0.0);
                if is_closing && info.filled_quantity > 0.0 {
                    matched += info.filled_quantity;
                    if is_leg_a {
                        rescue_fill_a = Some((info.filled_quantity, r_px));
                    } else {
                        rescue_fill_b = Some((info.filled_quantity, r_px));
                    }
                }
                log(
                    deps,
                    "info",
                    format!(
                        "策略 {} 补平：{} {} x {excess} @ {}",
                        inst.display_tag(),
                        leg.symbol,
                        info.side,
                        r_px
                    ),
                );
            }
            Err(e) => {
                let msg = format!("补平失败：{e}（策略保持启用，下轮将由双边 REST 复核继续重试救腿）");
                log(deps, "error", format!("策略 {} {msg}", inst.display_tag()));
                let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                stats.entry(inst.id.clone()).or_default().last_error = Some(msg);
                return;
            }
        }
    }
    // C3: disable AFTER orphan rescue has flattened any single-leg exposure.
    if coin_bad {
        disable_instance(deps, inst, "首单校验失败，订单 coin 与腿品种不符");
        return;
    }
    // I-3: Record outcome (and trigger auto-disable + WS stream release if
    // consecutive failure threshold is reached) only AFTER orphan rescue has
    // safely flattened any excess leg.
    if let Some(ref err_msg) = single_leg_err {
        record_strategy_outcome(deps, inst, false, err_msg);
    } else {
        record_strategy_outcome(deps, inst, true, "");
    }
    // Phase 4: record completed round in `strategy_records` when closing,
    // or track open round when opening from flat.
    if matched > 0.0 {
        let base_px_a = ra
            .as_ref()
            .ok()
            .and_then(|i| i.average_fill_price.or(i.price))
            .unwrap_or(ia.price);
        let base_px_b = rb
            .as_ref()
            .ok()
            .and_then(|i| i.average_fill_price.or(i.price))
            .unwrap_or(ib.price);
        let px_a = match rescue_fill_a {
            Some((rq, rpx)) if rq > 0.0 && rpx > 0.0 => {
                if fill_a > 0.0 {
                    (fill_a * base_px_a + rq * rpx) / (fill_a + rq)
                } else {
                    rpx
                }
            }
            _ => base_px_a,
        };
        let px_b = match rescue_fill_b {
            Some((rq, rpx)) if rq > 0.0 && rpx > 0.0 => {
                if fill_b > 0.0 {
                    (fill_b * base_px_b + rq * rpx) / (fill_b + rq)
                } else {
                    rpx
                }
            }
            _ => base_px_b,
        };
        let closing = !is_flat(net, spec_a.step_size)
            && ((net > 0.0 && ia.side == "sell") || (net < 0.0 && ia.side == "buy"));
        if closing {
            record_round_close(deps, inst, Some(matched), px_a, px_b, "signal_close", now, Some(&live_a), Some(&live_b));
        } else {
            record_round_open(deps, inst, &ia.side, matched, px_a, px_b, now);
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
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(entry) = stats.get_mut(&inst.id) {
        entry.last_error = None;
    }
}

/// Instant spread (kind "spread_instant"): leg_a is the maker leg,
/// leg_b the market leg. A signal fires when the net-of-fees edge
/// exceeds `enter_bps`; the maker executor then posts on the maker
/// leg and IOC-hedges on the market leg. A rejected maker order or
/// a no-fill cancel abandons the signal — never a market order.
/// The net-exposure check runs every round: |maker + market| over
/// 2 × size_base disables the instance.
async fn run_instant_instance(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
    precomputed_signal: Option<instant::InstantEvalDetail>,
) {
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
        spec_b,
    } = match instant_engine::check_ready(&deps.exec, inst, now, last_trade_ts) {
        ReadyResult::Skip(reason) => return skip(deps, inst, &reason),
        ReadyResult::RecordOnly { book_a, book_b } => {
            let pair_key = premium::pair_key(&inst.leg_a, &inst.leg_b);
            let mut rec = deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
            if let Err(e) = rec.sample(&deps.db, &pair_key, &book_a, &book_b, now) {
                log(deps, "error", format!("溢价采样失败：{e}"));
            }
            return;
        }
        ReadyResult::Ready(ctx) => *ctx,
    };
    let snap_a = BookSnapshot::from_order_book(&book_a);
    let snap_b = BookSnapshot::from_order_book(&book_b);
    let ref_px = snap_a
        .best_bid()
        .or_else(|| snap_a.best_ask())
        .unwrap_or(0.0);
    // H5: derive `size_base` in Decimal aligned to `lcm(step_a, step_b)` using
    // the tighter of both legs' leverages (`min(lev_a, lev_b)`), eliminating
    // IEEE-754 float drift (`3.0 * 0.1 = 0.30000000000000004`) and unhedgeable B-leg dust.
    let eff_lev = inst.params.leverage_a.min(inst.params.leverage_b);
    let size_base = if p.size_base > 0.0 {
        spread::align_qty(p.size_base, spec_a.step_size, spec_b.step_size)
    } else if ref_px > 0.0 && eff_lev > 0.0 && spec_a.step_size > 0.0 && spec_b.step_size > 0.0 {
        let raw = inst.params.margin_per_leg_usd * eff_lev / ref_px;
        spread::align_qty(raw, spec_a.step_size, spec_b.step_size)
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
    // (9) Net exposure: never trust raw WS cache to disable the strategy;
    // route through dual-leg authoritative REST orphan/exposure rescue and
    // keep the strategy enabled so it retries cleanly if needed.
    let net = net_qty(&live_a, &inst.leg_a.symbol) + net_qty(&live_b, &inst.leg_b.symbol);
    if net.abs() > 2.0 * size_base {
        let _ = rescue::check_holding_orphan(deps, inst, &inst.leg_a, &inst.leg_b).await;
        return skip(
            deps,
            inst,
            &format!("净敞口超限（{net} > {}），已触发双边 REST 复核救腿", 2.0 * size_base),
        );
    }
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.entry(inst.id.clone()).or_default().last_eval_ms = Some(now);
    }
    let Some((dir, maker_price)) = precomputed_signal
        .map(|d| (d.dir, d.maker_price))
        .or_else(|| instant::evaluate_with_size(&snap_a, &snap_b, spec_a.tick_size, p, size_base))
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
    let is_closing = !is_flat(pos_a, spec_a.step_size)
        && ((pos_a > 0.0 && !is_long) || (pos_a < 0.0 && is_long));
    // H6: clamp closing order quantity to `|pos_a|` aligned to both legs' steps
    // so a closing signal can NEVER overshoot and flip the position.
    let order_size = if is_closing {
        let clamped = spread::align_qty(size_base.min(pos_a.abs()), spec_a.step_size, spec_b.step_size);
        if clamped <= 0.0 {
            return;
        }
        clamped
    } else {
        size_base
    };
    let hedge_price = if is_long {
        snap_b.best_bid().unwrap_or(maker_price)
    } else {
        snap_b.best_ask().unwrap_or(maker_price)
    };
    // H7: acquire atomic `MarginReservations` guard for opening orders so
    // concurrent strategies sharing an account cannot double-spend `available_usd`
    // across the 1.5s maker wait window.
    let _margin_guard = if !is_closing {
        if inst.params.leverage_a <= 0.0 || inst.params.leverage_b <= 0.0 {
            return skip(deps, inst, "杠杆配置无效");
        }
        let maker_margin = order_size * maker_price / inst.params.leverage_a;
        let Some(avail_a) = live_a.available_usd else {
            return skip(deps, inst, "无法获取挂单腿可用保证金，请确认账户已连接");
        };
        if maker_margin > avail_a {
            return skip(
                deps,
                inst,
                &format!("挂单腿所需保证金 {maker_margin:.2}，可用 {avail_a:.2}"),
            );
        }
        let hedge_margin = order_size * hedge_price / inst.params.leverage_b;
        let Some(avail_b) = live_b.available_usd else {
            return skip(deps, inst, "无法获取市价腿可用保证金，请确认账户已连接");
        };
        if hedge_margin > avail_b {
            return skip(
                deps,
                inst,
                &format!("市价腿所需保证金 {hedge_margin:.2}，可用 {avail_b:.2}"),
            );
        }
        let guard = match deps.margin_res.try_reserve_pair(
            &inst.leg_a.account_id,
            maker_margin,
            avail_a,
            &inst.leg_b.account_id,
            hedge_margin,
            avail_b,
        ) {
            Ok(g) => g,
            Err(reason) => return skip(deps, inst, &reason),
        };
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
        Some(guard)
    } else {
        None
    };
    let qty = if is_long { order_size } else { -order_size };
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
            reduce_only: is_closing,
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
                if closing {
                    record_round_close(
                        deps,
                        inst,
                        Some(filled_f),
                        maker_price,
                        hedge_price,
                        "instant_close",
                        now,
                        Some(&live_a),
                        Some(&live_b),
                    );
                } else {
                    record_round_open(deps, inst, side_a, filled_f, maker_price, hedge_price, now);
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
            let clean_err = crate::core::util::sanitize_error(&err);
            let msg = format!("对冲/补平失败：{clean_err}（已触发双边 REST 复核补平残仓）");
            log(deps, "error", format!("[敞口补平] {} {msg}", inst.display_tag()));
            // C4: ALWAYS refresh `stats.last_trade_ts` (enforces cooldown & new-book gate)
            // and count consecutive failures AFTER orphan rescue so repeated hedge
            // rejections can never trap the strategy in an infinite capital-bleed loop.
            {
                let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                stats.entry(inst.id.clone()).or_default().last_trade_ts =
                    Some(book_a.ts.max(book_b.ts).max(now));
            }
            let _ = rescue::check_holding_orphan(deps, inst, &inst.leg_a, &inst.leg_b).await;
            record_strategy_outcome(deps, inst, false, &msg);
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

    let pnl_of = |live: &Option<crate::core::types::AccountLive>, sym: &str| -> f64 {
        live.as_ref()
            .and_then(|l| l.positions.iter().find(|p| p.symbol == sym))
            .map(|p| p.unrealized_pnl)
            .unwrap_or(0.0)
    };
    // C9: prefer AccountLive mark_price -> MarketCatalog quote -> entry_price.
    let mark_a = rescue::fallback_px_for(exec, live_a.as_ref(), &leg_a.exchange_id, &leg_a.symbol);
    let mark_b = rescue::fallback_px_for(exec, live_b.as_ref(), &leg_b.exchange_id, &leg_b.symbol);
    let upnl_a = pnl_of(&live_a, &leg_a.symbol);
    let upnl_b = pnl_of(&live_b, &leg_b.symbol);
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
                fee_usd += qty * px * (db.cached_account_fees(&leg_a.account_id).map(|(_, t)| t / 100.0).unwrap_or_else(|| inst.params.effective_fee_a() / 10_000.0));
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
                fee_usd += qty * px * (db.cached_account_fees(&leg_b.account_id).map(|(_, t)| t / 100.0).unwrap_or_else(|| inst.params.effective_fee_b() / 10_000.0));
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
            "策略",
            format!("策略 {} 手动平仓部分/全部失败：{msg}", crate::core::util::short_id(strategy_id)),
        );
        return Err(msg);
    }

    let summary = format!("已平仓 {closed_legs} 条腿");
    exec.bus.log(
        "info",
        "策略",
        format!("策略 {} 手动平仓完成：{summary}", crate::core::util::short_id(strategy_id)),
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
        fill_both(&h);
        run_round(&h.deps, now).await;
        // Thin-leg-first sequential placement: once Leg A fills, Leg B is placed.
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
        // Re-inject leg B's book older than STALE_MS (10s): stale.
        let old = book(
            "entropy",
            "io:BTC",
            &[(89990.0, 1.0)],
            &[(90000.0, 1.0)],
            now - spread::STALE_MS - 1_000,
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
            0,
            "unfilled resting first leg must not fire second leg"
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
    async fn entry_orders_are_ioc() {
        let now = now_ms();
        let h = harness(now).await;
        fill_both(&h);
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
        assert_eq!(placed_a.len(), 2, "entry + hedge on A");
        assert_eq!(placed_b.len(), 1, "entry on B");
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
    }

    #[tokio::test]
    async fn no_fill_places_no_protection_and_keeps_evaluating() {
        let now = now_ms();
        let h = harness(now).await;
        run_round(&h.deps, now).await;
        // Nothing filled on first leg: second leg is NOT sent (zero orphan risk),
        // no protection, no hedge, instance stays enabled.
        let placed_a = placed(&h.fake_a);
        let placed_b = placed(&h.fake_b);
        assert_eq!(placed_a.len(), 1);
        assert_eq!(placed_b.len(), 0);
        assert_eq!(placed_a[0].order_type, "ioc");
        assert!(placed_a.iter().all(|r| r.trigger_px.is_none()));
        assert!(instance_enabled(&h.deps, &h.inst_id));
        // The exchange cancels the unfilled IOC remainder; the next
        // round evaluates and fires again.
        set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Canceled);
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 2, "round 2 fires again");
        assert_eq!(placed(&h.fake_b).len(), 0);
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
        // v4.0 event-driven Actor: book updates every 10ms wake the actor
        // immediately (<100ms) instead of waiting for a 200ms batch timer.
        for w in seen.windows(2) {
            let gap = w[1].duration_since(w[0]);
            assert!(
                gap <= Duration::from_millis(150),
                "event-driven round gap {gap:?} should be faster than legacy 200ms polling"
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

    /// Cold-start rule: before the first authoritative REST sync (`ts == 0`), strategy skips;
    /// once synced (`ts > 0`) and connected/non-degraded, strategy fires even if `ts` is > 5s old.
    #[tokio::test]
    async fn position_snapshot_older_than_3s_skips() {
        let now = now_ms();
        let h = harness(now).await;
        set_live_ts(&h.deps, "acc-a", 0);
        set_live_ts(&h.deps, "acc-b", 0);
        run_round(&h.deps, now).await;
        assert!(
            placed(&h.fake_a).is_empty(),
            "cold-start snapshot (ts == 0) must not fire"
        );
        set_live_ts(&h.deps, "acc-a", now - 8_000);
        set_live_ts(&h.deps, "acc-b", now - 8_000);
        run_round(&h.deps, now).await;
        assert_eq!(placed(&h.fake_a).len(), 1, "synced non-degraded account must fire");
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

    /// Net exposure over 2 × size_base (0.1) blocks new opens and routes
    /// through dual-leg REST orphan/exposure rescue without disabling the strategy.
    #[tokio::test]
    async fn instant_net_exposure_over_limit_skips_and_keeps_enabled() {
        let now = now_ms();
        let h = instant_harness(now, true).await;
        set_position(&h.deps, "acc-a", "BTC", "long", 0.20);
        set_position(&h.deps, "acc-b", "io:BTC", "short", 0.05);
        run_round(&h.deps, now).await;
        assert!(
            instance_enabled(&h.deps, &h.inst_id),
            "must remain enabled for REST rescue retry"
        );
        let orders_a = placed(&h.fake_a);
        assert!(
            orders_a.iter().all(|o| o.reduce_only),
            "must block new opens (only reduce_only imbalance rescue allowed): {orders_a:?}"
        );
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

    fn set_position_pnl(
        deps: &RunnerDeps,
        account_id: &str,
        symbol: &str,
        side: &str,
        qty: f64,
        entry_price: f64,
        unrealized_pnl: f64,
    ) {
        let live_map = deps.exec.sync.live_map();
        let mut map = live_map.write().unwrap();
        if let Some(live) = map.get_mut(account_id) {
            live.positions.retain(|p| p.symbol != symbol);
            live.positions.push(crate::core::types::LivePosition {
                symbol: symbol.to_string(),
                side: side.to_string(),
                qty,
                entry_price,
                mark_price: entry_price,
                unrealized_pnl,
            });
        }
    }

    fn set_margin_params(
        deps: &RunnerDeps,
        inst_id: &str,
        margin: f64,
        lev_a: f64,
        lev_b: f64,
        pairs: f64,
    ) {
        let inst = load_strategies(&deps.db)
            .unwrap()
            .into_iter()
            .find(|i| i.id == inst_id)
            .unwrap();
        let mut input = crate::strategy::SaveStrategyInput {
            id: Some(inst.id),
            kind: inst.kind,
            mode: inst.mode,
            enabled: inst.enabled,
            record_only: inst.record_only,
            leg_a: inst.leg_a,
            leg_b: inst.leg_b,
            params: inst.params,
            instant_params: inst.instant_params,
        };
        input.params.margin_per_leg_usd = margin;
        input.params.leverage_a = lev_a;
        input.params.leverage_b = lev_b;
        input.params.pairs = pairs;
        crate::strategy::save_strategy(&deps.db, &deps.exec.sync, input)
            .unwrap();
    }

    fn set_available_none(deps: &RunnerDeps, account_id: &str) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        if let Some(live) = m.get_mut(account_id) {
            live.available_usd = None;
        }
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
        set_margin_params(&h.deps, &h.inst_id, 5000.0, 1.0, 1.0, 2.0);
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
        input.params.pairs = 2.0;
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

    #[tokio::test]
    async fn record_round_close_handles_partial_close_and_restart_fallback() {
        let now = now_ms();
        let h = harness(now).await;
        let mut inst = cached_strategies(&h.deps.db)
            .unwrap()
            .into_iter()
            .find(|s| s.id == h.inst_id)
            .unwrap();
        inst.active_symbol = Some("BTC".to_string());
        inst.params.fee_bps_a = 0.0;
        inst.params.fee_bps_b = 0.0;
        inst.params.fee_a_bps = Some(0.0);
        inst.params.fee_b_bps = Some(0.0);

        // Open 0.5, add 0.5 -> weighted avg entry 101 / 101, qty 1.0
        record_round_open(&h.deps, &inst, "sell", 0.5, 100.0, 100.0, now);
        record_round_open(&h.deps, &inst, "sell", 0.5, 102.0, 102.0, now + 1000);
        // Partial close 0.6 -> writes record AND keeps 0.4 remaining
        record_round_close(
            &h.deps,
            &inst,
            Some(0.6),
            100.0,
            101.0,
            "signal_close",
            now + 2000,
            None,
            None,
        );
        assert_eq!(h.deps.db.list_strategy_records(10).unwrap().len(), 1);
        assert!(h.deps.open_rounds.lock().unwrap().contains_key(&inst.id));
        // Final close 0.4 -> writes 2nd record and clears open_rounds
        record_round_close(
            &h.deps,
            &inst,
            Some(0.4),
            100.0,
            101.0,
            "signal_close",
            now + 3000,
            None,
            None,
        );
        assert_eq!(h.deps.db.list_strategy_records(10).unwrap().len(), 2);
        assert!(!h.deps.open_rounds.lock().unwrap().contains_key(&inst.id));

        // I1 restart full-close fallback: capture pre-order live snapshots, then
        // flatten live positions to 0 (simulating `place_order` completing before
        // `record_round_close`), and verify gross PnL uses pre-order entry prices.
        set_position_pnl(&h.deps, "acc-a", &inst.leg_a.symbol, "short", 1.0, 100.0, 0.0);
        set_position_pnl(&h.deps, "acc-b", &inst.leg_b.symbol, "long", 1.0, 99.0, 0.0);
        let pre_a = live_of(&h.deps.exec, "acc-a").unwrap();
        let pre_b = live_of(&h.deps.exec, "acc-b").unwrap();
        set_position(&h.deps, "acc-a", &inst.leg_a.symbol, "short", 0.0);
        set_position(&h.deps, "acc-b", &inst.leg_b.symbol, "long", 0.0);
        record_round_close(
            &h.deps,
            &inst,
            Some(1.0),
            98.0,
            99.0,
            "signal_close",
            now + 4000,
            Some(&pre_a),
            Some(&pre_b),
        );
        let recs = h.deps.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 3);
        // Short A @ 100 -> 98 (+2.0), Long B @ 99 -> 99 (0.0) => net +2.0 (not 0.0!)
        assert!((recs[0].net_pnl_usd - 2.0).abs() < 1e-6);
    }


    fn auto_test_row(
        exchange_id: &str,
        symbol: &str,
        _base_symbol: &str,
        bid: f64,
        ask: f64,
        min_notional: Option<f64>,
    ) -> crate::core::market::MarketInfo {
        let ins = crate::core::market::Instrument {
            exchange_id: exchange_id.to_string(),
            symbol: symbol.to_string(),
            tick_size: Some(0.01),
            step_size: Some(0.01),
            min_notional,
            max_leverage: Some(5.0),
            funding_interval_h: Some(1.0),
            settlement_currency: "USDC".to_string(),
            market_id: None,
            status: "trading".to_string(),
            updated_at: 1,
        };
        let mut q = crate::core::market::Quote::default();
        q.bid_px = Some(bid);
        q.ask_px = Some(ask);
        q.mid_px = Some((bid + ask) * 0.5);
        q.volume_24h_usd = Some(1_000_000.0);
        crate::core::market::MarketInfo::assemble(&ins, &q)
    }

    /// Auto `spread` single-pass executable selection:
    /// Candidate A (`THIN`) has a huge L1 spike (+25 bps) but only 0.01 depth
    /// (fails `min_notional = 10`). Candidate B (`DEEP`) has a real executable
    /// +12 bps edge with ample depth. Auto mode must skip `THIN`, select `DEEP`,
    /// apply its auto p90 bands, and return precomputed intents directly.
    #[tokio::test]
    async fn auto_spread_selects_executable_candidate_over_thin_l1_spike() {
        let now = now_ms();
        let h = harness(now).await;
        h.deps.exec.catalog.store(
            "hyperliquid",
            vec![
                auto_test_row("hyperliquid", "THIN", "THIN", 100.25, 100.30, Some(10.0)),
                auto_test_row("hyperliquid", "DEEP", "DEEP", 100.12, 100.15, Some(10.0)),
            ],
        );
        h.deps.exec.catalog.store(
            "entropy",
            vec![
                auto_test_row("entropy", "io:THIN", "THIN", 99.95, 100.00, Some(10.0)),
                auto_test_row("entropy", "io:DEEP", "DEEP", 99.95, 100.00, Some(10.0)),
            ],
        );

        // Seed 35 minutes of calm history (midline ~ 0, p90 band ~ 3 bps) for both.
        {
            let conn = h.deps.db.lock();
            let base_min = now / 60_000 * 60_000;
            for sym in ["THIN", "DEEP"] {
                let pk = format!("hyperliquid|{sym}|entropy|io:{sym}");
                for i in 0..35 {
                    let ts = base_min - (35 - i) * 60_000;
                    conn.execute(
                        "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                           premium_open, premium_high, premium_low, premium_close, premium_mean,
                           premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                         VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 6.0, 6.0, 30)",
                        rusqlite::params![pk, ts],
                    )
                    .unwrap();
                }
            }
        }

        for b in [
            // THIN: huge +25 bps L1 spike, but size 0.01 ($1 < min_notional $10).
            book("hyperliquid", "THIN", &[(100.25, 0.01)], &[(100.30, 5.0)], now),
            book("entropy", "io:THIN", &[(99.95, 5.0)], &[(100.00, 5.0)], now),
            // DEEP: real +12 bps edge with 5.0 depth ($500).
            book("hyperliquid", "DEEP", &[(100.12, 5.0)], &[(100.15, 5.0)], now),
            book("entropy", "io:DEEP", &[(99.95, 5.0)], &[(100.00, 5.0)], now),
        ] {
            h.deps
                .exec
                .streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }

        let mut auto_inst = cached_strategies(&h.deps.db)
            .unwrap()
            .into_iter()
            .find(|s| s.id == h.inst_id)
            .unwrap();
        auto_inst.mode = "auto".into();
        auto_inst.active_symbol = None;
        auto_inst.leg_a.symbol.clear();
        auto_inst.leg_b.symbol.clear();
        auto_inst.params.persist_sec = 0.0;
        auto_inst.params.fee_bps_a = 0.0;
        auto_inst.params.fee_bps_b = 0.0;
        auto_inst.params.fee_a_bps = Some(0.0);
        auto_inst.params.fee_b_bps = Some(0.0);
        auto_inst.params.margin_per_leg_usd = 100.0;

        let resolved = resolve_auto_instance(&h.deps, &auto_inst, now)
            .expect("auto mode must resolve DEEP");
        assert_eq!(resolved.inst.active_symbol.as_deref(), Some("DEEP"));
        assert!(
            resolved.precomputed_spread.is_some(),
            "must return precomputed executable intents directly"
        );
    }

    /// Auto `spread_instant` pool selection:
    /// Candidate A (`THIN`) ranks #1 by raw spread but lacks B-leg depth.
    /// Candidate B (`DEEP`) has sufficient B-leg depth and positive post-fee edge.
    /// Auto instant must skip `THIN` and pick `DEEP` with a precomputed signal.
    #[tokio::test]
    async fn auto_instant_selects_highest_executable_net_edge_in_pool() {
        let now = now_ms();
        let h = instant_harness(now, true).await;
        h.deps.exec.catalog.store(
            "hyperliquid",
            vec![
                auto_test_row("hyperliquid", "THIN", "THIN", 99.90, 100.00, None),
                auto_test_row("hyperliquid", "DEEP", "DEEP", 99.90, 100.00, None),
            ],
        );
        h.deps.exec.catalog.store(
            "entropy",
            vec![
                auto_test_row("entropy", "io:THIN", "THIN", 100.40, 100.45, None),
                auto_test_row("entropy", "io:DEEP", "DEEP", 100.25, 100.30, None),
            ],
        );

        for b in [
            // THIN: B-leg bid depth is only 0.01 (< size_base 0.05) -> rejected!
            book("hyperliquid", "THIN", &[(99.90, 5.0)], &[(100.00, 5.0)], now),
            book("entropy", "io:THIN", &[(100.40, 0.01)], &[(100.45, 5.0)], now),
            // DEEP: B-leg bid depth is 5.0 (>= size_base 0.05) -> executable!
            book("hyperliquid", "DEEP", &[(99.90, 5.0)], &[(100.00, 5.0)], now),
            book("entropy", "io:DEEP", &[(100.25, 5.0)], &[(100.30, 5.0)], now),
        ] {
            h.deps
                .exec
                .streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }

        let mut auto_inst = cached_strategies(&h.deps.db)
            .unwrap()
            .into_iter()
            .find(|s| s.id == h.inst_id)
            .unwrap();
        auto_inst.mode = "auto".into();
        auto_inst.active_symbol = None;
        auto_inst.leg_a.symbol.clear();
        auto_inst.leg_b.symbol.clear();

        let resolved = resolve_auto_instance(&h.deps, &auto_inst, now)
            .expect("auto instant must resolve DEEP");
        assert_eq!(resolved.inst.active_symbol.as_deref(), Some("DEEP"));
        assert!(
            resolved.precomputed_instant.is_some(),
            "must return precomputed instant signal directly"
        );
    }

    #[test]
    fn pick_thin_leg_first_prefers_shallower_depth_and_wider_spread() {
        let thin_a = BookSnapshot {
            bids: vec![(100.0, 1.0)],
            asks: vec![(100.1, 1.0)],
            last_update_ms: 1000,
        };
        let deep_b = BookSnapshot {
            bids: vec![(100.0, 20.0)],
            asks: vec![(100.1, 20.0)],
            last_update_ms: 1000,
        };
        assert!(pick_thin_leg_first(&thin_a, &deep_b, "sell"));
        assert!(!pick_thin_leg_first(&deep_b, &thin_a, "sell"));

        // Equal depth: wider own bid-ask spread goes first.
        let tight = BookSnapshot {
            bids: vec![(100.00, 10.0)],
            asks: vec![(100.01, 10.0)],
            last_update_ms: 1000,
        };
        let wide = BookSnapshot {
            bids: vec![(99.90, 10.0)],
            asks: vec![(100.10, 10.0)],
            last_update_ms: 1000,
        };
        assert!(!pick_thin_leg_first(&tight, &wide, "buy"));
        assert!(pick_thin_leg_first(&wide, &tight, "buy"));
    }

    #[test]
    fn expected_ioc_no_match_is_classified_separately_from_transport_errors() {
        assert!(is_expected_ioc_no_match(
            "Order could not immediately match against any resting orders. asset=200017"
        ));
        assert!(is_expected_ioc_no_match("IOC 委托未成交"));
        assert!(!is_expected_ioc_no_match("HTTP 502 bad gateway"));
        assert!(!is_expected_ioc_no_match("invalid signature"));
    }

    #[test]
    fn select_pair_exec_mode_handles_sync_and_async_venues() {
        let thin_a = BookSnapshot {
            bids: vec![(100.0, 1.0)],
            asks: vec![(100.1, 1.0)],
            last_update_ms: 1000,
        };
        let deep_b = BookSnapshot {
            bids: vec![(100.0, 20.0)],
            asks: vec![(100.1, 20.0)],
            last_update_ms: 1000,
        };
        // Both async-ack (Arcus / Lighter) -> Concurrent
        assert_eq!(
            select_pair_exec_mode(true, true, &thin_a, &deep_b, "sell"),
            PairExecMode::Concurrent
        );
        // Sync A + Async B -> always FirstA even when B is thinner
        assert_eq!(
            select_pair_exec_mode(false, true, &deep_b, &thin_a, "sell"),
            PairExecMode::FirstA
        );
        // Async A + Sync B -> always FirstB even when A is thinner
        assert_eq!(
            select_pair_exec_mode(true, false, &thin_a, &deep_b, "sell"),
            PairExecMode::FirstB
        );
        // Both sync -> delegates to thin-leg-first
        assert_eq!(
            select_pair_exec_mode(false, false, &thin_a, &deep_b, "sell"),
            PairExecMode::FirstA
        );
        assert_eq!(
            select_pair_exec_mode(false, false, &deep_b, &thin_a, "sell"),
            PairExecMode::FirstB
        );
    }

    #[tokio::test]
    async fn resolve_open_round_context_releases_guard_after_restart() {
        let now = now_ms();
        let h = harness(now).await;
        let inst = cached_strategies(&h.deps.db)
            .unwrap()
            .into_iter()
            .find(|s| s.id == h.inst_id)
            .unwrap();
        // Empty `open_rounds` (post-restart inherited position): must return (None, 3600.0)
        // so the +2.0 bps time lock never jams old positions.
        let (sp_empty, held_empty) = resolve_open_round_context(&h.deps, &inst, 1.0, now);
        assert!(sp_empty.is_none());
        assert!(held_empty >= 3600.0);

        // Populated `open_rounds`: returns exact realized entry spread and elapsed seconds.
        h.deps
            .open_rounds
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                inst.id.clone(),
                OpenRound {
                    opened_at: now - 600_000,
                    symbol: "BTC".to_string(),
                    exchange_a: inst.leg_a.exchange_id.clone(),
                    exchange_b: inst.leg_b.exchange_id.clone(),
                    entry_px_a: 100.0,
                    entry_px_b: 100.1,
                    qty: 1.0,
                    side_a: "buy".to_string(),
                    notional_usd: 100.05,
                    entry_fee_usd: 0.0,
                },
            );
        let (sp_live, held_live) = resolve_open_round_context(&h.deps, &inst, 1.0, now);
        assert!((sp_live.unwrap() - 10.0).abs() < 1e-4);
        assert!((held_live - 600.0).abs() < 1e-6);
    }
}
