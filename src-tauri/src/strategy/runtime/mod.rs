//! Strategy runtime & actor supervisor (strategy-agnostic platform layer).
//!
//! Owns `RunnerDeps`, per-strategy event-driven Actor scheduling, `run_round`,
//! in-memory Auto symbol leases, consecutive-failure tracking, isolated-margin
//! top-ups, first-order coin verification, and manual strategy flatten.
//!
//! Contains ZERO strategy-specific business rules: dispatches strictly to
//! `super::spread::run_tick` or `super::instant::run_tick`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use futures_util::future::join_all;

use crate::core::precision::is_flat;
use crate::core::types::{OrderBook, OrderInfo, ShutdownBarrier};
use crate::core::util::now_ms;
use crate::data_engine::{DataEngine, StrategyRecord};
use crate::execution::{self, ExecDeps};

use super::guard::{live_of, net_qty, spec_for};
use super::rescue;
use super::spread::premium::{self, RecorderState};
use super::spread::SpreadState;
use super::{
    load_strategies, set_strategy_enabled, update_active_symbol, LegRef, StrategyInstance,
    StrategyStatsMap,
};

/// Warm-up: an exchange with no successful runner request inside
/// this window gets one light read before any order is placed.
const WARMUP_IDLE_MS: i64 = 60_000;
const ROUND_MS: u64 = 200;

/// Per-DB in-memory strategy list cache (B5): avoids SQLite reads on the
/// event-driven hot path while keeping parallel test DBs isolated by `db_path`.
static STRATEGY_CACHE: OnceLock<RwLock<HashMap<PathBuf, Vec<StrategyInstance>>>> = OnceLock::new();
static STRATEGY_CFG_NOTIFY: OnceLock<Arc<tokio::sync::Notify>> = OnceLock::new();
static STRATEGY_ROUND_LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    OnceLock::new();

fn strategy_cache() -> &'static RwLock<HashMap<PathBuf, Vec<StrategyInstance>>> {
    STRATEGY_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

fn strategy_cfg_notify() -> &'static Arc<tokio::sync::Notify> {
    STRATEGY_CFG_NOTIFY.get_or_init(|| Arc::new(tokio::sync::Notify::new()))
}

/// Wake the runtime Supervisor immediately (<1ms) after any strategy config write.
pub fn notify_strategy_config_changed() {
    strategy_cfg_notify().notify_waiters();
}

/// Per-strategy execution exclusion lock: serializes `run_one_instance`,
/// `close_strategy_positions_core`, and `disable_all_strategies` for the same
/// strategy so emergency stop / manual close never race an in-flight tick.
pub fn strategy_round_lock(strategy_id: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut map = STRATEGY_ROUND_LOCKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.entry(strategy_id.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

/// Remove the per-strategy round lock entry when a strategy is deleted.
pub fn remove_strategy_round_lock(strategy_id: &str) {
    if let Some(locks) = STRATEGY_ROUND_LOCKS.get() {
        if let Ok(mut map) = locks.lock() {
            map.remove(strategy_id);
        }
    }
}

/// Invalidate the cached strategy list for `db` after any mutation
/// (`save_strategy`, `set_strategy_enabled`, `delete_strategy`,
/// `disable_all_strategies`, `disable_instance`, `update_active_symbol`)
/// and wake the Supervisor immediately.
pub fn invalidate_strategy_cache(db: &DataEngine) {
    if let Ok(mut map) = strategy_cache().write() {
        map.remove(&db.paths.db_path);
    }
    notify_strategy_config_changed();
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
pub(crate) use super::pool::isolated_margin_top_up_usd;
#[cfg(test)]
pub(crate) use super::pool::update_auto_recording_pool;
pub use super::round_tracker::OpenRound;
pub(crate) use super::round_tracker::record_round_close;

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
    /// Stable auto-mode recording candidate pool per strategy id (N34/N35).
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
    /// Holding-period dust imbalance exemptions (`strategy_id -> (symbol, excess)`):
    /// populated only after both Step 1 (heavy-leg reduce) and Step 2 (lighter-leg top-up)
    /// fail due to exchange minimum-notional limits, preventing infinite retry loops.
    pub dust_exempt: Arc<Mutex<HashMap<String, (String, f64)>>>,
    /// Step 5 single-shot guard (`strategy_id -> symbol`) for naked dust bump-and-flatten.
    pub dust_bump_tried: Arc<Mutex<HashMap<String, String>>>,
    /// Strategy 1 (`spread`) rate-budget, 429/margin 10s pause, and 3-strike symbol cooldown.
    pub spread_guard: Arc<Mutex<super::spread::rate_guard::SpreadGuard>>,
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
            dust_exempt: Default::default(),
            dust_bump_tried: Default::default(),
            spread_guard: Default::default(),
        }
    }
}

/// Clear both in-memory dust caches for `strategy_id` (called when both legs
/// return flat or when the strategy is disabled / its actor exits).
pub(crate) fn clear_dust_state(deps: &RunnerDeps, strategy_id: &str) {
    if let Ok(mut m) = deps.dust_exempt.lock() {
        m.remove(strategy_id);
    }
    if let Ok(mut m) = deps.dust_bump_tried.lock() {
        m.remove(strategy_id);
    }
}

pub(crate) struct AutoLeaseGuard {
    leases: Arc<Mutex<AutoLeaseMap>>,
    id: String,
}

impl Drop for AutoLeaseGuard {
    fn drop(&mut self) {
        let mut map = self.leases.lock().unwrap_or_else(|e| e.into_inner());
        map.remove(&self.id);
    }
}

pub(crate) fn try_acquire_auto_lease(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
) -> Option<AutoLeaseGuard> {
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

pub(crate) fn log(deps: &RunnerDeps, level: &str, message: String) {
    deps.exec.bus.log(level, "策略", message);
}

/// Record one premium sample (used by RecordOnly / calibration mode).
pub(crate) fn record_premium_sample(
    deps: &RunnerDeps,
    leg_a: &LegRef,
    leg_b: &LegRef,
    book_a: &OrderBook,
    book_b: &OrderBook,
    now: i64,
) {
    let pair_key = premium::pair_key(leg_a, leg_b);
    let mut rec = deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
    if let Err(e) = rec.sample(&deps.db, &pair_key, book_a, book_b, now) {
        log(deps, "error", format!("溢价采样失败：{e}"));
    }
}

/// Resolve the auto-mode effective leverage for an existing locked symbol pair.
pub(crate) fn auto_leverage_for_pair(deps: &RunnerDeps, locked: &StrategyInstance) -> f64 {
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
}

/// Collect `(account_id, symbol)` pairs currently claimed by other enabled
/// strategies (both persisted and in-flight Auto leases).
pub(crate) fn claimed_account_symbols(
    deps: &RunnerDeps,
    self_id: &str,
) -> HashSet<(String, String)> {
    let mut claimed: HashSet<(String, String)> = cached_strategies(&deps.db)
        .unwrap_or_default()
        .into_iter()
        .filter(|s| {
            s.id != self_id && s.enabled && (s.mode != "auto" || s.active_symbol.is_some())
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
            if other_id != self_id {
                claimed.insert(pair[0].clone());
                claimed.insert(pair[1].clone());
            }
        }
    }
    claimed
}

/// Override strategy fee parameters from the accounts' configured Maker/Taker
/// fee percentages (`1% = 100 bps`).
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
        }
        if let Some((_, taker_pct)) = fees_b {
            let bps = taker_pct * 100.0;
            if let Some(ip) = inst.instant_params.as_mut() {
                ip.fee_taker_bps = bps;
            }
            inst.params.fee_bps_b = bps;
        }
    } else {
        if let Some((_, taker_pct)) = fees_a {
            let bps = taker_pct * 100.0;
            inst.params.fee_bps_a = bps;
        }
        if let Some((_, taker_pct)) = fees_b {
            let bps = taker_pct * 100.0;
            inst.params.fee_bps_b = bps;
        }
    }
}

/// Non-blocking leverage pre-warming so the very first trade on a strategy or
/// Auto-selected symbol hits `SyncManager`'s 0ms leverage cache.
pub(crate) fn prewarm_leverage(deps: &RunnerDeps, inst: &StrategyInstance, now_ms: i64) {
    if inst.record_only {
        return;
    }
    type AttemptMap = HashMap<(String, String), (u32, i64)>;
    static LAST_ATTEMPT: std::sync::OnceLock<Mutex<AttemptMap>> = std::sync::OnceLock::new();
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

async fn run_one_instance(deps: &RunnerDeps, inst: &StrategyInstance, now: i64) {
    let Some(_inflight) = deps.shutdown.enter() else {
        return;
    };
    let round_lock = strategy_round_lock(&inst.id);
    let _round_guard = round_lock.lock().await;
    // Re-check enabled status after acquiring the round lock so a concurrent
    // disable / emergency stop never starts a new trade cycle.
    let still_enabled = cached_strategies(&deps.db)
        .ok()
        .and_then(|list| list.into_iter().find(|s| s.id == inst.id))
        .is_some_and(|s| s.enabled);
    if !still_enabled {
        return;
    }
    let mut base = inst.clone();
    apply_account_fees(&deps.db, &mut base);
    match base.kind.as_str() {
        "spread_instant" => super::instant::run_tick(deps, &base, now, true).await,
        _ => super::spread::run_tick(deps, &base, now, true).await,
    }
}

/// Per-strategy event-driven Actor (v4.0): wakes in `<1ms` on either leg's
/// orderbook update via `EventBus::book_notify`, with a `ROUND_MS` fallback.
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
            Some(
                deps.exec
                    .bus
                    .book_notify(&inst.leg_a.exchange_id, &inst.leg_a.symbol),
            )
        } else {
            None
        };
        let notify_b = if !inst.leg_b.symbol.is_empty() {
            Some(
                deps.exec
                    .bus
                    .book_notify(&inst.leg_b.exchange_id, &inst.leg_b.symbol),
            )
        } else {
            None
        };
        // Stage 3 (H5): arm & enable `notified` BEFORE `run_one_instance` so
        // any orderbook update arriving during execution is queued rather than lost.
        let mut armed_a = notify_a.as_ref().map(|n| Box::pin(n.notified()));
        if let Some(ref mut f) = armed_a {
            f.as_mut().enable();
        }
        let mut armed_b = notify_b.as_ref().map(|n| Box::pin(n.notified()));
        if let Some(ref mut f) = armed_b {
            f.as_mut().enable();
        }

        run_one_instance(&deps, &inst, now_ms()).await;

        let still_enabled = cached_strategies(&deps.db)
            .ok()
            .and_then(|list| list.into_iter().find(|s| s.id == inst_id))
            .is_some_and(|s| s.enabled);
        if !still_enabled {
            break;
        }

        let fut_a = async {
            if let Some(f) = armed_a {
                f.await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        let fut_b = async {
            if let Some(f) = armed_b {
                f.await;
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
    clear_dust_state(&deps, &inst_id);
    deps.exec
        .streams
        .release_all_for(&format!("strategy:{inst_id}"));
}

/// Production Supervisor (v4.0): manages one independent event-driven Actor
/// per enabled strategy.
pub async fn run(deps: RunnerDeps) {
    let deps = Arc::new(deps);
    let mut actors: HashMap<String, tokio::sync::watch::Sender<Option<StrategyInstance>>> =
        HashMap::new();
    let mut sync_tick = tokio::time::interval(Duration::from_millis(500));
    sync_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let cfg_notify = strategy_cfg_notify().clone();
    loop {
        if deps.shutdown.is_stopping() {
            break;
        }
        let cfg_notified = cfg_notify.notified();
        tokio::pin!(cfg_notified);
        cfg_notified.as_mut().enable();
        tokio::select! {
            _ = cfg_notified => {}
            _ = sync_tick.tick() => {}
        }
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
            let alive = actors.get(&inst.id).is_some_and(|tx| !tx.is_closed());
            if alive {
                if let Some(tx) = actors.get(&inst.id) {
                    tx.send_if_modified(|cur| {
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

/// One deterministic round over all enabled strategy instances (used by tests).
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
    join_all(enabled.into_iter().map(|inst| async move {
        let Some(_inflight) = deps.shutdown.enter() else {
            return;
        };
        let mut base = inst.clone();
        apply_account_fees(&deps.db, &mut base);
        match base.kind.as_str() {
            "spread_instant" => super::instant::run_tick(deps, &base, now, false).await,
            _ => super::spread::run_tick(deps, &base, now, false).await,
        }
    }))
    .await;
}

pub(crate) fn set_status_note(deps: &RunnerDeps, inst_id: &str, note: Option<String>) {
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    stats.entry(inst_id.to_string()).or_default().status_note = note;
}

pub(crate) fn set_status_phase(deps: &RunnerDeps, inst_id: &str, phase: &str) {
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    stats.entry(inst_id.to_string()).or_default().status_phase = Some(phase.to_string());
}

pub(crate) fn log_auto_pool_ready(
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

pub(crate) fn record_strategy_outcome(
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

pub(crate) async fn top_up_isolated_legs_after_open(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    side_a: &str,
    side_b: &str,
    new_abs_qty: f64,
    px_a: f64,
    px_b: f64,
) {
    let remaining_pairs = if inst.kind == "spread" {
        let max_pos_usd = inst.params.spread_max_pos_usd();
        let used_frac = if max_pos_usd > 0.0 && px_a > 0.0 {
            (new_abs_qty * px_a / max_pos_usd).min(1.0)
        } else {
            1.0
        };
        (1.0 - used_frac).max(0.0)
    } else {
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
        (inst.params.pairs - pairs_open).max(0.0)
    };
    for (leg, side, _px) in [(&inst.leg_a, side_a, px_a), (&inst.leg_b, side_b, px_b)] {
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
                    inst.display_tag(),
                    leg.symbol
                ),
            );
        } else {
            log(
                deps,
                "info",
                format!(
                    "策略 {} {} 逐仓自动补足保证金 ${top_up:.2}（剩余可加 {remaining_pairs:.1} 组）",
                    inst.display_tag(),
                    leg.symbol
                ),
            );
        }
    }
}

pub(crate) fn skip(deps: &RunnerDeps, inst: &StrategyInstance, reason: &str) {
    let is_recording = reason.starts_with("预热 ") || reason.starts_with("录制中");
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

pub(crate) fn clear_skip(deps: &RunnerDeps, inst: &StrategyInstance) {
    let prev = {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.get_mut(&inst.id).and_then(|entry| {
            if matches!(entry.status_phase.as_deref(), Some("paused" | "recording")) {
                entry.status_phase = Some("monitoring".to_string());
            }
            entry.last_skip.take()
        })
    };
    if let Some(prev_reason) = prev {
        if !(prev_reason.starts_with("预热 ") || prev_reason.starts_with("录制中")) {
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

pub(crate) fn note_success(deps: &RunnerDeps, exchange_id: &str, now: i64) {
    if let Ok(mut m) = deps.last_success.lock() {
        m.insert(exchange_id.to_string(), now);
    }
}

pub(crate) fn recent_success(deps: &RunnerDeps, exchange_id: &str, now: i64) -> bool {
    deps.last_success
        .lock()
        .ok()
        .and_then(|m| m.get(exchange_id).copied())
        .map(|t| now - t <= WARMUP_IDLE_MS)
        .unwrap_or(false)
}

pub(crate) fn filled_of(r: &Result<OrderInfo, String>) -> f64 {
    r.as_ref().map(|info| info.filled_quantity).unwrap_or(0.0)
}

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
    clear_dust_state(deps, &inst.id);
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

pub(crate) async fn verify_coin(
    deps: &RunnerDeps,
    leg: &LegRef,
    info: &OrderInfo,
) -> Result<(), String> {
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
                "订单标的不符：期望 {}，实际 {}",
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
            "订单标的不符：期望 {}，实际 {}",
            leg.symbol, q.symbol
        )),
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

/// Manually flatten both legs of a strategy instance via the escalating
/// IOC rescue ladder (`reduce_only = true`), clearing any auto-mode lock
/// and saving a `StrategyRecord` with `close_reason = "manual_strategy_close"`.
pub async fn close_strategy_positions_core(
    exec: &ExecDeps,
    db: &DataEngine,
    strategy_id: &str,
) -> Result<String, String> {
    close_strategy_positions_with_rounds(exec, db, strategy_id, None).await
}

pub async fn close_strategy_positions_with_rounds(
    exec: &ExecDeps,
    db: &DataEngine,
    strategy_id: &str,
    open_rounds: Option<&Arc<Mutex<HashMap<String, OpenRound>>>>,
) -> Result<String, String> {
    let round_lock = strategy_round_lock(strategy_id);
    let _round_guard = round_lock.lock().await;

    let list = load_strategies(db)?;
    let inst = list
        .into_iter()
        .find(|s| s.id == strategy_id)
        .ok_or_else(|| format!("策略不存在：{strategy_id}"))?;

    let leg_a = &inst.leg_a;
    let leg_b = &inst.leg_b;
    let base_slip = match inst.kind.as_str() {
        "spread_instant" => super::instant::hedge_slippage_bps(&inst),
        _ => super::spread::hedge_slippage_bps(&inst),
    };

    let live_a = live_of(exec, &leg_a.account_id);
    let live_b = live_of(exec, &leg_b.account_id);
    let step_a = spec_for(exec, leg_a).map(|s| s.step_size).unwrap_or(0.0);
    let step_b = spec_for(exec, leg_b).map(|s| s.step_size).unwrap_or(0.0);

    let signed_from_slice = |positions: &[crate::core::types::LivePosition], sym: &str| -> f64 {
        positions
            .iter()
            .filter(|p| p.symbol == sym)
            .map(|p| if p.side == "long" { p.qty } else { -p.qty })
            .sum()
    };
    let auth_pos = match (
        exec.sync.adapter(&leg_a.account_id),
        exec.sync.adapter(&leg_b.account_id),
    ) {
        (Some(adapter_a), Some(adapter_b)) => {
            crate::reconcile::fetch_pair_positions_authoritative(&adapter_a, &adapter_b).await
        }
        _ => None,
    };
    let (net_a, net_b) = match auth_pos {
        Some((pa, pb)) => (
            signed_from_slice(&pa, &leg_a.symbol),
            signed_from_slice(&pb, &leg_b.symbol),
        ),
        None => (
            live_a
                .as_ref()
                .map(|l| net_qty(l, &leg_a.symbol))
                .unwrap_or(0.0),
            live_b
                .as_ref()
                .map(|l| net_qty(l, &leg_b.symbol))
                .unwrap_or(0.0),
        ),
    };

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
    let mut exit_fee_usd = 0.0_f64;
    let mut realized_pnl = 0.0_f64;
    let mut exit_px_a = mark_a;
    let mut exit_px_b = mark_b;
    let fee_rate_a = db
        .cached_account_fees(&leg_a.account_id)
        .map(|(_, t)| t / 100.0)
        .unwrap_or_else(|| inst.params.effective_fee_a() / 10_000.0);
    let fee_rate_b = db
        .cached_account_fees(&leg_b.account_id)
        .map(|(_, t)| t / 100.0)
        .unwrap_or_else(|| inst.params.effective_fee_b() / 10_000.0);

    if let Some(res) = ra {
        match res {
            Ok(info) => {
                closed_legs += 1;
                let px = info.average_fill_price.or(info.price).unwrap_or(mark_a);
                exit_px_a = px;
                let qty = if info.filled_quantity > 0.0 {
                    info.filled_quantity
                } else {
                    net_a.abs()
                };
                notional_usd += qty * px;
                exit_fee_usd += qty * px * fee_rate_a;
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
                exit_px_b = px;
                let qty = if info.filled_quantity > 0.0 {
                    info.filled_quantity
                } else {
                    net_b.abs()
                };
                notional_usd += qty * px;
                exit_fee_usd += qty * px * fee_rate_b;
                realized_pnl += upnl_b;
            }
            Err(e) => errors.push(format!("B 腿（{}）平仓失败：{e}", leg_b.symbol)),
        }
    }

    if inst.mode == "auto" && errors.is_empty() && inst.active_symbol.is_some() {
        let _ = update_active_symbol(db, strategy_id, None, None, None);
        invalidate_strategy_cache(db);
    }

    // Consume persisted `open_rounds` only when no leg failed; if one leg
    // failed, keep `open_rounds` intact so accounting is never lost.
    let open_round: Option<OpenRound> = open_rounds.and_then(|map| {
        let mut guard = map.lock().ok()?;
        if errors.is_empty() {
            let removed = guard.remove(strategy_id);
            if removed.is_some() {
                let snapshot = guard.clone();
                drop(guard);
                crate::strategy::round_tracker::persist_open_rounds(db, &snapshot);
            }
            removed
        } else {
            guard.get(strategy_id).cloned()
        }
    });

    if closed_legs > 0 {
        let now = now_ms();
        let (opened_at, rec_symbol, rec_notional, rec_fee, net_pnl_usd) =
            if let Some(open) = open_round {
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
                let calc_exit_fee = open.qty * px_a * fee_rate_a + open.qty * px_b * fee_rate_b;
                let total_fee = open.entry_fee_usd + calc_exit_fee;
                let net_pnl = pnl_a + pnl_b - total_fee;
                let rec_notional = if open.notional_usd > 0.0 {
                    open.notional_usd
                } else {
                    notional_usd
                };
                (
                    open.opened_at.min(now),
                    open.symbol,
                    rec_notional,
                    total_fee,
                    net_pnl,
                )
            } else {
                let symbol = inst
                    .active_symbol
                    .clone()
                    .unwrap_or_else(|| leg_a.symbol.clone());
                (
                    inst.created_at.min(now),
                    symbol,
                    notional_usd,
                    exit_fee_usd,
                    realized_pnl - exit_fee_usd,
                )
            };
        let return_pct = if rec_notional > 0.0 {
            net_pnl_usd / rec_notional * 100.0
        } else {
            0.0
        };
        let rec = StrategyRecord {
            id: uuid::Uuid::new_v4().to_string(),
            strategy_id: inst.id.clone(),
            strategy_kind: inst.kind.clone(),
            symbol: rec_symbol,
            exchange_a: leg_a.exchange_id.clone(),
            exchange_b: leg_b.exchange_id.clone(),
            opened_at,
            closed_at: now,
            notional_usd: rec_notional,
            fee_usd: rec_fee,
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
            format!(
                "策略 {} 手动平仓部分/全部失败：{msg}",
                crate::core::util::short_id(strategy_id)
            ),
        );
        return Err(msg);
    }

    let summary = format!("已平仓 {closed_legs} 条腿");
    exec.bus.log(
        "info",
        "策略",
        format!(
            "策略 {} 手动平仓完成：{summary}",
            crate::core::util::short_id(strategy_id)
        ),
    );
    Ok(summary)
}


#[cfg(test)]
pub(crate) mod tests;
