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
        run_one_instance(&deps, &inst, now_ms()).await;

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
                fee_usd += qty
                    * px
                    * (db
                        .cached_account_fees(&leg_a.account_id)
                        .map(|(_, t)| t / 100.0)
                        .unwrap_or_else(|| inst.params.effective_fee_a() / 10_000.0));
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
                fee_usd += qty
                    * px
                    * (db
                        .cached_account_fees(&leg_b.account_id)
                        .map(|(_, t)| t / 100.0)
                        .unwrap_or_else(|| inst.params.effective_fee_b() / 10_000.0));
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
pub(crate) mod tests {
    use super::*;

    use crate::core::types::{LivePosition, OrderBook, OrderStatus};

    use crate::data_engine::realtime::RealtimeEngine;


    use crate::strategy::round_tracker::record_round_open;

    use crate::strategy::spread;

    use crate::strategy::testkit::{self, FakeStrategyAdapter};

    pub(crate) fn book(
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
    pub(crate) struct Harness {
        pub(crate) deps: RunnerDeps,
        pub(crate) inst_id: String,
        pub(crate) fake_a: std::sync::Arc<FakeStrategyAdapter>,
        pub(crate) fake_b: std::sync::Arc<FakeStrategyAdapter>,
        pub(crate) streams: Arc<RealtimeEngine>,
    }

    pub(crate) async fn harness(now: i64) -> Harness {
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
    pub(crate) fn set_strategy_orders_status(deps: &RunnerDeps, inst_id: &str, status: OrderStatus) {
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
    pub(crate) fn set_strategy_orders_unresolved_aged(deps: &RunnerDeps, inst_id: &str, age_ms: i64) {
        let origin = format!("strategy:{inst_id}");
        for mut o in deps.exec.orders.list() {
            if o.origin == origin && !o.status.is_terminal() {
                o.status = OrderStatus::Unresolved;
                o.updated_at -= age_ms;
                deps.exec.orders.apply_query(&o);
            }
        }
    }

    pub(crate) fn placed_accounts(fake: &FakeStrategyAdapter) -> Vec<String> {
        fake.placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|r| r.account_id.clone())
            .collect()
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

    pub(crate) fn fill_both(h: &Harness) {
        for (fake, acc) in [(&h.fake_a, "acc-a"), (&h.fake_b, "acc-b")] {
            fake.fill_fraction
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(acc.to_string(), 1.0);
        }
    }

    pub(crate) fn placed(fake: &FakeStrategyAdapter) -> Vec<crate::core::types::OrderRequest> {
        fake.placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn instance_enabled(deps: &RunnerDeps, inst_id: &str) -> bool {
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
        tokio::spawn(crate::strategy::runtime::run(h.deps));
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
    pub(crate) fn set_live_degraded(deps: &RunnerDeps, account_id: &str, degraded: bool) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.get_mut(account_id).unwrap().degraded = degraded;
    }

    /// Move one leg's live timestamp (freshness is `now - ts`).
    pub(crate) fn set_live_ts(deps: &RunnerDeps, account_id: &str, ts: i64) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.get_mut(account_id).unwrap().ts = ts;
    }

    pub(crate) fn last_skip(deps: &RunnerDeps, inst_id: &str) -> String {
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

    pub(crate) fn set_position(deps: &RunnerDeps, account_id: &str, symbol: &str, side: &str, qty: f64) {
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

    pub(crate) fn set_available(deps: &RunnerDeps, account_id: &str, available: f64) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        if let Some(live) = m.get_mut(account_id) {
            live.available_usd = Some(available);
        }
    }

    pub(crate) fn set_position_pnl(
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

    pub(crate) fn set_margin_params(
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

    pub(crate) fn set_available_none(deps: &RunnerDeps, account_id: &str) {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        if let Some(live) = m.get_mut(account_id) {
            live.available_usd = None;
        }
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

    pub(crate) fn auto_test_row(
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
}
