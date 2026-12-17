//! Strategy commands: the Strategy page's
//! surface over the `strategy` module. Thin wrappers — validation
//! and storage live in `crate::strategy` so unit tests
//! them; the commands only adapt Tauri state to those functions.
//! Command names are the function names: `list_strategies`,
//! `save_strategy`, `set_strategy_enabled`, `delete_strategy`.

use crate::strategy::spread::premium::PremiumAnalysis;
use crate::strategy::{SaveStrategyInput, SaveStrategyResult, StrategyInstance, StrategyView};
use crate::AppState;
use std::sync::Arc;
use tauri::State;

/// Emergency stop for all strategies: disables every enabled strategy
/// in SQLite, releases their pinned streams, and cancels any open
/// `strategy:*` orders (leaving existing positions untouched).
#[tauri::command]
pub async fn disable_all_strategies(state: State<'_, Arc<AppState>>) -> Result<usize, String> {
    // 1. Persist disabled flags & immediately wake Supervisor (keep streams alive while draining).
    let ids = crate::strategy::disable_all_strategies_db_only(&state.db)?;
    let count = ids.len();
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    // 2. Acquire per-strategy round guards in deterministic sorted order under a
    //    shared 3s deadline (prevents AB-BA livelock across concurrent disable_all calls)
    //    and HOLD them across order cancellation and stream release.
    let mut sorted_ids = ids.clone();
    sorted_ids.sort();
    sorted_ids.dedup();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    let mut _guards = Vec::with_capacity(sorted_ids.len());
    for id in &sorted_ids {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        _guards.push(
            crate::strategy::runtime::acquire_strategy_round_lock(
                id,
                &state.bus,
                "全部停止",
                remaining,
            )
            .await,
        );
    }
    // 3. Concurrently cancel all open `strategy:*` orders (O(1*RTT) emergency stop).
    let canceled = cancel_strategy_open_orders(state.inner(), None).await;
    // 4. Release pinned market streams while still holding all round guards.
    for id in &ids {
        state.streams.release_all_for(&format!("strategy:{id}"), "全部停止策略");
    }
    drop(_guards);
    state.bus.log(
        "warn",
        "策略",
        format!("[全部停止] 共停用 {count} 个策略，撤销在途委托 {canceled} 笔"),
    );
    Ok(count)
}

/// All persisted strategy instances with their runtime stats (the
/// page refreshes this after every save / enable toggle).
#[tauri::command]
pub fn list_strategies(state: State<'_, Arc<AppState>>) -> Result<Vec<StrategyView>, String> {
    crate::strategy::list_strategy_views(&state.db, &state.orders, &state.strategy_stats)
}

/// Create or replace one instance. Returns the stored instance plus
/// the midline warning when it applies (a warning, not an error —
/// the save succeeds).
#[tauri::command]
pub fn save_strategy(
    state: State<'_, Arc<AppState>>,
    input: SaveStrategyInput,
) -> Result<SaveStrategyResult, String> {
    let prev = input.id.as_deref().and_then(|id| {
        crate::strategy::load_strategies(&state.db)
            .ok()
            .and_then(|list| list.into_iter().find(|s| s.id == id))
    });
    let is_update = prev.is_some();
    let res = crate::strategy::save_strategy(&state.db, &state.sync, input)?;
    if let Some(old) = prev {
        let changed = old.mode != res.instance.mode
            || old.leg_a.account_id != res.instance.leg_a.account_id
            || old.leg_b.account_id != res.instance.leg_b.account_id
            || old.leg_a.symbol != res.instance.leg_a.symbol
            || old.leg_b.symbol != res.instance.leg_b.symbol;
        if changed {
            state
                .streams
                .release_all_for(&format!("strategy:{}", res.instance.id), "策略配置变更");
            crate::core::util::lock_recover(&state.dust_exempt).remove(&res.instance.id);
            crate::core::util::lock_recover(&state.dust_bump_tried).remove(&res.instance.id);
        }
    }
    crate::core::util::lock_recover(&state.auto_pools).remove(&res.instance.id);
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    let msg = if is_update {
        format!("[策略更新] {}", res.instance.display_tag())
    } else {
        format!(
            "[策略新建] {}（{}，{}）",
            res.instance.display_tag(),
            if res.instance.mode == "auto" { "自动" } else { "手动" },
            if res.instance.enabled { "已启用" } else { "未启用" }
        )
    };
    state.bus.log("info", "策略", msg);
    Ok(res)
}

/// Flip one instance's enabled flag. The runtime supervisor picks up
/// the change immediately on its next wake cycle. Disabling an instance
/// with a residual position warns once without auto-closing.
#[tauri::command]
pub async fn set_strategy_enabled(
    state: State<'_, Arc<AppState>>,
    id: String,
    enabled: bool,
) -> Result<StrategyInstance, String> {
    let inst = crate::strategy::set_strategy_enabled(&state.db, &id, enabled)?;
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    if !enabled {
        let _guard = crate::strategy::runtime::acquire_strategy_round_lock(
            &id,
            &state.bus,
            "停用策略",
            std::time::Duration::from_secs(3),
        )
        .await;
        let canceled =
            cancel_strategy_open_orders(state.inner(), Some(&format!("strategy:{id}"))).await;
        if let Some(w) = crate::strategy::residual_position_warn(&state.sync, &state.catalog, &inst)
        {
            state.bus.log("warn", "策略", w);
        }
        state.streams.release_all_for(&format!("strategy:{id}"), "策略已停用");
        drop(_guard);
        state.bus.log(
            "info",
            "策略",
            format!("[策略停用] {}（撤销在途委托 {canceled} 笔）", inst.display_tag()),
        );
    } else {
        state.bus.log("info", "策略", format!("[策略启用] {}", inst.display_tag()));
    }
    Ok(inst)
}

async fn acquire_delete_round_guard(
    db: &crate::data_engine::DataEngine,
    bus: &crate::bus::EventBus,
    id: &str,
    timeout: std::time::Duration,
) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>, String> {
    if crate::strategy::set_strategy_enabled(db, id, false).is_ok() {
        crate::strategy::runtime::invalidate_strategy_cache(db);
        let guard = crate::strategy::runtime::acquire_strategy_round_lock(
            id,
            bus,
            "删除策略",
            timeout,
        )
        .await
        .ok_or_else(|| "策略正在执行当前轮次，请稍后重试删除".to_string())?;
        Ok(Some(guard))
    } else {
        Ok(None)
    }
}

/// Delete one instance. Disables first, waits for any in-flight round lock,
/// and cancels this strategy's open orders before removing the DB row so
/// deleting a running strategy never leaves orphaned resting orders.
#[tauri::command]
pub async fn delete_strategy(
    state: State<'_, Arc<AppState>>,
    id: String,
) -> Result<StrategyInstance, String> {
    let _guard = acquire_delete_round_guard(
        &state.db,
        &state.bus,
        &id,
        std::time::Duration::from_secs(3),
    )
    .await?;
    let canceled = if _guard.is_some() {
        cancel_strategy_open_orders(state.inner(), Some(&format!("strategy:{id}"))).await
    } else {
        0
    };
    let res = crate::strategy::delete_strategy_with_canceled(&state.db, &state.streams, &id, canceled)?;
    drop(_guard);
    if !crate::strategy::runtime::remove_strategy_round_lock(&id) {
        let cleanup_id = id.clone();
        tokio::spawn(async move {
            let lock = crate::strategy::runtime::strategy_round_lock(&cleanup_id);
            let _g = lock.lock_owned().await;
            drop(_g);
            let _ = crate::strategy::runtime::remove_strategy_round_lock(&cleanup_id);
        });
    }
    crate::core::util::lock_recover(&state.strategy_stats).remove(&id);
    {
        let mut rounds = crate::core::util::lock_recover(&state.open_rounds);
        if rounds.remove(&id).is_some() {
            let snapshot = rounds.clone();
            drop(rounds);
            crate::strategy::round_tracker::persist_open_rounds(&state.db, &snapshot);
        }
    }
    crate::core::util::lock_recover(&state.dust_exempt).remove(&id);
    crate::core::util::lock_recover(&state.dust_bump_tried).remove(&id);
    crate::core::util::lock_recover(&state.auto_pools).remove(&id);
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    Ok(res)
}

/// Recent completed strategy trade rounds (`strategy_records` table).
#[tauri::command]
pub fn list_strategy_records(
    state: State<'_, Arc<AppState>>,
    limit: Option<usize>,
) -> Result<Vec<crate::data_engine::StrategyRecord>, String> {
    state.db.list_strategy_records(limit.unwrap_or(200))
}

/// Manually flatten both legs of a strategy instance via the escalating
/// IOC rescue ladder (`reduce_only = true`), clearing any auto-mode lock
/// and saving a `StrategyRecord` with `close_reason = "manual_strategy_close"`.
#[tauri::command]
pub async fn close_strategy_positions(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<String, String> {
    let deps = crate::execution::ExecDeps {
        orders: state.orders.clone(),
        sync: state.sync.clone(),
        streams: state.streams.clone(),
        catalog: state.catalog.clone(),
        bus: state.bus.clone(),
    };
    let res = crate::strategy::runtime::close_strategy_positions_with_rounds(
        &deps,
        &state.db,
        &strategy_id,
        Some(&state.open_rounds),
    )
    .await;
    if res.is_ok() {
        crate::core::util::lock_recover(&state.dust_exempt).remove(&strategy_id);
        crate::core::util::lock_recover(&state.dust_bump_tried).remove(&strategy_id);
    }
    res
}

/// Mean-reversion calibration: analyze one pair's recorded premium
/// minutes into a midline / upper / lower band. `hours` is the look
/// back window, `fees_bps` the combined taker fee.
#[tauri::command]
pub fn analyze_premium(
    state: State<'_, Arc<AppState>>,
    pair_key: String,
    hours: f64,
    fees_bps: f64,
) -> Result<PremiumAnalysis, String> {
    crate::strategy::spread::premium::analyze_premium(&state.db, &pair_key, hours, fees_bps)
}

/// Auto-mode 24h pool calibration ranking: evaluates all common symbols in the
/// strategy's recording pool, ranks by 50% space + 50% bidirectional frequency
/// within-pool percentiles, and matches top-down against `auto_min_upper_bps`
/// and `auto_min_lower_bps`.
#[tauri::command]
pub async fn analyze_auto_pool(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<crate::strategy::spread::premium::AutoPoolAnalysis, String> {
    let state = Arc::clone(state.inner());
    tokio::task::spawn_blocking(move || {
        let inst = crate::strategy::load_strategies(&state.db)?
            .into_iter()
            .find(|s| s.id == strategy_id)
            .ok_or_else(|| format!("未找到策略：{strategy_id}"))?;
        let ranked = state.catalog.rank_common_symbols_with_max_diff(
            &inst.leg_a.exchange_id,
            &inst.leg_b.exchange_id,
            &inst.kind,
            inst.params.effective_max_price_diff_bps(),
        );
        let cap = inst.params.effective_auto_pool_size();
        // Prefer the strategy's live runtime recording pool when active so
        // the analysis table matches the exact symbols being recorded/evaluated.
        let runtime_bases: Option<Vec<String>> =
            crate::core::util::lock_recover(&state.auto_pools)
                .get(&inst.id)
                .cloned()
                .filter(|v| !v.is_empty());
        let pool: Vec<(String, String)> = if let Some(bases) = runtime_bases {
            let by_base: std::collections::HashMap<&str, &crate::market::catalog::CommonSymbolRank> =
                ranked.iter().map(|c| (c.base_symbol.as_str(), c)).collect();
            let mut matched: Vec<(String, String)> = bases
                .iter()
                .filter_map(|b| by_base.get(b.as_str()).copied())
                .map(|c| {
                    let pk = format!(
                        "{}|{}|{}|{}",
                        inst.leg_a.exchange_id, c.symbol_a, inst.leg_b.exchange_id, c.symbol_b
                    );
                    (c.base_symbol.clone(), pk)
                })
                .collect();
            if matched.is_empty() {
                matched = ranked
                    .into_iter()
                    .take(cap)
                    .map(|c| {
                        let pk = format!(
                            "{}|{}|{}|{}",
                            inst.leg_a.exchange_id, c.symbol_a, inst.leg_b.exchange_id, c.symbol_b
                        );
                        (c.base_symbol, pk)
                    })
                    .collect();
            }
            matched
        } else {
            ranked
                .into_iter()
                .take(cap)
                .map(|c| {
                    let pk = format!(
                        "{}|{}|{}|{}",
                        inst.leg_a.exchange_id, c.symbol_a, inst.leg_b.exchange_id, c.symbol_b
                    );
                    (c.base_symbol, pk)
                })
                .collect()
        };
        let fees_bps = {
            let accounts = state.db.list_accounts().unwrap_or_default();
            let acc_a = accounts.iter().find(|a| a.id == inst.leg_a.account_id);
            let acc_b = accounts.iter().find(|a| a.id == inst.leg_b.account_id);
            if acc_a.is_some() || acc_b.is_some() {
                (acc_a.map(|a| a.taker_fee_pct).unwrap_or(0.0)
                    + acc_b.map(|a| a.taker_fee_pct).unwrap_or(0.0))
                    * 100.0
            } else {
                inst.params.effective_fee_a() + inst.params.effective_fee_b()
            }
        };
        crate::strategy::spread::premium::analyze_auto_pool(
            &state.db,
            &pool,
            24,
            fees_bps,
            inst.params.effective_auto_min_upper_bps(),
            inst.params.effective_auto_min_lower_bps(),
        )
    })
    .await
    .map_err(|e| format!("自动池分析任务异常：{e}"))?
}

pub(crate) async fn cancel_open_orders_for_origin(
    deps: &crate::execution::ExecDeps,
    exact_origin: Option<&str>,
) -> usize {
    let cancel_futs: Vec<_> = deps
        .orders
        .list_open()
        .into_iter()
        .filter(|o| match exact_origin {
            Some(orig) => o.origin == orig,
            None => o.origin.starts_with("strategy:"),
        })
        .map(|o| {
            let deps = deps.clone();
            async move {
                let cancel_ref = if o.order_id.is_empty() {
                    o.client_order_id.as_str()
                } else {
                    o.order_id.as_str()
                };
                let _ =
                    crate::execution::cancel_order(&deps, &o.account_id, cancel_ref, &o.symbol)
                        .await;
            }
        })
        .collect();
    let n = cancel_futs.len();
    futures_util::future::join_all(cancel_futs).await;
    n
}

pub(crate) async fn cancel_strategy_open_orders(
    state: &Arc<AppState>,
    exact_origin: Option<&str>,
) -> usize {
    let deps = crate::execution::ExecDeps {
        orders: state.orders.clone(),
        sync: state.sync.clone(),
        streams: state.streams.clone(),
        catalog: state.catalog.clone(),
        bus: state.bus.clone(),
    };
    cancel_open_orders_for_origin(&deps, exact_origin).await
}

#[tauri::command]
pub async fn save_rotation_strategy(
    state: State<'_, Arc<AppState>>,
    input: crate::strategy::rotation::SaveRotationStrategyInput,
) -> Result<crate::strategy::SaveStrategyResult, String> {
    let was_existing = input
        .id
        .as_deref()
        .map(|s| !s.is_empty())
        .unwrap_or(false);
    let saved = crate::strategy::save_rotation_strategy(&state.db, &state.sync, input)?;
    let inst = &saved.instance;
    let action = if was_existing { "更新" } else { "创建" };
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    state.bus.log(
        "info",
        "策略",
        format!(
            "{}已{}费率对冲轮换策略（{}，{}）",
            inst.display_tag(),
            action,
            if inst.enabled { "已启用" } else { "已停用" },
            if inst.record_only { "仅记录" } else { "实盘" }
        ),
    );
    Ok(saved)
}

#[tauri::command]
pub async fn analyze_rotation_signals(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<crate::strategy::rotation::RotationSignalReport, String> {
    let state = Arc::clone(state.inner());
    tokio::task::spawn_blocking(move || {
        let inst = crate::strategy::load_strategies(&state.db)?
            .into_iter()
            .find(|s| s.id == strategy_id)
            .ok_or_else(|| format!("未找到策略：{strategy_id}"))?;
        let params = inst.rotation_params.unwrap_or_default();
        let fees_a = crate::strategy::rotation::exec::account_fees_fraction(
            &state.db,
            &inst.leg_a.account_id,
        );
        let fees_b = crate::strategy::rotation::exec::account_fees_fraction(
            &state.db,
            &inst.leg_b.account_id,
        );
        Ok(crate::strategy::rotation::analyze_rotation_signals(
            &state.catalog,
            &state.bus,
            &inst.leg_a.exchange_id,
            &inst.leg_b.exchange_id,
            &params,
            fees_a,
            fees_b,
            crate::core::util::now_ms(),
        ))
    })
    .await
    .map_err(|e| format!("信号分析任务异常：{e}"))?
}

#[cfg(test)]
mod lock_concurrency_tests {
    use crate::bus::EventBus;
    use crate::strategy::runtime::{
        acquire_strategy_round_lock, remove_strategy_round_lock, strategy_round_lock,
    };
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use std::time::Duration;

    #[tokio::test]
    async fn disable_or_delete_holds_guard_and_never_interleaves_inflight_round() {
        let id = format!("test-lock-order-{}", uuid::Uuid::new_v4());
        let bus = EventBus::default();
        let inflight_done = Arc::new(AtomicBool::new(false));
        let entered_cleanup_before_done = Arc::new(AtomicBool::new(false));
        let release = Arc::new(tokio::sync::Notify::new());

        let lock = strategy_round_lock(&id);
        let round_guard = lock.lock_owned().await;

        let done_bg = Arc::clone(&inflight_done);
        let release_bg = Arc::clone(&release);
        let worker = tokio::spawn(async move {
            release_bg.notified().await;
            done_bg.store(true, Ordering::SeqCst);
            drop(round_guard);
        });

        let release_trigger = Arc::clone(&release);
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            release_trigger.notify_one();
        });

        let guard = acquire_strategy_round_lock(&id, &bus, "停用策略", Duration::from_secs(2)).await;
        assert!(guard.is_some(), "should acquire guard once in-flight round finishes");
        if !inflight_done.load(Ordering::SeqCst) {
            entered_cleanup_before_done.store(true, Ordering::SeqCst);
        }
        // While guard is held, another strong reference exists so remove_strategy_round_lock must refuse removal.
        assert!(!remove_strategy_round_lock(&id));
        drop(guard);
        worker.await.unwrap();
        assert!(!entered_cleanup_before_done.load(Ordering::SeqCst));
        // Once all guards are dropped, remove_strategy_round_lock cleanly removes the map entry.
        assert!(remove_strategy_round_lock(&id));
    }

    #[tokio::test]
    async fn acquire_round_lock_timeout_emits_warn_log_and_keeps_lock_entry_while_held() {
        let id = format!("test-lock-timeout-{}", uuid::Uuid::new_v4());
        let bus = EventBus::default();
        let lock = strategy_round_lock(&id);
        let _inflight = lock.lock_owned().await;

        let timed_out =
            acquire_strategy_round_lock(&id, &bus, "删除策略", Duration::from_millis(30)).await;
        assert!(timed_out.is_none());
        let logs = bus.snapshot_logs();
        assert!(
            logs.iter()
                .any(|l| l.level == "warn" && l.source == "策略" && l.message.contains(&id)),
            "expected timeout warn log mentioning strategy id {id}, got: {logs:?}"
        );
        // Orphan-lock protection: must NOT remove map entry while `_inflight` is still alive.
        assert!(!remove_strategy_round_lock(&id));
        drop(_inflight);
        assert!(remove_strategy_round_lock(&id));
    }

    #[tokio::test]
    async fn delete_strategy_rejects_when_round_lock_times_out() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let lock = strategy_round_lock(&id);
        let inflight = lock.lock_owned().await;

        let err = super::acquire_delete_round_guard(
            &env.db,
            &env.exec.bus,
            &id,
            Duration::from_millis(20),
        )
        .await
        .expect_err("delete must fail while round lock is held");
        assert_eq!(err, "策略正在执行当前轮次，请稍后重试删除");

        // Strategy must remain intact in SQLite (not deleted), with enabled=false to prevent new rounds.
        let remaining = crate::strategy::load_strategies(&env.db).expect("load strategies");
        let kept = remaining
            .iter()
            .find(|s| s.id == id)
            .expect("strategy must not be deleted on round-lock timeout");
        assert!(!kept.enabled);
        assert!(!remove_strategy_round_lock(&id));

        // Once the active round releases the lock, delete guard acquisition succeeds cleanly.
        drop(inflight);
        let guard = super::acquire_delete_round_guard(
            &env.db,
            &env.exec.bus,
            &id,
            Duration::from_millis(100),
        )
        .await
        .expect("guard acquisition succeeds after round finishes");
        assert!(guard.is_some());
        drop(guard);
        assert!(remove_strategy_round_lock(&id));
    }
}
