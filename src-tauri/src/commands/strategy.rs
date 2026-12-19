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
    // 1. Persist disabled flags, signal cooperative cancel flags, & immediately wake Supervisor.
    let ids = crate::strategy::disable_all_strategies_db_only(&state.db)?;
    let count = ids.len();
    for id in &ids {
        crate::strategy::runtime::signal_strategy_cancel(id);
    }
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    // 2. Acquire per-strategy round guards in deterministic sorted order under a
    //    shared 3s deadline (prevents AB-BA livelock across concurrent disable_all calls)
    //    and HOLD them across order cancellation and stream release.
    let mut sorted_ids = ids.clone();
    sorted_ids.sort();
    sorted_ids.dedup();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    let mut guards: Vec<(String, Option<tokio::sync::OwnedMutexGuard<()>>)> =
        Vec::with_capacity(sorted_ids.len());
    for id in &sorted_ids {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let guard = crate::strategy::runtime::acquire_strategy_round_lock(
            id,
            &state.bus,
            "全部停止",
            remaining,
        )
        .await;
        guards.push((id.clone(), guard));
    }
    // 3. Concurrently cancel open non-TPSL `strategy:*` orders ONLY for strategies whose
    //    round guard was acquired (preserve `protect:*` and any in-flight timed-out round).
    let mut canceled = 0usize;
    for (id, guard) in &guards {
        if guard.is_some() {
            canceled +=
                cancel_strategy_open_orders(state.inner(), Some(&format!("strategy:{id}"))).await;
        }
    }
    // 4. Release pinned market streams only for strategies whose round guard was acquired
    //    (skip immediate stream teardown on 3s timeout so an in-flight round is not starved;
    //    its actor releases streams on exit).
    for (id, guard) in &guards {
        if guard.is_some() {
            state
                .streams
                .release_all_for(&format!("strategy:{id}"), "全部停止策略");
        }
    }
    drop(guards);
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
pub async fn save_strategy(
    state: State<'_, Arc<AppState>>,
    input: SaveStrategyInput,
) -> Result<SaveStrategyResult, String> {
    let edit_id = input
        .id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let _round_guard = if let Some(ref id) = edit_id {
        let guard = crate::strategy::runtime::acquire_strategy_round_lock(
            id,
            &state.bus,
            "更新策略",
            std::time::Duration::from_secs(3),
        )
        .await
        .ok_or_else(|| "策略正在执行当前轮次，请稍后重试保存".to_string())?;
        Some(guard)
    } else {
        None
    };
    let prev = edit_id.as_deref().and_then(|id| {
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
            crate::core::util::lock_recover(&state.dust_bump_tried_qty).remove(&res.instance.id);
            crate::strategy::round_tracker::mutate_and_persist_open_rounds(
                &state.db,
                &state.open_rounds,
                |rounds| rounds.remove(&res.instance.id),
            );
        }
    }
    crate::core::util::lock_recover(&state.auto_pools).remove(&res.instance.id);
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    drop(_round_guard);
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
    struct CancelFlagRollback<'a> {
        id: &'a str,
        armed: bool,
    }
    impl Drop for CancelFlagRollback<'_> {
        fn drop(&mut self) {
            if self.armed {
                crate::strategy::runtime::clear_strategy_cancel(self.id);
            }
        }
    }
    let mut rollback = CancelFlagRollback {
        id: &id,
        armed: false,
    };
    if !enabled {
        crate::strategy::runtime::signal_strategy_cancel(&id);
        rollback.armed = true;
    } else {
        crate::strategy::runtime::clear_strategy_cancel(&id);
    }
    let inst = crate::strategy::set_strategy_enabled(&state.db, &id, enabled)?;
    rollback.armed = false;
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    if !enabled {
        let guard = crate::strategy::runtime::acquire_strategy_round_lock(
            &id,
            &state.bus,
            "停用策略",
            std::time::Duration::from_secs(3),
        )
        .await;
        let canceled = if guard.is_some() {
            cancel_strategy_open_orders(state.inner(), Some(&format!("strategy:{id}"))).await
        } else {
            0
        };
        if let Some(w) = crate::strategy::residual_position_warn_with_db(
            &state.db,
            &state.sync,
            &state.catalog,
            &inst,
        ) {
            state.bus.log("warn", "策略", w);
        }
        if guard.is_some() {
            state.streams.release_all_for(&format!("strategy:{id}"), "策略已停用");
        }
        drop(guard);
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
    let existing = crate::strategy::load_strategies(db)
        .ok()
        .and_then(|list| list.into_iter().find(|s| s.id == id));
    let Some(existing) = existing else {
        return Ok(None);
    };
    let was_enabled = existing.enabled;
    struct DeleteGuardRollback<'a> {
        db: &'a crate::data_engine::DataEngine,
        id: &'a str,
        was_enabled: bool,
        armed: bool,
    }
    impl Drop for DeleteGuardRollback<'_> {
        fn drop(&mut self) {
            if self.armed {
                if self.was_enabled {
                    let _ = crate::strategy::set_strategy_enabled(self.db, self.id, true);
                    crate::strategy::runtime::invalidate_strategy_cache(self.db);
                }
                crate::strategy::runtime::clear_strategy_cancel(self.id);
            }
        }
    }
    // Disable in SQLite, invalidate cache, and signal cooperative cancellation
    // BEFORE waiting for the round lock so no new round starts and any resting
    // Maker poll exits promptly; if lock acquisition times out or is canceled,
    // `rollback` restores the prior enabled state and clears `cancel_flag`.
    let mut rollback = DeleteGuardRollback {
        db,
        id,
        was_enabled,
        armed: true,
    };
    if was_enabled {
        let _ = crate::strategy::set_strategy_enabled(db, id, false);
        crate::strategy::runtime::invalidate_strategy_cache(db);
    }
    crate::strategy::runtime::signal_strategy_cancel(id);
    let guard = crate::strategy::runtime::acquire_strategy_round_lock(
        id,
        bus,
        "删除策略",
        timeout,
    )
    .await
    .ok_or_else(|| "策略正在执行当前轮次，请稍后重试删除".to_string())?;
    rollback.armed = false;
    Ok(Some(guard))
}

/// Delete one instance. Signals cancel first, waits for any in-flight round lock,
/// cancels this strategy's non-TPSL open orders, and then removes the DB row so
/// deleting a running strategy never leaves orphaned resting orders or a
/// half-persisted `enabled = false` state on timeout.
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
    crate::strategy::runtime::clear_strategy_cancel(&id);
    if !crate::strategy::runtime::remove_strategy_round_lock(&id) {
        let cleanup_id = id.clone();
        tokio::spawn(async move {
            let lock = crate::strategy::runtime::strategy_round_lock(&cleanup_id);
            let _g = lock.lock_owned().await;
            drop(_g);
            let _ = crate::strategy::runtime::remove_strategy_round_lock(&cleanup_id);
        });
    }
    if let Err(e) = crate::strategy::rotation::store::delete_rotation_state(&state.db, &id) {
        tracing::warn!("[delete_strategy] delete_rotation_state failed for {id}: {e}");
        state
            .bus
            .log("warn", "策略", format!("[删除策略] 清理轮换状态失败：{e}"));
    }
    state.rotation_cache.evict(&id);
    crate::core::util::lock_recover(&state.strategy_stats).remove(&id);
    crate::strategy::round_tracker::mutate_and_persist_open_rounds(
        &state.db,
        &state.open_rounds,
        |rounds| rounds.remove(&id),
    );
    crate::core::util::lock_recover(&state.dust_exempt).remove(&id);
    crate::core::util::lock_recover(&state.dust_bump_tried).remove(&id);
    crate::core::util::lock_recover(&state.dust_bump_tried_qty).remove(&id);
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
    let res = crate::strategy::runtime::close_strategy_positions_with_context(
        &deps,
        &state.db,
        &strategy_id,
        Some(&state.open_rounds),
        Some(&state.rotation_cache),
    )
    .await;
    if res.is_ok() {
        crate::core::util::lock_recover(&state.dust_exempt).remove(&strategy_id);
        crate::core::util::lock_recover(&state.dust_bump_tried).remove(&strategy_id);
        crate::core::util::lock_recover(&state.dust_bump_tried_qty).remove(&strategy_id);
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

fn origin_matches(order_origin: &str, filter: Option<&str>) -> bool {
    if order_origin.starts_with("protect:") {
        return false;
    }
    match filter {
        None => order_origin.starts_with("strategy:"),
        Some(orig) => {
            let id = orig
                .strip_prefix("strategy:")
                .unwrap_or(orig);
            let strat_prefix = format!("strategy:{id}");
            order_origin == strat_prefix
                || order_origin
                    .strip_prefix(&strat_prefix)
                    .is_some_and(|rest| rest.starts_with(':'))
        }
    }
}

pub(crate) async fn cancel_open_orders_for_origin(
    deps: &crate::execution::ExecDeps,
    exact_origin: Option<&str>,
) -> usize {
    let cancel_futs: Vec<_> = deps
        .orders
        .list_open()
        .into_iter()
        .filter(|o| o.tpsl.is_none() && origin_matches(&o.origin, exact_origin))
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

async fn save_rotation_strategy_inner(
    db: &crate::data_engine::DataEngine,
    exec: &crate::execution::ExecDeps,
    rotation_cache: &crate::strategy::rotation::exec::RotationRuntimeCache,
    input: crate::strategy::rotation::SaveRotationStrategyInput,
    lock_timeout: std::time::Duration,
) -> Result<crate::strategy::SaveStrategyResult, String> {
    let edit_id = input
        .id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    // Hold the per-strategy round lock across config save, order cancellation,
    // stream release, rotation state deletion, and cache eviction so no
    // in-flight tick can resurrect pre-edit RotationState or starve on torn-down streams.
    struct RestoreCancelOnDrop {
        id: String,
        disarmed: bool,
    }
    impl Drop for RestoreCancelOnDrop {
        fn drop(&mut self) {
            if !self.disarmed {
                crate::strategy::runtime::clear_strategy_cancel(&self.id);
            }
        }
    }
    let mut cancel_restore: Option<RestoreCancelOnDrop> = None;
    let _round_guard = if let Some(ref id) = edit_id {
        let was_enabled = crate::strategy::load_strategies(db)
            .ok()
            .and_then(|list| list.into_iter().find(|s| s.id == *id))
            .map(|s| s.enabled)
            .unwrap_or(false);
        crate::strategy::runtime::signal_strategy_cancel(id);
        if was_enabled {
            cancel_restore = Some(RestoreCancelOnDrop {
                id: id.clone(),
                disarmed: false,
            });
        }
        let guard = crate::strategy::runtime::acquire_strategy_round_lock(
            id,
            &exec.bus,
            "更新轮换策略",
            lock_timeout,
        )
        .await
        .ok_or_else(|| "策略正在执行当前轮次，请稍后重试保存".to_string())?;
        Some(guard)
    } else {
        None
    };

    let prev = edit_id.as_deref().and_then(|id| {
        crate::strategy::load_strategies(db)
            .ok()
            .and_then(|list| list.into_iter().find(|s| s.id == id))
    });
    let was_existing = prev.is_some();
    let saved = crate::strategy::save_rotation_strategy(db, &exec.sync, input)?;
    let inst = &saved.instance;
    if inst.enabled {
        crate::strategy::runtime::clear_strategy_cancel(&inst.id);
    }
    if let Some(ref mut g) = cancel_restore {
        g.disarmed = true;
    }
    if let Some(old) = prev {
        let accounts_or_exchanges_changed = old.leg_a.account_id != inst.leg_a.account_id
            || old.leg_b.account_id != inst.leg_b.account_id
            || old.leg_a.exchange_id != inst.leg_a.exchange_id
            || old.leg_b.exchange_id != inst.leg_b.exchange_id;
        let disabling = old.enabled && !inst.enabled;
        if accounts_or_exchanges_changed || disabling {
            // Cancel ONLY this strategy's non-TPSL `strategy:{id}` orders so exchange-side
            // `protect:*` TP/SL orders stay intact while positions remain open.
            let _ =
                cancel_open_orders_for_origin(exec, Some(&format!("strategy:{}", inst.id))).await;
            exec.streams.release_all_for(
                &format!("strategy:{}", inst.id),
                if accounts_or_exchanges_changed {
                    "策略配置变更"
                } else {
                    "策略已停用"
                },
            );
        }
        if accounts_or_exchanges_changed {
            if let Err(e) =
                crate::strategy::rotation::store::delete_rotation_state(db, &inst.id)
            {
                tracing::warn!(
                    "[save_rotation_strategy] delete_rotation_state failed for {}: {e}",
                    inst.id
                );
                exec.bus
                    .log("warn", "策略", format!("[策略更新] 清理旧轮换状态失败：{e}"));
            }
        }
        rotation_cache.evict(&inst.id);
    }
    crate::strategy::runtime::invalidate_strategy_cache(db);
    drop(_round_guard);
    let action = if was_existing { "更新" } else { "创建" };
    exec.bus.log(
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
pub async fn save_rotation_strategy(
    state: State<'_, Arc<AppState>>,
    input: crate::strategy::rotation::SaveRotationStrategyInput,
) -> Result<crate::strategy::SaveStrategyResult, String> {
    let exec = crate::execution::ExecDeps {
        orders: state.orders.clone(),
        sync: state.sync.clone(),
        streams: state.streams.clone(),
        catalog: state.catalog.clone(),
        bus: state.bus.clone(),
    };
    save_rotation_strategy_inner(
        &state.db,
        &exec,
        &state.rotation_cache,
        input,
        std::time::Duration::from_secs(3),
    )
    .await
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

        // Strategy must remain intact in SQLite (not deleted), with enabled restored and cancel flag cleared on rollback.
        let remaining = crate::strategy::load_strategies(&env.db).expect("load strategies");
        let kept = remaining
            .iter()
            .find(|s| s.id == id)
            .expect("strategy must not be deleted on round-lock timeout");
        assert!(kept.enabled, "enabled must be restored after delete round-lock timeout");
        assert!(
            !crate::strategy::runtime::get_or_create_cancel_flag(&id).load(std::sync::atomic::Ordering::Acquire),
            "cancel flag must be cleared after delete round-lock timeout"
        );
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

    #[tokio::test]
    async fn save_rotation_strategy_respects_round_lock_timeout_and_waits() {
        let (db, _dir) = crate::strategy::testkit::temp_db();
        let now = 1_700_000_000_000_i64;
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let fake_a = Arc::new(crate::strategy::testkit::FakeStrategyAdapter::new(
            "hyperliquid",
        ));
        let fake_b = Arc::new(crate::strategy::testkit::FakeStrategyAdapter::new(
            "entropy",
        ));
        let fake_c = Arc::new(crate::strategy::testkit::FakeStrategyAdapter::new(
            "hyperliquid",
        ));
        db.insert_account(&crate::strategy::testkit::account_row("acc-a", "hyperliquid"))
            .expect("insert acc-a");
        db.insert_account(&crate::strategy::testkit::account_row("acc-b", "entropy"))
            .expect("insert acc-b");
        db.insert_account(&crate::strategy::testkit::account_row("acc-c", "hyperliquid"))
            .expect("insert acc-c");
        sync.insert("acc-a".to_string(), fake_a);
        sync.insert("acc-b".to_string(), fake_b);
        sync.insert("acc-c".to_string(), fake_c);

        let bus = EventBus::new(16);
        let catalog = Arc::new(crate::market::catalog::MarketCatalog::with_db(
            bus.clone(),
            db.clone(),
        ));
        let streams = Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
            bus.clone(),
            catalog.clone(),
            None,
        ));
        let orders = Arc::new(crate::store::orders::OrderStore::with_runtime(
            db.clone(),
            bus.clone(),
        ));
        let exec = crate::execution::ExecDeps {
            orders,
            sync: sync.clone(),
            streams: streams.clone(),
            catalog,
            bus: bus.clone(),
        };
        let cache = crate::strategy::rotation::exec::RotationRuntimeCache::new();

        let created = super::save_rotation_strategy_inner(
            &db,
            &exec,
            &cache,
            crate::strategy::rotation::SaveRotationStrategyInput {
                id: None,
                leg_a: crate::strategy::LegRef {
                    account_id: "acc-a".to_string(),
                    exchange_id: "hyperliquid".to_string(),
                    symbol: String::new(),
                },
                leg_b: crate::strategy::LegRef {
                    account_id: "acc-b".to_string(),
                    exchange_id: "entropy".to_string(),
                    symbol: String::new(),
                },
                params: crate::strategy::rotation::RotationParams::default(),
                enabled: true,
                record_only: false,
            },
            Duration::from_secs(2),
        )
        .await
        .expect("create rotation strategy");
        let id = created.instance.id.clone();

        let holding = crate::strategy::rotation::state_machine::RotationState {
            phase: crate::strategy::rotation::state_machine::RotationPhase::Holding,
            active_symbol: Some("BTC".to_string()),
            leg_a_symbol: Some("BTC".to_string()),
            leg_b_symbol: Some("io:BTC".to_string()),
            ..Default::default()
        };
        crate::strategy::rotation::store::save_rotation_state(&db, &id, &holding, false, now)
            .expect("seed holding state");
        crate::core::util::lock_recover(&cache.states).insert(id.clone(), holding);

        let edit_input = crate::strategy::rotation::SaveRotationStrategyInput {
            id: Some(id.clone()),
            leg_a: crate::strategy::LegRef {
                account_id: "acc-c".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: String::new(),
            },
            leg_b: crate::strategy::LegRef {
                account_id: "acc-b".to_string(),
                exchange_id: "entropy".to_string(),
                symbol: String::new(),
            },
            params: crate::strategy::rotation::RotationParams::default(),
            enabled: true,
            record_only: false,
        };

        // Hold round lock to simulate an in-flight tick_rotation_strategy.
        let lock = strategy_round_lock(&id);
        let inflight = lock.lock_owned().await;

        let err = super::save_rotation_strategy_inner(
            &db,
            &exec,
            &cache,
            edit_input.clone(),
            Duration::from_millis(25),
        )
        .await
        .expect_err("edit must fail cleanly when round lock times out");
        assert_eq!(err, "策略正在执行当前轮次，请稍后重试保存");

        // Neither persisted RotationState, in-memory cache, nor DB config may be touched on timeout.
        assert_eq!(
            crate::strategy::rotation::store::load_rotation_state(&db, &id).phase,
            crate::strategy::rotation::state_machine::RotationPhase::Holding
        );
        assert!(crate::core::util::lock_recover(&cache.states).contains_key(&id));
        let unchanged = crate::strategy::load_strategies(&db)
            .expect("load strategies")
            .into_iter()
            .find(|s| s.id == id)
            .expect("strategy still exists");
        assert_eq!(unchanged.leg_a.account_id, "acc-a");

        // Now verify save_rotation_strategy waits for the active tick to release the lock and then succeeds.
        let inflight_released = Arc::new(AtomicBool::new(false));
        let released_bg = Arc::clone(&inflight_released);
        let releaser = tokio::spawn(async move {
            tokio::task::yield_now().await;
            released_bg.store(true, Ordering::SeqCst);
            drop(inflight);
        });

        let updated = super::save_rotation_strategy_inner(
            &db,
            &exec,
            &cache,
            edit_input,
            Duration::from_secs(2),
        )
        .await
        .expect("edit must succeed once active tick releases round lock");
        assert!(inflight_released.load(Ordering::SeqCst));
        assert_eq!(updated.instance.leg_a.account_id, "acc-c");
        assert_eq!(
            crate::strategy::rotation::store::load_rotation_state(&db, &id).phase,
            crate::strategy::rotation::state_machine::RotationPhase::Idle
        );
        assert!(!crate::core::util::lock_recover(&cache.states).contains_key(&id));

        releaser.await.expect("releaser task");
        assert!(remove_strategy_round_lock(&id));
    }

    #[test]
    fn origin_matches_excludes_protect_orders_on_disable_delete_stop() {
        assert!(super::origin_matches("strategy:s1", None));
        assert!(super::origin_matches("strategy:s1:close", None));
        assert!(!super::origin_matches("protect:s1", None));
        assert!(!super::origin_matches("protect:s1:sl", None));
        assert!(!super::origin_matches("manual", None));

        assert!(super::origin_matches("strategy:s1", Some("strategy:s1")));
        assert!(super::origin_matches("strategy:s1:reconcile", Some("strategy:s1")));
        assert!(!super::origin_matches("strategy:s10", Some("strategy:s1")));
        assert!(!super::origin_matches("protect:s1", Some("strategy:s1")));
        assert!(!super::origin_matches("protect:s1:tp", Some("strategy:s1")));
    }

    #[tokio::test]
    async fn cancel_open_orders_for_origin_skips_tpsl_and_protect_orders() {
        let store = std::sync::Arc::new(crate::store::orders::OrderStore::new());
        let mk_order = |cid: &str, origin: &str, tpsl: Option<&str>| crate::core::types::OrderInfo {
            order_id: format!("oid-{cid}"),
            client_order_id: cid.to_string(),
            account_id: "acc-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            side: "sell".to_string(),
            order_type: "limit".to_string(),
            quantity: 1.0,
            price: Some(100.0),
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            status: crate::core::types::OrderStatus::Open,
            reduce_only: true,
            trigger_px: tpsl.map(|_| 95.0),
            tpsl: tpsl.map(str::to_string),
            is_position_tpsl: tpsl.is_some(),
            error: None,
            created_at: 1,
            updated_at: 1,
            origin: origin.to_string(),
        };
        store.insert(mk_order("c-strat", "strategy:s1", None));
        store.insert(mk_order("c-prot", "protect:s1:sl", Some("sl")));
        store.insert(mk_order("c-tpsl", "strategy:s1:close", Some("tp")));
        store.insert(mk_order("c-other", "strategy:s2", None));

        let bus = crate::bus::EventBus::new(64);
        let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
        let catalog = std::sync::Arc::new(crate::market::catalog::MarketCatalog::new(bus.clone()));
        let streams = std::sync::Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
            bus.clone(),
            catalog.clone(),
            Some(sync.clone()),
        ));
        let deps = crate::execution::ExecDeps {
            orders: store,
            sync,
            streams,
            catalog,
            bus,
        };
        let canceled = super::cancel_open_orders_for_origin(&deps, Some("strategy:s1")).await;
        assert_eq!(canceled, 1, "only non-TPSL strategy:s1 order must match");
    }

    #[tokio::test]
    async fn save_rotation_timeout_does_not_leave_cancel_flag_stuck_true() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let lock = strategy_round_lock(&id);
        let _inflight = lock.lock_owned().await;
        let input = crate::strategy::rotation::SaveRotationStrategyInput {
            id: Some(id.clone()),
            leg_a: env.instance.leg_a.clone(),
            leg_b: env.instance.leg_b.clone(),
            enabled: true,
            record_only: false,
            params: crate::strategy::rotation::RotationParams::default(),
        };
        let cache = crate::strategy::rotation::exec::RotationRuntimeCache::default();
        let err = super::save_rotation_strategy_inner(
            &env.db,
            &env.exec,
            &cache,
            input,
            Duration::from_millis(20),
        )
        .await
        .expect_err("save must time out while round lock is held");
        assert!(err.contains("请稍后重试保存"));
        let flag = crate::strategy::runtime::get_or_create_cancel_flag(&id);
        assert!(
            !flag.load(std::sync::atomic::Ordering::Acquire),
            "cancel_flag must be cleared on save timeout so enabled strategy is not bricked"
        );
    }
}
