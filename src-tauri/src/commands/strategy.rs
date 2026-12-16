//! Strategy commands (Phase 3.1, commit 1): the Strategy page's
//! surface over the `strategy` module. Thin wrappers — validation
//! and storage live in `crate::strategy` so the scratch crate tests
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
    // 2. Concurrently drain in-flight rounds with a strict 3s cap (never block emergency stop).
    let drain_futs = ids.iter().map(|id| {
        let lock = crate::strategy::runtime::strategy_round_lock(id);
        async move {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(3), lock.lock()).await;
        }
    });
    futures_util::future::join_all(drain_futs).await;
    // 3. Concurrently cancel all open `strategy:*` orders (O(1*RTT) emergency stop).
    let canceled = cancel_strategy_open_orders(state.inner(), None).await;
    // 4. Release pinned market streams only after rounds drained and orders canceled.
    for id in &ids {
        state.streams.release_all_for(&format!("strategy:{id}"), "全部停止策略");
    }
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
            if let Ok(mut ex) = state.dust_exempt.lock() {
                ex.remove(&res.instance.id);
            }
            if let Ok(mut tr) = state.dust_bump_tried.lock() {
                tr.remove(&res.instance.id);
            }
        }
    }
    if let Ok(mut pools) = state.auto_pools.lock() {
        pools.remove(&res.instance.id);
    }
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
        let lock = crate::strategy::runtime::strategy_round_lock(&id);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), lock.lock()).await;
        let canceled =
            cancel_strategy_open_orders(state.inner(), Some(&format!("strategy:{id}"))).await;
        if let Some(w) = crate::strategy::residual_position_warn(&state.sync, &state.catalog, &inst)
        {
            state.bus.log("warn", "策略", w);
        }
        state.streams.release_all_for(&format!("strategy:{id}"), "策略已停用");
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

/// Delete one instance. Disables first, waits for any in-flight round lock,
/// and cancels this strategy's open orders before removing the DB row so
/// deleting a running strategy never leaves orphaned resting orders.
#[tauri::command]
pub async fn delete_strategy(
    state: State<'_, Arc<AppState>>,
    id: String,
) -> Result<StrategyInstance, String> {
    let lock = crate::strategy::runtime::strategy_round_lock(&id);
    let _round_guard = if crate::strategy::set_strategy_enabled(&state.db, &id, false).is_ok() {
        crate::strategy::runtime::invalidate_strategy_cache(&state.db);
        match tokio::time::timeout(std::time::Duration::from_secs(3), lock.lock()).await {
            Ok(guard) => Some(guard),
            Err(_) => {
                return Err("策略当前有在途执行轮次，已先停用，请稍后重试删除".to_string());
            }
        }
    } else {
        None
    };
    let canceled = if _round_guard.is_some() {
        cancel_strategy_open_orders_with_triggers(
            state.inner(),
            Some(&format!("strategy:{id}")),
            true,
        )
        .await
    } else {
        0
    };
    let res = crate::strategy::delete_strategy_with_canceled(&state.db, &state.streams, &id, canceled)?;
    drop(_round_guard);
    let _ = crate::strategy::rotation::state::delete_state(&state.db, &id);
    crate::strategy::runtime::remove_strategy_round_lock(&id);
    if let Ok(mut st) = state.strategy_stats.lock() {
        st.remove(&id);
    }
    if let Ok(mut rounds) = state.open_rounds.lock() {
        if rounds.remove(&id).is_some() {
            let snapshot = rounds.clone();
            drop(rounds);
            crate::strategy::round_tracker::persist_open_rounds(&state.db, &snapshot);
        }
    }
    if let Ok(mut ex) = state.dust_exempt.lock() {
        ex.remove(&id);
    }
    if let Ok(mut tr) = state.dust_bump_tried.lock() {
        tr.remove(&id);
    }
    if let Ok(mut pools) = state.auto_pools.lock() {
        pools.remove(&id);
    }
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
        if let Ok(mut exempt) = state.dust_exempt.lock() {
            exempt.remove(&strategy_id);
        }
        if let Ok(mut tried) = state.dust_bump_tried.lock() {
            tried.remove(&strategy_id);
        }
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
        let runtime_bases: Option<Vec<String>> = state
            .auto_pools
            .lock()
            .ok()
            .and_then(|m| m.get(&inst.id).cloned())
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
    // Disabling a strategy preserves offline SL/TP trigger orders (`trigger_px.is_some()`)
    // so existing positions remain protected while the strategy is paused.
    cancel_open_orders_for_origin_with_triggers(deps, exact_origin, false).await
}

pub(crate) async fn cancel_open_orders_for_origin_with_triggers(
    deps: &crate::execution::ExecDeps,
    exact_origin: Option<&str>,
    include_triggers: bool,
) -> usize {
    let cancel_futs: Vec<_> = deps
        .orders
        .list_open()
        .into_iter()
        .filter(|o| {
            let origin_match = match exact_origin {
                Some(orig) => o.origin == orig,
                None => o.origin.starts_with("strategy:"),
            };
            origin_match && (include_triggers || o.trigger_px.is_none())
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

pub(crate) async fn cancel_strategy_open_orders_with_triggers(
    state: &Arc<AppState>,
    exact_origin: Option<&str>,
    include_triggers: bool,
) -> usize {
    let deps = crate::execution::ExecDeps {
        orders: state.orders.clone(),
        sync: state.sync.clone(),
        streams: state.streams.clone(),
        catalog: state.catalog.clone(),
        bus: state.bus.clone(),
    };
    cancel_open_orders_for_origin_with_triggers(&deps, exact_origin, include_triggers).await
}


/// Full-pool funding-rate rotation ranking & 24h backtest analysis.
#[tauri::command]
pub async fn analyze_rotation_pool(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<crate::strategy::rotation::engine::RotationPoolAnalysis, String> {
    let list = crate::strategy::load_strategies(&state.db)?;
    let mut inst = list
        .into_iter()
        .find(|s| s.id == strategy_id)
        .ok_or_else(|| format!("策略不存在：{strategy_id}"))?;
    if inst.kind != "rotation" {
        return Err("仅费率对冲轮换策略支持全池费率分析".to_string());
    }
    if let Some((_, taker_pct)) = state.db.cached_account_fees(&inst.leg_a.account_id) {
        if let Some(ref mut rp) = inst.rotation_params {
            rp.fee_bps_a = taker_pct * 100.0;
        }
    }
    if let Some((_, taker_pct)) = state.db.cached_account_fees(&inst.leg_b.account_id) {
        if let Some(ref mut rp) = inst.rotation_params {
            rp.fee_bps_b = taker_pct * 100.0;
        }
    }
    let now = crate::core::util::now_ms();
    Ok(crate::strategy::rotation::engine::analyze_pool_for_strategy(
        &state.db,
        &state.catalog,
        &state.bus,
        &state.sync,
        &inst,
        now,
        true,
    ))
}
