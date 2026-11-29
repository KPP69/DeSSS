//! Strategy commands (Phase 3.1, commit 1): the Strategy page's
//! surface over the `strategy` module. Thin wrappers — validation
//! and storage live in `crate::strategy` so the scratch crate tests
//! them; the commands only adapt Tauri state to those functions.
//! Command names are the function names: `list_strategies`,
//! `save_strategy`, `set_strategy_enabled`, `delete_strategy`.

use crate::strategy::premium::PremiumAnalysis;
use crate::strategy::{SaveStrategyInput, SaveStrategyResult, StrategyInstance, StrategyView};
use crate::AppState;
use std::sync::Arc;
use tauri::State;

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
    crate::strategy::save_strategy(&state.db, &state.sync, input)
}

/// Flip one instance's enabled flag. The runner picks the change up
/// within one 200ms round. Disabling an instant instance with a
/// residual position warns once (v1 never auto-closes).
#[tauri::command]
pub fn set_strategy_enabled(
    state: State<'_, Arc<AppState>>,
    id: String,
    enabled: bool,
) -> Result<StrategyInstance, String> {
    let inst = crate::strategy::set_strategy_enabled(&state.db, &id, enabled)?;
    if !enabled {
        if let Some(w) = crate::strategy::residual_position_warn(&state.sync, &state.catalog, &inst)
        {
            state.bus.log("warn", "strategy", w);
        }
        state.streams.release_pinned(vec![
            (inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone()),
            (inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone()),
        ]);
    }
    Ok(inst)
}

/// Delete one instance. Positions and protection orders already on
/// the exchange are unaffected.
#[tauri::command]
pub fn delete_strategy(
    state: State<'_, Arc<AppState>>,
    id: String,
) -> Result<StrategyInstance, String> {
    crate::strategy::delete_strategy(&state.db, &state.streams, &id)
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
    crate::strategy::premium::analyze_premium(&state.db, &pair_key, hours, fees_bps)
}
