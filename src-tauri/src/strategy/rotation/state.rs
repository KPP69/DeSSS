//! Persistent runtime state for funding-rate hedge rotation (`rotation`).
//!
//! Stored in SQLite `settings` table under `rotation_state:<strategy_id>` as JSON.
//! Missing or corrupted JSON safely falls back to `RotationState::default()` without panicking.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::data_engine::DataEngine;

use super::protect::PairedProtectPlan;
use super::HedgeDirection;

/// Default after-hours price-band pause duration (30 minutes).
pub const PRICE_BAND_PAUSE_MS: i64 = 30 * 60_000;

/// Settings key for one rotation strategy's runtime state.
pub fn state_key(strategy_id: &str) -> String {
    format!("rotation_state:{strategy_id}")
}

/// Persisted runtime state for one `rotation` strategy instance.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RotationState {
    #[serde(default)]
    pub active_symbol: Option<String>,
    #[serde(default)]
    pub symbol_a: String,
    #[serde(default)]
    pub symbol_b: String,
    #[serde(default)]
    pub direction: Option<HedgeDirection>,
    #[serde(default)]
    pub opened_at_ms: Option<i64>,
    #[serde(default)]
    pub last_exit_ms: Option<i64>,
    #[serde(default)]
    pub basis_wait_symbol: Option<String>,
    #[serde(default)]
    pub basis_wait_started_ms: Option<i64>,
    #[serde(default)]
    pub negative_funding_since_ms: Option<i64>,
    /// Per-symbol after-hours price-band pause expiry (`base_symbol -> until_ts_ms`).
    #[serde(default)]
    pub price_band_paused_until: HashMap<String, i64>,
    #[serde(default)]
    pub protection_plan: Option<PairedProtectPlan>,
    #[serde(default)]
    pub protection_oids_a: Vec<String>,
    #[serde(default)]
    pub protection_oids_b: Vec<String>,
    #[serde(default)]
    pub last_protect_verify_ms: Option<i64>,
}

impl RotationState {
    /// Prune expired entries from `price_band_paused_until`.
    pub fn prune_expired_pauses(&mut self, now_ms: i64) {
        self.price_band_paused_until
            .retain(|_, until_ms| *until_ms > now_ms);
    }

    /// True if `base_symbol` is currently paused due to an after-hours price-band rejection.
    pub fn is_price_band_paused(&self, base_symbol: &str, now_ms: i64) -> bool {
        self.price_band_paused_until
            .get(base_symbol)
            .is_some_and(|&until_ms| until_ms > now_ms)
    }

    /// Record a 30-minute after-hours price-band pause for `base_symbol`.
    pub fn pause_price_band(&mut self, base_symbol: &str, now_ms: i64) {
        self.price_band_paused_until
            .insert(base_symbol.to_string(), now_ms.saturating_add(PRICE_BAND_PAUSE_MS));
    }

    /// Clear active position & protection fields while preserving cooldown and pause tables.
    pub fn clear_active_position(&mut self, exit_ts_ms: Option<i64>) {
        self.active_symbol = None;
        self.symbol_a.clear();
        self.symbol_b.clear();
        self.direction = None;
        self.opened_at_ms = None;
        self.negative_funding_since_ms = None;
        self.protection_plan = None;
        self.protection_oids_a.clear();
        self.protection_oids_b.clear();
        self.last_protect_verify_ms = None;
        if let Some(ts) = exit_ts_ms {
            self.last_exit_ms = Some(ts);
        }
    }

    /// True if any protection order IDs are still recorded in state.
    pub fn has_recorded_protection(&self) -> bool {
        !self.protection_oids_a.is_empty() || !self.protection_oids_b.is_empty()
    }
}

/// Load `RotationState` from SQLite `settings`. Missing or malformed JSON
/// safely falls back to `RotationState::default()`. Automatically prunes
/// expired `price_band_paused_until` entries.
pub fn load_state(db: &DataEngine, strategy_id: &str, now_ms: i64) -> RotationState {
    let key = state_key(strategy_id);
    let mut state: RotationState = db
        .get_setting(&key)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default();
    state.prune_expired_pauses(now_ms);
    state
}

/// Persist `RotationState` into SQLite `settings`.
pub fn save_state(
    db: &DataEngine,
    strategy_id: &str,
    state: &RotationState,
) -> Result<(), String> {
    let key = state_key(strategy_id);
    let raw = serde_json::to_string(state).map_err(|e| format!("轮换状态序列化失败：{e}"))?;
    db.set_setting(&key, &raw)
}

/// Delete `rotation_state:<strategy_id>` from SQLite `settings` when deleting a strategy.
pub fn delete_state(db: &DataEngine, strategy_id: &str) -> Result<(), String> {
    db.delete_setting(&state_key(strategy_id))
}
