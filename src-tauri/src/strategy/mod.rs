//! Strategy module: mean-reversion spread (`spread`) strategies.
//! Instances persist in the `settings` table under the `strategies` key
//! (a JSON array) — no new table. The runtime state (armed spread state,
//! per-instance stats) lives only in memory and resets on restart.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::core::util::now_ms;
use crate::data_engine::realtime::RealtimeEngine;
use crate::data_engine::DataEngine;
use crate::market::catalog::MarketCatalog;
use crate::market::sync::SyncManager;
use crate::store::orders::OrderStore;


pub mod guard;
pub mod pool;
pub mod rescue;
pub mod round_tracker;
pub mod runtime;
#[cfg(test)]
mod sim_props;
pub mod spread;
#[cfg(test)]
pub(crate) mod testkit;


pub use crate::core::types::LegRef;

fn default_max_failures() -> u32 {
    3
}

fn default_mode() -> String {
    "manual".to_string()
}



fn default_inventory_scale_bps() -> f64 {
    5.0
}

fn default_inventory_floor_frac() -> f64 {
    0.0
}

fn default_order_slice_frac() -> f64 {
    0.5
}

fn default_leg_slippage_bps() -> f64 {
    20.0
}

fn default_hedge_slippage_bps() -> f64 {
    20.0
}

fn default_cooldown_sec() -> f64 {
    10.0
}

fn default_max_price_diff_bps() -> f64 {
    crate::market::catalog::MarketCatalog::DEFAULT_MAX_PRICE_DIFF_BPS
}

/// Hard safety cap for permanent full-recording Auto mode (no eviction/rotation).
pub const MAX_AUTO_RECORDING_SYMBOLS: usize = 200;

fn default_auto_pool_size() -> usize {
    MAX_AUTO_RECORDING_SYMBOLS
}

fn default_auto_min_upper_bps() -> f64 {
    spread::premium::AUTO_MIN_UPPER_BPS
}

fn default_auto_min_lower_bps() -> f64 {
    spread::premium::AUTO_MIN_LOWER_BPS
}

/// Mean-reversion spread parameters (all bps unless noted).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SpreadParams {
    pub midline_bps: f64,
    pub upper_bps: f64,
    pub lower_bps: f64,
    pub persist_sec: f64,
    pub take_fraction: f64,
    /// Legacy per-order notional cap (kept for migration only). The
    /// live cap is derived: per-order notional = margin * leverage,
    /// per-leg position cap = margin * leverage * pairs.
    pub max_notional_usd: f64,
    #[serde(default, alias = "feeABps")]
    pub fee_bps_a: f64,
    #[serde(default, alias = "feeBBps")]
    pub fee_bps_b: f64,

    /// Margin allocated per leg, in USD.
    #[serde(default)]
    pub margin_per_leg_usd: f64,
    /// Leverage for leg A (>= 1 in manual mode; 0 = auto max in auto mode).
    #[serde(default)]
    pub leverage_a: f64,
    /// Leverage for leg B (>= 1 in manual mode; 0 = auto max in auto mode).
    #[serde(default)]
    pub leverage_b: f64,
    /// Legacy compatibility field (kept on `SpreadParams` for backward compatibility with old DB configs).
    #[serde(default)]
    pub pairs: f64,
    /// Strategy 1 (`spread`) single-order opening/adding fraction of total position cap (`margin * eff_lev`), (0, 1], default 0.5.
    #[serde(default = "default_order_slice_frac")]
    pub order_slice_frac: f64,

    /// Consecutive order failures that auto-disable this strategy (0 = off).
    #[serde(default = "default_max_failures")]
    pub max_consecutive_failures: u32,
    /// Inventory skew max penalty (bps) added to opening/adding threshold at full cap.
    #[serde(default = "default_inventory_scale_bps")]
    pub inventory_scale_bps: f64,
    /// Utilization fraction above which inventory skew starts ramping (0..1).
    #[serde(default = "default_inventory_floor_frac")]
    pub inventory_floor_frac: f64,
    /// IOC slippage protection (bps) for entry/close legs (0 falls back to 20.0).
    #[serde(default = "default_leg_slippage_bps")]
    pub leg_slippage_bps: f64,
    /// Starting slippage (bps) for orphan-leg rescue ladder.
    #[serde(default = "default_hedge_slippage_bps")]
    pub hedge_slippage_bps: f64,
    /// Auto-cooldown seconds after 3 consecutive misses or single-leg rescues (default 10s, 0 = off).
    #[serde(default = "default_cooldown_sec")]
    pub cooldown_sec: f64,
    /// Hard upper bound on cross-venue price deviation in bps (default 500 bps = 5%).
    /// Protects against mismatched contracts or abnormal quotes (e.g. $48 vs $143).
    #[serde(default = "default_max_price_diff_bps")]
    pub max_price_diff_bps: f64,
    /// Maximum common symbols recorded concurrently in Auto mode (default 200, clamped 1..=200).
    #[serde(default = "default_auto_pool_size")]
    pub auto_pool_size: usize,
    /// Auto-mode minimum upper p90 net space `upper_bps` (bps, 0 falls back to 4.0).
    #[serde(default = "default_auto_min_upper_bps")]
    pub auto_min_upper_bps: f64,
    /// Auto-mode minimum lower p90 net space `lower_bps` (bps, 0 falls back to 4.0).
    #[serde(default = "default_auto_min_lower_bps")]
    pub auto_min_lower_bps: f64,

    /// Runtime-only flag set when 24h calibration is drifting or unqualified while
    /// holding an existing position: blocks adding slices while keeping closes active.
    #[serde(skip)]
    pub close_only: bool,
}

impl SpreadParams {
    /// Strategy 1 (`spread`) effective single-order slice fraction in (0, 1], defaulting to 0.5.
    pub fn effective_order_slice_frac(&self) -> f64 {
        if self.order_slice_frac.is_finite()
            && self.order_slice_frac > 0.0
            && self.order_slice_frac <= 1.0
        {
            self.order_slice_frac
        } else {
            default_order_slice_frac()
        }
    }

    /// Strategy 1 (`spread`) total position notional cap per leg: `margin_per_leg_usd * min(lev_a, lev_b)`.
    pub fn spread_max_pos_usd(&self) -> f64 {
        let eff_lev = if self.leverage_b > 0.0 {
            self.leverage_a.min(self.leverage_b)
        } else {
            self.leverage_a
        };
        self.margin_per_leg_usd * eff_lev
    }

    /// Strategy 1 (`spread`) single-order opening/adding notional cap: `spread_max_pos_usd() * effective_order_slice_frac()`.
    pub fn spread_single_order_usd(&self) -> f64 {
        self.spread_max_pos_usd() * self.effective_order_slice_frac()
    }

    pub fn effective_fee_a(&self) -> f64 {
        self.fee_bps_a
    }

    pub fn effective_fee_b(&self) -> f64 {
        self.fee_bps_b
    }

    pub fn effective_max_price_diff_bps(&self) -> f64 {
        if self.max_price_diff_bps.is_finite() && self.max_price_diff_bps > 0.0 {
            self.max_price_diff_bps
        } else {
            crate::market::catalog::MarketCatalog::DEFAULT_MAX_PRICE_DIFF_BPS
        }
    }

    pub fn effective_auto_pool_size(&self) -> usize {
        if self.auto_pool_size == 0 {
            MAX_AUTO_RECORDING_SYMBOLS
        } else {
            self.auto_pool_size.clamp(1, MAX_AUTO_RECORDING_SYMBOLS)
        }
    }

    pub fn effective_leg_slippage_bps(&self) -> f64 {
        if self.leg_slippage_bps.is_finite() && self.leg_slippage_bps > 0.0 {
            self.leg_slippage_bps
        } else {
            default_leg_slippage_bps()
        }
    }

    pub fn effective_hedge_slippage_bps(&self) -> f64 {
        if self.hedge_slippage_bps.is_finite() && self.hedge_slippage_bps > 0.0 {
            self.hedge_slippage_bps
        } else {
            default_hedge_slippage_bps()
        }
    }

    pub fn effective_auto_min_upper_bps(&self) -> f64 {
        if self.auto_min_upper_bps.is_finite() && self.auto_min_upper_bps > 0.0 {
            self.auto_min_upper_bps
        } else {
            default_auto_min_upper_bps()
        }
    }

    pub fn effective_auto_min_lower_bps(&self) -> f64 {
        if self.auto_min_lower_bps.is_finite() && self.auto_min_lower_bps > 0.0 {
            self.auto_min_lower_bps
        } else {
            default_auto_min_lower_bps()
        }
    }
}

/// One persisted strategy instance.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct StrategyInstance {
    pub id: String,
    pub kind: String,
    /// `"manual"` (user picks legs) | `"auto"` (runner picks top ranked common symbol).
    #[serde(default = "default_mode")]
    pub mode: String,
    /// Locked base symbol in auto mode while holding a position.
    #[serde(default)]
    pub active_symbol: Option<String>,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub params: SpreadParams,
    pub enabled: bool,
    /// Record-only (calibration): sample the books, never order.
    /// `#[serde(default)]` keeps old saved configs readable.
    #[serde(default)]
    pub record_only: bool,
    pub created_at: i64,
}

impl StrategyInstance {
    /// Human-readable tag for console logs, e.g. `Arcus/Lighter QNT(#e4b1d5c1)`.
    pub fn display_tag(&self) -> String {
        let ex_a = crate::core::util::exchange_label(&self.leg_a.exchange_id);
        let ex_b = crate::core::util::exchange_label(&self.leg_b.exchange_id);
        let sym = self
            .active_symbol
            .as_deref()
            .filter(|v| !v.trim().is_empty())
            .or_else(|| {
                if self.mode == "auto" {
                    None
                } else {
                    let s = self.leg_a.symbol.trim();
                    if s.is_empty() { None } else { Some(s) }
                }
            });
        let label = match sym {
            Some(s) => format!("{ex_a}/{ex_b} {s}"),
            None => format!("{ex_a}/{ex_b}"),
        };
        crate::core::util::strategy_tag(&self.id, &label)
    }
}

/// What the frontend sends to save (create or replace) an instance.
/// `id: None` creates one; `Some` replaces the instance with that id
/// (or inserts it when it does not exist yet).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveStrategyInput {
    pub id: Option<String>,
    pub kind: String,
    #[serde(default = "default_mode")]
    pub mode: String,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub params: SpreadParams,
    pub enabled: bool,
    /// Record-only (calibration): sample the books, never order.
    #[serde(default)]
    pub record_only: bool,
}

/// The save result: the stored instance, plus the midline warning
/// when it applies (a warning, not an error — the save succeeds).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveStrategyResult {
    pub instance: StrategyInstance,
    pub warning: Option<String>,
}

/// Runtime stats for one instance (memory only, restart resets).
/// `last_skip` is the last round-skip reason, kept so the runner logs
/// a skip only when the reason changes; it is never sent to the frontend.
#[derive(Clone, Debug, Default)]
pub struct StrategyStats {
    pub last_eval_ms: Option<i64>,
    pub last_error: Option<String>,
    pub last_skip: Option<String>,
    pub consecutive_failures: u32,
    pub status_phase: Option<String>,
    pub status_note: Option<String>,
    /// Last timestamp (ms) when `[监控中]` heartbeat log was emitted (60s cadence).
    pub last_ready_log_ms: Option<i64>,
}

pub type StrategyStatsMap = Arc<Mutex<HashMap<String, StrategyStats>>>;

/// One instance as the Strategy page sees it: the persisted fields
/// plus the runtime stats and the order count (orders whose origin is
/// `strategy:<id>`).
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyView {
    pub id: String,
    pub kind: String,
    pub mode: String,
    pub active_symbol: Option<String>,
    pub leg_a: LegRef,
    pub leg_b: LegRef,
    pub params: SpreadParams,
    pub enabled: bool,
    pub record_only: bool,
    pub created_at: i64,
    pub last_eval_ms: Option<i64>,
    pub last_error: Option<String>,
    pub status_phase: String,
    pub status_note: Option<String>,
    pub orders_placed: usize,
}

const SETTINGS_KEY: &str = "strategies";

/// Process-level mutex serializing all read-modify-write operations on the
/// `settings(key="strategies")` JSON blob to prevent concurrent Lost Updates.
static STRATEGY_CFG_LOCK: std::sync::OnceLock<Mutex<()>> = std::sync::OnceLock::new();

fn strategy_cfg_lock() -> std::sync::MutexGuard<'static, ()> {
    STRATEGY_CFG_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

/// Pure reconciliation of `(active_symbol, leg_a.symbol, leg_b.symbol)` when
/// saving/editing a strategy (B1):
/// - `mode == "manual"`: `active_symbol` is always `None`.
/// - `mode == "auto"`: preserves `(prev.active_symbol, prev.leg_a.symbol, prev.leg_b.symbol)`
///   ONLY when editing an existing `auto` strategy whose exchanges and accounts
///   did not change and whose prior lock was valid; otherwise clears all three
///   so `active_symbol.is_some()` never coexists with empty leg symbols.
pub fn reconcile_saved_leg_symbols(
    prev: Option<&StrategyInstance>,
    mode: &str,
    leg_a: &mut LegRef,
    leg_b: &mut LegRef,
) -> Option<String> {
    if mode != "auto" {
        return None;
    }
    if let Some(p) = prev {
        let same_legs = p.mode == "auto"
            && p.leg_a.exchange_id == leg_a.exchange_id
            && p.leg_a.account_id == leg_a.account_id
            && p.leg_b.exchange_id == leg_b.exchange_id
            && p.leg_b.account_id == leg_b.account_id;
        if same_legs
            && p.active_symbol.is_some()
            && !p.leg_a.symbol.is_empty()
            && !p.leg_b.symbol.is_empty()
        {
            if leg_a.symbol.is_empty() || leg_b.symbol.is_empty() {
                leg_a.symbol = p.leg_a.symbol.clone();
                leg_b.symbol = p.leg_b.symbol.clone();
            }
            return p.active_symbol.clone();
        }
    }
    leg_a.symbol.clear();
    leg_b.symbol.clear();
    None
}

/// All persisted instances (empty when nothing was saved yet).
/// One-time migration: configs saved before the margin model carry
/// only `max_notional_usd`. Margin is back-derived as
/// notional / leverage (leverage defaults to 1, so margin = notional),
/// pairs = 1, close = 100%. The migrated list is persisted once so
/// later loads see the new fields.
pub fn load_strategies(db: &DataEngine) -> Result<Vec<StrategyInstance>, String> {
    let _guard = strategy_cfg_lock();
    load_strategies_unlocked(db)
}

fn load_strategies_unlocked(db: &DataEngine) -> Result<Vec<StrategyInstance>, String> {
    match db.get_setting(SETTINGS_KEY)? {
        None => Ok(Vec::new()),
        Some(raw) => {
            let mut list: Vec<StrategyInstance> =
                serde_json::from_str(&raw).map_err(|e| format!("策略配置损坏，无法解析：{e}"))?;
            let before_len = list.len();
            list.retain(|s| s.kind == "spread");
            let mut changed = list.len() != before_len;
            for inst in &mut list {
                let p = &mut inst.params;
                let is_auto = inst.mode == "auto";
                if p.margin_per_leg_usd == 0.0 && p.max_notional_usd > 0.0 {
                    if p.leverage_a == 0.0 {
                        p.leverage_a = 1.0;
                    }
                    if p.leverage_b == 0.0 {
                        p.leverage_b = 1.0;
                    }
                    p.margin_per_leg_usd = p.max_notional_usd / p.leverage_a;
                    changed = true;
                }
                if !is_auto && p.leverage_a == 0.0 {
                    p.leverage_a = 1.0;
                    changed = true;
                }
                if !is_auto && p.leverage_b == 0.0 {
                    p.leverage_b = 1.0;
                    changed = true;
                }
                if p.pairs == 0.0 {
                    p.pairs = 1.0;
                    changed = true;
                }

            }
            if changed {
                let _ = store_strategies(db, &list);
            }
            Ok(list)
        }
    }
}

fn store_strategies(db: &DataEngine, list: &[StrategyInstance]) -> Result<(), String> {
    let raw = serde_json::to_string(list).map_err(|e| format!("策略配置序列化失败：{e}"))?;
    db.set_setting(SETTINGS_KEY, &raw)
}

fn validate_params(p: &SpreadParams, kind: &str, mode: &str) -> Result<(), String> {
    for (v, name) in [
        (p.midline_bps, "中线"),
        (p.upper_bps, "上轨"),
        (p.lower_bps, "下轨"),
        (p.persist_sec, "持续秒数"),
        (p.take_fraction, "吃深度比例"),
        (p.max_notional_usd, "最大名义额"),
        (p.fee_bps_a, "A 腿费率"),
        (p.fee_bps_b, "B 腿费率"),
        (p.margin_per_leg_usd, "每腿保证金"),
        (p.leverage_a, "A 腿杠杆"),
        (p.leverage_b, "B 腿杠杆"),
        (p.pairs, "配对"),
        (p.order_slice_frac, "单笔比例"),
        (p.inventory_scale_bps, "加仓步进"),
        (p.inventory_floor_frac, "偏移起点"),
        (p.leg_slippage_bps, "滑点保护"),
        (p.hedge_slippage_bps, "补平滑点"),
        (p.cooldown_sec, "冷却时间"),
        (p.max_price_diff_bps, "最大价差保护"),
        (p.auto_min_upper_bps, "上轨门槛"),
        (p.auto_min_lower_bps, "下轨门槛"),
    ] {
        if !v.is_finite() {
            return Err(format!("{name} 必须是有限数值"));
        }
    }
    if p.max_price_diff_bps < 0.0 {
        return Err("最大价差保护不能小于 0".to_string());
    }
    if p.upper_bps < 0.0 {
        return Err("上轨不能小于 0".to_string());
    }
    if p.lower_bps < 0.0 {
        return Err("下轨不能小于 0".to_string());
    }
    if p.persist_sec < 0.0 {
        return Err("持续秒数不能小于 0".to_string());
    }
    if !(p.take_fraction > 0.0 && p.take_fraction <= 1.0) {
        return Err("吃深度比例必须大于 0 且不超过 1".to_string());
    }
    // max_notional_usd is legacy (migration source only); the live
    // cap is margin * leverage, so it is no longer required > 0.
    if p.fee_bps_a < 0.0 || p.fee_bps_b < 0.0 {
        return Err("费率不能小于 0".to_string());
    }
    if p.margin_per_leg_usd <= 0.0 {
        return Err("每腿保证金必须大于 0".to_string());
    }
    // N31: Auto mode always normalizes leverage to 0 (min of both venues' max leverage).
    if mode != "auto" && (p.leverage_a < 1.0 || p.leverage_b < 1.0) {
        return Err("杠杆必须大于等于 1".to_string());
    }
    if kind == "spread" && !(p.order_slice_frac > 0.0 && p.order_slice_frac <= 1.0) {
        return Err("单笔比例必须大于 0 且不超过 1".to_string());
    }
    if p.inventory_scale_bps < 0.0 {
        return Err("加仓步进不能小于 0".to_string());
    }
    if !(0.0..=1.0).contains(&p.inventory_floor_frac) {
        return Err("偏移起点必须在 0 到 1 之间".to_string());
    }
    if p.leg_slippage_bps < 0.0 || p.hedge_slippage_bps < 0.0 {
        return Err("滑点保护不能小于 0".to_string());
    }
    if p.cooldown_sec < 0.0 {
        return Err("冷却时间不能小于 0".to_string());
    }
    if p.auto_min_upper_bps < 0.0 {
        return Err("上轨门槛不能小于 0".to_string());
    }
    if p.auto_min_lower_bps < 0.0 {
        return Err("下轨门槛不能小于 0".to_string());
    }
    if p.auto_pool_size > MAX_AUTO_RECORDING_SYMBOLS {
        return Err(format!("标的池上限不能超过 {MAX_AUTO_RECORDING_SYMBOLS}"));
    }
    Ok(())
}

fn validate_legs(
    sync: &SyncManager,
    db: &DataEngine,
    a: &LegRef,
    b: &LegRef,
) -> Result<(), String> {
    if a.account_id == b.account_id {
        return Err("两条腿不能是同一个账户".to_string());
    }
    for (leg, name) in [(a, "A"), (b, "B")] {
        let Some(venue) = crate::venues::all()
            .iter()
            .find(|v| v.id() == leg.exchange_id.as_str())
        else {
            return Err(format!("{name} 腿：未知交易所 {}", leg.exchange_id));
        };
        if !venue.supports_trading() {
            return Err(format!("{name} 腿：{} 暂不支持下单", venue.display_name()));
        }
        let row = db
            .get_account(&leg.account_id)?
            .ok_or_else(|| format!("{name} 腿：账户不存在"))?;
        if row.exchange_id != leg.exchange_id {
            return Err(format!("{name} 腿：账户的交易所与腿不符"));
        }
        if !sync.is_running(&leg.account_id) {
            return Err(format!("{name} 腿：账户未连接，请先在账户中心连接"));
        }
    }
    Ok(())
}

/// Enforce strict 1-account-1-strategy exclusivity (I4): each account may
/// participate in at most one strategy across all modes (`manual` / `auto`)
/// and enabled states.
pub fn check_strategy_account_conflict(
    existing: &[StrategyInstance],
    target: &StrategyInstance,
) -> Result<(), String> {
    let target_legs = [
        (&target.leg_a.account_id, "A 腿"),
        (&target.leg_b.account_id, "B 腿"),
    ];
    for other in existing {
        if other.id == target.id {
            continue;
        }
        let other_accounts = [&other.leg_a.account_id, &other.leg_b.account_id];
        for (acc, leg_name) in &target_legs {
            if acc.is_empty() {
                continue;
            }
            if other_accounts.contains(acc) {
                return Err(format!(
                    "账户冲突：{leg_name}账户已被其他策略（{}）占用，每个账户只能参加一个策略",
                    other.display_tag()
                ));
            }
        }
    }
    Ok(())
}

pub fn save_strategy(
    db: &DataEngine,
    sync: &SyncManager,
    input: SaveStrategyInput,
) -> Result<SaveStrategyResult, String> {
    let mode = if input.mode.is_empty() {
        "manual".to_string()
    } else {
        input.mode.clone()
    };
    if mode != "manual" && mode != "auto" {
        return Err(format!("未知策略模式：{mode}（仅支持 manual 或 auto）"));
    }
    let mut params = input.params;
    if mode == "auto" {
        params.leverage_a = 0.0;
        params.leverage_b = 0.0;
    }
    match input.kind.as_str() {
        "spread" => validate_params(&params, "spread", &mode)?,
        other => return Err(format!("未知策略类型：{other}")),
    }
    if mode == "manual"
        && (input.leg_a.symbol.trim().is_empty() || input.leg_b.symbol.trim().is_empty())
    {
        return Err("手动模式必须选择双腿标的".to_string());
    }
    validate_legs(sync, db, &input.leg_a, &input.leg_b)?;
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let now = now_ms();
    let mut leg_a = input.leg_a;
    let mut leg_b = input.leg_b;
    let (id, created_at, active_symbol) = match &input.id {
        Some(id) if !id.is_empty() => {
            let prev = list.iter().find(|s| &s.id == id);
            let reconciled_active = reconcile_saved_leg_symbols(prev, &mode, &mut leg_a, &mut leg_b);
            (
                id.clone(),
                prev.map(|s| s.created_at).unwrap_or(now),
                reconciled_active,
            )
        }
        _ => {
            let reconciled_active = reconcile_saved_leg_symbols(None, &mode, &mut leg_a, &mut leg_b);
            (uuid::Uuid::new_v4().to_string(), now, reconciled_active)
        }
    };
    let warning = None;
    let instance = StrategyInstance {
        id,
        kind: input.kind,
        mode,
        active_symbol,
        leg_a,
        leg_b,
        params,
        enabled: input.enabled,
        record_only: input.record_only,
        created_at,
    };
    check_strategy_account_conflict(&list, &instance)?;
    match list.iter_mut().find(|s| s.id == instance.id) {
        Some(slot) => *slot = instance.clone(),
        None => list.push(instance.clone()),
    }
    store_strategies(db, &list)?;
    Ok(SaveStrategyResult { instance, warning })
}

/// Residual net position for a strategy instance, if either leg exceeds one
/// step: the warn text for the disable path, or `None` when both legs are flat.
/// The caller logs it — disabling never auto-closes.
pub fn residual_position_warn(
    sync: &SyncManager,
    catalog: &MarketCatalog,
    inst: &StrategyInstance,
) -> Option<String> {
    if inst.leg_a.symbol.is_empty() && inst.leg_b.symbol.is_empty() {
        return None;
    }
    let live_states = sync.live_states();
    let signed = |account_id: &str, symbol: &str| -> f64 {
        if symbol.is_empty() {
            return 0.0;
        }
        live_states
            .iter()
            .find(|s| s.account_id == account_id)
            .map(|live| {
                live.positions
                    .iter()
                    .filter(|p| p.symbol == symbol)
                    .map(|p| if p.side == "short" { -p.qty } else { p.qty })
                    .sum()
            })
            .unwrap_or(0.0)
    };
    let pos_a = signed(&inst.leg_a.account_id, &inst.leg_a.symbol);
    let pos_b = signed(&inst.leg_b.account_id, &inst.leg_b.symbol);
    let step_a = catalog
        .get_exact(&inst.leg_a.exchange_id, &inst.leg_a.symbol)
        .and_then(|r| r.step_size)
        .unwrap_or(0.0);
    let step_b = catalog
        .get_exact(&inst.leg_b.exchange_id, &inst.leg_b.symbol)
        .and_then(|r| r.step_size)
        .unwrap_or(0.0);
    let open_a = !crate::core::precision::is_flat(pos_a, step_a);
    let open_b = !crate::core::precision::is_flat(pos_b, step_b);
    if open_a || open_b {
        let label = "价差回归";
        let sym = inst
            .active_symbol
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(if !inst.leg_a.symbol.is_empty() {
                inst.leg_a.symbol.as_str()
            } else {
                inst.leg_b.symbol.as_str()
            });
        Some(format!(
            "{label}停止时仍有未平仓位：{sym}（A {} / B {}），请在交易页平仓",
            crate::core::util::fmt_num(pos_a),
            crate::core::util::fmt_num(pos_b)
        ))
    } else {
        None
    }
}

/// Persist the locked active symbol for an auto-mode strategy.
pub fn update_active_symbol(
    db: &DataEngine,
    id: &str,
    active_symbol: Option<String>,
    leg_a_symbol: Option<String>,
    leg_b_symbol: Option<String>,
) -> Result<(), String> {
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let Some(slot) = list.iter_mut().find(|s| s.id == id) else {
        return Ok(());
    };
    let mut changed = false;
    if slot.active_symbol != active_symbol {
        slot.active_symbol = active_symbol;
        changed = true;
    }
    if let Some(sa) = leg_a_symbol {
        if slot.leg_a.symbol != sa {
            slot.leg_a.symbol = sa;
            changed = true;
        }
    }
    if let Some(sb) = leg_b_symbol {
        if slot.leg_b.symbol != sb {
            slot.leg_b.symbol = sb;
            changed = true;
        }
    }
    if changed {
        store_strategies(db, &list)?;
    }
    Ok(())
}

/// Return the display tag of the first strategy (enabled or disabled) that
/// references `account_id`, or `None` if the account is unreferenced.
pub fn strategy_referencing_account(db: &DataEngine, account_id: &str) -> Option<String> {
    load_strategies(db).ok().and_then(|strategies| {
        strategies
            .iter()
            .find(|s| s.leg_a.account_id == account_id || s.leg_b.account_id == account_id)
            .map(|s| s.display_tag())
    })
}

/// Startup I4 guard: scan enabled strategies in creation order; if two
/// persisted strategies share an account (e.g. legacy or manually edited DB),
/// keep the earlier one enabled, disable the conflicting one(s), and log a
/// warning. Returns the number of conflicting strategies disabled.
pub fn enforce_startup_account_exclusivity(
    db: &DataEngine,
    bus: &crate::bus::EventBus,
) -> usize {
    let _cfg_guard = strategy_cfg_lock();
    let Ok(mut list) = load_strategies_unlocked(db) else {
        return 0;
    };
    let mut order: Vec<usize> = (0..list.len()).filter(|&i| list[i].enabled).collect();
    order.sort_by(|&a, &b| {
        list[a]
            .created_at
            .cmp(&list[b].created_at)
            .then_with(|| list[a].id.cmp(&list[b].id))
    });
    let mut claimed: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut disabled = 0usize;
    for idx in order {
        let a = list[idx].leg_a.account_id.clone();
        let b = list[idx].leg_b.account_id.clone();
        let conflict = (!a.is_empty() && claimed.contains(&a))
            || (!b.is_empty() && claimed.contains(&b));
        if conflict {
            list[idx].enabled = false;
            disabled += 1;
            bus.log(
                "warn",
                "策略",
                format!(
                    "启动校验检测到账户冲突，已自动停用策略 {}（每账户仅允许参与一个策略）",
                    list[idx].display_tag()
                ),
            );
        } else {
            if !a.is_empty() {
                claimed.insert(a);
            }
            if !b.is_empty() {
                claimed.insert(b);
            }
        }
    }
    if disabled > 0 {
        let _ = store_strategies(db, &list);
    }
    disabled
}

/// Disable all enabled strategy instances in SQLite without releasing streams
/// yet (so callers can drain in-flight rounds before unsubscribing). Returns
/// the IDs of all newly disabled strategies.
pub fn disable_all_strategies_db_only(db: &DataEngine) -> Result<Vec<String>, String> {
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let mut ids = Vec::new();
    for inst in &mut list {
        if inst.enabled {
            inst.enabled = false;
            ids.push(inst.id.clone());
        }
    }
    if !ids.is_empty() {
        store_strategies(db, &list)?;
    }
    Ok(ids)
}

/// Flip one instance's enabled flag (what the runner's disable path
/// and the page's启停 button both call).
pub fn set_strategy_enabled(
    db: &DataEngine,
    id: &str,
    enabled: bool,
) -> Result<StrategyInstance, String> {
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let Some(mut candidate) = list.iter().find(|s| s.id == id).cloned() else {
        return Err(format!("策略不存在：{id}"));
    };
    candidate.enabled = enabled;
    if enabled {
        check_strategy_account_conflict(&list, &candidate)?;
    }
    let Some(slot) = list.iter_mut().find(|s| s.id == id) else {
        return Err(format!("策略不存在：{id}"));
    };
    slot.enabled = enabled;
    let out = slot.clone();
    store_strategies(db, &list)?;
    Ok(out)
}

/// Delete one instance (F4.5): remove it from settings, release its
/// legs' pinned streams, and log one line. A deleted instance never
/// trades again; positions and protection orders already on the
/// exchange are unaffected — they belong to the exchange, not the
/// instance. No batch delete, no soft delete.
pub fn delete_strategy(
    db: &DataEngine,
    streams: &RealtimeEngine,
    id: &str,
) -> Result<StrategyInstance, String> {
    let _cfg_guard = strategy_cfg_lock();
    let mut list = load_strategies_unlocked(db)?;
    let Some(pos) = list.iter().position(|s| s.id == id) else {
        return Err(format!("策略不存在：{id}"));
    };
    let removed = list.remove(pos);
    store_strategies(db, &list)?;
    streams.release_all_for(&format!("strategy:{id}"));
    streams.log("info", "策略", format!("策略 {} 已删除", crate::core::util::short_id(id)));
    Ok(removed)
}

/// Instances with their runtime stats, for the Strategy page. The
/// order count is read from the order store by origin, so it stays
/// exact even when the runner restarts mid-session.
pub fn list_strategy_views(
    db: &DataEngine,
    orders: &OrderStore,
    stats: &StrategyStatsMap,
) -> Result<Vec<StrategyView>, String> {
    // P7: use cached strategies + zero-clone origin counts instead of cloning all 500 orders.
    let list = runtime::cached_strategies(db)?;
    let counts = orders.counts_by_origin();
    let stats = stats.lock().unwrap_or_else(|e| e.into_inner());
    Ok(list
        .into_iter()
        .map(|s| {
            let origin = format!("strategy:{}", s.id);
            let orders_placed = counts.get(&origin).copied().unwrap_or(0);
            let st = stats.get(&s.id);
            StrategyView {
                id: s.id.clone(),
                kind: s.kind.clone(),
                mode: s.mode.clone(),
                active_symbol: s.active_symbol.clone(),
                leg_a: s.leg_a.clone(),
                leg_b: s.leg_b.clone(),
                params: s.params.clone(),
                enabled: s.enabled,
                record_only: s.record_only,
                created_at: s.created_at,
                last_eval_ms: st.and_then(|x| x.last_eval_ms),
                last_error: st.and_then(|x| x.last_error.clone()),
                status_phase: if !s.enabled {
                    "disabled".to_string()
                } else {
                    st.and_then(|x| x.status_phase.clone())
                        .unwrap_or_else(|| "monitoring".to_string())
                },
                status_note: st.and_then(|x| x.status_note.clone()),
                orders_placed,
            }
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;

    fn connected_sync(db: &DataEngine) -> Arc<SyncManager> {
        let sync = Arc::new(SyncManager::new());
        for (id, exchange) in [("acc-a", "hyperliquid"), ("acc-b", "entropy")] {
            db.insert_account(&testkit::account_row(id, exchange))
                .expect("insert account");
            sync.insert(
                id.to_string(),
                Arc::new(testkit::FakeStrategyAdapter::new(exchange)),
            );
        }
        sync
    }

    #[test]
    fn save_round_trips_and_generates_id() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        let saved = save_strategy(&db, &sync, testkit::input()).expect("save");
        assert!(!saved.instance.id.is_empty());
        assert!(saved.warning.is_none());
        assert_eq!(saved.instance.kind, "spread");
        assert!(saved.instance.enabled);
        let list = load_strategies(&db).expect("load");
        assert_eq!(list.len(), 1);
        assert_eq!(list[0], saved.instance);
        // Saving the same id again replaces, never duplicates.
        let mut again = testkit::input();
        again.id = Some(saved.instance.id.clone());
        again.params.upper_bps = 25.0;
        let resaved = save_strategy(&db, &sync, again).expect("resave");
        assert_eq!(resaved.instance.id, saved.instance.id);
        assert_eq!(resaved.instance.params.upper_bps, 25.0);
        assert_eq!(load_strategies(&db).unwrap().len(), 1);
    }

    #[test]
    fn save_rejects_bad_params() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        // One mutation per illegal parameter (fn pointers so the
        // cases share one type).
        type ParamCase = (fn(&mut SpreadParams), &'static str);
        let cases: [ParamCase; 10] = [
            (|p: &mut SpreadParams| p.upper_bps = -1.0, "upper -1"),
            (|p: &mut SpreadParams| p.lower_bps = -1.0, "lower -1"),
            (|p: &mut SpreadParams| p.persist_sec = -1.0, "persist -1"),
            (|p: &mut SpreadParams| p.take_fraction = 0.0, "take 0"),
            (|p: &mut SpreadParams| p.take_fraction = 1.5, "take 1.5"),
            (|p: &mut SpreadParams| p.fee_bps_a = -1.0, "fee -1"),

            (
                |p: &mut SpreadParams| p.margin_per_leg_usd = 0.0,
                "margin 0",
            ),
            (|p: &mut SpreadParams| p.leverage_a = 0.5, "lev A 0.5"),
            (|p: &mut SpreadParams| p.leverage_b = 0.0, "lev B 0"),
            (|p: &mut SpreadParams| p.order_slice_frac = 0.0, "order_slice_frac 0"),

        ];
        for (mutate, why) in cases {
            let mut input = testkit::input();
            mutate(&mut input.params);
            assert!(save_strategy(&db, &sync, input).is_err(), "{why}");
        }
        // take_fraction == 1, persist_sec == 0, and 0/0 bands (24h auto-calibrated) are legal.
        let mut ok = testkit::input();
        ok.params.take_fraction = 1.0;
        ok.params.persist_sec = 0.0;
        ok.params.upper_bps = 0.0;
        ok.params.lower_bps = 0.0;
        assert!(save_strategy(&db, &sync, ok).is_ok());
    }

    #[test]
    fn save_accepts_lighter_leg_and_rejects_unconnected_account() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        // Lighter supports trading now (enabled by user order
        // 2026-11-28), so a Lighter leg is accepted.
        db.insert_account(&testkit::account_row("acc-li", "lighter"))
            .expect("insert lighter");
        sync.insert(
            "acc-li".to_string(),
            Arc::new(testkit::FakeStrategyAdapter::new("lighter")),
        );
        let mut input = testkit::input();
        input.leg_b.account_id = "acc-li".to_string();
        input.leg_b.exchange_id = "lighter".to_string();
        assert!(save_strategy(&db, &sync, input).is_ok());
        // An account row with no running adapter is not connected.
        db.insert_account(&testkit::account_row("acc-off", "entropy"))
            .expect("insert off");
        let mut input = testkit::input();
        input.leg_b.account_id = "acc-off".to_string();
        let err = save_strategy(&db, &sync, input).unwrap_err();
        assert!(err.contains("未连接"), "{err}");
        // Same account on both legs is rejected.
        let mut input = testkit::input();
        input.leg_b.account_id = "acc-a".to_string();
        input.leg_b.exchange_id = "hyperliquid".to_string();
        assert!(save_strategy(&db, &sync, input).is_err());
        // Unknown kind is rejected.
        let mut input = testkit::input();
        input.kind = "grid".to_string();
        assert!(save_strategy(&db, &sync, input).is_err());
    }

    #[test]
    fn enable_toggle_and_views_count_strategy_orders() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        let saved = save_strategy(&db, &sync, testkit::input()).expect("save");
        let id = saved.instance.id.clone();
        let orders = Arc::new(OrderStore::new());
        let stats: StrategyStatsMap = Arc::new(Mutex::new(HashMap::new()));
        let views = list_strategy_views(&db, &orders, &stats).expect("views");
        assert_eq!(views.len(), 1);
        assert_eq!(views[0].orders_placed, 0);
        assert!(views[0].last_eval_ms.is_none());
        // One manual order does not count; one strategy order does.
        use crate::core::types::{OrderInfo, OrderStatus};
        let mut manual = OrderInfo {
            order_id: "1".to_string(),
            client_order_id: "0xmanual".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-a".to_string(),
            symbol: "BTC".to_string(),
            side: "sell".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Open,
            price: Some(90000.0),
            quantity: 0.01,
            filled_quantity: 0.0,
            remaining_quantity: 0.01,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: 0,
            updated_at: 0,
        };
        orders.insert(manual.clone());
        manual.client_order_id = "0xstrat".to_string();
        manual.origin = format!("strategy:{id}");
        orders.insert(manual);
        let views = list_strategy_views(&db, &orders, &stats).expect("views");
        assert_eq!(views[0].orders_placed, 1);
        // Disable, then re-enable.
        let off = set_strategy_enabled(&db, &id, false).expect("disable");
        assert!(!off.enabled);
        assert!(!load_strategies(&db).unwrap()[0].enabled);
        assert!(
            set_strategy_enabled(&db, &id, true)
                .expect("enable")
                .enabled
        );
        assert!(set_strategy_enabled(&db, "no-such-id", true).is_err());
    }

    /// F4.5: deleting removes the instance, releases its pinned legs
    /// (a leg still on ui keeps its stream), logs one release line per
    /// leg plus one delete line; an unknown id errors, never panics.
    #[tokio::test]
    async fn delete_strategy_releases_legs_and_logs_once() {
        let (db, _dir) = testkit::temp_db();
        let bus = EventBus::new(32);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog, None));
        let input = testkit::input();
        let inst = StrategyInstance {
            id: "strat-del".to_string(),
            kind: input.kind,
            mode: "manual".to_string(),
            active_symbol: None,
            leg_a: input.leg_a,
            leg_b: input.leg_b,
            params: testkit::params(),
            enabled: true,
            record_only: false,
            created_at: 0,
        };
        store_strategies(&db, &[inst]).expect("store");
        let leg_a: (String, String) = ("hyperliquid".to_string(), "BTC".to_string());
        let leg_b: (String, String) = ("entropy".to_string(), "io:BTC".to_string());
        streams.ensure_wanted_for("strategy:strat-del", vec![leg_a.clone()]);
        streams.ensure_wanted_for("strategy:strat-del", vec![leg_b.clone()]);
        // The A leg is also on the Data page: its stream must survive.
        streams.set_wanted(vec![leg_a.clone()]);
        let removed = delete_strategy(&db, &streams, "strat-del").expect("delete");
        assert_eq!(removed.id, "strat-del");
        assert!(load_strategies(&db).unwrap().is_empty());
        assert!(!streams.is_wanted(&leg_b), "released leg is gone");
        assert!(streams.is_wanted(&leg_a), "ui leg survives the delete");
        let msgs: Vec<String> = bus.snapshot_logs().into_iter().map(|l| l.message).collect();
        for key in [&leg_a, &leg_b] {
            let line = format!("[公共 WS] {} {} 已释放（策略停止）", crate::core::util::exchange_label(&key.0), key.1);
            assert_eq!(
                msgs.iter().filter(|m| m.as_str() == line.as_str()).count(),
                1,
                "release log appears once per leg: {msgs:?}"
            );
        }
        assert_eq!(
            msgs.iter()
                .filter(|m| m.as_str() == "策略 #strat-del 已删除")
                .count(),
            1,
            "delete logs one line: {msgs:?}"
        );
        let err = delete_strategy(&db, &streams, "no-such-id").unwrap_err();
        assert!(err.contains("策略不存在"), "{err}");
    }

    /// Total position cap per leg = margin * min(leverage_a, leverage_b).
    #[test]
    fn notional_derivation_margin_times_effective_leverage() {
        let mut p = testkit::params();
        p.margin_per_leg_usd = 100.0;
        p.leverage_a = 10.0;
        p.leverage_b = 5.0;
        assert!((p.spread_max_pos_usd() - 500.0).abs() < 1e-12);
    }

    /// §二-14: an old config (max_notional_usd only, no new fields)
    /// migrates once: margin = notional / leverage (leverage 1, so
    /// margin = notional), pairs = 1, close = 100%.
    #[test]
    fn old_config_migrates_margin_from_notional() {
        let (db, _dir) = testkit::temp_db();
        let old = r#"[{"id":"old-1","kind":"spread","legA":{"accountId":"acc-a","exchangeId":"hyperliquid","symbol":"BTC"},"legB":{"accountId":"acc-b","exchangeId":"entropy","symbol":"io:BTC"},"params":{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":0,"takeFraction":1,"maxNotionalUsd":5000,"feeBpsA":0,"feeBpsB":0,"tpBps":0,"slBps":0},"enabled":true,"recordOnly":false,"createdAt":0}]"#;
        db.set_setting(SETTINGS_KEY, old).expect("seed old config");
        let list = load_strategies(&db).expect("load migrates");
        assert_eq!(list.len(), 1);
        let p = &list[0].params;
        assert!((p.margin_per_leg_usd - 5000.0).abs() < 1e-12);
        assert!((p.leverage_a - 1.0).abs() < 1e-12);
        assert!((p.leverage_b - 1.0).abs() < 1e-12);
        assert!((p.pairs - 1.0).abs() < 1e-12);

        // Migrated once: the stored JSON now carries the new fields.
        let again = load_strategies(&db).expect("load again");
        assert!((again[0].params.margin_per_leg_usd - 5000.0).abs() < 1e-12);
        let raw = db.get_setting(SETTINGS_KEY).expect("read").expect("set");
        assert!(raw.contains("marginPerLegUsd"), "{raw}");
    }

    #[tokio::test]
    async fn disable_all_strategies_disables_and_releases_streams() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        for (id, exchange) in [("acc-c", "hyperliquid"), ("acc-d", "entropy")] {
            db.insert_account(&testkit::account_row(id, exchange))
                .expect("insert account");
            sync.insert(
                id.to_string(),
                Arc::new(testkit::FakeStrategyAdapter::new(exchange)),
            );
        }
        save_strategy(&db, &sync, testkit::input()).unwrap();
        let mut second = testkit::input();
        second.leg_a.account_id = "acc-c".to_string();
        second.leg_b.account_id = "acc-d".to_string();
        second.leg_a.symbol = "ETH".to_string();
        second.leg_b.symbol = "io:ETH".to_string();
        save_strategy(&db, &sync, second).unwrap();
        let disabled = disable_all_strategies_db_only(&db).unwrap().len();
        assert_eq!(disabled, 2);
        assert!(load_strategies(&db).unwrap().iter().all(|s| !s.enabled));
    }

    #[test]
    fn startup_exclusivity_disables_later_conflicting_strategy() {
        let (db, _dir) = testkit::temp_db();
        let bus = EventBus::new(16);
        let raw = r#"[
            {"id":"s-early","kind":"spread","mode":"manual","legA":{"accountId":"acc-a","exchangeId":"hyperliquid","symbol":"BTC"},"legB":{"accountId":"acc-b","exchangeId":"entropy","symbol":"io:BTC"},"params":{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":0,"takeFraction":1,"marginPerLegUsd":100,"leverageA":2,"leverageB":2,"pairs":1,"maxNotionalUsd":0,"feeBpsA":0,"feeBpsB":0},"enabled":true,"recordOnly":false,"createdAt":100},
            {"id":"s-late","kind":"spread","mode":"manual","legA":{"accountId":"acc-a","exchangeId":"hyperliquid","symbol":"ETH"},"legB":{"accountId":"acc-c","exchangeId":"entropy","symbol":"io:ETH"},"params":{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":0,"takeFraction":1,"marginPerLegUsd":100,"leverageA":2,"leverageB":2,"pairs":1,"maxNotionalUsd":0,"feeBpsA":0,"feeBpsB":0},"enabled":true,"recordOnly":false,"createdAt":200}
        ]"#;
        db.set_setting(SETTINGS_KEY, raw).expect("seed");
        let disabled = enforce_startup_account_exclusivity(&db, &bus);
        assert_eq!(disabled, 1);
        let list = load_strategies(&db).expect("load");
        assert!(list.iter().find(|s| s.id == "s-early").unwrap().enabled);
        assert!(!list.iter().find(|s| s.id == "s-late").unwrap().enabled);
    }

    #[tokio::test]
    async fn rejects_account_already_used_by_another_strategy() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        let saved = save_strategy(&db, &sync, testkit::input()).unwrap();

        // Even with a different symbol and disabled state, sharing any account is rejected.
        let mut second = testkit::input();
        second.enabled = false;
        second.leg_a.symbol = "ETH".to_string();
        second.leg_b.symbol = "io:ETH".to_string();
        let err = save_strategy(&db, &sync, second).unwrap_err();
        assert!(err.contains("账户冲突"), "unexpected error: {err}");

        // Updating the same strategy in place is allowed.
        let mut edit_self = testkit::input();
        edit_self.id = Some(saved.instance.id);
        assert!(save_strategy(&db, &sync, edit_self).is_ok());
    }

    #[test]
    fn manual_and_auto_modes_allow_zero_upper_and_lower_bands() {
        let mut p = testkit::params();
        p.upper_bps = 0.0;
        p.lower_bps = 0.0;
        p.leverage_a = 0.0;
        p.leverage_b = 0.0;
        assert!(validate_params(&p, "spread", "auto").is_ok());
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        assert!(validate_params(&p, "spread", "manual").is_ok());
        p.upper_bps = -1.0;
        assert!(validate_params(&p, "spread", "manual").is_err());
    }

    #[test]
    fn auto_display_tag_hides_stale_leg_symbol_when_flat() {
        let inst = StrategyInstance {
            id: "ec436f42-0000-0000-0000-000000000000".to_string(),
            kind: "spread".to_string(),
            mode: "auto".to_string(),
            active_symbol: None,
            leg_a: LegRef {
                account_id: "a".to_string(),
                exchange_id: "arcus".to_string(),
                symbol: "ZEC-USD".to_string(),
            },
            leg_b: LegRef {
                account_id: "b".to_string(),
                exchange_id: "lighter".to_string(),
                symbol: "ZEC".to_string(),
            },
            params: testkit::params(),
            enabled: true,
            record_only: false,
            created_at: 0,
        };
        let tag = inst.display_tag();
        assert!(!tag.contains("ZEC"), "flat auto tag must not leak stale symbol: {tag}");
        assert!(tag.contains("Arcus/Lighter"), "got {tag}");
    }

    #[test]
    fn legacy_spread_instant_is_pruned_on_load() {
        let (db, _dir) = testkit::temp_db();
        let raw = r#"[
            {"id":"keep-1","kind":"spread","mode":"manual","legA":{"accountId":"acc-a","exchangeId":"hyperliquid","symbol":"BTC"},"legB":{"accountId":"acc-b","exchangeId":"entropy","symbol":"io:BTC"},"params":{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":0,"takeFraction":1,"marginPerLegUsd":100,"leverageA":2,"leverageB":2,"pairs":1,"maxNotionalUsd":0,"feeBpsA":0,"feeBpsB":0},"enabled":true,"recordOnly":false,"createdAt":0},
            {"id":"drop-1","kind":"spread_instant","mode":"manual","legA":{"accountId":"acc-c","exchangeId":"hyperliquid","symbol":"ETH"},"legB":{"accountId":"acc-d","exchangeId":"entropy","symbol":"io:ETH"},"params":{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":0,"takeFraction":1,"marginPerLegUsd":100,"leverageA":2,"leverageB":2,"pairs":1,"maxNotionalUsd":0,"feeBpsA":0,"feeBpsB":0},"instantParams":{"sizeBase":0.1},"enabled":true,"recordOnly":false,"createdAt":0}
        ]"#;
        db.set_setting(SETTINGS_KEY, raw).expect("seed");
        let list = load_strategies(&db).expect("load");
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].id, "keep-1");
        let persisted = db.get_setting(SETTINGS_KEY).unwrap().unwrap();
        assert!(!persisted.contains("spread_instant"), "cleaned list must be persisted: {persisted}");
    }
}
