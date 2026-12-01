//! Strategy module (Phase 3.1, commit 1): mean-reversion spread
//! strategies, plus the instant spread ("spread_instant", strategy
//! group 3/3). Instances persist in the `settings` table under the
//! `strategies` key (a JSON array) — no new table. The runtime state
//! (armed spread state, per-instance stats) lives only in memory and
//! resets on restart. Two kinds exist: "spread" (mean reversion) and
//! "spread_instant" (cross-venue instant arbitrage); `instant_params`
//! is `Some` only for the latter.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::core::util::now_ms;
use crate::data_engine::realtime::RealtimeEngine;
use crate::data_engine::DataEngine;
use crate::market::catalog::MarketCatalog;
use crate::market::sync::SyncManager;
use crate::store::orders::OrderStore;

use instant::InstantParams;

pub mod guard;
pub mod instant;
pub mod premium;
pub mod rescue;
pub mod runner;
#[cfg(test)]
mod sim_props;
pub mod spread;

/// One leg of a spread: which account, on which exchange, which
/// symbol. The two legs carry their own account ids — Hyperliquid
/// main and Entropy are two account rows (same wallet).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct LegRef {
    pub account_id: String,
    pub exchange_id: String,
    pub symbol: String,
}

fn default_max_failures() -> u32 {
    3
}

fn default_mode() -> String {
    "manual".to_string()
}

fn default_profit_close_pct() -> f64 {
    100.0
}

/// One configurable field in a strategy's schema (rendered dynamically
/// by the Strategy Drawer).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyFieldSchema {
    pub key: String,
    pub label: String,
    pub group: String,
    /// `"number"` | `"boolean"`.
    pub field_type: String,
    pub default_value: serde_json::Value,
    pub unit: Option<String>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub optional: bool,
    pub hint: Option<String>,
}

/// Self-describing strategy plugin metadata (StrategyPage renders
/// strategy-specific signal fields from this list).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategySchema {
    pub kind: String,
    pub name: String,
    pub description: String,
    pub supports_calibration: bool,
    pub fields: Vec<StrategyFieldSchema>,
}

/// Built-in strategy schemas (`spread` and `spread_instant`).
pub fn strategy_schemas() -> Vec<StrategySchema> {
    let num = |key: &str,
               label: &str,
               group: &str,
               default: f64,
               unit: Option<&str>,
               min: Option<f64>,
               max: Option<f64>,
               optional: bool,
               hint: Option<&str>| StrategyFieldSchema {
        key: key.to_string(),
        label: label.to_string(),
        group: group.to_string(),
        field_type: "number".to_string(),
        default_value: serde_json::json!(default),
        unit: unit.map(str::to_string),
        min,
        max,
        optional,
        hint: hint.map(str::to_string),
    };
    vec![
        StrategySchema {
            kind: "spread".to_string(),
            name: "价差均值回归".to_string(),
            description: "监控双腿盘口溢价，偏离中轴并持续设定时间后双腿 IOC 同步开平仓。".to_string(),
            supports_calibration: true,
            fields: vec![
                num("midlineBps", "中轴溢价", "signal", 0.0, Some("bps"), None, None, false, Some("手动模式可先录数据校准；自动模式由 24h 滚动中位数自动计算")),
                num("upperBps", "上轨带宽", "signal", 10.0, Some("bps"), Some(0.1), None, false, Some("卖 A 买 B 触发阈值（不含手续费）")),
                num("lowerBps", "下轨带宽", "signal", 10.0, Some("bps"), Some(0.1), None, false, Some("买 A 卖 B 触发阈值（不含手续费）")),
                num("persistSec", "持续时间", "signal", 0.0, Some("秒"), Some(0.0), None, false, Some("信号需连续保持该时长才触发")),
                num("takeFraction", "吃单比例", "signal", 0.5, None, Some(0.01), Some(1.0), false, Some("按盘口可成交深度的该比例下单")),
            ],
        },
        StrategySchema {
            kind: "spread_instant".to_string(),
            name: "即时价差套利".to_string(),
            description: "A 腿 Post-Only 挂单，成交后 B 腿立即 IOC 对冲吃单。".to_string(),
            supports_calibration: false,
            fields: vec![
                num("enterBps", "触发净价差", "signal", 10.0, Some("bps"), Some(0.1), None, false, Some("扣除双腿手续费后的最小套利空间")),
                num("fillTimeoutMs", "挂单超时", "signal", 1500.0, Some("ms"), Some(100.0), None, false, Some("Post-Only 挂单最长等待时间，超时即撤")),
                num("slippageBps", "对冲滑点保护", "signal", 50.0, Some("bps"), Some(0.0), None, false, Some("B 腿 IOC 对冲的最大滑点容忍")),
                num("sizeBase", "单次数量（可选）", "signal", 0.0, None, Some(0.0), None, true, Some("留 0 则按保证金 × 杠杆 / 价格自动换算")),
                num("maxPositionBase", "最大持仓（可选）", "signal", 0.0, None, Some(0.0), None, true, Some("留 0 则按配对数 × 单次数量自动计算")),
            ],
        },
    ]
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
    pub fee_bps_a: f64,
    pub fee_bps_b: f64,
    /// Optional unified fee aliases (fall back to `fee_bps_a`/`fee_bps_b`).
    #[serde(default)]
    pub fee_a_bps: Option<f64>,
    #[serde(default)]
    pub fee_b_bps: Option<f64>,
    /// Take-profit / stop-loss distance from the fill price, in bps.
    /// 0 = disabled (no protection order for that side).
    #[serde(default)]
    pub tp_bps: f64,
    #[serde(default)]
    pub sl_bps: f64,
    /// Margin allocated per leg, in USD (one pair). Shared by both
    /// strategy kinds; the per-order notional is margin * leverage.
    #[serde(default)]
    pub margin_per_leg_usd: f64,
    /// Leverage for leg A (>= 1 in manual mode; 0 = auto max in auto mode).
    #[serde(default)]
    pub leverage_a: f64,
    /// Leverage for leg B (>= 1 in manual mode; 0 = auto max in auto mode).
    #[serde(default)]
    pub leverage_b: f64,
    /// How many pairs may be open at once (>= 1).
    #[serde(default)]
    pub pairs: f64,
    /// Profit target in percent (0 = disabled). When the pair's
    /// unrealized PnL / occupied margin reaches this, the runner
    /// closes `profit_close_pct` of the position (software-side only;
    /// it does not survive a program restart).
    #[serde(default)]
    pub profit_target_pct: f64,
    /// Percent of the position to close when the profit target hits.
    #[serde(default = "default_profit_close_pct")]
    pub profit_close_pct: f64,
    /// Consecutive order failures that auto-disable this strategy (0 = off).
    #[serde(default = "default_max_failures")]
    pub max_consecutive_failures: u32,
}

impl SpreadParams {
    /// Per-order notional cap for one leg (one pair): margin * leverage.
    pub fn per_order_notional(&self, leverage: f64) -> f64 {
        self.margin_per_leg_usd * leverage
    }

    /// Per-leg total notional cap: margin * leverage * pairs.
    pub fn per_leg_notional_cap(&self, leverage: f64) -> f64 {
        self.margin_per_leg_usd * leverage * self.pairs
    }

    pub fn effective_fee_a(&self) -> f64 {
        self.fee_a_bps.unwrap_or(self.fee_bps_a)
    }

    pub fn effective_fee_b(&self) -> f64 {
        self.fee_b_bps.unwrap_or(self.fee_bps_b)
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
    /// Instant-spread parameters (`Some` only when kind is
    /// "spread_instant"). `#[serde(default)]` keeps old configs readable.
    #[serde(default)]
    pub instant_params: Option<InstantParams>,
    pub enabled: bool,
    /// Record-only (calibration): sample the books, never order.
    /// `#[serde(default)]` keeps old saved configs readable.
    #[serde(default)]
    pub record_only: bool,
    pub created_at: i64,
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
    /// Instant-spread parameters (required when kind is "spread_instant").
    #[serde(default)]
    pub instant_params: Option<InstantParams>,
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
/// a skip only when the reason changes; it is never sent to the
/// frontend. `profit_taken` marks that this pair already fired its
/// profit target once; it resets when the pair goes flat.
#[derive(Clone, Debug, Default)]
pub struct StrategyStats {
    pub last_eval_ms: Option<i64>,
    pub last_error: Option<String>,
    pub last_skip: Option<String>,
    pub profit_taken: bool,
    pub consecutive_failures: u32,
    pub status_note: Option<String>,
    /// Book timestamp of the last filled trade; the next round requires
    /// strictly newer books (`book.ts > last_trade_ts`).
    pub last_trade_ts: Option<i64>,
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
    #[serde(default)]
    pub instant_params: Option<InstantParams>,
    pub enabled: bool,
    pub record_only: bool,
    pub created_at: i64,
    pub last_eval_ms: Option<i64>,
    pub last_error: Option<String>,
    pub status_note: Option<String>,
    pub orders_placed: usize,
}

const SETTINGS_KEY: &str = "strategies";

/// All persisted instances (empty when nothing was saved yet).
/// One-time migration: configs saved before the margin model carry
/// only `max_notional_usd`. Margin is back-derived as
/// notional / leverage (leverage defaults to 1, so margin = notional),
/// pairs = 1, close = 100%. The migrated list is persisted once so
/// later loads see the new fields.
pub fn load_strategies(db: &DataEngine) -> Result<Vec<StrategyInstance>, String> {
    match db.get_setting(SETTINGS_KEY)? {
        None => Ok(Vec::new()),
        Some(raw) => {
            let mut list: Vec<StrategyInstance> =
                serde_json::from_str(&raw).map_err(|e| format!("策略配置损坏，无法解析：{e}"))?;
            let mut changed = false;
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
                if p.profit_close_pct == 0.0 {
                    p.profit_close_pct = 100.0;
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

fn validate_params(p: &SpreadParams, mode: &str) -> Result<(), String> {
    for (v, name) in [
        (p.midline_bps, "midline_bps"),
        (p.upper_bps, "upper_bps"),
        (p.lower_bps, "lower_bps"),
        (p.persist_sec, "persist_sec"),
        (p.take_fraction, "take_fraction"),
        (p.max_notional_usd, "max_notional_usd"),
        (p.fee_bps_a, "fee_bps_a"),
        (p.fee_bps_b, "fee_bps_b"),
        (p.tp_bps, "tp_bps"),
        (p.sl_bps, "sl_bps"),
        (p.margin_per_leg_usd, "margin_per_leg_usd"),
        (p.leverage_a, "leverage_a"),
        (p.leverage_b, "leverage_b"),
        (p.pairs, "pairs"),
        (p.profit_target_pct, "profit_target_pct"),
        (p.profit_close_pct, "profit_close_pct"),
    ] {
        if !v.is_finite() {
            return Err(format!("{name} 必须是有限数值"));
        }
    }
    for (opt, name) in [(p.fee_a_bps, "fee_a_bps"), (p.fee_b_bps, "fee_b_bps")] {
        if let Some(v) = opt {
            if !v.is_finite() || v < 0.0 {
                return Err(format!("{name} 必须为非负有限数值"));
            }
        }
    }
    if p.upper_bps <= 0.0 {
        return Err("upper_bps 必须大于 0".to_string());
    }
    if p.lower_bps <= 0.0 {
        return Err("lower_bps 必须大于 0".to_string());
    }
    if p.persist_sec < 0.0 {
        return Err("persist_sec 不能小于 0".to_string());
    }
    if !(p.take_fraction > 0.0 && p.take_fraction <= 1.0) {
        return Err("take_fraction 必须在 (0, 1] 之间".to_string());
    }
    // max_notional_usd is legacy (migration source only); the live
    // cap is margin * leverage, so it is no longer required > 0.
    if p.fee_bps_a < 0.0 || p.fee_bps_b < 0.0 {
        return Err("费率不能小于 0".to_string());
    }
    if p.tp_bps < 0.0 || p.sl_bps < 0.0 {
        return Err("止盈/止损 bps 不能小于 0（0 表示不挂）".to_string());
    }
    if p.margin_per_leg_usd <= 0.0 {
        return Err("保证金必须大于 0".to_string());
    }
    if mode == "auto" {
        if (p.leverage_a != 0.0 && p.leverage_a < 1.0)
            || (p.leverage_b != 0.0 && p.leverage_b < 1.0)
        {
            return Err("自动模式下杠杆可填 0（自动最大）或 >= 1".to_string());
        }
    } else if p.leverage_a < 1.0 || p.leverage_b < 1.0 {
        return Err("杠杆必须大于等于 1".to_string());
    }
    if p.pairs < 1.0 {
        return Err("配对必须大于等于 1".to_string());
    }
    if p.profit_target_pct < 0.0 {
        return Err("收益目标不能小于 0（0 表示不启用）".to_string());
    }
    if !(p.profit_close_pct > 0.0 && p.profit_close_pct <= 100.0) {
        return Err("平仓比例必须在 (0, 100] 之间".to_string());
    }
    Ok(())
}

fn validate_instant_params(p: &InstantParams) -> Result<(), String> {
    for (v, name) in [
        (p.size_base, "size_base"),
        (p.max_position_base, "max_position_base"),
        (p.enter_bps, "enter_bps"),
        (p.fee_maker_bps, "fee_maker_bps"),
        (p.fee_taker_bps, "fee_taker_bps"),
        (p.fill_timeout_ms, "fill_timeout_ms"),
        (p.slippage_bps, "slippage_bps"),
    ] {
        if !v.is_finite() {
            return Err(format!("{name} 必须是有限数值"));
        }
    }
    if p.size_base < 0.0 {
        return Err("size_base 不能小于 0（0 表示按保证金×杠杆自动换算）".to_string());
    }
    if p.max_position_base < 0.0 {
        return Err("max_position_base 不能小于 0（0 表示按配对数自动计算）".to_string());
    }
    if p.enter_bps <= 0.0 {
        return Err("enter_bps 必须大于 0".to_string());
    }
    if p.fee_maker_bps < 0.0 || p.fee_taker_bps < 0.0 {
        return Err("费率不能小于 0".to_string());
    }
    if p.fill_timeout_ms <= 0.0 {
        return Err("fill_timeout_ms 必须大于 0".to_string());
    }
    if p.slippage_bps < 0.0 {
        return Err("slippage_bps 不能小于 0".to_string());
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

/// Create or replace one instance, after validation. The midline
/// warning (midline 0 with non-zero fees) does not reject the save.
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
    match input.kind.as_str() {
        "spread" => validate_params(&input.params, &mode)?,
        "spread_instant" => {
            // The shared left-column fields (margin / leverage /
            // pairs / profit) live in `params` for both kinds; the
            // spread-only fields sit at their defaults for instant.
            validate_params(&input.params, &mode)?;
            let Some(p) = input.instant_params.as_ref() else {
                return Err("即时价差缺少参数".to_string());
            };
            validate_instant_params(p)?;
        }
        other => return Err(format!("未知策略类型：{other}")),
    }
    validate_legs(sync, db, &input.leg_a, &input.leg_b)?;
    let mut list = load_strategies(db)?;
    let now = now_ms();
    let (id, created_at, prev_active) = match &input.id {
        Some(id) if !id.is_empty() => {
            let prev = list.iter().find(|s| &s.id == id);
            (
                id.clone(),
                prev.map(|s| s.created_at).unwrap_or(now),
                prev.and_then(|s| s.active_symbol.clone()),
            )
        }
        _ => (uuid::Uuid::new_v4().to_string(), now, None),
    };
    let fees = input.params.effective_fee_a() + input.params.effective_fee_b();
    let warning = if mode == "manual" && input.params.midline_bps == 0.0 && fees > 0.0 {
        Some("midline 未标定，建议先录数据校准".to_string())
    } else {
        None
    };
    let instance = StrategyInstance {
        id,
        kind: input.kind,
        mode,
        active_symbol: prev_active,
        leg_a: input.leg_a,
        leg_b: input.leg_b,
        params: input.params,
        instant_params: input.instant_params,
        enabled: input.enabled,
        record_only: input.record_only,
        created_at,
    };
    match list.iter_mut().find(|s| s.id == instance.id) {
        Some(slot) => *slot = instance.clone(),
        None => list.push(instance.clone()),
    }
    store_strategies(db, &list)?;
    Ok(SaveStrategyResult { instance, warning })
}

/// Residual net position for an instant instance, if it exceeds one
/// step: the warn text for the disable path, `None` when flat or when
/// the kind is not "spread_instant". The caller logs it — v1 never
/// auto-closes; the Trading page's close button is the way out.
pub fn residual_position_warn(
    sync: &SyncManager,
    catalog: &MarketCatalog,
    inst: &StrategyInstance,
) -> Option<String> {
    if inst.kind != "spread_instant" {
        return None;
    }
    let signed = |account_id: &str, symbol: &str| -> f64 {
        sync.live_states()
            .into_iter()
            .find(|s| s.account_id == account_id)
            .and_then(|live| {
                live.positions.iter().find(|p| p.symbol == symbol).map(|p| {
                    if p.side == "short" {
                        -p.qty
                    } else {
                        p.qty
                    }
                })
            })
            .unwrap_or(0.0)
    };
    let net = signed(&inst.leg_a.account_id, &inst.leg_a.symbol)
        + signed(&inst.leg_b.account_id, &inst.leg_b.symbol);
    let step = catalog
        .search(&inst.leg_a.symbol, &[inst.leg_a.exchange_id.clone()])
        .into_iter()
        .find(|r| r.symbol == inst.leg_a.symbol)
        .and_then(|r| r.step_size)
        .unwrap_or(0.0);
    if net.abs() > step {
        Some(format!(
            "即时价差停止时仍有未平仓位：{} {}，请在交易页平仓",
            inst.leg_a.symbol, net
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
    let mut list = load_strategies(db)?;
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

/// Disable all enabled strategy instances in SQLite and release their
/// pinned streams. Returns the number of instances disabled.
pub fn disable_all_strategies_in_db(
    db: &DataEngine,
    streams: &RealtimeEngine,
) -> Result<usize, String> {
    let mut list = load_strategies(db)?;
    let mut count = 0usize;
    let mut to_release = Vec::new();
    let mut owners = Vec::new();
    for inst in &mut list {
        if inst.enabled {
            inst.enabled = false;
            count += 1;
            owners.push(format!("strategy:{}", inst.id));
            if !inst.leg_a.symbol.is_empty() {
                to_release.push((inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone()));
            }
            if !inst.leg_b.symbol.is_empty() {
                to_release.push((inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone()));
            }
        }
    }
    if count > 0 {
        store_strategies(db, &list)?;
        for owner in owners {
            streams.release_all_for(&owner);
        }
        if !to_release.is_empty() {
            streams.release_pinned(to_release);
        }
    }
    Ok(count)
}

/// Flip one instance's enabled flag (what the runner's disable path
/// and the page's启停 button both call).
pub fn set_strategy_enabled(
    db: &DataEngine,
    id: &str,
    enabled: bool,
) -> Result<StrategyInstance, String> {
    let mut list = load_strategies(db)?;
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
    let mut list = load_strategies(db)?;
    let Some(pos) = list.iter().position(|s| s.id == id) else {
        return Err(format!("策略不存在：{id}"));
    };
    let removed = list.remove(pos);
    store_strategies(db, &list)?;
    streams.release_all_for(&format!("strategy:{id}"));
    streams.release_pinned(vec![
        (
            removed.leg_a.exchange_id.clone(),
            removed.leg_a.symbol.clone(),
        ),
        (
            removed.leg_b.exchange_id.clone(),
            removed.leg_b.symbol.clone(),
        ),
    ]);
    streams.log("info", "strategy", format!("策略 {id} 已删除"));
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
    let list = load_strategies(db)?;
    let all_orders = orders.list();
    let stats = stats.lock().unwrap_or_else(|e| e.into_inner());
    Ok(list
        .into_iter()
        .map(|s| {
            let origin = format!("strategy:{}", s.id);
            let orders_placed = all_orders.iter().filter(|o| o.origin == origin).count();
            let st = stats.get(&s.id);
            StrategyView {
                id: s.id.clone(),
                kind: s.kind.clone(),
                mode: s.mode.clone(),
                active_symbol: s.active_symbol.clone(),
                leg_a: s.leg_a.clone(),
                leg_b: s.leg_b.clone(),
                params: s.params.clone(),
                instant_params: s.instant_params.clone(),
                enabled: s.enabled,
                record_only: s.record_only,
                created_at: s.created_at,
                last_eval_ms: st.and_then(|x| x.last_eval_ms),
                last_error: st.and_then(|x| x.last_error.clone()),
                status_note: st.and_then(|x| x.status_note.clone()),
                orders_placed,
            }
        })
        .collect())
}

#[cfg(test)]
pub(crate) mod testkit {
    //! One configurable fake adapter shared by the strategy tests:
    //! it records placements / cancels, answers open-orders and
    //! cloid queries from what was placed, and can be told to fail a
    //! leg, report a wrong coin, or fill a fraction of each order.
    //! No network, no real exchange.

    use std::collections::{HashMap, HashSet};
    use std::sync::Mutex;

    use async_trait::async_trait;

    use super::instant::InstantParams;
    use super::{LegRef, SaveStrategyInput, SpreadParams};
    use crate::core::error::{VenueError, VenueResult};
    use crate::core::types::{Balance, Order, OrderInfo, OrderRequest, OrderStatus, Position};
    use crate::venues::ExchangeAdapter;

    pub struct FakeStrategyAdapter {
        pub id: String,
        pub placed: Mutex<Vec<OrderRequest>>,
        pub cancels: Mutex<Vec<(String, String)>>,
        pub fail_accounts: Mutex<HashSet<String>>,
        pub wrong_coin_accounts: Mutex<HashSet<String>>,
        /// account_id -> fraction of the placed quantity that fills
        /// (0 = resting Open, 1 = fully Filled, between = partial).
        pub fill_fraction: Mutex<HashMap<String, f64>>,
        /// Next exchange order id. D10: the execution ledger dedups
        /// fills by oid, so a double that hands every order the same
        /// oid would make a close look like a replay of the entry.
        /// Real oids are unique per order; the fake is too.
        next_oid: Mutex<u64>,
    }

    impl FakeStrategyAdapter {
        pub fn new(id: &str) -> Self {
            Self {
                id: id.to_string(),
                placed: Mutex::new(Vec::new()),
                cancels: Mutex::new(Vec::new()),
                fail_accounts: Mutex::new(HashSet::new()),
                wrong_coin_accounts: Mutex::new(HashSet::new()),
                fill_fraction: Mutex::new(HashMap::new()),
                next_oid: Mutex::new(1001),
            }
        }

        fn fraction(&self, account_id: &str) -> f64 {
            self.fill_fraction
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(account_id)
                .copied()
                .unwrap_or(0.0)
        }

        fn placed_req(&self, cloid: &str) -> Option<OrderRequest> {
            self.placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .find(|r| r.client_order_id.as_deref() == Some(cloid))
                .cloned()
        }
    }

    #[async_trait]
    impl ExchangeAdapter for FakeStrategyAdapter {
        fn id(&self) -> &str {
            &self.id
        }
        fn name(&self) -> &str {
            "Fake Strategy Venue"
        }
        async fn connect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn disconnect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn subscribe_ticks(&self, _symbols: Vec<String>) -> VenueResult<()> {
            Ok(())
        }
        async fn unsubscribe_ticks(&self, _symbols: Vec<String>) -> VenueResult<()> {
            Ok(())
        }
        async fn get_balances(&self, _account_id: &str) -> VenueResult<Vec<Balance>> {
            Ok(vec![])
        }
        async fn get_positions(&self, _account_id: &str) -> VenueResult<Vec<Position>> {
            Ok(vec![])
        }
        async fn get_open_orders(&self, account_id: &str) -> VenueResult<Vec<Order>> {
            let wrong = self
                .wrong_coin_accounts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(account_id);
            Ok(self
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .filter(|r| r.account_id == account_id)
                .map(|r| Order {
                    order_id: "1001".to_string(),
                    client_order_id: r.client_order_id.clone().unwrap_or_default(),
                    exchange_id: r.exchange_id.clone(),
                    account_id: r.account_id.clone(),
                    symbol: if wrong {
                        "ETH".to_string()
                    } else {
                        r.symbol.clone()
                    },
                    side: r.side.clone(),
                    order_type: r.order_type.clone(),
                    quantity: r.quantity,
                    price: r.price,
                    status: OrderStatus::Open,
                    ts: 0,
                    trigger_px: r.trigger_px,
                    tpsl: r.tpsl.clone(),
                })
                .collect())
        }
        async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
            // Record the attempt before the outcome: tests assert
            // that a rejected leg was still attempted.
            self.placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(req.clone());
            if self
                .fail_accounts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&req.account_id)
            {
                return Err(VenueError::rejected("模拟拒单".to_string()));
            }
            let fraction = self.fraction(&req.account_id);
            // A fill is reported by the return itself (D10): the
            // Filled order carries the filled size in quantity, so
            // the engine applies it without a query. A resting order
            // stays Open. A trigger order always rests on placement
            // — it never fills at once, whatever the fraction says
            // (filling one would also corrupt the live position
            // snapshot via the reconcile path).
            let status = if req.trigger_px.is_some() {
                OrderStatus::Open
            } else if fraction > 0.0 {
                OrderStatus::Filled
            } else {
                OrderStatus::Open
            };
            // D10: a Filled return carries the FILL in quantity
            // (filled size, not the request) — a partial fill
            // reports only what filled. A resting order keeps the
            // requested qty.
            let quantity = if status == OrderStatus::Filled {
                req.quantity * fraction
            } else {
                req.quantity
            };
            let oid = {
                let mut n = self.next_oid.lock().unwrap_or_else(|e| e.into_inner());
                let oid = *n;
                *n += 1;
                oid
            };
            Ok(Order {
                order_id: oid.to_string(),
                client_order_id: req.client_order_id.clone().unwrap_or_default(),
                exchange_id: req.exchange_id.clone(),
                account_id: req.account_id.clone(),
                symbol: req.symbol.clone(),
                side: req.side.clone(),
                order_type: req.order_type.clone(),
                quantity,
                price: req.price,
                status,
                ts: 0,
                trigger_px: req.trigger_px,
                tpsl: req.tpsl.clone(),
            })
        }
        async fn cancel_order(
            &self,
            account_id: &str,
            order_id: &str,
            symbol: &str,
        ) -> VenueResult<()> {
            self.cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((order_id.to_string(), symbol.to_string()));
            let _ = account_id;
            Ok(())
        }
        async fn query_order_by_cloid(
            &self,
            account_id: &str,
            cloid: &str,
        ) -> VenueResult<OrderInfo> {
            let Some(req) = self.placed_req(cloid) else {
                return Err(VenueError::rejected(
                    crate::core::error::UNKNOWN_OID.to_string(),
                ));
            };
            let fraction = self.fraction(account_id);
            let filled = if req.trigger_px.is_some() {
                0.0
            } else {
                req.quantity * fraction
            };
            let status = if req.trigger_px.is_some() {
                OrderStatus::Open
            } else if fraction >= 1.0 {
                OrderStatus::Filled
            } else if fraction > 0.0 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Open
            };
            Ok(OrderInfo {
                order_id: "1001".to_string(),
                client_order_id: cloid.to_string(),
                exchange_id: req.exchange_id.clone(),
                account_id: req.account_id.clone(),
                symbol: req.symbol.clone(),
                side: req.side.clone(),
                order_type: req.order_type.clone(),
                status,
                price: req.price,
                quantity: req.quantity,
                filled_quantity: filled,
                remaining_quantity: req.quantity - filled,
                average_fill_price: req.price,
                error: None,
                trigger_px: req.trigger_px,
                tpsl: req.tpsl.clone(),
                origin: "manual".to_string(),
                created_at: 0,
                updated_at: 0,
            })
        }
        async fn query_order_by_oid(&self, _account_id: &str, _oid: u64) -> VenueResult<OrderInfo> {
            Err(VenueError::rejected(
                crate::core::error::UNKNOWN_OID.to_string(),
            ))
        }
    }

    /// A temp SQLite db for the strategy store tests (its own temp
    /// dir; the caller drops the dir when done, or leaves it to the
    /// OS temp cleaner).
    pub fn temp_db() -> (
        std::sync::Arc<crate::data_engine::DataEngine>,
        std::path::PathBuf,
    ) {
        let root =
            std::env::temp_dir().join(format!("desss-strategy-test-{}", uuid::Uuid::new_v4()));
        let data = root.join("data");
        let paths = crate::portable::PortablePaths {
            root: root.clone(),
            data_dir: data.clone(),
            db_path: data.join("desss.db"),
            log_dir: data.join("logs"),
            vault_key_path: data.join("vault.key"),
            vault_enc_path: data.join("vault.enc"),
        };
        let db =
            std::sync::Arc::new(crate::data_engine::DataEngine::open(paths).expect("open temp db"));
        (db, root)
    }

    pub fn account_row(id: &str, exchange_id: &str) -> crate::store::accounts::AccountRow {
        crate::store::accounts::AccountRow {
            id: id.to_string(),
            label: id.to_string(),
            exchange_id: exchange_id.to_string(),
            masked_identifier: "0x…".to_string(),
            created_at: 0,
            updated_at: 0,
            status: "connected".to_string(),
            credential_configured: true,
        }
    }

    pub fn params() -> SpreadParams {
        SpreadParams {
            midline_bps: 0.0,
            upper_bps: 10.0,
            lower_bps: 10.0,
            persist_sec: 0.0,
            take_fraction: 1.0,
            max_notional_usd: 5000.0,
            fee_bps_a: 0.0,
            fee_bps_b: 0.0,
            fee_a_bps: None,
            fee_b_bps: None,
            tp_bps: 0.0,
            sl_bps: 0.0,
            margin_per_leg_usd: 5000.0,
            leverage_a: 1.0,
            leverage_b: 1.0,
            pairs: 1.0,
            profit_target_pct: 0.0,
            profit_close_pct: 100.0,
            max_consecutive_failures: 3,
        }
    }

    pub fn input() -> SaveStrategyInput {
        SaveStrategyInput {
            id: None,
            kind: "spread".to_string(),
            mode: "manual".to_string(),
            leg_a: LegRef {
                account_id: "acc-a".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
            },
            leg_b: LegRef {
                account_id: "acc-b".to_string(),
                exchange_id: "entropy".to_string(),
                symbol: "io:BTC".to_string(),
            },
            params: params(),
            instant_params: None,
            enabled: true,
            record_only: false,
        }
    }

    pub fn instant_params() -> InstantParams {
        InstantParams {
            size_base: 0.05,
            max_position_base: 0.2,
            enter_bps: 10.0,
            fee_maker_bps: 3.0,
            fee_taker_bps: 3.0,
            fill_timeout_ms: 1500.0,
            slippage_bps: 50.0,
        }
    }

    pub fn instant_input() -> SaveStrategyInput {
        let mut i = input();
        i.kind = "spread_instant".to_string();
        i.instant_params = Some(instant_params());
        i
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::data_engine::realtime::RealtimeEngine;
    use crate::market::catalog::MarketCatalog;
    use crate::market::sync::SyncManager;
    use std::sync::Arc;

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
        let cases: [ParamCase; 14] = [
            (|p: &mut SpreadParams| p.upper_bps = 0.0, "upper 0"),
            (|p: &mut SpreadParams| p.lower_bps = -1.0, "lower -1"),
            (|p: &mut SpreadParams| p.persist_sec = -1.0, "persist -1"),
            (|p: &mut SpreadParams| p.take_fraction = 0.0, "take 0"),
            (|p: &mut SpreadParams| p.take_fraction = 1.5, "take 1.5"),
            (|p: &mut SpreadParams| p.fee_bps_a = -1.0, "fee -1"),
            (|p: &mut SpreadParams| p.tp_bps = -1.0, "tp -1"),
            (|p: &mut SpreadParams| p.sl_bps = -1.0, "sl -1"),
            (
                |p: &mut SpreadParams| p.margin_per_leg_usd = 0.0,
                "margin 0",
            ),
            (|p: &mut SpreadParams| p.leverage_a = 0.5, "lev A 0.5"),
            (|p: &mut SpreadParams| p.leverage_b = 0.0, "lev B 0"),
            (|p: &mut SpreadParams| p.pairs = 0.0, "pairs 0"),
            (|p: &mut SpreadParams| p.profit_close_pct = 0.0, "close 0"),
            (
                |p: &mut SpreadParams| p.profit_close_pct = 101.0,
                "close 101",
            ),
        ];
        for (mutate, why) in cases {
            let mut input = testkit::input();
            mutate(&mut input.params);
            assert!(save_strategy(&db, &sync, input).is_err(), "{why}");
        }
        // take_fraction == 1 and persist_sec == 0 are legal.
        let mut ok = testkit::input();
        ok.params.take_fraction = 1.0;
        ok.params.persist_sec = 0.0;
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
    fn midline_zero_with_fees_warns_but_saves() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        let mut input = testkit::input();
        input.params.midline_bps = 0.0;
        input.params.fee_bps_a = 2.0;
        input.params.fee_bps_b = 3.0;
        let saved = save_strategy(&db, &sync, input).expect("save with warning");
        assert_eq!(
            saved.warning.as_deref(),
            Some("midline 未标定，建议先录数据校准")
        );
        assert_eq!(load_strategies(&db).unwrap().len(), 1);
        // No fees, no warning; a non-zero midline, no warning.
        let (db2, _dir2) = testkit::temp_db();
        let sync2 = connected_sync(&db2);
        let mut input = testkit::input();
        input.params.fee_bps_a = 0.0;
        input.params.fee_bps_b = 0.0;
        assert!(save_strategy(&db2, &sync2, input)
            .expect("save")
            .warning
            .is_none());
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
            instant_params: None,
            enabled: true,
            record_only: false,
            created_at: 0,
        };
        store_strategies(&db, &[inst]).expect("store");
        let leg_a: (String, String) = ("hyperliquid".to_string(), "BTC".to_string());
        let leg_b: (String, String) = ("entropy".to_string(), "io:BTC".to_string());
        streams.ensure_wanted(leg_a.clone());
        streams.ensure_wanted(leg_b.clone());
        // The A leg is also on the Data page: its stream must survive.
        streams.set_wanted(vec![leg_a.clone()]);
        let removed = delete_strategy(&db, &streams, "strat-del").expect("delete");
        assert_eq!(removed.id, "strat-del");
        assert!(load_strategies(&db).unwrap().is_empty());
        assert!(!streams.is_wanted(&leg_b), "released leg is gone");
        assert!(streams.is_wanted(&leg_a), "ui leg survives the delete");
        let msgs: Vec<String> = bus.snapshot_logs().into_iter().map(|l| l.message).collect();
        for key in [&leg_a, &leg_b] {
            let line = format!("stream {} {} 已释放（策略停止）", key.0, key.1);
            assert_eq!(
                msgs.iter().filter(|m| m.as_str() == line.as_str()).count(),
                1,
                "release log appears once per leg: {msgs:?}"
            );
        }
        assert_eq!(
            msgs.iter()
                .filter(|m| m.as_str() == "策略 strat-del 已删除")
                .count(),
            1,
            "delete logs one line: {msgs:?}"
        );
        let err = delete_strategy(&db, &streams, "no-such-id").unwrap_err();
        assert!(err.contains("策略不存在"), "{err}");
    }

    /// §二-13: per-order notional = margin * leverage; per-leg total
    /// cap = margin * leverage * pairs.
    #[test]
    fn notional_derivation_margin_times_leverage_times_pairs() {
        let mut p = testkit::params();
        p.margin_per_leg_usd = 100.0;
        p.leverage_a = 10.0;
        p.leverage_b = 5.0;
        p.pairs = 2.0;
        assert!((p.per_order_notional(p.leverage_a) - 1000.0).abs() < 1e-12);
        assert!((p.per_order_notional(p.leverage_b) - 500.0).abs() < 1e-12);
        assert!((p.per_leg_notional_cap(p.leverage_a) - 2000.0).abs() < 1e-12);
        assert!((p.per_leg_notional_cap(p.leverage_b) - 1000.0).abs() < 1e-12);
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
        assert!((p.profit_close_pct - 100.0).abs() < 1e-12);
        // Migrated once: the stored JSON now carries the new fields.
        let again = load_strategies(&db).expect("load again");
        assert!((again[0].params.margin_per_leg_usd - 5000.0).abs() < 1e-12);
        let raw = db.get_setting(SETTINGS_KEY).expect("read").expect("set");
        assert!(raw.contains("marginPerLegUsd"), "{raw}");
    }

    #[test]
    fn strategy_schemas_exposes_spread_and_instant_without_skew() {
        let schemas = strategy_schemas();
        assert_eq!(schemas.len(), 2);
        let spread = schemas.iter().find(|s| s.kind == "spread").unwrap();
        assert!(spread.supports_calibration);
        let instant = schemas.iter().find(|s| s.kind == "spread_instant").unwrap();
        assert!(!instant.supports_calibration);
        for s in &schemas {
            assert!(
                s.fields.iter().all(|f| {
                    let k = f.key.as_str();
                    !k.to_lowercase().contains("skew")
                        && !matches!(
                            k,
                            "tpBps" | "slBps" | "profitTargetPct" | "profitClosePct"
                        )
                }),
                "no inventory skew, tp/sl, or profit-target fields in strategy_schemas"
            );
        }
    }

    #[tokio::test]
    async fn disable_all_strategies_disables_and_releases_streams() {
        let (db, _dir) = testkit::temp_db();
        let sync = connected_sync(&db);
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus, catalog, None));
        save_strategy(&db, &sync, testkit::input()).unwrap();
        save_strategy(&db, &sync, testkit::instant_input()).unwrap();
        let disabled = disable_all_strategies_in_db(&db, &streams).unwrap();
        assert_eq!(disabled, 2);
        assert!(load_strategies(&db).unwrap().iter().all(|s| !s.enabled));
    }
}
