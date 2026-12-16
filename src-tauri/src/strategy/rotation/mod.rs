//! Funding-rate hedge rotation (`rotation`) pure strategy logic core.
//!
//! 100% pure, zero-I/O modules:
//! - `mod.rs`: parameters, validation, and shared domain types
//! - `funding`: direction selection, funding-period anomaly guard, exit evaluation
//! - `risk`: order-book VWAP, round-trip cost, liquidation distance, safe sizing
//! - `timing`: basis favorability, entry timing, dynamic take-profit
//! - `protect`: paired SL/TP protection planning and drift detection
//! - `ranking`: 3-tier pool scoring/ranking and 24h anti-lookahead backtest

pub mod engine;
pub mod funding;
pub mod maker;
pub mod protect;
pub mod ranking;
pub mod risk;
pub mod state;
#[cfg(test)]
#[path = "tests.rs"]
mod e2e_tests;
pub mod timing;

use serde::{Deserialize, Serialize};

fn default_margin_per_leg_usd() -> f64 {
    100.0
}
fn default_leverage_a() -> f64 {
    0.0
}
fn default_leverage_b() -> f64 {
    0.0
}
fn default_fee_bps_a() -> f64 {
    0.0
}
fn default_fee_bps_b() -> f64 {
    0.0
}
fn default_min_funding_apr_pct() -> f64 {
    15.0
}
fn default_max_round_trip_cost_bps() -> f64 {
    4.0
}
fn default_min_liq_distance_pct() -> f64 {
    3.0
}
fn default_basis_favor_bps() -> f64 {
    2.0
}
fn default_max_basis_wait_min() -> f64 {
    30.0
}
fn default_take_profit_bps() -> f64 {
    0.0
}
fn default_exit_negative_funding_hours() -> f64 {
    1.0
}
fn default_cooldown_sec() -> f64 {
    60.0
}
fn default_leg_slippage_bps() -> f64 {
    20.0
}
fn default_hedge_slippage_bps() -> f64 {
    15.0
}
fn default_max_consecutive_failures() -> u32 {
    5
}
fn default_auto_protect_enabled() -> bool {
    true
}

/// Configuration parameters for a funding-rate hedge rotation strategy.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RotationParams {
    /// Margin allocated per leg in USD (same sizing unit as `spread`).
    #[serde(default = "default_margin_per_leg_usd")]
    pub margin_per_leg_usd: f64,
    /// Target leverage on leg A (`0` = auto max supported by venue).
    #[serde(default = "default_leverage_a")]
    pub leverage_a: f64,
    /// Target leverage on leg B (`0` = auto max supported by venue).
    #[serde(default = "default_leverage_b")]
    pub leverage_b: f64,
    /// One-way taker fee on leg A in bps (negative rebates allowed).
    #[serde(default = "default_fee_bps_a")]
    pub fee_bps_a: f64,
    /// One-way taker fee on leg B in bps (negative rebates allowed).
    #[serde(default = "default_fee_bps_b")]
    pub fee_bps_b: f64,
    /// Minimum annualized net funding rate (%) to enter or qualify as tradable.
    #[serde(default = "default_min_funding_apr_pct")]
    pub min_funding_apr_pct: f64,
    /// Maximum allowed round-trip cost (slippage + 2x two-leg fees) in bps.
    #[serde(default = "default_max_round_trip_cost_bps")]
    pub max_round_trip_cost_bps: f64,
    /// Minimum required liquidation distance (%) on each leg.
    #[serde(default = "default_min_liq_distance_pct")]
    pub min_liq_distance_pct: f64,
    /// Desired basis favorability (bps) before entering when 30m+ history exists.
    #[serde(default = "default_basis_favor_bps")]
    pub basis_favor_bps: f64,
    /// Maximum wait time (minutes) for basis favorability before entering anyway.
    #[serde(default = "default_max_basis_wait_min")]
    pub max_basis_wait_min: f64,
    /// Take-profit threshold in bps (`0` = auto `(2 * round_trip_cost + 4).max(6)`).
    #[serde(default = "default_take_profit_bps")]
    pub take_profit_bps: f64,
    /// Hours of negative net funding tolerated before exiting (`0` = exit immediately).
    #[serde(default = "default_exit_negative_funding_hours")]
    pub exit_negative_funding_hours: f64,
    /// Cooldown in seconds after closing a position before opening the next.
    #[serde(default = "default_cooldown_sec")]
    pub cooldown_sec: f64,
    /// Aggressive slippage allowance (bps) for opening/closing primary leg.
    #[serde(default = "default_leg_slippage_bps")]
    pub leg_slippage_bps: f64,
    /// Aggressive slippage allowance (bps) for hedging leg.
    #[serde(default = "default_hedge_slippage_bps")]
    pub hedge_slippage_bps: f64,
    /// Consecutive execution failures before circuit-breaking (`0` = disabled).
    #[serde(default = "default_max_consecutive_failures")]
    pub max_consecutive_failures: u32,
    /// Automatically maintain paired SL/TP protection orders on both legs.
    #[serde(default = "default_auto_protect_enabled")]
    pub auto_protect_enabled: bool,
}

impl Default for RotationParams {
    fn default() -> Self {
        Self {
            margin_per_leg_usd: default_margin_per_leg_usd(),
            leverage_a: default_leverage_a(),
            leverage_b: default_leverage_b(),
            fee_bps_a: default_fee_bps_a(),
            fee_bps_b: default_fee_bps_b(),
            min_funding_apr_pct: default_min_funding_apr_pct(),
            max_round_trip_cost_bps: default_max_round_trip_cost_bps(),
            min_liq_distance_pct: default_min_liq_distance_pct(),
            basis_favor_bps: default_basis_favor_bps(),
            max_basis_wait_min: default_max_basis_wait_min(),
            take_profit_bps: default_take_profit_bps(),
            exit_negative_funding_hours: default_exit_negative_funding_hours(),
            cooldown_sec: default_cooldown_sec(),
            leg_slippage_bps: default_leg_slippage_bps(),
            hedge_slippage_bps: default_hedge_slippage_bps(),
            max_consecutive_failures: default_max_consecutive_failures(),
            auto_protect_enabled: default_auto_protect_enabled(),
        }
    }
}

impl RotationParams {
    /// Validate every numeric parameter for finiteness and safe bounds.
    pub fn validate(&self) -> Result<(), String> {
        let floats = [
            ("单腿保证金", self.margin_per_leg_usd),
            ("A 所杠杆", self.leverage_a),
            ("B 所杠杆", self.leverage_b),
            ("A 所手续费", self.fee_bps_a),
            ("B 所手续费", self.fee_bps_b),
            ("最低年化费率差", self.min_funding_apr_pct),
            ("最大往返成本", self.max_round_trip_cost_bps),
            ("最小安全强平距离", self.min_liq_distance_pct),
            ("入场基差优势", self.basis_favor_bps),
            ("最长基差等待时间", self.max_basis_wait_min),
            ("止盈阈值", self.take_profit_bps),
            ("负费率容忍时长", self.exit_negative_funding_hours),
            ("平仓冷却时间", self.cooldown_sec),
            ("主腿滑点保护", self.leg_slippage_bps),
            ("对冲腿滑点保护", self.hedge_slippage_bps),
        ];
        for (name, val) in floats {
            if !val.is_finite() {
                return Err(format!("{name}必须是有效数字"));
            }
        }
        if self.margin_per_leg_usd <= 0.0 {
            return Err("单腿保证金必须大于 0".to_string());
        }
        if self.leverage_a < 0.0 || self.leverage_b < 0.0 {
            return Err("杠杆倍数不能为负数（0 表示自动取交易所上限）".to_string());
        }
        if self.min_funding_apr_pct < 0.0 {
            return Err("最低年化费率差不能为负数".to_string());
        }
        if self.max_round_trip_cost_bps <= 0.0 {
            return Err("最大往返成本必须大于 0 bps".to_string());
        }
        if self.min_liq_distance_pct <= 0.5 || self.min_liq_distance_pct > 50.0 {
            return Err("最小安全强平距离必须大于 0.5% 且不超过 50%".to_string());
        }
        if self.basis_favor_bps < 0.0 {
            return Err("入场基差优势不能为负数".to_string());
        }
        if self.max_basis_wait_min < 0.0 {
            return Err("最长基差等待时间不能为负数".to_string());
        }
        if self.take_profit_bps < 0.0 {
            return Err("止盈阈值不能为负数（0 表示自动计算）".to_string());
        }
        if self.exit_negative_funding_hours < 0.0 {
            return Err("负费率容忍时长不能为负数".to_string());
        }
        if self.cooldown_sec < 0.0 {
            return Err("平仓冷却时间不能为负数".to_string());
        }
        if self.leg_slippage_bps <= 0.0 || self.leg_slippage_bps >= 10_000.0 {
            return Err("主腿滑点保护必须在 (0, 10000) bps 之间".to_string());
        }
        if self.hedge_slippage_bps <= 0.0 || self.hedge_slippage_bps >= 10_000.0 {
            return Err("对冲腿滑点保护必须在 (0, 10000) bps 之间".to_string());
        }
        Ok(())
    }
}

/// Direction of a two-leg hedged position across venue A and venue B.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HedgeDirection {
    LongAShortB,
    ShortALongB,
}

impl HedgeDirection {
    /// Entry order sides `(side_a, side_b)`.
    pub fn leg_sides(self) -> (&'static str, &'static str) {
        match self {
            HedgeDirection::LongAShortB => ("buy", "sell"),
            HedgeDirection::ShortALongB => ("sell", "buy"),
        }
    }

    /// Exit (close) order sides `(side_a, side_b)`.
    pub fn close_sides(self) -> (&'static str, &'static str) {
        match self {
            HedgeDirection::LongAShortB => ("sell", "buy"),
            HedgeDirection::ShortALongB => ("buy", "sell"),
        }
    }

    /// Opposite hedge direction.
    pub fn opposite(self) -> Self {
        match self {
            HedgeDirection::LongAShortB => HedgeDirection::ShortALongB,
            HedgeDirection::ShortALongB => HedgeDirection::LongAShortB,
        }
    }

    /// Plain Chinese label for UI and logs.
    pub fn label_zh(self) -> &'static str {
        match self {
            HedgeDirection::LongAShortB => "做多 A / 做空 B",
            HedgeDirection::ShortALongB => "做空 A / 做多 B",
        }
    }
}

/// Gate evaluation outcome for candidate screening and pre-trade checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GateStatus {
    Pass,
    Warn,
    Fail,
}

/// Individual gate check result surfaced in ranking diagnostics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GateCheck {
    pub key: String,
    pub label: String,
    pub status: GateStatus,
    pub detail: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_params_are_valid_and_roundtrip_camel_case() {
        let params = RotationParams::default();
        assert!(params.validate().is_ok());

        let json = serde_json::to_string(&params).expect("serialize");
        assert!(json.contains("marginPerLegUsd"));
        assert!(json.contains("minFundingAprPct"));
        assert!(json.contains("autoProtectEnabled"));

        let decoded: RotationParams = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(decoded, params);

        let from_empty: RotationParams = serde_json::from_str("{}").expect("empty object");
        assert_eq!(from_empty, params);
    }

    #[test]
    fn validate_allows_negative_fee_rebates_and_rejects_bad_bounds() {
        let p = RotationParams {
            fee_bps_a: -1.5,
            fee_bps_b: -0.5,
            ..Default::default()
        };
        assert!(p.validate().is_ok());

        let bad_margin = RotationParams {
            margin_per_leg_usd: 0.0,
            ..Default::default()
        };
        assert!(bad_margin.validate().is_err());

        let bad_liq_low = RotationParams {
            min_liq_distance_pct: 0.4,
            ..Default::default()
        };
        assert!(bad_liq_low.validate().is_err());

        let bad_liq_high = RotationParams {
            min_liq_distance_pct: 55.0,
            ..Default::default()
        };
        assert!(bad_liq_high.validate().is_err());

        let bad_nan = RotationParams {
            basis_favor_bps: f64::NAN,
            ..Default::default()
        };
        assert!(bad_nan.validate().is_err());

        let bad_inf = RotationParams {
            cooldown_sec: f64::INFINITY,
            ..Default::default()
        };
        assert!(bad_inf.validate().is_err());
    }

    #[test]
    fn hedge_direction_sides_are_consistent() {
        assert_eq!(HedgeDirection::LongAShortB.leg_sides(), ("buy", "sell"));
        assert_eq!(HedgeDirection::LongAShortB.close_sides(), ("sell", "buy"));
        assert_eq!(HedgeDirection::ShortALongB.leg_sides(), ("sell", "buy"));
        assert_eq!(HedgeDirection::ShortALongB.close_sides(), ("buy", "sell"));
        assert_eq!(
            HedgeDirection::LongAShortB.opposite(),
            HedgeDirection::ShortALongB
        );
    }
}
