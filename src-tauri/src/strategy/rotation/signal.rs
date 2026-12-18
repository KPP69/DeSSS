//! Live `信号数据` analyzer for `费率对冲轮换`.
//!
//! Evaluates every common symbol across `(exchange_a, exchange_b)` from `MarketCatalog`
//! and `EventBus` books, computes funding carry (`funding.rs`), safe leverage & corridor
//! (`corridor.rs`), and orderbook depth cost (`book.rs`), then returns ALL common symbols
//! sorted by `composite_rank_score` (no client-side filter pills or sort selector needed).

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::bus::EventBus;
use crate::core::book::{basis_bps, round_trip_cost_bps};
use crate::core::market::MarketInfo;
use crate::market::catalog::MarketCatalog;
use crate::strategy::funding::{
    composite_rank_score, dec_to_f64, evaluate_funding, DirectionChoice, FundingLegInput,
};
use crate::strategy::rotation::corridor::{compute_corridor_plan, LegMarginSpec};
use crate::strategy::rotation::params::RotationParams;
use crate::strategy::rotation::timing::MAX_OPEN_BASIS_BPS;

/// One evaluated symbol row in `信号数据` (`RotationSignalView.tsx`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RotationSignalRow {
    pub symbol: String,
    pub leg_a_symbol: String,
    pub leg_b_symbol: String,
    pub direction: String,
    pub direction_label: String,
    pub tradable: bool,
    pub block_reasons: Vec<String>,
    pub rank_score: f64,

    // Column 1 (Funding)
    pub rate_a_1h_bps: f64,
    pub rate_b_1h_bps: f64,
    pub gross_spread_1h_bps: f64,
    pub gross_apr_pct: f64,
    pub net_apr_pct: f64,
    pub next_apr_pct: Option<f64>,
    pub next_funding_time_ms: Option<i64>,
    pub round_trip_fee_bps: f64,
    pub breakeven_hours: Option<f64>,
    pub floor_rate_warning: bool,

    // Column 2 (Corridor & Leverage)
    pub mark_px: f64,
    pub safe_leverage: f64,
    pub corridor_pct: f64,
    pub close_corridor_pct: f64,
    pub upper_liq_px: f64,
    pub lower_liq_px: f64,
    pub target_notional_usd: f64,
    pub target_qty: f64,

    // Column 3 (Depth & Basis)
    pub basis_bps: Option<f64>,
    pub depth_cost_bps: Option<f64>,
    pub volume_24h_usd: Option<f64>,
    pub maker_leg_label: String,
}

/// Complete `信号数据` report returned by `analyze_rotation_signals`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RotationSignalReport {
    pub exchange_a: String,
    pub exchange_b: String,
    pub total_common: usize,
    pub tradable_count: usize,
    pub best_symbol: Option<String>,
    pub generated_at_ms: i64,
    pub rows: Vec<RotationSignalRow>,
}

/// Default taker/maker fee estimates when account fee tiers are unavailable.
fn default_fees_for_exchange(exchange_id: &str) -> (f64, f64) {
    // Generic conservative defaults (4.5 bps taker / 1.5 bps maker); live runner passes
    // venue/account-specific fees when available.
    let _ = exchange_id;
    (0.00045, 0.00015)
}

/// Scan all common symbols between `exchange_a` and `exchange_b` and rank them
/// by composite optimal order.
#[allow(clippy::too_many_arguments)]
pub fn analyze_rotation_signals(
    catalog: &MarketCatalog,
    bus: &EventBus,
    exchange_a: &str,
    exchange_b: &str,
    params: &RotationParams,
    fees_a: Option<(f64, f64)>,
    fees_b: Option<(f64, f64)>,
    now_ms: i64,
) -> RotationSignalReport {
    let list_a = catalog.list_exchange(exchange_a);
    let list_b = catalog.list_exchange(exchange_b);

    let map_b: HashMap<String, MarketInfo> = list_b
        .into_iter()
        .map(|inst| (inst.base_symbol.to_uppercase(), inst))
        .collect();

    let (taker_a, maker_a) = fees_a.unwrap_or_else(|| default_fees_for_exchange(exchange_a));
    let (taker_b, maker_b) = fees_b.unwrap_or_else(|| default_fees_for_exchange(exchange_b));

    let mut rows = Vec::new();
    let pool_limit = params.auto_pool_size.max(1) as usize;
    let eval_hold_minutes = params.hold_minutes_max.max(params.hold_minutes);

    for inst_a in list_a {
        let base = inst_a.base_symbol.to_uppercase();
        let Some(inst_b) = map_b.get(&base) else {
            continue;
        };

        let leg_a_in = FundingLegInput {
            rate_raw: inst_a.funding_rate_raw,
            next_rate_raw: inst_a.next_funding_rate,
            interval_hours: inst_a.funding_interval_hours,
            taker_fee: taker_a,
            maker_fee: maker_a,
        };
        let leg_b_in = FundingLegInput {
            rate_raw: inst_b.funding_rate_raw,
            next_rate_raw: inst_b.next_funding_rate,
            interval_hours: inst_b.funding_interval_hours,
            taker_fee: taker_b,
            maker_fee: maker_b,
        };

        let Some(fev) = evaluate_funding(
            &leg_a_in,
            &leg_b_in,
            params.maker_leg_mode.into(),
            eval_hold_minutes,
        ) else {
            continue;
        };

        let mark_a = inst_a.mark_px.or(inst_a.mid_px).unwrap_or(0.0);
        let mark_b = inst_b.mark_px.or(inst_b.mid_px).unwrap_or(0.0);
        let mark_px = if mark_a > 0.0 && mark_b > 0.0 {
            (mark_a + mark_b) * 0.5
        } else {
            mark_a.max(mark_b)
        };
        if !mark_px.is_finite() || mark_px <= 0.0 {
            continue;
        }

        let long_a = fev.direction == DirectionChoice::LongAShortB;
        let spec_a = LegMarginSpec {
            max_leverage: inst_a.max_leverage.unwrap_or(10.0),
            maintenance_margin_fraction: inst_a.maintenance_margin_fraction,
            is_long: long_a,
        };
        let spec_b = LegMarginSpec {
            max_leverage: inst_b.max_leverage.unwrap_or(10.0),
            maintenance_margin_fraction: inst_b.maintenance_margin_fraction,
            is_long: !long_a,
        };

        let Some(corr) = compute_corridor_plan(
            mark_px,
            spec_a,
            spec_b,
            params.min_corridor_pct,
            params.close_corridor_pct,
            params.monitor_close_fraction,
        ) else {
            continue;
        };

        let target_notional_usd = params.margin_per_leg_usd * corr.safe_leverage;
        let target_qty = target_notional_usd / mark_px;

        let book_a = bus.get_book(exchange_a, &inst_a.symbol);
        let book_b = bus.get_book(exchange_b, &inst_b.symbol);
        let depth_cost = match (book_a.as_deref(), book_b.as_deref()) {
            (Some(ba), Some(bb)) => {
                let asks_a: Vec<(f64, f64)> = ba.asks.iter().map(|l| (l.0, l.1)).collect();
                let bids_a: Vec<(f64, f64)> = ba.bids.iter().map(|l| (l.0, l.1)).collect();
                let asks_b: Vec<(f64, f64)> = bb.asks.iter().map(|l| (l.0, l.1)).collect();
                let bids_b: Vec<(f64, f64)> = bb.bids.iter().map(|l| (l.0, l.1)).collect();
                if long_a {
                    round_trip_cost_bps(&asks_a, &bids_a, &asks_b, &bids_b, target_qty)
                } else {
                    round_trip_cost_bps(&asks_b, &bids_b, &asks_a, &bids_a, target_qty)
                }
            }
            _ => None,
        };

        let cur_basis = if mark_a > 0.0 && mark_b > 0.0 {
            basis_bps(mark_a, mark_b)
        } else {
            None
        };

        let net_apr = dec_to_f64(fev.net_apr_pct);
        let gross_apr = dec_to_f64(fev.gross_apr_pct);
        let gross_spread_1h_bps = dec_to_f64(fev.gross_spread_1h) * 10_000.0;
        let be_hours = fev.breakeven_hours.map(dec_to_f64);
        let next_funding_time_ms = [inst_a.next_funding_time, inst_b.next_funding_time]
            .into_iter()
            .flatten()
            .filter(|&t| t > now_ms)
            .min();

        let mut block_reasons = Vec::new();
        if gross_apr <= 0.0 {
            block_reasons.push("毛年化 ≤ 0%，无正向费率差".to_string());
        }
        if net_apr < params.min_apr_pct {
            block_reasons.push(format!(
                "净年化 {:.1}% < 门槛 {:.1}%",
                net_apr, params.min_apr_pct
            ));
        }
        if !corr.meets_min_corridor {
            block_reasons.push(format!(
                "安全走廊 {:.2}% < 下限 {:.2}%",
                corr.corridor_pct, params.min_corridor_pct
            ));
        }
        if let Some(dc) = depth_cost {
            if dc > params.depth_cost_cap_bps {
                block_reasons.push(format!(
                    "深度成本 {:.2} bps > 上限 {:.2} bps",
                    dc, params.depth_cost_cap_bps
                ));
            }
        }
        if let Some(b) = cur_basis {
            if b.abs() > MAX_OPEN_BASIS_BPS {
                block_reasons.push(format!("当前基差 {:.1} bps 超过 300 bps 上限", b));
            }
        }
        if let Some(min_n) = inst_a.min_notional.or(inst_b.min_notional) {
            if target_notional_usd < min_n {
                block_reasons.push(format!(
                    "名义价值 {:.0} USD < 最小下单 {:.0} USD",
                    target_notional_usd, min_n
                ));
            }
        }

        let tradable = block_reasons.is_empty();
        let rank_score = composite_rank_score(tradable, net_apr, depth_cost, be_hours);
        let maker_leg_label = match fev.resolved_maker_role {
            crate::strategy::funding::MakerFeeRole::LegA => "A 腿 Maker".to_string(),
            crate::strategy::funding::MakerFeeRole::LegB => "B 腿 Maker".to_string(),
            crate::strategy::funding::MakerFeeRole::None => "双腿吃单".to_string(),
            crate::strategy::funding::MakerFeeRole::AutoLowFee => "自动低费腿".to_string(),
        };

        let vol = match (inst_a.volume_24h_usd, inst_b.volume_24h_usd) {
            (Some(va), Some(vb)) => Some(va.min(vb)),
            (Some(v), None) | (None, Some(v)) => Some(v),
            (None, None) => None,
        };

        rows.push(RotationSignalRow {
            symbol: base,
            leg_a_symbol: inst_a.symbol.clone(),
            leg_b_symbol: inst_b.symbol.clone(),
            direction: match fev.direction {
                DirectionChoice::LongAShortB => "longAShortB".into(),
                DirectionChoice::ShortALongB => "shortALongB".into(),
            },
            direction_label: fev.direction.label_cn().into(),
            tradable,
            block_reasons,
            rank_score,
            rate_a_1h_bps: dec_to_f64(fev.rate_a_1h) * 10_000.0,
            rate_b_1h_bps: dec_to_f64(fev.rate_b_1h) * 10_000.0,
            gross_spread_1h_bps,
            gross_apr_pct: gross_apr,
            net_apr_pct: net_apr,
            next_apr_pct: fev.next_apr_pct.map(dec_to_f64),
            next_funding_time_ms,
            round_trip_fee_bps: dec_to_f64(fev.round_trip_fee_bps),
            breakeven_hours: be_hours,
            floor_rate_warning: fev.floor_rate_warning,
            mark_px,
            safe_leverage: corr.safe_leverage,
            corridor_pct: corr.corridor_pct,
            close_corridor_pct: corr.close_trigger_fraction * 100.0,
            upper_liq_px: corr.upper_liq_px,
            lower_liq_px: corr.lower_liq_px,
            target_notional_usd,
            target_qty,
            basis_bps: cur_basis,
            depth_cost_bps: depth_cost,
            volume_24h_usd: vol,
            maker_leg_label,
        });
    }

    // Sort deterministically by composite optimal score descending, tie-breaking by symbol.
    rows.sort_by(|a, b| {
        b.rank_score
            .total_cmp(&a.rank_score)
            .then_with(|| a.symbol.cmp(&b.symbol))
    });
    rows.truncate(pool_limit);

    let tradable_count = rows.iter().filter(|r| r.tradable).count();
    let best_symbol = rows.iter().find(|r| r.tradable).map(|r| r.symbol.clone());

    RotationSignalReport {
        exchange_a: exchange_a.to_string(),
        exchange_b: exchange_b.to_string(),
        total_common: rows.len(),
        tradable_count,
        best_symbol,
        generated_at_ms: now_ms,
        rows,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_market(
        exchange_id: &str,
        symbol: &str,
        base_symbol: &str,
        mark_px: f64,
        funding_rate_raw: f64,
    ) -> MarketInfo {
        MarketInfo {
            exchange_id: exchange_id.into(),
            symbol: symbol.into(),
            base_symbol: base_symbol.into(),
            market_id: None,
            settlement_currency: "USDC".into(),
            max_leverage: Some(20.0),
            tick_size: Some(0.1),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            bid_px: None,
            ask_px: None,
            mid_px: Some(mark_px),
            mark_px: Some(mark_px),
            index_px: Some(mark_px),
            funding_rate_raw: Some(funding_rate_raw),
            funding_interval_hours: Some(1.0),
            funding_1h: Some(funding_rate_raw),
            funding_apr: Some(funding_rate_raw * 24.0 * 365.0 * 100.0),
            next_funding_time: None,
            volume_24h_usd: Some(5_000_000.0),
            open_interest_usd: Some(1_000_000.0),
            change_24h: None,
            quote_at: Some(1_700_000_000_000),
            updated_at: 1_700_000_000_000,
            maintenance_margin_fraction: None,
            next_funding_rate: None,
        }
    }

    #[test]
    fn analyze_rotation_signals_returns_common_symbols_from_populated_catalog() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());

        catalog.store(
            "hyperliquid",
            vec![
                sample_market("hyperliquid", "BTC", "BTC", 100_000.0, 0.0010),
                sample_market("hyperliquid", "ETH", "ETH", 3_000.0, -0.0001),
                sample_market("hyperliquid", "SOL", "SOL", 200.0, 0.0005),
            ],
        );
        catalog.store(
            "arcus",
            vec![
                sample_market("arcus", "BTC-USD", "BTC", 100_010.0, -0.0010),
                sample_market("arcus", "ETH-USD", "ETH", 3_001.0, 0.0004),
            ],
        );

        let params = RotationParams::default();
        let report = analyze_rotation_signals(
            &catalog,
            &bus,
            "hyperliquid",
            "arcus",
            &params,
            Some((0.00045, 0.00015)),
            Some((0.00045, 0.00015)),
            1_700_000_000_000,
        );

        assert_eq!(report.total_common, 2);
        assert_eq!(report.rows.len(), 2);
        let mut syms: Vec<&str> = report.rows.iter().map(|r| r.symbol.as_str()).collect();
        syms.sort_unstable();
        assert_eq!(syms, vec!["BTC", "ETH"]);
        assert!(report.tradable_count >= 1);
        assert!(report.best_symbol.is_some());
    }

    #[test]
    fn analyze_rotation_signals_amortizes_over_hold_max_and_populates_spread_and_next_funding() {
        let bus = EventBus::new(16);
        let catalog = MarketCatalog::new(bus.clone());

        let mut btc_a = sample_market("hyperliquid", "BTC", "BTC", 100_000.0, 0.0002);
        btc_a.next_funding_time = Some(1_700_003_600_000);
        let mut btc_b = sample_market("arcus", "BTC-USD", "BTC", 100_000.0, -0.0001);
        btc_b.next_funding_time = Some(1_700_001_800_000); // earlier

        let mut flat_a = sample_market("hyperliquid", "FLAT", "FLAT", 10.0, 0.0001);
        flat_a.next_funding_time = Some(1_699_999_995_000); // stale past (< now_ms), must be ignored
        let mut flat_b = sample_market("arcus", "FLAT-USD", "FLAT", 10.0, 0.0001);
        flat_b.next_funding_time = Some(1_700_005_000_000);

        catalog.store("hyperliquid", vec![btc_a, flat_a]);
        catalog.store("arcus", vec![btc_b, flat_b]);

        // Short hold_minutes (60m) vs longer hold_minutes_max (480m = 8h):
        // gross spread = 0.0003/h = 3.0 bps/h => gross APR = 262.8%.
        // round-trip fee = 12 bps; over 60m fee APR = 1051.2% (would falsely block),
        // over 480m fee APR = 131.4% => net APR = +131.4% (tradable!).
        let params = RotationParams {
            hold_minutes: 60.0,
            hold_minutes_max: 480.0,
            min_apr_pct: 20.0,
            ..Default::default()
        };
        let report = analyze_rotation_signals(
            &catalog,
            &bus,
            "hyperliquid",
            "arcus",
            &params,
            Some((0.00045, 0.00015)),
            Some((0.00045, 0.00015)),
            1_700_000_000_000,
        );

        let btc = report.rows.iter().find(|r| r.symbol == "BTC").expect("BTC row");
        assert!(btc.tradable, "expected BTC tradable with hold_minutes_max amortization, blocks={:?}", btc.block_reasons);
        assert!((btc.gross_spread_1h_bps - 3.0).abs() < 1e-6);
        assert_eq!(btc.next_funding_time_ms, Some(1_700_001_800_000));

        let flat = report.rows.iter().find(|r| r.symbol == "FLAT").expect("FLAT row");
        assert!(!flat.tradable);
        assert!(flat.block_reasons.iter().any(|r| r.contains("毛年化 ≤ 0%")));
        assert_eq!(flat.next_funding_time_ms, Some(1_700_005_000_000));
    }
}
