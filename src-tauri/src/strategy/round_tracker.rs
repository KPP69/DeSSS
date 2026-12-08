//! Active trade round tracking & `strategy_records` PnL accounting.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::core::types::AccountLive;
use crate::data_engine::{DataEngine, StrategyRecord};

use super::guard::live_of;
use super::runtime::RunnerDeps;
use super::StrategyInstance;

const OPEN_ROUNDS_KEY: &str = "open_rounds";

/// Open trade round tracked per strategy instance for Phase 4
/// `strategy_records` PnL accounting.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct OpenRound {
    pub opened_at: i64,
    pub symbol: String,
    pub exchange_a: String,
    pub exchange_b: String,
    pub entry_px_a: f64,
    pub entry_px_b: f64,
    pub qty: f64,
    pub side_a: String,
    pub notional_usd: f64,
    pub entry_fee_usd: f64,
}

pub(crate) use crate::core::util::fmt_num;

/// Load persisted open rounds from SQLite `settings(key="open_rounds")` on startup.
pub fn load_open_rounds(db: &DataEngine) -> HashMap<String, OpenRound> {
    db.get_setting(OPEN_ROUNDS_KEY)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default()
}

/// Persist the current `open_rounds` map into SQLite `settings(key="open_rounds")`.
pub fn persist_open_rounds(db: &DataEngine, rounds: &HashMap<String, OpenRound>) {
    if let Ok(raw) = serde_json::to_string(rounds) {
        let _ = db.set_setting(OPEN_ROUNDS_KEY, &raw);
    }
}

pub(crate) fn record_round_open(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    side_a: &str,
    qty: f64,
    px_a: f64,
    px_b: f64,
    now: i64,
) {
    if qty <= 0.0 || px_a <= 0.0 || px_b <= 0.0 {
        return;
    }
    let fee_a = inst.params.effective_fee_a() / 10_000.0;
    let fee_b = inst.params.effective_fee_b() / 10_000.0;
    let notional_usd = qty * (px_a + px_b) * 0.5;
    let entry_fee_usd = qty * px_a * fee_a + qty * px_b * fee_b;
    let symbol = inst
        .active_symbol
        .clone()
        .unwrap_or_else(|| crate::core::symbol::normalize_base_symbol(&inst.leg_a.symbol));
    let mut rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(existing) = rounds.get_mut(&inst.id) {
        if existing.side_a == side_a && existing.symbol == symbol && existing.qty > 0.0 {
            let new_qty = existing.qty + qty;
            existing.entry_px_a = (existing.entry_px_a * existing.qty + px_a * qty) / new_qty;
            existing.entry_px_b = (existing.entry_px_b * existing.qty + px_b * qty) / new_qty;
            existing.qty = new_qty;
            existing.notional_usd += notional_usd;
            existing.entry_fee_usd += entry_fee_usd;
            let snapshot = rounds.clone();
            drop(rounds);
            persist_open_rounds(&deps.db, &snapshot);
            return;
        }
    }
    rounds.insert(
        inst.id.clone(),
        OpenRound {
            opened_at: now,
            symbol,
            exchange_a: inst.leg_a.exchange_id.clone(),
            exchange_b: inst.leg_b.exchange_id.clone(),
            entry_px_a: px_a,
            entry_px_b: px_b,
            qty,
            side_a: side_a.to_string(),
            notional_usd,
            entry_fee_usd,
        },
    );
    let snapshot = rounds.clone();
    drop(rounds);
    persist_open_rounds(&deps.db, &snapshot);
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_round_close(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    closed_qty: Option<f64>,
    exit_px_a: f64,
    exit_px_b: f64,
    close_reason: &str,
    now: i64,
    pre_live_a: Option<&AccountLive>,
    pre_live_b: Option<&AccountLive>,
) {
    let fee_a = inst.params.effective_fee_a() / 10_000.0;
    let fee_b = inst.params.effective_fee_b() / 10_000.0;
    let closed_slice: Option<OpenRound> = {
        let mut rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(open) = rounds.get_mut(&inst.id) {
            let close_q = match closed_qty {
                Some(q) if q > 0.0 => q.min(open.qty),
                _ => open.qty,
            };
            let ratio = if open.qty > 1e-12 {
                (close_q / open.qty).clamp(0.0, 1.0)
            } else {
                1.0
            };
            let slice = OpenRound {
                opened_at: open.opened_at,
                symbol: open.symbol.clone(),
                exchange_a: open.exchange_a.clone(),
                exchange_b: open.exchange_b.clone(),
                entry_px_a: open.entry_px_a,
                entry_px_b: open.entry_px_b,
                qty: close_q,
                side_a: open.side_a.clone(),
                notional_usd: open.notional_usd * ratio,
                entry_fee_usd: open.entry_fee_usd * ratio,
            };
            let rem = open.qty - close_q;
            if rem > 1e-9 {
                open.qty = rem;
                open.notional_usd = (open.notional_usd - slice.notional_usd).max(0.0);
                open.entry_fee_usd = (open.entry_fee_usd - slice.entry_fee_usd).max(0.0);
            } else {
                rounds.remove(&inst.id);
            }
            let snapshot = rounds.clone();
            drop(rounds);
            persist_open_rounds(&deps.db, &snapshot);
            Some(slice)
        } else {
            None
        }
    };
    let open = match closed_slice {
        Some(s) => s,
        None => {
            let live_a_owned;
            let live_b_owned;
            let live_a_ref = match pre_live_a {
                Some(l) => Some(l),
                None => {
                    live_a_owned = live_of(&deps.exec, &inst.leg_a.account_id);
                    live_a_owned.as_ref()
                }
            };
            let live_b_ref = match pre_live_b {
                Some(l) => Some(l),
                None => {
                    live_b_owned = live_of(&deps.exec, &inst.leg_b.account_id);
                    live_b_owned.as_ref()
                }
            };
            let pos_a = live_a_ref
                .and_then(|l| l.positions.iter().find(|p| p.symbol == inst.leg_a.symbol));
            let pos_b = live_b_ref
                .and_then(|l| l.positions.iter().find(|p| p.symbol == inst.leg_b.symbol));
            let qty = closed_qty.filter(|&q| q > 0.0).unwrap_or_else(|| {
                match (pos_a, pos_b) {
                    (Some(a), Some(b)) => a.qty.min(b.qty),
                    (Some(a), None) => a.qty,
                    (None, Some(b)) => b.qty,
                    (None, None) => 0.0,
                }
            });
            if qty <= 0.0 {
                return;
            }
            let entry_px_a = pos_a
                .map(|p| p.entry_price)
                .filter(|&p| p > 0.0)
                .unwrap_or(exit_px_a);
            let entry_px_b = pos_b
                .map(|p| p.entry_price)
                .filter(|&p| p > 0.0)
                .unwrap_or(exit_px_b);
            if entry_px_a <= 0.0 || entry_px_b <= 0.0 {
                return;
            }
            let side_a = pos_a
                .map(|p| if p.side == "long" { "buy" } else { "sell" })
                .or_else(|| pos_b.map(|p| if p.side == "long" { "sell" } else { "buy" }))
                .unwrap_or("buy");
            let symbol = inst
                .active_symbol
                .clone()
                .unwrap_or_else(|| crate::core::symbol::normalize_base_symbol(&inst.leg_a.symbol));
            OpenRound {
                opened_at: now,
                symbol,
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a,
                entry_px_b,
                qty,
                side_a: side_a.to_string(),
                notional_usd: qty * (entry_px_a + entry_px_b) * 0.5,
                entry_fee_usd: qty * entry_px_a * fee_a + qty * entry_px_b * fee_b,
            }
        }
    };
    let px_a = if exit_px_a > 0.0 {
        exit_px_a
    } else {
        open.entry_px_a
    };
    let px_b = if exit_px_b > 0.0 {
        exit_px_b
    } else {
        open.entry_px_b
    };
    let pnl_a = if open.side_a == "buy" {
        (px_a - open.entry_px_a) * open.qty
    } else {
        (open.entry_px_a - px_a) * open.qty
    };
    let pnl_b = if open.side_a == "buy" {
        (open.entry_px_b - px_b) * open.qty
    } else {
        (px_b - open.entry_px_b) * open.qty
    };
    let exit_fee_usd = open.qty * px_a * fee_a + open.qty * px_b * fee_b;
    let fee_usd = open.entry_fee_usd + exit_fee_usd;
    let net_pnl_usd = pnl_a + pnl_b - fee_usd;
    let return_pct = if open.notional_usd > 0.0 {
        net_pnl_usd / open.notional_usd * 100.0
    } else {
        0.0
    };
    let rec = StrategyRecord {
        id: uuid::Uuid::new_v4().to_string(),
        strategy_id: inst.id.clone(),
        strategy_kind: inst.kind.clone(),
        symbol: open.symbol,
        exchange_a: open.exchange_a,
        exchange_b: open.exchange_b,
        opened_at: open.opened_at,
        closed_at: now,
        notional_usd: open.notional_usd,
        fee_usd,
        net_pnl_usd,
        return_pct,
        close_reason: close_reason.to_string(),
    };
    let _ = deps.db.save_strategy_record(&rec);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fmt_num_trims_ieee_noise() {
        assert_eq!(fmt_num(91.36089999999999), "91.3609");
        assert_eq!(fmt_num(0.7259), "0.7259");
        assert_eq!(fmt_num(91.0), "91");
    }
}
