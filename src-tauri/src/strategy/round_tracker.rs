//! Active trade round tracking & `strategy_records` PnL accounting.

use std::collections::HashMap;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::core::types::AccountLive;
use crate::data_engine::{DataEngine, StrategyRecord};

use super::guard::live_of;
use super::runtime::RunnerDeps;
use super::StrategyInstance;

const OPEN_ROUNDS_KEY: &str = "open_rounds";

/// Serializes in-memory `open_rounds` mutation with SQLite persistence so
/// concurrent round opens/closes can never persist stale snapshots out of order.
static OPEN_ROUNDS_PERSIST_LOCK: Mutex<()> = Mutex::new(());

/// Open trade round tracked per strategy instance for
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
    let raw = match db.get_setting(OPEN_ROUNDS_KEY) {
        Ok(Some(v)) => v,
        Ok(None) => return HashMap::new(),
        Err(e) => {
            tracing::error!("[round_tracker] load_open_rounds db read failed: {e}");
            return HashMap::new();
        }
    };
    match serde_json::from_str(&raw) {
        Ok(map) => map,
        Err(e) => {
            tracing::error!("[round_tracker] load_open_rounds json parse failed: {e}");
            HashMap::new()
        }
    }
}

/// Persist the current `open_rounds` map into SQLite `settings(key="open_rounds")`.
pub fn persist_open_rounds(db: &DataEngine, rounds: &HashMap<String, OpenRound>) {
    if let Ok(raw) = serde_json::to_string(rounds) {
        if let Err(e) = db.set_setting(OPEN_ROUNDS_KEY, &raw) {
            tracing::error!("[round_tracker] persist_open_rounds failed: {e}");
        }
    }
}

/// Atomically mutate `open_rounds` and persist the resulting snapshot to SQLite
/// under `OPEN_ROUNDS_PERSIST_LOCK`, releasing the in-memory `open_rounds` lock
/// before hitting SQLite so readers never block on disk I/O.
pub(crate) fn mutate_and_persist_open_rounds<T>(
    db: &crate::data_engine::DataEngine,
    open_rounds: &Mutex<HashMap<String, OpenRound>>,
    f: impl FnOnce(&mut HashMap<String, OpenRound>) -> T,
) -> T {
    let _persist_guard = OPEN_ROUNDS_PERSIST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (out, snapshot) = {
        let mut rounds = open_rounds.lock().unwrap_or_else(|e| e.into_inner());
        let out = f(&mut rounds);
        let snapshot = rounds.clone();
        (out, snapshot)
    };
    persist_open_rounds(db, &snapshot);
    drop(_persist_guard);
    out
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
    if !qty.is_finite()
        || qty <= 0.0
        || !px_a.is_finite()
        || px_a <= 0.0
        || !px_b.is_finite()
        || px_b <= 0.0
    {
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
    mutate_and_persist_open_rounds(&deps.db, &deps.open_rounds, |rounds| {
        if let Some(existing) = rounds.get_mut(&inst.id) {
            if existing.side_a == side_a && existing.symbol == symbol && existing.qty > 0.0 {
                let new_qty = existing.qty + qty;
                existing.entry_px_a = (existing.entry_px_a * existing.qty + px_a * qty) / new_qty;
                existing.entry_px_b = (existing.entry_px_b * existing.qty + px_b * qty) / new_qty;
                existing.qty = new_qty;
                existing.notional_usd += notional_usd;
                existing.entry_fee_usd += entry_fee_usd;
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
    });
}

/// Which leg(s) actually closed on a round-close event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClosedLeg {
    Both,
    LegA,
    LegB,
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
    record_round_close_inner(
        deps,
        inst,
        closed_qty,
        exit_px_a,
        exit_px_b,
        close_reason,
        now,
        pre_live_a,
        pre_live_b,
        false,
        ClosedLeg::Both,
    );
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_round_close_leg(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    closed_qty: Option<f64>,
    exit_px_a: f64,
    exit_px_b: f64,
    close_reason: &str,
    now: i64,
    pre_live_a: Option<&AccountLive>,
    pre_live_b: Option<&AccountLive>,
    closed_leg: ClosedLeg,
) {
    record_round_close_inner(
        deps,
        inst,
        closed_qty,
        exit_px_a,
        exit_px_b,
        close_reason,
        now,
        pre_live_a,
        pre_live_b,
        false,
        closed_leg,
    );
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_round_close_same_direction(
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
    record_round_close_inner(
        deps,
        inst,
        closed_qty,
        exit_px_a,
        exit_px_b,
        close_reason,
        now,
        pre_live_a,
        pre_live_b,
        true,
        ClosedLeg::Both,
    );
}

#[allow(clippy::too_many_arguments)]
fn record_round_close_inner(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    closed_qty: Option<f64>,
    exit_px_a: f64,
    exit_px_b: f64,
    close_reason: &str,
    now: i64,
    pre_live_a: Option<&AccountLive>,
    pre_live_b: Option<&AccountLive>,
    same_direction: bool,
    closed_leg: ClosedLeg,
) {
    let fee_a = inst.params.effective_fee_a() / 10_000.0;
    let fee_b = inst.params.effective_fee_b() / 10_000.0;
    let leg_weight_for = |entry_px_a: f64, entry_px_b: f64| -> f64 {
        match closed_leg {
            ClosedLeg::Both => 1.0,
            ClosedLeg::LegA | ClosedLeg::LegB => {
                let fa = (entry_px_a * fee_a).max(0.0);
                let fb = (entry_px_b * fee_b).max(0.0);
                let total = fa + fb;
                let w_a = if total.is_finite() && total > 1e-18 {
                    (fa / total).clamp(0.0, 1.0)
                } else {
                    0.5
                };
                if matches!(closed_leg, ClosedLeg::LegA) {
                    w_a
                } else {
                    1.0 - w_a
                }
            }
        }
    };
    let closed_slice: Option<(OpenRound, f64)> =
        mutate_and_persist_open_rounds(&deps.db, &deps.open_rounds, |rounds| {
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
                let leg_w = leg_weight_for(open.entry_px_a, open.entry_px_b);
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
                let entry_fee_booked = if rem > 1e-9 {
                    let fee_deduct = slice.entry_fee_usd * leg_w;
                    open.qty = rem;
                    open.notional_usd = (open.notional_usd - slice.notional_usd).max(0.0);
                    open.entry_fee_usd = (open.entry_fee_usd - fee_deduct).max(0.0);
                    fee_deduct
                } else {
                    let expected_both = open.qty * (open.entry_px_a * fee_a + open.entry_px_b * fee_b);
                    let booked = if expected_both.is_finite() && expected_both > 1e-18 {
                        let base_fee = expected_both.min(open.entry_fee_usd);
                        let carry = (open.entry_fee_usd - base_fee).max(0.0);
                        (base_fee * leg_w + carry).min(open.entry_fee_usd)
                    } else {
                        open.entry_fee_usd * leg_w
                    };
                    rounds.remove(&inst.id);
                    booked
                };
                Some((slice, entry_fee_booked))
            } else {
                None
            }
        });
    let (open, explicit_entry_fee_share) = match closed_slice {
        Some((s, fee_share)) => (s, Some(fee_share)),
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
                .and_then(|l| l.positions.iter().find(|p| p.symbol.eq_ignore_ascii_case(&inst.leg_a.symbol)));
            let pos_b = live_b_ref
                .and_then(|l| l.positions.iter().find(|p| p.symbol.eq_ignore_ascii_case(&inst.leg_b.symbol)));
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
            (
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
                },
                None,
            )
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
    let close_a = matches!(closed_leg, ClosedLeg::Both | ClosedLeg::LegA);
    let close_b = matches!(closed_leg, ClosedLeg::Both | ClosedLeg::LegB);
    let pnl_a = if close_a {
        if open.side_a == "buy" {
            (px_a - open.entry_px_a) * open.qty
        } else {
            (open.entry_px_a - px_a) * open.qty
        }
    } else {
        0.0
    };
    let leg_b_long = if same_direction {
        open.side_a == "buy"
    } else {
        open.side_a != "buy"
    };
    let pnl_b = if close_b {
        if leg_b_long {
            (px_b - open.entry_px_b) * open.qty
        } else {
            (open.entry_px_b - px_b) * open.qty
        }
    } else {
        0.0
    };
    let exit_fee_usd = (if close_a { open.qty * px_a * fee_a } else { 0.0 })
        + (if close_b { open.qty * px_b * fee_b } else { 0.0 });
    let entry_fee_share = explicit_entry_fee_share.unwrap_or_else(|| {
        if close_a && close_b {
            open.entry_fee_usd
        } else if close_a || close_b {
            open.entry_fee_usd * leg_weight_for(open.entry_px_a, open.entry_px_b)
        } else {
            0.0
        }
    });
    let fee_usd = entry_fee_share + exit_fee_usd;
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
    if let Err(e) = deps.db.save_strategy_record(&rec) {
        tracing::error!("[round_tracker] save_strategy_record failed for {}: {e}", inst.id);
        deps.exec.bus.log("error", "策略", format!("[记录落库失败] 策略 {}：{e}", inst.display_tag()));
    }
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

    #[test]
    fn mutate_and_persist_open_rounds_serializes_concurrent_writes() {
        let (db, _dir) = crate::strategy::testkit::temp_db();
        let rounds = std::sync::Arc::new(Mutex::new(HashMap::new()));
        let mut handles = Vec::new();
        for i in 0..6 {
            let db_c = std::sync::Arc::clone(&db);
            let r_c = std::sync::Arc::clone(&rounds);
            handles.push(std::thread::spawn(move || {
                mutate_and_persist_open_rounds(&db_c, &r_c, |m| {
                    m.insert(
                        format!("s-{i}"),
                        OpenRound {
                            opened_at: 1000 + i as i64,
                            symbol: format!("SYM{i}"),
                            exchange_a: "hyperliquid".into(),
                            exchange_b: "entropy".into(),
                            entry_px_a: 100.0,
                            entry_px_b: 100.0,
                            qty: 1.0,
                            side_a: "buy".into(),
                            notional_usd: 100.0,
                            entry_fee_usd: 0.1,
                        },
                    );
                });
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let reloaded = load_open_rounds(&db);
        assert_eq!(reloaded.len(), 6);
        for i in 0..6 {
            assert!(reloaded.contains_key(&format!("s-{i}")));
        }
    }
}


#[cfg(test)]
mod prop_tests {
    use std::collections::HashMap;

    use proptest::prelude::*;

    use super::{fmt_num, load_open_rounds, persist_open_rounds, OpenRound};
    use crate::core::util::now_ms;
    use crate::strategy::testkit;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        #[test]
        fn p_fmt_num_clean_and_accurate(v in -1e8f64..1e8f64) {
            let s = fmt_num(v);
            prop_assert_ne!(s.as_str(), "-0");
            prop_assert!(!s.ends_with('.'));
            if s.contains('.') {
                prop_assert!(!s.ends_with('0'), "trailing zero in {s}");
            }
            let parsed: f64 = s.parse().unwrap();
            prop_assert!((parsed - v).abs() <= 1e-6 + 1e-9);
        }

        #[test]
        fn p7_09_open_rounds_persist_and_reload_roundtrip(
            entries in prop::collection::vec(
                (
                    "[a-z0-9]{4,10}",
                    1_600_000_000_000i64..1_900_000_000_000i64,
                    prop::sample::select(vec!["BTC", "ETH", "SOL"]),
                    100.0f64..100_000.0f64,
                    100.0f64..100_000.0f64,
                    0.001f64..10.0f64,
                    prop::bool::ANY,
                ),
                0..6,
            )
        ) {
            let env = testkit::pair_env(now_ms(), testkit::input());
            let mut map = HashMap::new();
            for (id, opened_at, sym, px_a, px_b, qty, is_buy) in entries {
                map.insert(
                    id,
                    OpenRound {
                        opened_at,
                        symbol: sym.into(),
                        exchange_a: "hyperliquid".into(),
                        exchange_b: "entropy".into(),
                        entry_px_a: px_a,
                        entry_px_b: px_b,
                        qty,
                        side_a: if is_buy { "buy" } else { "sell" }.into(),
                        notional_usd: qty * (px_a + px_b) * 0.5,
                        entry_fee_usd: qty * 0.1,
                    },
                );
            }
            persist_open_rounds(&env.db, &map);
            let reloaded = load_open_rounds(&env.db);
            prop_assert_eq!(reloaded.len(), map.len());
            for (k, orig) in &map {
                let got = reloaded.get(k).expect("missing persisted round key");
                prop_assert_eq!(got.opened_at, orig.opened_at);
                prop_assert_eq!(&got.symbol, &orig.symbol);
                prop_assert_eq!(&got.exchange_a, &orig.exchange_a);
                prop_assert_eq!(&got.exchange_b, &orig.exchange_b);
                prop_assert_eq!(&got.side_a, &orig.side_a);
                prop_assert!((got.entry_px_a - orig.entry_px_a).abs() < 1e-9);
                prop_assert!((got.entry_px_b - orig.entry_px_b).abs() < 1e-9);
                prop_assert!((got.qty - orig.qty).abs() < 1e-9);
                prop_assert!((got.notional_usd - orig.notional_usd).abs() < 1e-7);
                prop_assert!((got.entry_fee_usd - orig.entry_fee_usd).abs() < 1e-9);
            }
        }
    }

    #[test]
    fn closed_leg_single_leg_skips_opposite_pnl_and_exit_fee() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 10.0; // 0.1%
        inst.params.fee_bps_b = 10.0; // 0.1%
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        let mut rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
        rounds.insert(
            inst.id.clone(),
            OpenRound {
                opened_at: 1000,
                symbol: "BTC".to_string(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: 100.0,
                entry_px_b: 100.0,
                qty: 1.0,
                side_a: "buy".to_string(),
                notional_usd: 100.0,
                entry_fee_usd: 0.2,
            },
        );
        drop(rounds);
        super::record_round_close_leg(
            &deps,
            &inst,
            None,
            110.0, // +10 PnL on leg A
            0.0,
            "orphan_flatten",
            2000,
            None,
            None,
            super::ClosedLeg::LegA,
        );
        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 1);
        let r = &recs[0];
        // single-leg entry fee share: 0.2 * 0.5 = 0.10; exit fee on leg A only: 1.0 * 110.0 * 0.001 = 0.11; total = 0.21
        assert!((r.fee_usd - 0.21).abs() < 1e-9, "got fee {}", r.fee_usd);
        // net pnl: +10.0 (leg A) + 0.0 (leg B flat) - 0.21 = 9.79
        assert!((r.net_pnl_usd - 9.79).abs() < 1e-9, "got pnl {}", r.net_pnl_usd);
    }

    #[test]
    fn record_round_close_leg_partial_deducts_half_entry_fee_from_remaining_open_round() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 10.0;
        inst.params.fee_bps_b = 10.0;
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).insert(
            inst.id.clone(),
            OpenRound {
                opened_at: 1000,
                symbol: "BTC".to_string(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: 100.0,
                entry_px_b: 100.0,
                qty: 2.0,
                side_a: "buy".to_string(),
                notional_usd: 200.0,
                entry_fee_usd: 0.4,
            },
        );
        // Close half qty (1.0 of 2.0) on LegA only: slice.entry_fee_usd = 0.2,
        // single-leg close books 0.1, so remaining open_rounds.entry_fee_usd must be 0.4 - 0.1 = 0.3.
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(1.0),
            110.0,
            0.0,
            "orphan_flatten",
            2000,
            None,
            None,
            super::ClosedLeg::LegA,
        );
        let rounds = deps.open_rounds.lock().unwrap();
        let rem = rounds.get(&inst.id).expect("remaining open round");
        assert!((rem.qty - 1.0).abs() < 1e-9);
        assert!(
            (rem.entry_fee_usd - 0.3).abs() < 1e-9,
            "expected remaining entry_fee_usd 0.3, got {}",
            rem.entry_fee_usd
        );
    }

    #[test]
    fn record_round_open_rejects_nan_inputs() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        super::record_round_open(&deps, &env.instance, "buy", f64::NAN, 100.0, 100.0, 1000);
        super::record_round_open(&deps, &env.instance, "buy", 1.0, f64::NAN, 100.0, 1000);
        super::record_round_open(&deps, &env.instance, "buy", 1.0, 100.0, f64::INFINITY, 1000);
        assert!(deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).is_empty());
    }

    #[test]
    fn record_round_close_leg_asymmetric_fees_and_sequential_carry() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        // Asymmetric: Leg A = 0 bps (e.g. Lighter), Leg B = 10 bps (0.1%).
        inst.params.fee_bps_a = 0.0;
        inst.params.fee_bps_b = 10.0;
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).insert(
            inst.id.clone(),
            OpenRound {
                opened_at: 1000,
                symbol: "BTC".to_string(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: 100.0,
                entry_px_b: 100.0,
                qty: 2.0,
                side_a: "buy".to_string(),
                notional_usd: 200.0,
                entry_fee_usd: 0.2, // 0.0 on Leg A + 0.2 on Leg B
            },
        );
        // Partial close Leg A (0 bps): must book 0.0 entry fee & leave full 0.20 in open_rounds.
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(1.0),
            100.0,
            0.0,
            "orphan_flatten",
            2000,
            None,
            None,
            super::ClosedLeg::LegA,
        );
        {
            let rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
            let rem = rounds.get(&inst.id).expect("remaining open round");
            assert!((rem.entry_fee_usd - 0.2).abs() < 1e-9);
        }
        // Final close Leg B (10 bps) removing OpenRound: books full remaining 0.20 entry fee (base 0.10 + carry 0.10) + 0.10 exit fee = 0.30.
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(1.0),
            0.0,
            100.0,
            "orphan_flatten",
            3000,
            None,
            None,
            super::ClosedLeg::LegB,
        );
        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 2);
        let total_fee: f64 = recs.iter().map(|r| r.fee_usd).sum();
        assert!((total_fee - 0.3).abs() < 1e-9, "expected total fee 0.30, got {total_fee}");
    }
}
