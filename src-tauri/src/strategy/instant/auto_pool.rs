//! Strategy 2 (`spread_instant`) Auto-mode live symbol pool scanner.
//! Zero dependency on Strategy 1 (`spread`) or 24h premium recording.

use crate::core::precision::{align_qty_pair, is_flat};
use crate::strategy::guard::{self, find_book, live_of, net_qty, spec_for, BookSnapshot};
use crate::strategy::runtime::{
    self, invalidate_strategy_cache, log_auto_pool_ready, set_status_note, set_status_phase, skip,
    RunnerDeps,
};
use crate::strategy::{update_active_symbol, LegRef, StrategyInstance};

use super::signal::{self, InstantDir, InstantEvalDetail};

pub(crate) struct ResolvedInstantAuto {
    pub inst: StrategyInstance,
    pub precomputed: Option<InstantEvalDetail>,
}

pub(crate) fn resolve_auto(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
) -> Option<ResolvedInstantAuto> {
    if inst.mode != "auto" {
        return Some(ResolvedInstantAuto {
            inst: inst.clone(),
            precomputed: None,
        });
    }

    // Check whether an existing auto-locked symbol still holds a position.
    if inst.active_symbol.is_some()
        && !inst.leg_a.symbol.is_empty()
        && !inst.leg_b.symbol.is_empty()
    {
        let (Some(live_a), Some(live_b)) = (
            live_of(&deps.exec, &inst.leg_a.account_id),
            live_of(&deps.exec, &inst.leg_b.account_id),
        ) else {
            skip(deps, inst, "自动模式：账户快照不可读，保持标的锁定");
            return None;
        };
        if live_a.status != "connected"
            || live_b.status != "connected"
            || live_a.degraded
            || live_b.degraded
            || live_a.ts <= 0
            || live_b.ts <= 0
        {
            skip(deps, inst, "自动模式：账户未就绪或持仓陈旧，保持标的锁定");
            return None;
        }
        let step_a = spec_for(&deps.exec, &inst.leg_a)
            .map(|s| s.step_size)
            .unwrap_or(0.0);
        let step_b = spec_for(&deps.exec, &inst.leg_b)
            .map(|s| s.step_size)
            .unwrap_or(0.0);
        let holding_a = !is_flat(net_qty(&live_a, &inst.leg_a.symbol), step_a);
        let holding_b = !is_flat(net_qty(&live_b, &inst.leg_b.symbol), step_b);
        if holding_a || holding_b {
            let mut locked = inst.clone();
            let auto_lev = runtime::auto_leverage_for_pair(deps, &locked);
            locked.params.leverage_a = auto_lev;
            locked.params.leverage_b = auto_lev;
            set_status_note(
                deps,
                &inst.id,
                locked
                    .active_symbol
                    .as_ref()
                    .map(|s| format!("持仓锁定：{s}")),
            );
            set_status_phase(deps, &inst.id, "holding");
            emit_holding_heartbeat(deps, &locked, now);
            return Some(ResolvedInstantAuto {
                inst: locked,
                precomputed: None,
            });
        }
        let _ = update_active_symbol(&deps.db, &inst.id, None, None, None);
        invalidate_strategy_cache(&deps.db);
    }

    let ranked = deps.exec.catalog.rank_common_symbols_with_max_diff(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        &inst.kind,
        inst.params.effective_max_price_diff_bps(),
    );
    if ranked.is_empty() {
        set_status_note(deps, &inst.id, Some("暂无共同标的".to_string()));
        skip(deps, inst, "自动模式：双边交易所暂无共同标的");
        return None;
    }

    let apply_candidate =
        |base: &StrategyInstance, cand: &crate::market::catalog::CommonSymbolRank| {
            let mut out = base.clone();
            out.active_symbol = Some(cand.base_symbol.clone());
            out.leg_a.symbol = cand.symbol_a.clone();
            out.leg_b.symbol = cand.symbol_b.clone();
            let auto_lev = cand.max_leverage.unwrap_or(1).max(1) as f64;
            out.params.leverage_a = auto_lev;
            out.params.leverage_b = auto_lev;
            out
        };

    // Guard against async `Unresolved` fills escaping the auto lock.
    let live_a_opt = live_of(&deps.exec, &inst.leg_a.account_id);
    let live_b_opt = live_of(&deps.exec, &inst.leg_b.account_id);
    if let (Some(live_a), Some(live_b)) = (&live_a_opt, &live_b_opt) {
        if let Some(existing) = ranked.iter().find(|cand| {
            let step_a = deps
                .exec
                .catalog
                .get_exact(&inst.leg_a.exchange_id, &cand.symbol_a)
                .and_then(|i| i.step_size)
                .unwrap_or(0.0);
            let step_b = deps
                .exec
                .catalog
                .get_exact(&inst.leg_b.exchange_id, &cand.symbol_b)
                .and_then(|i| i.step_size)
                .unwrap_or(0.0);
            !is_flat(net_qty(live_a, &cand.symbol_a), step_a)
                || !is_flat(net_qty(live_b, &cand.symbol_b), step_b)
        }) {
            let locked = apply_candidate(inst, existing);
            let _ = update_active_symbol(
                &deps.db,
                &inst.id,
                locked.active_symbol.clone(),
                Some(locked.leg_a.symbol.clone()),
                Some(locked.leg_b.symbol.clone()),
            );
            invalidate_strategy_cache(&deps.db);
            set_status_note(
                deps,
                &inst.id,
                Some(format!("持仓锁定：{}", existing.base_symbol)),
            );
            set_status_phase(deps, &inst.id, "holding");
            emit_holding_heartbeat(deps, &locked, now);
            return Some(ResolvedInstantAuto {
                inst: locked,
                precomputed: None,
            });
        }
    }

    let claimed = runtime::claimed_account_symbols(deps, &inst.id);
    let pool_limit = inst.params.effective_auto_pool_size();
    let instant_pool: Vec<&crate::market::catalog::CommonSymbolRank> = ranked
        .iter()
        .filter(|cand| {
            !claimed.contains(&(inst.leg_a.account_id.clone(), cand.symbol_a.clone()))
                && !claimed.contains(&(inst.leg_b.account_id.clone(), cand.symbol_b.clone()))
        })
        .take(pool_limit)
        .collect();
    if instant_pool.is_empty() {
        set_status_note(deps, &inst.id, Some("所有共同标的已被占用".to_string()));
        skip(deps, inst, "自动模式：所有共同标的已被其他策略占用");
        return None;
    }
    {
        let owner = format!("strategy:{}", inst.id);
        let mut wanted_keys = Vec::with_capacity(instant_pool.len() * 2);
        for cand in &instant_pool {
            wanted_keys.push((inst.leg_a.exchange_id.clone(), cand.symbol_a.clone()));
            wanted_keys.push((inst.leg_b.exchange_id.clone(), cand.symbol_b.clone()));
        }
        if !wanted_keys.is_empty() {
            deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
        }
    }

    let mut best_instant: Option<(f64, usize, StrategyInstance, InstantEvalDetail)> = None;
    if let Some(ip) = inst.instant_params.as_ref() {
        for (idx, cand) in instant_pool.iter().enumerate() {
            let la = LegRef {
                account_id: inst.leg_a.account_id.clone(),
                exchange_id: inst.leg_a.exchange_id.clone(),
                symbol: cand.symbol_a.clone(),
            };
            let lb = LegRef {
                account_id: inst.leg_b.account_id.clone(),
                exchange_id: inst.leg_b.exchange_id.clone(),
                symbol: cand.symbol_b.clone(),
            };
            let (Some(ba), Some(bb)) = (find_book(&deps.exec, &la), find_book(&deps.exec, &lb))
            else {
                continue;
            };
            if !guard::book_is_fresh(&deps.exec, &la, &ba, now)
                || !guard::book_is_fresh(&deps.exec, &lb, &bb, now)
            {
                continue;
            }
            let (Some(spec_a), Some(spec_b)) = (spec_for(&deps.exec, &la), spec_for(&deps.exec, &lb))
            else {
                continue;
            };
            let candidate_inst = apply_candidate(inst, cand);
            let sa = BookSnapshot::from_order_book_with_ts(
                &ba,
                guard::effective_book_ts(&deps.exec, &la, &ba),
            );
            let sb = BookSnapshot::from_order_book_with_ts(
                &bb,
                guard::effective_book_ts(&deps.exec, &lb, &bb),
            );
            let max_diff = candidate_inst.params.effective_max_price_diff_bps();
            if let (Some(ma), Some(mb)) = (sa.mid(), sb.mid()) {
                if let Some(dev_bps) =
                    crate::market::catalog::MarketCatalog::price_deviation_bps(ma, mb)
                {
                    if dev_bps > max_diff {
                        continue;
                    }
                }
            }
            let ref_px = sa.best_bid().or_else(|| sa.best_ask()).unwrap_or(0.0);
            let eff_lev = candidate_inst
                .params
                .leverage_a
                .min(candidate_inst.params.leverage_b);
            let size_base = if ip.size_base > 0.0 {
                align_qty_pair(ip.size_base, spec_a.step_size, spec_b.step_size)
            } else if ref_px > 0.0
                && eff_lev > 0.0
                && spec_a.step_size > 0.0
                && spec_b.step_size > 0.0
            {
                let raw = candidate_inst.params.margin_per_leg_usd * eff_lev / ref_px;
                align_qty_pair(raw, spec_a.step_size, spec_b.step_size)
            } else {
                0.0
            };
            if size_base <= 0.0 {
                continue;
            }
            let Some(detail) =
                signal::evaluate_with_size_detailed(&sa, &sb, spec_a.tick_size, ip, size_base)
            else {
                continue;
            };
            if let (Some(live_a), Some(live_b)) = (&live_a_opt, &live_b_opt) {
                let maker_margin =
                    size_base * detail.maker_price / candidate_inst.params.leverage_a.max(1.0);
                let hedge_px = if detail.dir == InstantDir::Long {
                    sb.best_bid().unwrap_or(detail.maker_price)
                } else {
                    sb.best_ask().unwrap_or(detail.maker_price)
                };
                let hedge_margin =
                    size_base * hedge_px / candidate_inst.params.leverage_b.max(1.0);
                if let Some(avail_a) = live_a.available_usd {
                    if maker_margin > avail_a {
                        continue;
                    }
                }
                if let Some(avail_b) = live_b.available_usd {
                    if hedge_margin > avail_b {
                        continue;
                    }
                }
            }
            let is_better = match &best_instant {
                None => true,
                Some((b_edge, b_idx, _, _)) => {
                    detail.exec_net_bps > *b_edge + 1e-6
                        || ((detail.exec_net_bps - *b_edge).abs() <= 1e-6 && idx < *b_idx)
                }
            };
            if is_better {
                best_instant = Some((detail.exec_net_bps, idx, candidate_inst, detail));
            }
        }
    }

    if let Some((edge, _, sel, detail)) = best_instant {
        log_auto_pool_ready(deps, inst, &sel, instant_pool.len(), now);
        set_status_note(
            deps,
            &inst.id,
            sel.active_symbol
                .as_ref()
                .map(|sym| format!("自动执行：{sym}（净 {edge:.1}bps）")),
        );
        return Some(ResolvedInstantAuto {
            inst: sel,
            precomputed: Some(detail),
        });
    }

    let sel = apply_candidate(inst, instant_pool[0]);
    log_auto_pool_ready(deps, inst, &sel, instant_pool.len(), now);
    Some(ResolvedInstantAuto {
        inst: sel,
        precomputed: None,
    })
}

fn emit_holding_heartbeat(deps: &RunnerDeps, locked: &StrategyInstance, now: i64) {
    let should_log_hold = {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(locked.id.clone()).or_default();
        let due = entry
            .last_ready_log_ms
            .is_none_or(|t| now.saturating_sub(t) >= 60_000);
        if due {
            entry.last_ready_log_ms = Some(now);
        }
        due
    };
    if should_log_hold {
        let sym_label = locked
            .active_symbol
            .as_deref()
            .unwrap_or(locked.leg_a.symbol.as_str());
        runtime::log(
            deps,
            "info",
            format!(
                "[持仓中] 策略 {} 持仓监控中（锁定 {}，等待平仓条件）",
                locked.display_tag(),
                sym_label,
            ),
        );
    }
}
