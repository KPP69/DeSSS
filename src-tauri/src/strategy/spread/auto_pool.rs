//! Strategy 1 (`spread`) Auto-mode pool recording, 3-gate qualification, and
//! 3-tier deterministic candidate ranking.

use std::collections::HashMap;

use crate::core::precision::is_flat;
use crate::strategy::guard::{self, find_book, live_of, net_qty, spec_for, BookSnapshot};
use crate::strategy::pool::{update_auto_recording_pool_with_quality, AutoPoolCacheEntry};
use crate::strategy::runtime::{
    self, invalidate_strategy_cache, log, log_auto_pool_ready, set_status_note, set_status_phase,
    skip, RunnerDeps,
};
use crate::strategy::{update_active_symbol, LegRef, StrategyInstance};

use super::{premium, signal};

const AUTO_POOL_CACHE_TTL_MS: i64 = 15_000;

pub(crate) struct ResolvedSpreadAuto {
    pub inst: StrategyInstance,
    pub precomputed: Option<Vec<signal::PlaceIntent>>,
}

pub(crate) fn spread_state_key(inst_id: &str, pair_key: &str) -> String {
    format!("{inst_id}|{pair_key}")
}

/// Maintain the permanent full-recording auto-mode pool (cached for 15s to keep
/// hot-path book ticks O(1) — I6), keep all pooled WS streams (plus an optional
/// locked holding pair) subscribed, and sample 1m premium history for every
/// pair with fresh books.
fn sync_auto_spread_pool_and_sample(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    ranked_opt: Option<&[crate::market::catalog::CommonSymbolRank]>,
    extra_pair: Option<(&str, &str)>,
    now: i64,
) -> Vec<crate::market::catalog::CommonSymbolRank> {
    let extra_owned = extra_pair.map(|(a, b)| (a.to_string(), b.to_string()));
    let eff_pool_size = inst.params.effective_auto_pool_size();
    let eff_max_diff_bits = inst.params.effective_max_price_diff_bps().to_bits();
    let cached_hit = {
        let cache = deps
            .auto_pool_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.get(&inst.id).and_then(|e| {
            if now.saturating_sub(e.ts_ms) < AUTO_POOL_CACHE_TTL_MS
                && e.extra_pair == extra_owned
                && e.auto_pool_size == eff_pool_size
                && e.max_price_diff_bps_bits == eff_max_diff_bits
                && !e.top5.is_empty()
            {
                Some(e.top5.clone())
            } else {
                None
            }
        })
    };
    let top5 = if let Some(hit) = cached_hit {
        hit
    } else {
        let owned_ranked;
        let ranked: &[crate::market::catalog::CommonSymbolRank] = match ranked_opt {
            Some(r) => r,
            None => {
                owned_ranked = deps.exec.catalog.rank_common_symbols_with_max_diff(
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                    &inst.kind,
                    inst.params.effective_max_price_diff_bps(),
                );
                &owned_ranked
            }
        };
        if ranked.is_empty() {
            return Vec::new();
        }
        let ranked_by_base: HashMap<&str, _> = ranked
            .iter()
            .map(|c| (c.base_symbol.as_str(), c))
            .collect();
        let ranked_bases: Vec<String> = ranked.iter().map(|c| c.base_symbol.clone()).collect();
        let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
        let pair_keys: Vec<String> = ranked
            .iter()
            .map(|cand| {
                format!(
                    "{}|{}|{}|{}",
                    inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
                )
            })
            .collect();
        premium::hydrate_rings_batch(&deps.db, &pair_keys, 24);
        let mut progress_map: HashMap<String, usize> = HashMap::with_capacity(ranked.len());
        let mut quality_map: HashMap<String, f64> = HashMap::with_capacity(ranked.len());
        let mut ready_metrics: Vec<(String, f64, f64)> = Vec::new();
        for cand in ranked {
            let pk = format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
            );
            let mins = premium::recent_minute_count(&deps.db, &pk, 24);
            progress_map.insert(cand.base_symbol.clone(), mins);
            if mins >= 30 {
                if let Some(prof) = premium::rolling_profile_with_thresholds(
                    &deps.db,
                    &pk,
                    24,
                    30,
                    fees_bps,
                    inst.params.effective_auto_min_upper_bps(),
                    inst.params.effective_auto_min_lower_bps(),
                ) {
                    let space = (prof.upper_bps + prof.lower_bps).max(0.0);
                    ready_metrics.push((cand.base_symbol.clone(), space, prof.min_freq_per_day));
                }
            }
        }
        if !ready_metrics.is_empty() {
            let spaces: Vec<f64> = ready_metrics.iter().map(|(_, s, _)| *s).collect();
            let freqs: Vec<f64> = ready_metrics.iter().map(|(_, _, f)| *f).collect();
            let s_pct = premium::percentile_scores(&spaces);
            let f_pct = premium::percentile_scores(&freqs);
            for (idx, (base, _, _)) in ready_metrics.into_iter().enumerate() {
                quality_map.insert(base, 0.5 * s_pct[idx] + 0.5 * f_pct[idx]);
            }
        }
        let pool_bases = {
            let mut pools = deps.auto_pools.lock().unwrap_or_else(|e| e.into_inner());
            let pool = pools.entry(inst.id.clone()).or_default();
            update_auto_recording_pool_with_quality(
                pool,
                &ranked_bases,
                &progress_map,
                &quality_map,
                inst.params.effective_auto_pool_size(),
            );
            pool.clone()
        };
        let fresh: Vec<crate::market::catalog::CommonSymbolRank> = pool_bases
            .iter()
            .filter_map(|b| ranked_by_base.get(b.as_str()).map(|c| (*c).clone()))
            .collect();
        let owner = format!("strategy:{}", inst.id);
        let mut wanted_keys = Vec::with_capacity(fresh.len() * 2 + 2);
        for cand in &fresh {
            wanted_keys.push((inst.leg_a.exchange_id.clone(), cand.symbol_a.clone()));
            wanted_keys.push((inst.leg_b.exchange_id.clone(), cand.symbol_b.clone()));
        }
        if let Some((sym_a, sym_b)) = extra_pair {
            let ka = (inst.leg_a.exchange_id.clone(), sym_a.to_string());
            let kb = (inst.leg_b.exchange_id.clone(), sym_b.to_string());
            if !wanted_keys.contains(&ka) {
                wanted_keys.push(ka);
            }
            if !wanted_keys.contains(&kb) {
                wanted_keys.push(kb);
            }
        }
        if !wanted_keys.is_empty() {
            deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
        }
        {
            let mut cache = deps
                .auto_pool_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            cache.insert(
                inst.id.clone(),
                AutoPoolCacheEntry {
                    ts_ms: now,
                    extra_pair: extra_owned,
                    auto_pool_size: eff_pool_size,
                    max_price_diff_bps_bits: eff_max_diff_bits,
                    top5: fresh.clone(),
                },
            );
        }
        fresh
    };
    let mut finished_batch = Vec::new();
    {
        let mut rec = deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
        for cand in &top5 {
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
            let pk = premium::pair_key(&la, &lb);
            if let (Some(ba), Some(bb)) = (find_book(&deps.exec, &la), find_book(&deps.exec, &lb)) {
                if guard::book_is_fresh(&deps.exec, &la, &ba, now)
                    && guard::book_is_fresh(&deps.exec, &lb, &bb, now)
                {
                    if let Some(done) = rec.sample_collect_finished(&pk, &ba, &bb, now) {
                        finished_batch.push(done);
                    }
                }
            }
        }
    }
    if !finished_batch.is_empty() {
        let db = deps.db.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                let _ = premium::insert_minutes_batch(&db, &finished_batch);
            });
        } else {
            let _ = premium::insert_minutes_batch(&db, &finished_batch);
        }
    }
    top5
}

/// Offload cold-start SQLite ring hydration off Tokio worker threads before
/// entering synchronous `resolve_auto`. Hot path is 100% RAM-only.
pub(crate) async fn prewarm_auto_rings_async(deps: &RunnerDeps, inst: &StrategyInstance) {
    if inst.mode != "auto" {
        return;
    }
    let ranked = deps.exec.catalog.rank_common_symbols_with_max_diff(
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
        "spread",
        inst.params.effective_max_price_diff_bps(),
    );
    if ranked.is_empty() {
        return;
    }
    let pair_keys: Vec<String> = ranked
        .iter()
        .map(|cand| {
            format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
            )
        })
        .collect();
    let missing = premium::unhydrated_pair_keys(&deps.db, &pair_keys, 24);
    if missing.is_empty() {
        return;
    }
    let db = deps.db.clone();
    let _ = tokio::task::spawn_blocking(move || {
        premium::hydrate_rings_batch(&db, &missing, 24);
    })
    .await;
}

pub(crate) fn resolve_auto(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
) -> Option<ResolvedSpreadAuto> {
    if inst.mode != "auto" {
        // Ensure both manual legs are pinned on public WS streams BEFORE
        // sampling or returning early during warmup/threshold gating;
        // otherwise `engine::check_ready` would never run to pin them!
        if !inst.leg_a.symbol.is_empty() && !inst.leg_b.symbol.is_empty() {
            let owner = format!("strategy:{}", inst.id);
            let mut missing = Vec::new();
            for leg in [&inst.leg_a, &inst.leg_b] {
                let key = (leg.exchange_id.clone(), leg.symbol.clone());
                if !deps.exec.streams.is_wanted(&key) {
                    missing.push(key);
                }
            }
            if !missing.is_empty() {
                deps.exec.streams.ensure_wanted_for(&owner, missing);
            }
            if let (Some(ba), Some(bb)) = (
                find_book(&deps.exec, &inst.leg_a),
                find_book(&deps.exec, &inst.leg_b),
            ) {
                if guard::book_is_fresh(&deps.exec, &inst.leg_a, &ba, now)
                    && guard::book_is_fresh(&deps.exec, &inst.leg_b, &bb, now)
                {
                    let pk = premium::pair_key(&inst.leg_a, &inst.leg_b);
                    let mut rec = deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
                    let _ = rec.sample(&deps.db, &pk, &ba, &bb, now);
                }
            }
        }
        // Unified auto-calibrated manual mode (`upper_bps == 0 || lower_bps == 0`):
        // calibrate midline & p90 bands from 24h history and gate flat entries
        // by per-strategy `auto_min_upper_bps` / `auto_min_lower_bps`.
        if inst.params.upper_bps <= 0.0 || inst.params.lower_bps <= 0.0 {
            let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
            let min_upper_bps = inst.params.effective_auto_min_upper_bps();
            let min_lower_bps = inst.params.effective_auto_min_lower_bps();
            let pk = premium::pair_key(&inst.leg_a, &inst.leg_b);
            let prof_opt = premium::rolling_profile_with_thresholds(
                &deps.db,
                &pk,
                24,
                30,
                fees_bps,
                min_upper_bps,
                min_lower_bps,
            );
            let holding = match (
                live_of(&deps.exec, &inst.leg_a.account_id),
                live_of(&deps.exec, &inst.leg_b.account_id),
            ) {
                (Some(la), Some(lb)) => {
                    let step_a = spec_for(&deps.exec, &inst.leg_a)
                        .map(|s| s.step_size)
                        .unwrap_or(0.0);
                    let step_b = spec_for(&deps.exec, &inst.leg_b)
                        .map(|s| s.step_size)
                        .unwrap_or(0.0);
                    !is_flat(net_qty(&la, &inst.leg_a.symbol), step_a)
                        || !is_flat(net_qty(&lb, &inst.leg_b.symbol), step_b)
                }
                _ => false,
            };
            if holding {
                let mut out = inst.clone();
                if let Some(prof) = prof_opt {
                    out.params.midline_bps = prof.midline_bps;
                    out.params.upper_bps = prof.upper_bps.max(min_upper_bps);
                    out.params.lower_bps = prof.lower_bps.max(min_lower_bps);
                    out.params.min_open_net_bps = 0.0;
                    out.params.close_only = prof.drifting || !prof.qualified;
                } else if let Some((mid, _)) = premium::rolling_midline(&deps.db, &pk, 24, 30) {
                    out.params.midline_bps = mid;
                    out.params.upper_bps = out.params.upper_bps.max(min_upper_bps);
                    out.params.lower_bps = out.params.lower_bps.max(min_lower_bps);
                    out.params.min_open_net_bps = 0.0;
                    out.params.close_only = true;
                } else {
                    out.params.upper_bps = out.params.upper_bps.max(min_upper_bps);
                    out.params.lower_bps = out.params.lower_bps.max(min_lower_bps);
                    out.params.close_only = true;
                }
                set_status_phase(deps, &inst.id, "holding");
                let hold_note = if prof_opt.is_some_and(|p| p.drifting) {
                    format!("持仓止加（漂移）：中 {:.1} bps", out.params.midline_bps)
                } else {
                    format!("持仓监控：中 {:.1} bps", out.params.midline_bps)
                };
                set_status_note(deps, &inst.id, Some(hold_note));
                return Some(ResolvedSpreadAuto {
                    inst: out,
                    precomputed: None,
                });
            }
            let Some(prof) = prof_opt else {
                let mins = premium::recent_minute_count(&deps.db, &pk, 24);
                set_status_phase(deps, &inst.id, "recording");
                set_status_note(deps, &inst.id, Some(format!("预热 {mins}/30m")));
                skip(deps, inst, &format!("预热 {mins}/30m"));
                return None;
            };
            if !prof.qualified {
                set_status_phase(deps, &inst.id, "monitoring");
                if prof.drifting {
                    set_status_note(
                        deps,
                        &inst.id,
                        Some(format!("中枢漂移 {:.1}bps", prof.drift_bps)),
                    );
                    let mid2h_str = prof
                        .midline_2h_bps
                        .map(|m| format!("{m:.1}"))
                        .unwrap_or_else(|| "-".to_string());
                    skip(
                        deps,
                        inst,
                        &format!(
                            "中枢漂移，暂不开新仓（2h 中线 {mid2h_str} / 24h 中线 {:.1} / 偏离 {:.1} bps）",
                            prof.midline_bps, prof.drift_bps
                        ),
                    );
                } else {
                    set_status_note(deps, &inst.id, Some("未达门槛".to_string()));
                    skip(
                        deps,
                        inst,
                        &format!(
                            "未达门槛（测得 上 {:.1}/下 {:.1}，要求上轨 ≥ {:.1} / 下轨 ≥ {:.1} bps）",
                            prof.upper_bps, prof.lower_bps, min_upper_bps, min_lower_bps
                        ),
                    );
                }
                return None;
            }
            let mut out = inst.clone();
            out.params.midline_bps = prof.midline_bps;
            out.params.upper_bps = prof.upper_bps;
            out.params.lower_bps = prof.lower_bps;
            out.params.min_open_net_bps = 0.0;
            set_status_phase(deps, &inst.id, "monitoring");
            set_status_note(
                deps,
                &inst.id,
                Some(format!(
                    "轨 {:.1}/+{:.1}/-{:.1}",
                    prof.midline_bps, prof.upper_bps, prof.lower_bps
                )),
            );
            return Some(ResolvedSpreadAuto {
                inst: out,
                precomputed: None,
            });
        }
        return Some(ResolvedSpreadAuto {
            inst: inst.clone(),
            precomputed: None,
        });
    }
    let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
    // Check whether an existing auto-locked symbol still holds a position.
    // Never treat unreadable / disconnected / degraded / stale accounts as flat!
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
            let _ = sync_auto_spread_pool_and_sample(
                deps,
                &locked,
                None,
                Some((&locked.leg_a.symbol, &locked.leg_b.symbol)),
                now,
            );
            let pk = premium::pair_key(&locked.leg_a, &locked.leg_b);
            let min_upper_bps = locked.params.effective_auto_min_upper_bps();
            let min_lower_bps = locked.params.effective_auto_min_lower_bps();
            let prof_opt = premium::rolling_profile_with_thresholds(
                &deps.db,
                &pk,
                24,
                30,
                fees_bps,
                min_upper_bps,
                min_lower_bps,
            );
            if let Some(prof) = prof_opt {
                locked.params.midline_bps = prof.midline_bps;
                locked.params.upper_bps = prof.upper_bps.max(min_upper_bps);
                locked.params.lower_bps = prof.lower_bps.max(min_lower_bps);
                locked.params.min_open_net_bps = 0.0;
                locked.params.close_only = prof.drifting || !prof.qualified;
            } else if let Some((mid, _)) = premium::rolling_midline(&deps.db, &pk, 24, 30) {
                locked.params.midline_bps = mid;
                locked.params.upper_bps = locked.params.upper_bps.max(min_upper_bps);
                locked.params.lower_bps = locked.params.lower_bps.max(min_lower_bps);
                locked.params.min_open_net_bps = 0.0;
                locked.params.close_only = true;
            } else {
                locked.params.upper_bps = locked.params.upper_bps.max(min_upper_bps);
                locked.params.lower_bps = locked.params.lower_bps.max(min_lower_bps);
                locked.params.close_only = true;
            }
            set_status_note(
                deps,
                &inst.id,
                locked
                    .active_symbol
                    .as_ref()
                    .map(|s| format!("持仓锁定：{s}")),
            );
            set_status_phase(deps, &inst.id, "holding");
            let should_log_hold = {
                let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                let entry = stats.entry(inst.id.clone()).or_default();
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
                log(
                    deps,
                    "info",
                    format!(
                        "[持仓中] 策略 {} 持仓监控中（锁定 {}，等待回归 50% 对侧轨（中线 {:.1} bps））",
                        locked.display_tag(),
                        sym_label,
                        locked.params.midline_bps,
                    ),
                );
            }
            return Some(ResolvedSpreadAuto {
                inst: locked,
                precomputed: None,
            });
        }
        // Confirmed flat on both healthy legs: release lock and clear any stale dust flags.
        crate::strategy::runtime::clear_dust_state(deps, &inst.id);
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

    let apply_candidate = |base: &StrategyInstance,
                           cand: &crate::market::catalog::CommonSymbolRank,
                           profile: Option<premium::RollingProfile>| {
        let mut out = base.clone();
        out.active_symbol = Some(cand.base_symbol.clone());
        out.leg_a.symbol = cand.symbol_a.clone();
        out.leg_b.symbol = cand.symbol_b.clone();
        let min_upper = base.params.effective_auto_min_upper_bps();
        let min_lower = base.params.effective_auto_min_lower_bps();
        if let Some(prof) = profile {
            out.params.midline_bps = prof.midline_bps;
            out.params.upper_bps = prof.upper_bps.max(min_upper);
            out.params.lower_bps = prof.lower_bps.max(min_lower);
            out.params.min_open_net_bps = 0.0;
        } else {
            out.params.upper_bps = out.params.upper_bps.max(min_upper);
            out.params.lower_bps = out.params.lower_bps.max(min_lower);
        }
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
            let pk = format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, existing.symbol_a, inst.leg_b.exchange_id, existing.symbol_b
            );
            let prof = premium::rolling_profile_with_thresholds(
                &deps.db,
                &pk,
                24,
                30,
                fees_bps,
                inst.params.effective_auto_min_upper_bps(),
                inst.params.effective_auto_min_lower_bps(),
            );
            let locked = apply_candidate(inst, existing, prof);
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
            return Some(ResolvedSpreadAuto {
                inst: locked,
                precomputed: None,
            });
        }
    }

    let claimed = runtime::claimed_account_symbols(deps, &inst.id);
    let pool = sync_auto_spread_pool_and_sample(deps, inst, Some(&ranked), None, now);
    if pool.is_empty() {
        return None;
    }

    // Flat-mode opening gate: check 429 pause, margin pause, and 60s order
    // budget before probing candidates so paused venues don't wipe `persist_sec`
    // arming timers or waste CPU scanning the pool.
    {
        let mut guard = deps.spread_guard.lock().unwrap_or_else(|e| e.into_inner());
        for leg in [&inst.leg_a, &inst.leg_b] {
            if let Some(rem_ms) = guard.rate_limit_remaining_ms(&leg.exchange_id, now) {
                let rem_s = (rem_ms as f64 / 1000.0).ceil() as i64;
                skip(
                    deps,
                    inst,
                    &format!("{} 触发 429 限流，暂停中（剩余 {rem_s} 秒）", crate::core::util::exchange_label(&leg.exchange_id)),
                );
                return None;
            }
            if let Some(rem_ms) = guard.margin_pause_remaining_ms(&leg.account_id, now) {
                let rem_s = (rem_ms as f64 / 1000.0).ceil() as i64;
                skip(
                    deps,
                    inst,
                    &format!("{} 保证金不足暂停开仓（剩余 {rem_s} 秒）", crate::core::util::exchange_label(&leg.exchange_id)),
                );
                return None;
            }
            let (used, limit) = guard.budget_usage(&leg.exchange_id, now);
            if used >= limit {
                skip(
                    deps,
                    inst,
                    &format!(
                        "{} 60 秒下单预算已满（{used}/{limit}），暂缓开仓",
                        crate::core::util::exchange_label(&leg.exchange_id)
                    ),
                );
                return None;
            }
        }
    }

    let max_diff = inst.params.effective_max_price_diff_bps();
    let min_upper = inst.params.effective_auto_min_upper_bps();
    let min_lower = inst.params.effective_auto_min_lower_bps();

    // Step 1: Collect all ready (>= 30m) candidates across the pool first, then
    // rank the whole pool by 50% space percentile + 50% bidirectional freq percentile.
    struct ReadyCand<'a> {
        cand: &'a crate::market::catalog::CommonSymbolRank,
        la: LegRef,
        lb: LegRef,
        pk: String,
        prof: premium::RollingProfile,
        total_score: f64,
    }
    let mut ready_list: Vec<ReadyCand<'_>> = Vec::with_capacity(pool.len());
    for cand in &pool {
        if claimed.contains(&(inst.leg_a.account_id.clone(), cand.symbol_a.clone()))
            || claimed.contains(&(inst.leg_b.account_id.clone(), cand.symbol_b.clone()))
        {
            continue;
        }
        let cooled_down = deps
            .spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .symbol_cooldown_remaining_ms(&inst.id, &cand.base_symbol, now)
            .is_some();
        if cooled_down {
            continue;
        }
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
        let pk = premium::pair_key(&la, &lb);
        let Some(prof) = premium::rolling_profile_with_thresholds(
            &deps.db,
            &pk,
            24,
            30,
            fees_bps,
            min_upper,
            min_lower,
        ) else {
            continue;
        };
        ready_list.push(ReadyCand {
            cand,
            la,
            lb,
            pk,
            prof,
            total_score: 0.0,
        });
    }
    let ready_count = ready_list.len();
    let rank_inputs: Vec<(f64, f64, &str)> = ready_list
        .iter()
        .map(|r| {
            (
                r.prof.upper_bps + r.prof.lower_bps,
                r.prof.min_freq_per_day,
                r.cand.base_symbol.as_str(),
            )
        })
        .collect();
    let ranked_scores = premium::rank_pool_scores(&rank_inputs);
    for &(idx, _, _, tot) in &ranked_scores {
        ready_list[idx].total_score = tot;
    }
    let mut ranked_ready = Vec::with_capacity(ready_list.len());
    let mut slots: Vec<Option<ReadyCand>> = ready_list.into_iter().map(Some).collect();
    for (idx, _, _, _) in ranked_scores {
        if let Some(item) = slots[idx].take() {
            ranked_ready.push(item);
        }
    }
    let ready_list = ranked_ready;

    // Step 2: Walk the ranked pool top-to-bottom matching `upper >= min_upper && lower >= min_lower`.
    let mut best_idle: Option<StrategyInstance> = None;

    for item in ready_list {
        if !item.prof.qualified {
            continue;
        }
        let candidate_inst = apply_candidate(inst, item.cand, Some(item.prof));

        let (Some(ba), Some(bb)) = (
            find_book(&deps.exec, &item.la),
            find_book(&deps.exec, &item.lb),
        ) else {
            continue;
        };
        if !guard::book_is_fresh(&deps.exec, &item.la, &ba, now)
            || !guard::book_is_fresh(&deps.exec, &item.lb, &bb, now)
        {
            continue;
        }
        if let Some(last_ts) = deps
            .spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_send_book_ts(&inst.id, &item.pk)
        {
            if ba.ts <= last_ts || bb.ts <= last_ts {
                continue;
            }
        }
        let (Some(spec_a), Some(spec_b)) = (
            spec_for(&deps.exec, &item.la),
            spec_for(&deps.exec, &item.lb),
        ) else {
            continue;
        };
        let sa = BookSnapshot::from_order_book_with_ts(
            &ba,
            guard::effective_book_ts(&deps.exec, &item.la, &ba),
        );
        let sb = BookSnapshot::from_order_book_with_ts(
            &bb,
            guard::effective_book_ts(&deps.exec, &item.lb, &bb),
        );
        if let (Some(ma), Some(mb)) = (sa.mid(), sb.mid()) {
            if let Some(dev_bps) = crate::market::catalog::MarketCatalog::price_deviation_bps(ma, mb)
            {
                if dev_bps > max_diff {
                    continue;
                }
            }
        }
        if best_idle.is_none() {
            best_idle = Some(candidate_inst.clone());
        }

        let skey = spread_state_key(&inst.id, &item.pk);
        let mut st_probe = {
            let states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.get(&skey).cloned().unwrap_or_default()
        };
        let Some(detail) = signal::evaluate_detailed(
            &sa,
            &sb,
            &spec_a,
            &spec_b,
            &candidate_inst.params,
            &mut st_probe,
            0.0,
            now,
        ) else {
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.insert(skey, st_probe);
            continue;
        };
        if let (Some(live_a), Some(live_b)) = (&live_a_opt, &live_b_opt) {
            let ia = &detail.intents[0];
            let ib = &detail.intents[1];
            let margin_a = ia.quantity * ia.price / candidate_inst.params.leverage_a.max(1.0);
            let margin_b = ib.quantity * ib.price / candidate_inst.params.leverage_b.max(1.0);
            if let Some(avail_a) = live_a.available_usd {
                if margin_a > avail_a {
                    continue;
                }
            }
            if let Some(avail_b) = live_b.available_usd {
                if margin_b > avail_b {
                    continue;
                }
            }
        }
        {
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.insert(skey, st_probe);
        }
        log_auto_pool_ready(deps, inst, &candidate_inst, pool.len(), now);
        set_status_note(
            deps,
            &inst.id,
            candidate_inst.active_symbol.as_ref().map(|sym| {
                format!(
                    "自动执行：{sym}（净 {:.1}bps | 轨 {:.1}/+{:.1}/-{:.1} | 综合 {:.1}分）",
                    detail.exec_net_bps,
                    item.prof.midline_bps,
                    item.prof.upper_bps,
                    item.prof.lower_bps,
                    item.total_score
                )
            }),
        );
        return Some(ResolvedSpreadAuto {
            inst: candidate_inst,
            precomputed: Some(detail.intents),
        });
    }

    if let Some(sel) = best_idle {
        log_auto_pool_ready(deps, inst, &sel, pool.len(), now);
        return Some(ResolvedSpreadAuto {
            inst: sel,
            precomputed: None,
        });
    }

    if ready_count > 0 {
        let note = format!("监控中（{ready_count} 个已录，0 个达标）");
        let should_log = {
            let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
            let entry = stats.entry(inst.id.clone()).or_default();
            entry.status_phase = Some("monitoring".to_string());
            entry.status_note = Some(note);
            if entry
                .last_ready_log_ms
                .is_none_or(|ts| now.saturating_sub(ts) >= 60_000)
            {
                entry.last_ready_log_ms = Some(now);
                true
            } else {
                false
            }
        };
        if should_log {
            log(
                deps,
                "info",
                format!(
                    "[监控中] 策略 {} 实时监控中（{} 个已录，0 个达标）",
                    inst.display_tag(),
                    ready_count
                ),
            );
        }
        return None;
    }

    let (best_sym, best_mins) = pool
        .iter()
        .enumerate()
        .map(|(idx, cand)| {
            let pk = format!(
                "{}|{}|{}|{}",
                inst.leg_a.exchange_id, cand.symbol_a, inst.leg_b.exchange_id, cand.symbol_b
            );
            (
                idx,
                cand.base_symbol.as_str(),
                premium::recent_minute_count(&deps.db, &pk, 24),
            )
        })
        .max_by(|(idx_a, _, mins_a), (idx_b, _, mins_b)| {
            mins_a.cmp(mins_b).then_with(|| idx_b.cmp(idx_a))
        })
        .map(|(_, sym, mins)| (sym, mins))
        .unwrap_or((pool[0].base_symbol.as_str(), 0));
    let _ = best_sym;
    let note = format!("预热 {best_mins}/30m");
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.status_phase = Some("recording".to_string());
        entry.status_note = Some(note.clone());
    }
    skip(deps, inst, &note);
    None
}
