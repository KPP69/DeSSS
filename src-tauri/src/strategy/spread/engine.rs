//! Independent pre-trade readiness & execution engine for Strategy 1
//! (`spread` — mean reversion).

use rust_decimal::prelude::ToPrimitive;

use crate::core::error::{classify_order_error, OrderErrorKind};
use crate::core::precision::{align_down, is_flat, to_decimal};
use crate::execution::{self, ExecDeps, PlaceIntent as ExecIntent};
use crate::strategy::guard::{
    self, book_is_fresh, find_book, fresh_unresolved, has_inflight_order, live_of, net_qty,
    spec_for, BookSnapshot, ReadyContext, ReadyResult,
};
#[cfg(test)]
pub(crate) use crate::strategy::rescue::close_rescue_amounts;
use crate::strategy::rescue::{self, ExposureAnomaly, PairSettlementPlan};
use crate::strategy::round_tracker::{fmt_num, record_round_close, record_round_open};
use crate::strategy::runtime::{
    clear_skip, invalidate_strategy_cache, log,
    record_strategy_outcome, set_status_note, set_status_phase, skip,
    top_up_isolated_legs_after_open, RunnerDeps,
};
use crate::strategy::{update_active_symbol, LegRef, StrategyInstance};

use super::auto_pool::spread_state_key;
use super::{premium, rate_guard, rescue_policy, signal};

/// Strategy 1 (`spread`) independent readiness check.
pub fn check_ready(
    exec: &ExecDeps,
    inst: &StrategyInstance,
    now: i64,
    last_trade_ts: Option<i64>,
) -> ReadyResult {
    let owner = format!("strategy:{}", inst.id);
    let book_a_opt = find_book(exec, &inst.leg_a);
    let book_b_opt = find_book(exec, &inst.leg_b);
    let mut missing = Vec::new();
    if book_a_opt
        .as_ref()
        .map(|b| book_is_fresh(exec, &inst.leg_a, b, now))
        != Some(true)
    {
        missing.push((inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone()));
    }
    if book_b_opt
        .as_ref()
        .map(|b| book_is_fresh(exec, &inst.leg_b, b, now))
        != Some(true)
    {
        missing.push((inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone()));
    }
    if !missing.is_empty() {
        exec.streams.ensure_wanted_for(&owner, missing);
    }
    let Some(book_a) = book_a_opt else { return ReadyResult::Skip("A 腿盘口尚未就绪".to_string()); };
    let Some(book_b) = book_b_opt else { return ReadyResult::Skip("B 腿盘口尚未就绪".to_string()); };
    if !book_is_fresh(exec, &inst.leg_a, &book_a, now) { return ReadyResult::Skip("A 腿盘口陈旧".to_string()); }
    if !book_is_fresh(exec, &inst.leg_b, &book_b, now) { return ReadyResult::Skip("B 腿盘口陈旧".to_string()); }
    if inst.record_only {
        return ReadyResult::RecordOnly { book_a, book_b };
    }
    let Some(live_a) = live_of(exec, &inst.leg_a.account_id) else { return ReadyResult::Skip("无法获取 A 腿可用保证金，请确认账户已连接".to_string()); };
    let Some(live_b) = live_of(exec, &inst.leg_b.account_id) else { return ReadyResult::Skip("无法获取 B 腿可用保证金，请确认账户已连接".to_string()); };
    for (tag, live) in [("A", &live_a), ("B", &live_b)] {
        if live.status != "connected" { return ReadyResult::Skip(format!("{tag} 腿账户状态 {}", live.status)); }
        if live.degraded { return ReadyResult::Skip(format!("{tag} 腿账户数据降级，不开新仓")); }
        if live.ts <= 0 { return ReadyResult::Skip(format!("{tag} 腿等待首次权威持仓同步")); }
    }
    let Some(spec_a) = spec_for(exec, &inst.leg_a) else { return ReadyResult::Skip("A 腿标的不在目录中".to_string()); };
    let Some(spec_b) = spec_for(exec, &inst.leg_b) else { return ReadyResult::Skip("B 腿标的不在目录中".to_string()); };

    if has_inflight_order(exec, &inst.id) {
        return ReadyResult::Skip("有在途策略单，等待成交或撤销".to_string());
    }
    if let Some((cloid, age)) = fresh_unresolved(exec, &inst.id, now) {
        return ReadyResult::Skip(format!("等待未确认订单 {cloid}（已 {age} 秒）"));
    }
    if let Some(ts) = last_trade_ts {
        if book_a.ts <= ts || book_b.ts <= ts {
            return ReadyResult::Skip("等待发单后的新盘口帧".to_string());
        }
    }

    ReadyResult::Ready(Box::new(ReadyContext {
        book_a,
        book_b,
        live_a,
        live_b,
        spec_a,
        spec_b,
    }))
}

fn record_miss_strike(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    symbol_key: &str,
    now: i64,
) {
    let triggered_ms = deps
        .spread_guard
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .record_miss_or_rescue(&inst.id, symbol_key, inst.params.cooldown_sec, now);
    if let Some(ms) = triggered_ms {
        log(
            deps,
            "warn",
            format!(
                "[冷却] 策略 {} 标的 {} 连续 {} 次未成交/敞口补平，自动冷却 {:.0} 秒",
                inst.display_tag(),
                symbol_key,
                rate_guard::COOLDOWN_STRIKE_THRESHOLD,
                ms as f64 / 1000.0
            ),
        );
    }
}

fn to_exec_intent(
    leg: &LegRef,
    intent: &signal::PlaceIntent,
    origin: &str,
    reduce_only: bool,
) -> ExecIntent {
    ExecIntent {
        account_id: leg.account_id.clone(),
        symbol: leg.symbol.clone(),
        side: intent.side.clone(),
        order_type: intent.order_type.clone(),
        quantity: intent.quantity,
        price: intent.price,
        reduce_only,
        trigger_px: None,
        tpsl: None,
        is_market: None,
        trigger_is_market: None,
        origin: origin.to_string(),
        client_order_id: None,
        trigger_slippage_bps: None,
    }
}

/// Exact multiplicative net spread edge in bps (matches `signal.rs`).
/// - `side_a == "sell"`: `((px_a * (1 - fee_a)) / (px_b * (1 + fee_b)) - 1) * 10_000 - midline_bps`
/// - `side_a == "buy"`:  `((px_b * (1 - fee_b)) / (px_a * (1 + fee_a)) - 1) * 10_000 + midline_bps`
fn net_edge_bps(
    side_a: &str,
    px_a: f64,
    px_b: f64,
    fee_a_bps: f64,
    fee_b_bps: f64,
    midline_bps: f64,
) -> Option<f64> {
    if !(px_a > 0.0 && px_b > 0.0 && px_a.is_finite() && px_b.is_finite()) {
        return None;
    }
    let fa = fee_a_bps.max(0.0) / 10_000.0;
    let fb = fee_b_bps.max(0.0) / 10_000.0;
    let edge = if side_a == "sell" {
        ((px_a * (1.0 - fa)) / (px_b * (1.0 + fb)) - 1.0) * 10_000.0 - midline_bps
    } else {
        ((px_b * (1.0 - fb)) / (px_a * (1.0 + fa)) - 1.0) * 10_000.0
            - signal::reciprocal_midline_bps(midline_bps)
    };
    edge.is_finite().then_some(edge)
}

/// Returns `true` when the two legs are in a single-leg or same-direction
/// exposure anomaly that must block strategy signal evaluation and order
/// placement (leaving `rescue` to settle the exposure).
fn has_blocking_exposure_anomaly(net_a: f64, step_a: f64, net_b: f64, step_b: f64) -> bool {
    matches!(
        rescue::detect_anomaly(net_a, step_a, net_b, step_b),
        Some(
            ExposureAnomaly::AZeroBOpen
                | ExposureAnomaly::BZeroAOpen
                | ExposureAnomaly::SameDirection
        )
    )
}

pub(crate) async fn execute(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
    precomputed_intents: Option<Vec<signal::PlaceIntent>>,
) {
    let pair_key = premium::pair_key(&inst.leg_a, &inst.leg_b);
    let last_trade_ts = deps
        .spread_guard
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .last_send_book_ts(&inst.id, &pair_key);
    let symbol_key = inst
        .active_symbol
        .as_deref()
        .unwrap_or(inst.leg_a.symbol.as_str())
        .to_string();
    let ReadyContext {
        book_a,
        book_b,
        live_a,
        live_b,
        spec_a,
        spec_b,
    } = match check_ready(&deps.exec, inst, now, last_trade_ts) {
        ReadyResult::Skip(reason) => return skip(deps, inst, &reason),
        ReadyResult::RecordOnly { book_a, book_b } => {
            let pair_key = premium::pair_key(&inst.leg_a, &inst.leg_b);
            premium::sample_nonblocking(&deps.recorder, &deps.db, &pair_key, &book_a, &book_b, now);
            return;
        }
        ReadyResult::Ready(ctx) => *ctx,
    };
    let net = net_qty(&live_a, &inst.leg_a.symbol);
    let net_b = net_qty(&live_b, &inst.leg_b.symbol);
    if is_flat(net, spec_a.step_size) && is_flat(net_b, spec_b.step_size) {
        if let Some(rem_ms) = deps
            .spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .symbol_cooldown_remaining_ms(&inst.id, &symbol_key, now)
        {
            let rem_s = (rem_ms as f64 / 1000.0).ceil() as i64;
            return skip(
                deps,
                inst,
                &format!(
                    "连续 {} 次未成交/敞口补平，策略冷却中（剩余 {rem_s} 秒）",
                    rate_guard::COOLDOWN_STRIKE_THRESHOLD
                ),
            );
        }
    }
    let snap_a = BookSnapshot::from_order_book_with_ts(
        &book_a,
        guard::effective_book_ts(&deps.exec, &inst.leg_a, &book_a),
    );
    let snap_b = BookSnapshot::from_order_book_with_ts(
        &book_b,
        guard::effective_book_ts(&deps.exec, &inst.leg_b, &book_b),
    );
    if let (Some(ma), Some(mb)) = (snap_a.mid(), snap_b.mid()) {
        if let Some(dev_bps) = crate::market::catalog::MarketCatalog::price_deviation_bps(ma, mb) {
            let max_diff = inst.params.effective_max_price_diff_bps();
            if dev_bps > max_diff && net.abs() < spec_a.step_size {
                return skip(
                    deps,
                    inst,
                    &format!(
                        "双边价差异常（{dev_bps:.1} bps > 上限 {max_diff:.0} bps，A={} / B={}），拒绝开仓",
                        fmt_num(ma),
                        fmt_num(mb)
                    ),
                );
            }
        }
    }
    if has_blocking_exposure_anomaly(net, spec_a.step_size, net_b, spec_b.step_size) {
        return skip(deps, inst, "持仓处于单边或同向异常态，阻断策略发单");
    }
    clear_skip(deps, inst);
    let intents = if let Some(pre) = precomputed_intents {
        Some(pre)
    } else {
        let skey = spread_state_key(&inst.id, &premium::pair_key(&inst.leg_a, &inst.leg_b));
        let mut state = {
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.remove(&skey).unwrap_or_default()
        };
        let out = signal::evaluate(
            &snap_a,
            &snap_b,
            &spec_a,
            &spec_b,
            &inst.params,
            &mut state,
            net,
            now,
        );
        {
            let mut states = deps.states.lock().unwrap_or_else(|e| e.into_inner());
            states.insert(skey, state);
        }
        out
    };
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        let entry = stats.entry(inst.id.clone()).or_default();
        entry.last_eval_ms = Some(now);
    }
    let Some(intents) = intents else {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = stats.get_mut(&inst.id) {
            entry.last_error = None;
        }
        return;
    };
    let origin = format!("strategy:{}", inst.id);
    let mut ia = intents[0].clone();
    let mut ib = intents[1].clone();
    let is_closing = !is_flat(net, spec_a.step_size)
        && ((net > 0.0 && ia.side == "sell") || (net < 0.0 && ia.side == "buy"));
    // On full close of opposite-direction legs, close each leg's exact actual
    // position aligned to its own step so any Step 3 holding-period dust
    // imbalance clears cleanly in one round with zero extra fees.
    let full_close_lcm = signal::align_qty(net.abs(), spec_a.step_size, spec_b.step_size);
    let is_full_close_intent = is_closing
        && ((full_close_lcm > 0.0 && ia.quantity >= full_close_lcm - 1e-12)
            || ia.quantity >= net.abs() - 0.5 * spec_a.step_size);
    if is_full_close_intent && net * net_b < 0.0 {
        let adj_a = align_down(to_decimal(net.abs()), to_decimal(spec_a.step_size))
            .to_f64()
            .unwrap_or(0.0);
        let adj_b = align_down(to_decimal(net_b.abs()), to_decimal(spec_b.step_size))
            .to_f64()
            .unwrap_or(0.0);
        if adj_a > 0.0 && adj_b > 0.0 {
            let prot = inst.params.effective_leg_slippage_bps() / 10_000.0;
            let (levels_a, levels_b) = if ia.side == "sell" {
                (&snap_a.bids, &snap_b.asks)
            } else {
                (&snap_a.asks, &snap_b.bids)
            };
            if let Some(lim_a) = signal::marginal_px_for_qty(levels_a, adj_a) {
                ia.price = if ia.side == "sell" {
                    lim_a * (1.0 - prot)
                } else {
                    lim_a * (1.0 + prot)
                };
            }
            if let Some(lim_b) = signal::marginal_px_for_qty(levels_b, adj_b) {
                ib.price = if ib.side == "sell" {
                    lim_b * (1.0 - prot)
                } else {
                    lim_b * (1.0 + prot)
                };
            }
            ia.quantity = adj_a;
            ib.quantity = adj_b;
        }
    }
    let (ia, ib) = (&ia, &ib);
    if !is_closing {
        let mut guard = deps.spread_guard.lock().unwrap_or_else(|e| e.into_inner());
        let ceil_s = |ms: i64| (ms as f64 / 1000.0).ceil() as i64;
        if let Some(rem_ms) = guard.symbol_cooldown_remaining_ms(&inst.id, &symbol_key, now) {
            return skip(deps, inst, &format!("连续 {} 次未成交/敞口补平，策略冷却中（剩余 {} 秒）", rate_guard::COOLDOWN_STRIKE_THRESHOLD, ceil_s(rem_ms)));
        }
        for leg in [&inst.leg_a, &inst.leg_b] {
            let ex_label = crate::core::util::exchange_label(&leg.exchange_id);
            if let Some(rem_ms) = guard.rate_limit_remaining_ms(&leg.exchange_id, now) {
                return skip(deps, inst, &format!("{ex_label} 触发 429 限流，暂停中（剩余 {} 秒）", ceil_s(rem_ms)));
            }
            if let Some(rem_ms) = guard.margin_pause_remaining_ms(&leg.account_id, now) {
                return skip(deps, inst, &format!("{ex_label} 保证金不足暂停开仓（剩余 {} 秒）", ceil_s(rem_ms)));
            }
            let (used, limit) = guard.budget_usage(&leg.exchange_id, now);
            if used >= limit {
                return skip(deps, inst, &format!("{ex_label} 60 秒下单预算已满（{used}/{limit}），暂缓开仓"));
            }
        }
    }
    let _margin_guard = if !is_closing {
        if inst.params.leverage_a <= 0.0 || inst.params.leverage_b <= 0.0 {
            return skip(deps, inst, "杠杆配置无效");
        }
        let margin_a = ia.quantity * ia.price / inst.params.leverage_a;
        let margin_b = ib.quantity * ib.price / inst.params.leverage_b;
        let Some(avail_a) = live_a.available_usd else {
            return skip(deps, inst, "无法获取 A 腿可用保证金，请确认账户已连接");
        };
        let Some(avail_b) = live_b.available_usd else {
            return skip(deps, inst, "无法获取 B 腿可用保证金，请确认账户已连接");
        };
        match deps.margin_res.try_reserve_pair(
            &inst.leg_a.account_id,
            margin_a,
            avail_a,
            &inst.leg_b.account_id,
            margin_b,
            avail_b,
        ) {
            Ok(guard) => Some(guard),
            Err(reason) => return skip(deps, inst, &reason),
        }
    } else {
        None
    };
    clear_skip(deps, inst);
    let dir_label = if ia.side == "sell" {
        "卖A买B"
    } else {
        "买A卖B"
    };
    if !is_closing {
        tokio::join!(
            execution::ensure_leverage(
                &deps.exec,
                &inst.leg_a.account_id,
                &inst.leg_a.symbol,
                inst.params.leverage_a.round().max(1.0) as u32,
            ),
            execution::ensure_leverage(
                &deps.exec,
                &inst.leg_b.account_id,
                &inst.leg_b.symbol,
                inst.params.leverage_b.round().max(1.0) as u32,
            ),
        );
    }
    {
        let mut guard = deps.spread_guard.lock().unwrap_or_else(|e| e.into_inner());
        guard.record_send(&inst.leg_a.exchange_id, now);
        guard.record_send(&inst.leg_b.exchange_id, now);
    }
    let (levels_a, levels_b) = if ia.side == "sell" {
        (&snap_a.bids, &snap_b.asks)
    } else {
        (&snap_a.asks, &snap_b.bids)
    };
    let fee_a_bps = inst.params.effective_fee_a();
    let fee_b_bps = inst.params.effective_fee_b();
    let expected_net_bps = signal::vwap_for_qty(levels_a, ia.quantity)
        .zip(signal::vwap_for_qty(levels_b, ib.quantity))
        .and_then(|(va, vb)| {
            net_edge_bps(
                &ia.side,
                va,
                vb,
                fee_a_bps,
                fee_b_bps,
                inst.params.midline_bps,
            )
        });
    let (ra, rb) = tokio::join!(
        execution::place_order(&deps.exec, to_exec_intent(&inst.leg_a, ia, &origin, is_closing)),
        execution::place_order(&deps.exec, to_exec_intent(&inst.leg_b, ib, &origin, is_closing)),
    );
    // Reference behavior: refresh per-pair last_send_book_ts when at least one
    // leg reached a terminal state (Filled / Canceled / Expired / Failed),
    // including zero-fill IOC cancels, so the same book frame never fires twice.
    // Non-terminal (Open/Unresolved) orders are already gated by inflight checks.
    if ra.as_ref().is_ok_and(|i| i.status.is_terminal())
        || rb.as_ref().is_ok_and(|i| i.status.is_terminal())
    {
        deps.spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record_send_book_ts(&inst.id, &pair_key, book_a.ts.max(book_b.ts));
    }
    let mut had_transient_pause = false;
    let mut had_hard_err = false;
    for (leg, r) in [(&inst.leg_a, &ra), (&inst.leg_b, &rb)] {
        match r {
            Ok(_) => {}
            Err(e) => match classify_order_error(e) {
                OrderErrorKind::RateLimited => {
                    had_transient_pause = true;
                    deps.spread_guard
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .pause_rate_limit(&leg.exchange_id, now);
                    log(
                        deps,
                        "warn",
                        format!("策略 {} [{}] 触发 429 限流，暂停 10 秒（不计入连续失败）：{e}", inst.display_tag(), leg.exchange_id),
                    );
                }
                OrderErrorKind::InsufficientMargin => {
                    had_transient_pause = true;
                    deps.spread_guard
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .pause_margin(&leg.account_id, now);
                    log(
                        deps,
                        "warn",
                        format!("策略 {} [{}] 保证金不足，暂停开仓 10 秒（不计入连续失败）：{e}", inst.display_tag(), leg.exchange_id),
                    );
                }
                OrderErrorKind::MinNotional | OrderErrorKind::SymbolRestricted
                    if inst.mode == "auto" && inst.params.cooldown_sec.is_finite() && inst.params.cooldown_sec > 0.0 =>
                {
                    let cd_ms = (inst.params.cooldown_sec * 1000.0).round() as i64;
                    if cd_ms > 0 {
                        had_transient_pause = true;
                        deps.spread_guard
                            .lock()
                            .unwrap_or_else(|err| err.into_inner())
                            .pause_symbol(&inst.id, &symbol_key, cd_ms, now);
                        log(
                            deps,
                            "warn",
                            format!(
                                "策略 {} [{}] 标的 {} 触发交易所单标的限制，冷却该标的 {} 秒（不计入策略连续失败）：{e}",
                                inst.display_tag(), leg.exchange_id, symbol_key, fmt_num(inst.params.cooldown_sec),
                            ),
                        );
                    } else {
                        had_hard_err = true;
                    }
                }
                _ => had_hard_err = true,
            },
        }
    }
    let fill_a = ra.as_ref().map(|i| i.filled_quantity.max(0.0)).unwrap_or(0.0);
    let fill_b = rb.as_ref().map(|i| i.filled_quantity.max(0.0)).unwrap_or(0.0);
    if let (Err(ea), Err(eb)) = (&ra, &rb) {
        let err_msg = format!("下单失败：A {ea} / B {eb}");
        {
            let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
            let entry = stats.entry(inst.id.clone()).or_default();
            entry.last_error = Some(err_msg.clone());
        }
        log(deps, "error", format!("策略 {} {err_msg}", inst.display_tag()));
        if had_hard_err {
            record_strategy_outcome(deps, inst, false, &err_msg);
        }
        return;
    }
    let single_leg_err: Option<String> = if ra.is_err() || rb.is_err() {
        let ea = ra.as_ref().err().map(|s| s.as_str()).unwrap_or("正常");
        let eb = rb.as_ref().err().map(|s| s.as_str()).unwrap_or("正常");
        Some(format!("单腿下单失败：A={ea} / B={eb}"))
    } else {
        None
    };
    if inst.mode == "auto" && (fill_a > 0.0 || fill_b > 0.0) {
        let _ = update_active_symbol(
            &deps.db,
            &inst.id,
            inst.active_symbol.clone(),
            Some(inst.leg_a.symbol.clone()),
            Some(inst.leg_b.symbol.clone()),
        );
        invalidate_strategy_cache(&deps.db);
    }
    let (prem_sell, prem_buy) = signal::premiums(&snap_a, &snap_b);
    let prem = if ia.side == "sell" {
        prem_sell
    } else {
        prem_buy
    }
    .unwrap_or(0.0);
    set_status_phase(deps, &inst.id, "trading");
    let fmt_oid = |r: &Result<crate::core::types::OrderInfo, String>| {
        r.as_ref()
            .map(|i| crate::core::util::short_id(if !i.order_id.is_empty() { &i.order_id } else { &i.client_order_id }))
            .unwrap_or_else(|_| "ERR".to_string())
    };
    let (id_a, id_b) = (fmt_oid(&ra), fmt_oid(&rb));
    let fees_bps = inst.params.effective_fee_a() + inst.params.effective_fee_b();
    let net_edge_l1 = if ia.side == "sell" {
        prem - inst.params.midline_bps - fees_bps
    } else {
        prem + inst.params.midline_bps - fees_bps
    };
    log(
        deps,
        "info",
        format!(
            "[交易中] 策略 {} 下单：{dir_label} {} @ A {} / B {}，溢价 {prem:.1} bps（净 {net_edge_l1:.1} / 中线 {:.1} | A:{id_a} / B:{id_b}）",
            inst.display_tag(),
            fmt_num(ia.quantity),
            fmt_num(ia.price),
            fmt_num(ib.price),
            inst.params.midline_bps,
        ),
    );
    let policy = rescue_policy(inst);
    let mut matched = fill_a.min(fill_b);
    let mut triggered_rescue = false;
    let mut rescue_fill_a: Option<(f64, f64)> = None;
    let mut rescue_fill_b: Option<(f64, f64)> = None;
    match rescue::plan_pair_settlement(&ra, &rb, is_closing, ia.quantity, ib.quantity) {
        PairSettlementPlan::CancelThenReconcile { .. } => {
            let st_a = ra.as_ref().map(|i| i.status.label_zh()).unwrap_or("错误");
            let st_b = rb.as_ref().map(|i| i.status.label_zh()).unwrap_or("错误");
            set_status_phase(deps, &inst.id, "reconciling");
            set_status_note(deps, &inst.id, Some(format!("对账中（A={st_a} / B={st_b}）")));
            log(
                deps,
                "warn",
                format!(
                    "[对账中] 策略 {} 存在非终态订单（A={st_a} / B={st_b}），先撤非终态单并立即对账确认",
                    inst.display_tag()
                ),
            );
            rescue::reconcile_pair_immediately(deps, inst, &inst.leg_a, &inst.leg_b, &ra, &rb, policy).await;
            return;
        }
        PairSettlementPlan::RescueTerminal { excess_a, excess_b } => {
            let outcome = rescue::settle_terminal_imbalance(
                deps,
                inst,
                is_closing,
                matched,
                excess_a,
                excess_b,
                &ia.side,
                &ib.side,
                ia.price,
                ib.price,
                spec_a.step_size,
                spec_b.step_size,
                policy,
            )
            .await;
            matched += outcome.matched_delta;
            triggered_rescue = outcome.triggered;
            rescue_fill_a = outcome.fill_a;
            rescue_fill_b = outcome.fill_b;
            if outcome.failed {
                if !had_transient_pause && !is_closing {
                    record_miss_strike(deps, inst, &symbol_key, now);
                }
                if is_closing && matched > 0.0 {
                    let px_a = ra.as_ref().ok().and_then(|i| i.average_fill_price.or(i.price)).unwrap_or(ia.price);
                    let px_b = rb.as_ref().ok().and_then(|i| i.average_fill_price.or(i.price)).unwrap_or(ib.price);
                    record_round_close(deps, inst, Some(matched), px_a, px_b, "signal_close", now, Some(&live_a), Some(&live_b));
                }
                return;
            }
        }
        PairSettlementPlan::Aligned => {}
    }
    if let Some(ref err_msg) = single_leg_err {
        if had_hard_err {
            record_strategy_outcome(deps, inst, false, err_msg);
        }
    } else {
        record_strategy_outcome(deps, inst, true, "");
    }
    // 3-strike symbol cooldown: count consecutive opening/adding zero-fill
    // cancels or single-leg rescue rounds (closing rounds excluded); reset on
    // clean two-leg fills.
    let zero_fill_miss = ra.is_ok() && rb.is_ok() && fill_a == 0.0 && fill_b == 0.0;
    if zero_fill_miss {
        log(
            deps,
            "info",
            format!("[未成交] 策略 {} 本轮双腿均未成交", inst.display_tag()),
        );
    }
    if !had_transient_pause && !is_closing && (zero_fill_miss || triggered_rescue) {
        record_miss_strike(deps, inst, &symbol_key, now);
    } else if fill_a > 0.0 && fill_b > 0.0 && !triggered_rescue {
        deps.spread_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reset_strikes(&inst.id, &symbol_key);
    }
    if matched > 0.0 {
        let blend_px = |r: &Result<crate::core::types::OrderInfo, String>, fb: f64, fill: f64, rf: Option<(f64, f64)>| {
            let base = r.as_ref().ok().and_then(|i| i.average_fill_price.or(i.price)).unwrap_or(fb);
            match rf {
                Some((rq, rpx)) if rq > 0.0 && rpx > 0.0 => if fill > 0.0 { (fill * base + rq * rpx) / (fill + rq) } else { rpx },
                _ => base,
            }
        };
        let px_a = blend_px(&ra, ia.price, fill_a, rescue_fill_a);
        let px_b = blend_px(&rb, ib.price, fill_b, rescue_fill_b);
        let actual_net_bps = net_edge_bps(
            &ia.side,
            px_a,
            px_b,
            fee_a_bps,
            fee_b_bps,
            inst.params.midline_bps,
        );
        let slip_note = match (expected_net_bps, actual_net_bps) {
            (Some(exp), Some(act)) => {
                let exec_slip = act - exp;
                format!("，预期净 {exp:+.1} / 实盘净 {act:+.1} bps（滑点 {exec_slip:+.1} bps）")
            }
            _ => String::new(),
        };
        let closing = !is_flat(net, spec_a.step_size)
            && ((net > 0.0 && ia.side == "sell") || (net < 0.0 && ia.side == "buy"));
        if closing {
            record_round_close(
                deps,
                inst,
                Some(matched),
                px_a,
                px_b,
                "signal_close",
                now,
                Some(&live_a),
                Some(&live_b),
            );
            let total_fill_a = fill_a + rescue_fill_a.map(|(q, _)| q).unwrap_or(0.0);
            let total_fill_b = fill_b + rescue_fill_b.map(|(q, _)| q).unwrap_or(0.0);
            let rem_a = (net.abs() - total_fill_a).max(0.0);
            let rem_b = (net_b.abs() - total_fill_b).max(0.0);
            let detail = if rem_a < 0.5 * spec_a.step_size && rem_b < 0.5 * spec_b.step_size {
                "平仓完成：双腿归零，恢复监控".to_string()
            } else {
                format!("减仓完成：剩余持仓 {}", fmt_num(rem_a.max(rem_b)))
            };
            log(deps, "info", format!("[已平仓] 策略 {} {detail}（A/B 各成交 {} @ A {} / B {}）{slip_note}", inst.display_tag(), fmt_num(matched), fmt_num(px_a), fmt_num(px_b)));
        } else {
            record_round_open(deps, inst, &ia.side, matched, px_a, px_b, now);
            log(deps, "info", format!("[持仓中] 策略 {} 开仓完成：A/B 各成交 {} @ A {} / B {}（中线 {:.1} bps）{slip_note}", inst.display_tag(), fmt_num(matched), fmt_num(px_a), fmt_num(px_b), inst.params.midline_bps));
        }
        if !closing {
            let new_abs_qty = if is_flat(net, spec_a.step_size) {
                matched
            } else {
                net.abs() + matched
            };
            top_up_isolated_legs_after_open(
                deps,
                inst,
                &ia.side,
                &ib.side,
                new_abs_qty,
                px_a,
                px_b,
            )
            .await;
        }
    }
    let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(entry) = stats.get_mut(&inst.id) {
        entry.last_error = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn anomaly_guard_blocks_single_leg_and_same_direction_only() {
        // AZeroBOpen (net_a=0, net_b=-10)
        assert!(has_blocking_exposure_anomaly(0.0, 0.01, -10.0, 0.01));
        // BZeroAOpen (net_a=10, net_b=0)
        assert!(has_blocking_exposure_anomaly(10.0, 0.01, 0.0, 0.01));
        // SameDirection (+10, +10) and (-10, -10)
        assert!(has_blocking_exposure_anomaly(10.0, 0.01, 10.0, 0.01));
        assert!(has_blocking_exposure_anomaly(-10.0, 0.01, -10.0, 0.01));
        // Flat (0, 0) and valid opposite-direction hedges are not blocked
        assert!(!has_blocking_exposure_anomaly(0.0, 0.01, 0.0, 0.01));
        assert!(!has_blocking_exposure_anomaly(10.0, 0.01, -10.0, 0.01));
        assert!(!has_blocking_exposure_anomaly(10.0, 0.01, -8.0, 0.01));
    }
}
