//! Independent pre-trade readiness & execution engine for Strategy 2
//! (`spread_instant` — maker-then-hedge instant arbitrage).
//!
//! Strictly decoupled from Strategy 1 (`spread`).

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rust_decimal::prelude::ToPrimitive;

use crate::core::precision::{align_qty_pair, is_flat, to_decimal};
use crate::execution::maker::{self, MakerHedgeOutcome, MakerHedgeParams};
use crate::execution::{self, ExecDeps};
use crate::strategy::guard::{
    self, book_is_fresh, find_book, fresh_unresolved, has_inflight_order, live_of, net_qty,
    spec_for, BookSnapshot, ReadyContext, ReadyResult,
};
use crate::strategy::rescue;
use crate::strategy::round_tracker::{fmt_num, record_round_close, record_round_open};
use crate::strategy::runtime::{
    clear_skip, invalidate_strategy_cache, log, record_premium_sample, record_strategy_outcome,
    skip, top_up_isolated_legs_after_open, RunnerDeps,
};
use crate::strategy::{update_active_symbol, StrategyInstance};

use super::signal::{self, InstantDir, InstantEvalDetail};
use super::rescue_policy;

struct ActiveInstantGuard {
    set: Arc<Mutex<HashSet<String>>>,
    id: String,
}

impl Drop for ActiveInstantGuard {
    fn drop(&mut self) {
        let mut s = self.set.lock().unwrap_or_else(|e| e.into_inner());
        s.remove(&self.id);
    }
}

/// Strategy 2 (`spread_instant`) independent readiness check.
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
    let Some(book_a) = book_a_opt else {
        return ReadyResult::Skip("挂单腿盘口尚未就绪".to_string());
    };
    let Some(book_b) = book_b_opt else {
        return ReadyResult::Skip("市价腿盘口尚未就绪".to_string());
    };
    if !book_is_fresh(exec, &inst.leg_a, &book_a, now) {
        return ReadyResult::Skip("挂单腿盘口陈旧".to_string());
    }
    if !book_is_fresh(exec, &inst.leg_b, &book_b, now) {
        return ReadyResult::Skip("市价腿盘口陈旧".to_string());
    }
    if inst.record_only {
        return ReadyResult::RecordOnly { book_a, book_b };
    }
    if let Some(ts) = last_trade_ts {
        if book_a.ts <= ts || book_b.ts <= ts {
            return ReadyResult::Skip("等待成交后的新盘口帧".to_string());
        }
    }

    let Some(live_a) = live_of(exec, &inst.leg_a.account_id) else {
        return ReadyResult::Skip("无法获取挂单腿可用保证金，请确认账户已连接".to_string());
    };
    let Some(live_b) = live_of(exec, &inst.leg_b.account_id) else {
        return ReadyResult::Skip("无法获取市价腿可用保证金，请确认账户已连接".to_string());
    };
    if live_a.status != "connected" {
        return ReadyResult::Skip(format!("挂单腿账户状态 {}", live_a.status));
    }
    if live_b.status != "connected" {
        return ReadyResult::Skip(format!("市价腿账户状态 {}", live_b.status));
    }
    if live_a.degraded {
        return ReadyResult::Skip("挂单腿账户数据降级，不开新仓".to_string());
    }
    if live_b.degraded {
        return ReadyResult::Skip("市价腿账户数据降级，不开新仓".to_string());
    }
    if live_a.ts <= 0 {
        return ReadyResult::Skip("挂单腿等待首次权威持仓同步".to_string());
    }
    if live_b.ts <= 0 {
        return ReadyResult::Skip("市价腿等待首次权威持仓同步".to_string());
    }

    let Some(spec_a) = spec_for(exec, &inst.leg_a) else {
        return ReadyResult::Skip("挂单腿标的不在目录中".to_string());
    };
    let Some(spec_b) = spec_for(exec, &inst.leg_b) else {
        return ReadyResult::Skip("市价腿标的不在目录中".to_string());
    };

    if has_inflight_order(exec, &inst.id) {
        return ReadyResult::Skip("有在途策略单，等待成交或撤销".to_string());
    }
    if let Some((cloid, age)) = fresh_unresolved(exec, &inst.id, now) {
        return ReadyResult::Skip(format!("等待未确认订单 {cloid}（已 {age} 秒）"));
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

pub(crate) async fn execute(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    now: i64,
    precomputed_signal: Option<InstantEvalDetail>,
) {
    let Some(p) = inst.instant_params.as_ref() else {
        return;
    };
    {
        let mut active = deps
            .active_instant
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !active.insert(inst.id.clone()) {
            return;
        }
    }
    let _guard = ActiveInstantGuard {
        set: deps.active_instant.clone(),
        id: inst.id.clone(),
    };
    let last_trade_ts = deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&inst.id)
        .and_then(|s| s.last_trade_ts);
    let cooldown_sec = p.cooldown_sec;
    if cooldown_sec > 0.0 {
        if let Some(lt) = last_trade_ts {
            if now - lt < (cooldown_sec * 1000.0) as i64 {
                return skip(deps, inst, "策略冷却中");
            }
        }
    }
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
            record_premium_sample(deps, &inst.leg_a, &inst.leg_b, &book_a, &book_b, now);
            return;
        }
        ReadyResult::Ready(ctx) => *ctx,
    };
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
            let pos_a_check = net_qty(&live_a, &inst.leg_a.symbol);
            if dev_bps > max_diff && is_flat(pos_a_check, spec_a.step_size) {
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
    let ref_px = snap_a
        .best_bid()
        .or_else(|| snap_a.best_ask())
        .unwrap_or(0.0);
    let eff_lev = inst.params.leverage_a.min(inst.params.leverage_b);
    let size_base = if p.size_base > 0.0 {
        align_qty_pair(p.size_base, spec_a.step_size, spec_b.step_size)
    } else if ref_px > 0.0 && eff_lev > 0.0 && spec_a.step_size > 0.0 && spec_b.step_size > 0.0 {
        let raw = inst.params.margin_per_leg_usd * eff_lev / ref_px;
        align_qty_pair(raw, spec_a.step_size, spec_b.step_size)
    } else {
        0.0
    };
    if size_base <= 0.0 {
        return skip(deps, inst, "计算下单数量为 0，请增大保证金或单次数量");
    }
    let max_position_base = if p.max_position_base > 0.0 {
        p.max_position_base
    } else {
        inst.params.pairs * size_base
    };
    let net = net_qty(&live_a, &inst.leg_a.symbol) + net_qty(&live_b, &inst.leg_b.symbol);
    let policy = rescue_policy(inst);
    if net.abs() > 2.0 * size_base {
        let _ = rescue::check_holding_orphan_immediate(deps, inst, &inst.leg_a, &inst.leg_b, policy)
            .await;
        return skip(
            deps,
            inst,
            &format!(
                "净敞口超限（{} > {}），已触发双边 REST 复核敞口补平",
                fmt_num(net),
                fmt_num(2.0 * size_base)
            ),
        );
    }
    {
        let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
        stats.entry(inst.id.clone()).or_default().last_eval_ms = Some(now);
    }
    let Some((dir, maker_price)) = precomputed_signal
        .map(|d| (d.dir, d.maker_price))
        .or_else(|| signal::evaluate_with_size(&snap_a, &snap_b, spec_a.tick_size, p, size_base))
    else {
        return;
    };
    let is_long = dir == InstantDir::Long;
    let pos_a = net_qty(&live_a, &inst.leg_a.symbol);
    if is_long && pos_a >= max_position_base {
        return skip(deps, inst, "挂单腿仓位已达上限");
    }
    if !is_long && pos_a <= -max_position_base {
        return skip(deps, inst, "挂单腿仓位已达上限");
    }
    let pairs_cap = inst.params.pairs * size_base;
    if is_long && pos_a >= pairs_cap {
        return skip(deps, inst, "挂单腿已达配对上限");
    }
    if !is_long && pos_a <= -pairs_cap {
        return skip(deps, inst, "挂单腿已达配对上限");
    }
    let is_closing = !is_flat(pos_a, spec_a.step_size)
        && ((pos_a > 0.0 && !is_long) || (pos_a < 0.0 && is_long));
    let (order_size, maker_price) = if is_closing {
        let full_qty = align_qty_pair(pos_a.abs(), spec_a.step_size, spec_b.step_size);
        if full_qty <= 0.0 {
            return;
        }
        if full_qty > size_base + 1e-12 {
            let Some((re_dir, re_px)) =
                signal::evaluate_with_size(&snap_a, &snap_b, spec_a.tick_size, p, full_qty)
            else {
                return skip(deps, inst, "全量平仓对冲腿深度不足或价差不再满足，暂缓平仓");
            };
            if re_dir != dir {
                return;
            }
            (full_qty, re_px)
        } else {
            (full_qty, maker_price)
        }
    } else {
        (size_base, maker_price)
    };
    let hedge_price = if is_long {
        snap_b.best_bid().unwrap_or(maker_price)
    } else {
        snap_b.best_ask().unwrap_or(maker_price)
    };
    let _margin_guard = if !is_closing {
        if inst.params.leverage_a <= 0.0 || inst.params.leverage_b <= 0.0 {
            return skip(deps, inst, "杠杆配置无效");
        }
        let maker_margin = order_size * maker_price / inst.params.leverage_a;
        let Some(avail_a) = live_a.available_usd else {
            return skip(deps, inst, "无法获取挂单腿可用保证金，请确认账户已连接");
        };
        if maker_margin > avail_a {
            return skip(
                deps,
                inst,
                &format!("挂单腿所需保证金 {maker_margin:.2}，可用 {avail_a:.2}"),
            );
        }
        let hedge_margin = order_size * hedge_price / inst.params.leverage_b;
        let Some(avail_b) = live_b.available_usd else {
            return skip(deps, inst, "无法获取市价腿可用保证金，请确认账户已连接");
        };
        if hedge_margin > avail_b {
            return skip(
                deps,
                inst,
                &format!("市价腿所需保证金 {hedge_margin:.2}，可用 {avail_b:.2}"),
            );
        }
        let guard = match deps.margin_res.try_reserve_pair(
            &inst.leg_a.account_id,
            maker_margin,
            avail_a,
            &inst.leg_b.account_id,
            hedge_margin,
            avail_b,
        ) {
            Ok(g) => g,
            Err(reason) => return skip(deps, inst, &reason),
        };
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
        Some(guard)
    } else {
        None
    };
    let qty = if is_long { order_size } else { -order_size };
    let origin = format!("strategy:{}", inst.id);
    let hedge_prot_bps = if p.hedge_slippage_bps > 0.0 {
        p.hedge_slippage_bps
    } else {
        p.slippage_bps
    };
    let dir_label = if is_long { "买A卖B" } else { "卖A买B" };
    log(
        deps,
        "info",
        format!(
            "[交易中] 策略 {} 挂单：{dir_label} {} @ A {} / B {}（{}）",
            inst.display_tag(),
            fmt_num(order_size),
            fmt_num(maker_price),
            fmt_num(hedge_price),
            if is_closing { "平仓" } else { "开仓" },
        ),
    );
    let outcome = maker::place_maker_then_hedge(
        &deps.exec,
        MakerHedgeParams {
            maker: inst.leg_a.clone(),
            hedge: inst.leg_b.clone(),
            qty: to_decimal(qty),
            maker_price: to_decimal(maker_price),
            hedge_protection_bps: hedge_prot_bps,
            fill_timeout: Duration::from_millis(p.fill_timeout_ms as u64),
            reduce_only: is_closing,
        },
        &origin,
    )
    .await;
    match outcome {
        MakerHedgeOutcome::FilledAndHedged {
            maker_filled,
            hedge_avg_px,
            ..
        }
        | MakerHedgeOutcome::CanceledPartial {
            maker_filled,
            hedge_avg_px,
            ..
        } => {
            let actual_hedge_px = hedge_avg_px.unwrap_or(hedge_price);
            clear_skip(deps, inst);
            record_strategy_outcome(deps, inst, true, "");
            {
                let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                stats.entry(inst.id.clone()).or_default().last_trade_ts =
                    Some(book_a.ts.max(book_b.ts));
            }
            let filled_f = maker_filled.to_f64().unwrap_or(0.0);
            if filled_f > 0.0 {
                let side_a = if is_long { "buy" } else { "sell" };
                let closing = !is_flat(pos_a, spec_a.step_size)
                    && ((pos_a > 0.0 && !is_long) || (pos_a < 0.0 && is_long));
                if closing {
                    record_round_close(
                        deps,
                        inst,
                        Some(filled_f),
                        maker_price,
                        actual_hedge_px,
                        "instant_close",
                        now,
                        Some(&live_a),
                        Some(&live_b),
                    );
                    log(
                        deps,
                        "info",
                        format!(
                            "[已平仓] 策略 {} 平仓完成：A/B 各成交 {} @ A {} / B {}",
                            inst.display_tag(),
                            fmt_num(filled_f),
                            fmt_num(maker_price),
                            fmt_num(actual_hedge_px),
                        ),
                    );
                } else {
                    record_round_open(deps, inst, side_a, filled_f, maker_price, actual_hedge_px, now);
                    log(
                        deps,
                        "info",
                        format!(
                            "[持仓中] 策略 {} 开仓完成：A/B 各成交 {} @ A {} / B {}",
                            inst.display_tag(),
                            fmt_num(filled_f),
                            fmt_num(maker_price),
                            fmt_num(actual_hedge_px),
                        ),
                    );
                }
                if !closing {
                    let side_b = if is_long { "sell" } else { "buy" };
                    let new_abs_qty = if is_flat(pos_a, spec_a.step_size) {
                        filled_f
                    } else {
                        pos_a.abs() + filled_f
                    };
                    top_up_isolated_legs_after_open(
                        deps,
                        inst,
                        side_a,
                        side_b,
                        new_abs_qty,
                        maker_price,
                        hedge_price,
                    )
                    .await;
                }
            }
            if inst.mode == "auto" {
                let _ = update_active_symbol(
                    &deps.db,
                    &inst.id,
                    inst.active_symbol.clone(),
                    Some(inst.leg_a.symbol.clone()),
                    Some(inst.leg_b.symbol.clone()),
                );
                invalidate_strategy_cache(&deps.db);
            }
            let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = stats.get_mut(&inst.id) {
                entry.last_error = None;
            }
        }
        MakerHedgeOutcome::CanceledNoFill => {
            log(
                deps,
                "info",
                format!(
                    "[未成交] 策略 {} A 腿挂单超时未成交，已撤单放弃本轮",
                    inst.display_tag()
                ),
            );
            skip(deps, inst, "挂单未成交，已放弃本轮信号");
        }
        MakerHedgeOutcome::Failed {
            stage: maker::Stage::Hedge | maker::Stage::ReduceOnly,
            err,
        } => {
            let clean_err = crate::core::util::sanitize_error(&err);
            let msg = format!("对冲/补平失败：{clean_err}（已触发双边 REST 复核补平残仓）");
            log(deps, "error", format!("[敞口补平] {} {msg}", inst.display_tag()));
            {
                let mut stats = deps.stats.lock().unwrap_or_else(|e| e.into_inner());
                stats.entry(inst.id.clone()).or_default().last_trade_ts =
                    Some(book_a.ts.max(book_b.ts).max(now));
            }
            let _ = rescue::check_holding_orphan_immediate(
                deps,
                inst,
                &inst.leg_a,
                &inst.leg_b,
                policy,
            )
            .await;
            record_strategy_outcome(deps, inst, false, &msg);
        }
        MakerHedgeOutcome::Failed { stage: _, err } => {
            skip(deps, inst, &format!("执行失败：{err}"));
            record_strategy_outcome(deps, inst, false, &err);
        }
    }
}
