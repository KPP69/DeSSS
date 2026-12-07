//! Exposure rescue & 5-step dust imbalance closure (strategy-agnostic):
//! 1. `rescue_orphan_with_base`: flatten an unmatched fill excess on one leg
//!    via a 4-step escalating-slippage `reduce_only` IOC ladder
//!    (`[base, base+10, base+20, 80]` bps), breaking immediately on
//!    minimum-notional rejections.
//! 2. `check_holding_orphan`: holding-period 敞口补平 — detects naked single-leg,
//!    same-direction, or imbalanced opposite-leg exposure, confirms via dual-leg
//!    authoritative REST (`wake_sync` + 500ms), executes the 5-step dust closure,
//!    and NEVER disables the strategy instance.
//!
//! Parameter-blind invariant: this module NEVER reads `inst.params` or
//! `inst.instant_params`; callers pass an explicit [`RescuePolicy`].

use std::time::Duration;

use rust_decimal::prelude::ToPrimitive;

use crate::core::precision::{is_flat, to_decimal};
use crate::core::types::{OrderBook, OrderInfo};
use crate::core::util::now_ms;
use crate::execution::{self, ExecDeps};

use super::guard::{
    fresh_unresolved, has_inflight_order, live_of, net_qty, spec_for,
};
use super::runtime::{clear_dust_state, record_round_close, RunnerDeps};
use super::{LegRef, StrategyInstance};

/// 4-step escalating IOC slippage ladder for orphan rescue (bps, capped at 80 bps).
pub const RESCUE_SLIPPAGE_LADDER_BPS: [f64; 4] = [10.0, 20.0, 30.0, 80.0];
/// Two-step confirmation wait (ms) after waking the zero-side adapter.
const ORPHAN_CONFIRM_DELAY_MS: u64 = 500;

/// Explicit per-strategy rescue parameters passed into parameter-blind rescue functions.
#[derive(Clone, Copy, Debug)]
pub struct RescuePolicy {
    pub base_slippage_bps: f64,
    pub leverage_a: f64,
    pub leverage_b: f64,
}

/// Exact Decimal difference `||net_a| - |net_b||` avoiding IEEE-754 drift
/// (e.g. `0.99_f64 - 0.93_f64 = 0.05999999999999994` flooring down to `0.059`).
fn exact_excess(net_a: f64, net_b: f64) -> f64 {
    (to_decimal(net_a.abs()) - to_decimal(net_b.abs()))
        .abs()
        .to_f64()
        .unwrap_or_else(|| (net_a.abs() - net_b.abs()).abs())
}

fn is_dust_exempt(
    deps: &RunnerDeps,
    inst_id: &str,
    symbol: &str,
    excess: f64,
    heavy_step: f64,
) -> bool {
    deps.dust_exempt
        .lock()
        .ok()
        .and_then(|m| m.get(inst_id).cloned())
        .is_some_and(|(ex_sym, ex_amt)| {
            ex_sym == symbol && excess <= ex_amt + 0.5 * heavy_step.max(1e-9)
        })
}

fn clear_dust_exempt(deps: &RunnerDeps, inst_id: &str) {
    if let Ok(mut m) = deps.dust_exempt.lock() {
        m.remove(inst_id);
    }
}

fn record_dust_exempt(deps: &RunnerDeps, inst_id: &str, symbol: &str, excess: f64) {
    if let Ok(mut m) = deps.dust_exempt.lock() {
        m.insert(inst_id.to_string(), (symbol.to_string(), excess));
    }
}

fn is_bump_tried(deps: &RunnerDeps, inst_id: &str, symbol: &str) -> bool {
    deps.dust_bump_tried
        .lock()
        .ok()
        .and_then(|m| m.get(inst_id).cloned())
        .is_some_and(|s| s == symbol)
}

fn mark_bump_tried(deps: &RunnerDeps, inst_id: &str, symbol: &str) -> bool {
    let mut m = deps
        .dust_bump_tried
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if m.get(inst_id).is_some_and(|s| s == symbol) {
        return false;
    }
    m.insert(inst_id.to_string(), symbol.to_string());
    true
}

/// C9: Resolve the best non-book fallback reference price for a leg when its
/// WS orderbook is absent/cleared:
/// 1) `AccountLive` position `mark_price` (> 0)
/// 2) `MarketCatalog` `mark_px` / `mid_px` / `index_px` (> 0)
/// 3) `AccountLive` position `entry_price` (> 0, last resort only)
pub(crate) fn fallback_px_for(
    exec: &ExecDeps,
    live: Option<&crate::core::types::AccountLive>,
    exchange_id: &str,
    sym: &str,
) -> f64 {
    if let Some(px) = live
        .and_then(|l| l.positions.iter().find(|p| p.symbol == sym))
        .map(|p| p.mark_price)
        .filter(|px| px.is_finite() && *px > 0.0)
    {
        return px;
    }
    if let Some(px) = exec.catalog.get_quote_px(exchange_id, sym) {
        return px;
    }
    live.and_then(|l| l.positions.iter().find(|p| p.symbol == sym))
        .map(|p| p.entry_price)
        .filter(|px| px.is_finite() && *px > 0.0)
        .unwrap_or(0.0)
}

/// Compute the aggressive crossing price for a rescue order:
/// - Buying to close a short crosses the ask (`ask * (1 + bps)`).
/// - Selling to close a long crosses the bid (`bid * (1 - bps)`).
pub fn aggressive_rescue_price(
    book: Option<&OrderBook>,
    rescue_side: &str,
    fallback_px: f64,
    slippage_bps: f64,
) -> f64 {
    execution::aggressive_flatten_price(book, rescue_side, fallback_px, slippage_bps)
}

/// Flatten `excess` on `leg` via Layer 2's 4-step escalating `reduce_only` IOC ladder.
pub async fn rescue_orphan_with_base(
    exec: &ExecDeps,
    leg: &LegRef,
    original_side: &str,
    excess: f64,
    fallback_px: f64,
    origin: &str,
    base_slippage_bps: f64,
) -> Result<OrderInfo, String> {
    execution::flatten_leg_ladder(
        exec,
        &leg.account_id,
        &leg.exchange_id,
        &leg.symbol,
        original_side,
        excess,
        fallback_px,
        origin,
        base_slippage_bps,
    )
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExposureAnomaly {
    AZeroBOpen,
    BZeroAOpen,
    SameDirection,
    /// Opposite-direction legs whose sizes disagree by >= the heavier leg's step size.
    /// `a_heavier == true` means `|net_a| > |net_b|`, so leg A must reduce by excess.
    Imbalanced { a_heavier: bool },
}

pub(crate) fn detect_anomaly(
    net_a: f64,
    step_a: f64,
    net_b: f64,
    step_b: f64,
) -> Option<ExposureAnomaly> {
    let flat_a = is_flat(net_a, step_a);
    let flat_b = is_flat(net_b, step_b);
    if flat_a && !flat_b {
        Some(ExposureAnomaly::AZeroBOpen)
    } else if flat_b && !flat_a {
        Some(ExposureAnomaly::BZeroAOpen)
    } else if !flat_a && !flat_b && net_a * net_b > 0.0 {
        Some(ExposureAnomaly::SameDirection)
    } else if !flat_a && !flat_b {
        let a_heavier = net_a.abs() > net_b.abs();
        let diff = exact_excess(net_a, net_b);
        let heavier_step = if a_heavier { step_a } else { step_b };
        let tol = heavier_step.max(1e-9);
        if diff >= tol {
            Some(ExposureAnomaly::Imbalanced { a_heavier })
        } else {
            None
        }
    } else {
        None
    }
}

/// Immediate post-trade dual-leg authoritative REST position check:
/// Layer 2 (`execution::place_order`) already completed single-order WS+REST
/// short confirmation; this function fetches both legs' authoritative REST
/// positions (NaN-safe on timeout/error) and immediately flattens any net
/// exposure anomaly via `reduce_only` IOC.
pub async fn reconcile_pair_immediately(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg_a: &LegRef,
    leg_b: &LegRef,
    _ra: &Result<OrderInfo, String>,
    _rb: &Result<OrderInfo, String>,
    policy: RescuePolicy,
) {
    let (Some(adapter_a), Some(adapter_b)) = (
        deps.exec.sync.adapter(&leg_a.account_id),
        deps.exec.sync.adapter(&leg_b.account_id),
    ) else {
        return;
    };
    let step_a = spec_for(&deps.exec, leg_a).map(|s| s.step_size).unwrap_or(0.0);
    let step_b = spec_for(&deps.exec, leg_b).map(|s| s.step_size).unwrap_or(0.0);

    let fetched = crate::reconcile::fetch_pair_positions_authoritative(&adapter_a, &adapter_b).await;

    adapter_a.wake_sync();
    adapter_b.wake_sync();

    let Some((pos_a, pos_b)) = fetched else {
        deps.exec.bus.log(
            "warn",
            "策略",
            format!(
                "[对账中] 策略 {} 立即查仓未获双边完整快照（按 NaN 防误平），已交由后台统一核对与敞口巡检持续跟进",
                inst.display_tag()
            ),
        );
        return;
    };

    let signed_from_slice = |positions: &[crate::core::types::LivePosition], exchange_id: &str, sym: &str| -> (f64, f64) {
        let mut net = 0.0;
        let mut mark = 0.0;
        let mut entry = 0.0;
        for p in positions.iter().filter(|p| p.symbol == sym) {
            net += if p.side == "long" { p.qty } else { -p.qty };
            if p.mark_price.is_finite() && p.mark_price > 0.0 {
                mark = p.mark_price;
            }
            if p.entry_price.is_finite() && p.entry_price > 0.0 {
                entry = p.entry_price;
            }
        }
        if mark <= 0.0 {
            mark = deps
                .exec
                .catalog
                .get_quote_px(exchange_id, sym)
                .unwrap_or(entry);
        }
        (net, mark)
    };
    let (net_a, mark_a) = signed_from_slice(&pos_a, &leg_a.exchange_id, &leg_a.symbol);
    let (net_b, mark_b) = signed_from_slice(&pos_b, &leg_b.exchange_id, &leg_b.symbol);

    let Some(anomaly) = detect_anomaly(net_a, step_a, net_b, step_b) else {
        if is_flat(net_a, step_a) && is_flat(net_b, step_b) {
            clear_dust_state(deps, &inst.id);
        }
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[对账完成] 策略 {} 双腿持仓已对齐（A={net_a} / B={net_b}）",
                inst.display_tag()
            ),
        );
        return;
    };

    let origin = format!("strategy:{}", inst.id);
    match anomaly {
        ExposureAnomaly::AZeroBOpen | ExposureAnomaly::BZeroAOpen => {
            let (naked_leg, naked_qty, fallback_px, naked_lev) =
                if anomaly == ExposureAnomaly::AZeroBOpen {
                    (leg_b, net_b, mark_b, policy.leverage_b)
                } else {
                    (leg_a, net_a, mark_a, policy.leverage_a)
                };
            if is_bump_tried(deps, &inst.id, &naked_leg.symbol) {
                return;
            }
            let orig_side = if naked_qty > 0.0 { "buy" } else { "sell" };
            match rescue_orphan_with_base(
                &deps.exec,
                naked_leg,
                orig_side,
                naked_qty.abs(),
                fallback_px,
                &origin,
                policy.base_slippage_bps,
            )
            .await
            {
                Ok(_) => {
                    clear_dust_state(deps, &inst.id);
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[敞口补平] 策略 {} 立即对账发现单边敞口（A={} / B={}），已立即平掉裸仓 {}",
                            inst.display_tag(),
                            crate::core::util::fmt_num(net_a),
                            crate::core::util::fmt_num(net_b),
                            crate::core::util::fmt_num(naked_qty.abs())
                        ),
                    );
                }
                Err(e) if execution::is_min_notional_rejection(&e) => {
                    if mark_bump_tried(deps, &inst.id, &naked_leg.symbol) {
                        match execution::bump_and_flatten_leg(
                            &deps.exec,
                            &naked_leg.account_id,
                            &naked_leg.exchange_id,
                            &naked_leg.symbol,
                            orig_side,
                            naked_qty.abs(),
                            fallback_px,
                            naked_lev,
                            &origin,
                            policy.base_slippage_bps,
                        )
                        .await
                        {
                            Ok(_) => {
                                clear_dust_state(deps, &inst.id);
                                deps.exec.bus.log(
                                    "warn",
                                    "策略",
                                    format!(
                                        "[敞口补平] 策略 {} 单边裸尾仓（A={} / B={}）直接全平遇最小名义拒单，已触发凑单全平归零",
                                        inst.display_tag(),
                                        crate::core::util::fmt_num(net_a),
                                        crate::core::util::fmt_num(net_b)
                                    ),
                                );
                            }
                            Err(e2) => deps.exec.bus.log(
                                "error",
                                "策略",
                                format!(
                                    "[敞口补平] 策略 {} 单边裸尾仓（A={} / B={}）凑单全平失败：{e2}，已停手不再循环重试",
                                    inst.display_tag(),
                                    crate::core::util::fmt_num(net_a),
                                    crate::core::util::fmt_num(net_b)
                                ),
                            ),
                        }
                    }
                }
                Err(e) => deps.exec.bus.log(
                    "error",
                    "策略",
                    format!(
                        "[敞口补平] 策略 {} 立即对账发现单边敞口（A={} / B={}），本次补平失败：{e}，下轮继续重试",
                        inst.display_tag(),
                        crate::core::util::fmt_num(net_a),
                        crate::core::util::fmt_num(net_b)
                    ),
                ),
            }
        }
        ExposureAnomaly::Imbalanced { a_heavier } => {
            let excess = exact_excess(net_a, net_b);
            let (heavy_leg, heavy_net, heavy_px, heavy_step, lighter_leg, lighter_net, lighter_px, lighter_step, lighter_lev) =
                if a_heavier {
                    (leg_a, net_a, mark_a, step_a, leg_b, net_b, mark_b, step_b, policy.leverage_b)
                } else {
                    (leg_b, net_b, mark_b, step_b, leg_a, net_a, mark_a, step_a, policy.leverage_a)
                };
            if is_dust_exempt(deps, &inst.id, &heavy_leg.symbol, excess, heavy_step) {
                return;
            }
            let orig_side = if heavy_net > 0.0 { "buy" } else { "sell" };
            match rescue_orphan_with_base(
                &deps.exec,
                heavy_leg,
                orig_side,
                excess,
                heavy_px,
                &origin,
                policy.base_slippage_bps,
            )
            .await
            {
                Ok(_) => {
                    clear_dust_exempt(deps, &inst.id);
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[敞口补平] 策略 {} 立即对账发现双腿不等量（A={} / B={}），已按差额补平 {} 数量 {}",
                            inst.display_tag(),
                            crate::core::util::fmt_num(net_a),
                            crate::core::util::fmt_num(net_b),
                            heavy_leg.symbol,
                            crate::core::util::fmt_num(excess)
                        ),
                    );
                }
                Err(e) if execution::is_min_notional_rejection(&e) => {
                    let lighter_side = if lighter_net > 0.0 { "buy" } else { "sell" };
                    match execution::top_up_lighter_leg(
                        &deps.exec,
                        &lighter_leg.account_id,
                        &lighter_leg.exchange_id,
                        &lighter_leg.symbol,
                        lighter_side,
                        excess,
                        lighter_px,
                        lighter_lev,
                        &origin,
                        policy.base_slippage_bps,
                    )
                    .await
                    {
                        Ok((info, aligned_qty))
                            if info.status.is_terminal()
                                && info.filled_quantity >= aligned_qty - 0.5 * lighter_step.max(1e-9) =>
                        {
                            clear_dust_exempt(deps, &inst.id);
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[敞口补平] 策略 {} 较重腿差额 {} 低于最小名义，已通过较轻腿 {} 补仓对齐 {}",
                                    inst.display_tag(),
                                    crate::core::util::fmt_num(excess),
                                    lighter_leg.symbol,
                                    crate::core::util::fmt_num(info.filled_quantity)
                                ),
                            );
                        }
                        Ok((info, _)) if info.filled_quantity > 0.0 => {
                            clear_dust_exempt(deps, &inst.id);
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[敞口补平] 策略 {} 较轻腿 {} 部分补仓 {}，下轮按剩余差额继续处理",
                                    inst.display_tag(),
                                    lighter_leg.symbol,
                                    crate::core::util::fmt_num(info.filled_quantity)
                                ),
                            );
                        }
                        _ => {
                            record_dust_exempt(deps, &inst.id, &heavy_leg.symbol, excess);
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[敞口补平] 策略 {} 双腿不等量差额 {} 双边均低于最小名义限制，已转入持有期豁免（平仓时随整仓归零）",
                                    inst.display_tag(),
                                    crate::core::util::fmt_num(excess)
                                ),
                            );
                        }
                    }
                }
                Err(e) => deps.exec.bus.log(
                    "error",
                    "策略",
                    format!(
                        "[敞口补平] 策略 {} 立即对账发现双腿不等量（A={} / B={}），差额 {} 补平失败：{e}，下轮继续重试",
                        inst.display_tag(),
                        crate::core::util::fmt_num(net_a),
                        crate::core::util::fmt_num(net_b),
                        crate::core::util::fmt_num(excess)
                    ),
                ),
            }
        }
        ExposureAnomaly::SameDirection => {
            let side_a = if net_a > 0.0 { "buy" } else { "sell" };
            let side_b = if net_b > 0.0 { "buy" } else { "sell" };
            let (fa, fb) = tokio::join!(
                rescue_orphan_with_base(&deps.exec, leg_a, side_a, net_a.abs(), mark_a, &origin, policy.base_slippage_bps),
                rescue_orphan_with_base(&deps.exec, leg_b, side_b, net_b.abs(), mark_b, &origin, policy.base_slippage_bps),
            );
            match (fa, fb) {
                (Ok(_), Ok(_)) => deps.exec.bus.log(
                    "warn",
                    "策略",
                    format!(
                        "[对账完成] 策略 {} 立即对账发现同向敞口（A={net_a} / B={net_b}），已双腿平仓",
                        inst.display_tag()
                    ),
                ),
                (ra2, rb2) => {
                    let ea = ra2.as_ref().err().map(|s| s.as_str()).unwrap_or("正常");
                    let eb = rb2.as_ref().err().map(|s| s.as_str()).unwrap_or("正常");
                    deps.exec.bus.log(
                        "error",
                        "策略",
                        format!(
                            "[敞口补平] 策略 {} 立即对账发现同向敞口（A={} / B={}），补平未全成（A={ea} / B={eb}），下轮继续重试",
                            inst.display_tag(),
                            crate::core::util::fmt_num(net_a),
                            crate::core::util::fmt_num(net_b)
                        ),
                    );
                }
            }
        }
    }
    adapter_a.wake_sync();
    adapter_b.wake_sync();
}

/// Built-in holding-period 敞口补平: detects a naked single leg, imbalanced
/// opposite legs, or same-direction double exposure on an enabled strategy,
/// confirms via dual-leg authoritative REST after 500ms, executes the 5-step
/// dust closure, and NEVER disables the strategy.
pub async fn check_holding_orphan(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg_a: &LegRef,
    leg_b: &LegRef,
    policy: RescuePolicy,
) -> bool {
    check_holding_orphan_with_delay(
        deps,
        inst,
        leg_a,
        leg_b,
        ORPHAN_CONFIRM_DELAY_MS,
        policy,
    )
    .await
}

async fn check_holding_orphan_with_delay(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    leg_a: &LegRef,
    leg_b: &LegRef,
    confirm_delay_ms: u64,
    policy: RescuePolicy,
) -> bool {
    if inst.record_only || leg_a.symbol.is_empty() || leg_b.symbol.is_empty() {
        return false;
    }
    let now = now_ms();
    let (Some(live_a), Some(live_b)) = (
        live_of(&deps.exec, &leg_a.account_id),
        live_of(&deps.exec, &leg_b.account_id),
    ) else {
        return false;
    };
    if live_a.status != "connected"
        || live_b.status != "connected"
        || live_a.degraded
        || live_b.degraded
        || live_a.ts <= 0
        || live_b.ts <= 0
    {
        return false;
    }
    if has_inflight_order(&deps.exec, &inst.id)
        || fresh_unresolved(&deps.exec, &inst.id, now).is_some()
    {
        return false;
    }
    let reconcile = deps.exec.sync.reconcile_state();
    if reconcile.in_grace(&leg_a.account_id) || reconcile.in_grace(&leg_b.account_id) {
        return false;
    }

    let step_a = spec_for(&deps.exec, leg_a).map(|s| s.step_size).unwrap_or(0.0);
    let step_b = spec_for(&deps.exec, leg_b).map(|s| s.step_size).unwrap_or(0.0);

    let net_a = net_qty(&live_a, &leg_a.symbol);
    let net_b = net_qty(&live_b, &leg_b.symbol);
    let Some(anomaly1) = detect_anomaly(net_a, step_a, net_b, step_b) else {
        if is_flat(net_a, step_a) && is_flat(net_b, step_b) {
            clear_dust_state(deps, &inst.id);
        }
        return false;
    };
    // Pre-REST fast path: skip the 500ms sleep and dual-leg REST fetch when
    // the local imbalance is already exempted (Step 3) or a naked dust leg
    // already exhausted its single-shot Step 5 bump attempt.
    match anomaly1 {
        ExposureAnomaly::Imbalanced { a_heavier } => {
            let excess1 = exact_excess(net_a, net_b);
            let (heavy_sym, heavy_step) = if a_heavier {
                (&leg_a.symbol, step_a)
            } else {
                (&leg_b.symbol, step_b)
            };
            if is_dust_exempt(deps, &inst.id, heavy_sym, excess1, heavy_step) {
                return false;
            }
        }
        ExposureAnomaly::AZeroBOpen => {
            if is_bump_tried(deps, &inst.id, &leg_b.symbol) {
                return true;
            }
        }
        ExposureAnomaly::BZeroAOpen => {
            if is_bump_tried(deps, &inst.id, &leg_a.symbol) {
                return true;
            }
        }
        ExposureAnomaly::SameDirection => {}
    }

    // Authoritative two-step confirmation (严禁仅凭本地 WS 内存误平):
    // 1) Wait `confirm_delay_ms` for any in-flight exchange settlement to land.
    // 2) Concurrently query BOTH venues' REST API (`fetch_positions_rest`) with
    //    a 5s timeout. Any REST error/timeout is treated as `NaN` -> ABORT.
    // 3) Compute `(net_a2, net_b2)` from exchange REST responses (falling back
    //    to `live_map` only for unit-test stubs returning `Ok(None)`).
    // 4) If REST confirms anomaly, flatten ALL REST-confirmed non-zero legs and
    //    NEVER disable the strategy: on success keep running; on failure block
    //    new opens for this tick (`return true`) and keep retrying on next ticks
    //    until REST confirms both legs are flat.
    tokio::time::sleep(Duration::from_millis(confirm_delay_ms)).await;

    let (Some(adapter_a), Some(adapter_b)) = (
        deps.exec.sync.adapter(&leg_a.account_id),
        deps.exec.sync.adapter(&leg_b.account_id),
    ) else {
        return false;
    };
    let (rest_pos_a, rest_pos_b) =
        match crate::reconcile::fetch_pair_positions_authoritative_opt(&adapter_a, &adapter_b).await
        {
            Ok(pair) => pair,
            Err(reason) => {
                deps.exec.bus.log(
                    "warn",
                    "策略",
                    format!(
                        "[敞口补平] 策略 {} 本地异常（A={}, B={}），{reason}，按 NaN 中止平仓并阻断新开仓",
                        inst.display_tag(),
                        crate::core::util::fmt_num(net_a),
                        crate::core::util::fmt_num(net_b)
                    ),
                );
                // H11: abort blind flatten (NaN-safe), but return `true` so the
                // runner blocks new opening orders until REST confirms clean state.
                return true;
            }
        };

    let now2 = now_ms();
    let (Some(live_a2), Some(live_b2)) = (
        live_of(&deps.exec, &leg_a.account_id),
        live_of(&deps.exec, &leg_b.account_id),
    ) else {
        return false;
    };
    if live_a2.status != "connected"
        || live_b2.status != "connected"
        || live_a2.degraded
        || live_b2.degraded
        || live_a2.ts <= 0
        || live_b2.ts <= 0
        || has_inflight_order(&deps.exec, &inst.id)
        || fresh_unresolved(&deps.exec, &inst.id, now2).is_some()
        || reconcile.in_grace(&leg_a.account_id)
        || reconcile.in_grace(&leg_b.account_id)
    {
        return false;
    }

    let signed_from_slice = |positions: &[crate::core::types::LivePosition], sym: &str| -> f64 {
        positions
            .iter()
            .filter(|p| p.symbol == sym)
            .map(|p| if p.side == "long" { p.qty } else { -p.qty })
            .sum()
    };
    let net_a2 = match &rest_pos_a {
        Some(pos) => signed_from_slice(pos, &leg_a.symbol),
        None => net_qty(&live_a2, &leg_a.symbol),
    };
    let net_b2 = match &rest_pos_b {
        Some(pos) => signed_from_slice(pos, &leg_b.symbol),
        None => net_qty(&live_b2, &leg_b.symbol),
    };
    let Some(anomaly2) = detect_anomaly(net_a2, step_a, net_b2, step_b) else {
        if is_flat(net_a2, step_a) && is_flat(net_b2, step_b) {
            clear_dust_state(deps, &inst.id);
        }
        if rest_pos_a.is_some() || rest_pos_b.is_some() {
            deps.exec.bus.log(
                "warn",
                "策略",
                format!(
                    "[敞口补平] 策略 {} 本地缓存异常（A={}, B={}），交易所 REST 实查双边正常（A={}, B={}），已拦截误平并触发同步",
                    inst.display_tag(),
                    crate::core::util::fmt_num(net_a),
                    crate::core::util::fmt_num(net_b),
                    crate::core::util::fmt_num(net_a2),
                    crate::core::util::fmt_num(net_b2)
                ),
            );
            adapter_a.wake_sync();
            adapter_b.wake_sync();
        }
        return false;
    };

    let origin = format!("strategy:{}", inst.id);
    let mark_of = |live: &crate::core::types::AccountLive, exchange_id: &str, sym: &str| {
        fallback_px_for(&deps.exec, Some(live), exchange_id, sym)
    };

    match anomaly2 {
        ExposureAnomaly::AZeroBOpen | ExposureAnomaly::BZeroAOpen => {
            let (naked_leg, naked_qty, fallback_px, naked_lev) =
                if anomaly2 == ExposureAnomaly::AZeroBOpen {
                    (
                        leg_b,
                        net_b2,
                        mark_of(&live_b2, &leg_b.exchange_id, &leg_b.symbol),
                        policy.leverage_b,
                    )
                } else {
                    (
                        leg_a,
                        net_a2,
                        mark_of(&live_a2, &leg_a.exchange_id, &leg_a.symbol),
                        policy.leverage_a,
                    )
                };
            if is_bump_tried(deps, &inst.id, &naked_leg.symbol) {
                return true;
            }
            let original_side = if naked_qty > 0.0 { "buy" } else { "sell" };
            match rescue_orphan_with_base(
                &deps.exec,
                naked_leg,
                original_side,
                naked_qty.abs(),
                fallback_px,
                &origin,
                policy.base_slippage_bps,
            )
            .await
            {
                Ok(info) => {
                    clear_dust_state(deps, &inst.id);
                    let exit_a = if anomaly2 == ExposureAnomaly::BZeroAOpen {
                        info.average_fill_price.or(info.price).unwrap_or(fallback_px)
                    } else {
                        mark_of(&live_a2, &leg_a.exchange_id, &leg_a.symbol)
                    };
                    let exit_b = if anomaly2 == ExposureAnomaly::AZeroBOpen {
                        info.average_fill_price.or(info.price).unwrap_or(fallback_px)
                    } else {
                        mark_of(&live_b2, &leg_b.exchange_id, &leg_b.symbol)
                    };
                    record_round_close(deps, inst, None, exit_a, exit_b, "orphan_flatten", now2, None, None);
                    adapter_a.wake_sync();
                    adapter_b.wake_sync();
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[敞口补平] 策略 {} 经交易所 REST 权威复核确认单边裸仓（A={}, B={}），已市价平仓，策略保持运行继续监控",
                            inst.display_tag(),
                            crate::core::util::fmt_num(net_a2),
                            crate::core::util::fmt_num(net_b2)
                        ),
                    );
                }
                Err(e) if execution::is_min_notional_rejection(&e) => {
                    if mark_bump_tried(deps, &inst.id, &naked_leg.symbol) {
                        match execution::bump_and_flatten_leg(
                            &deps.exec,
                            &naked_leg.account_id,
                            &naked_leg.exchange_id,
                            &naked_leg.symbol,
                            original_side,
                            naked_qty.abs(),
                            fallback_px,
                            naked_lev,
                            &origin,
                            policy.base_slippage_bps,
                        )
                        .await
                        {
                            Ok(info) => {
                                clear_dust_state(deps, &inst.id);
                                let exit_a = if anomaly2 == ExposureAnomaly::BZeroAOpen {
                                    info.average_fill_price.or(info.price).unwrap_or(fallback_px)
                                } else {
                                    mark_of(&live_a2, &leg_a.exchange_id, &leg_a.symbol)
                                };
                                let exit_b = if anomaly2 == ExposureAnomaly::AZeroBOpen {
                                    info.average_fill_price.or(info.price).unwrap_or(fallback_px)
                                } else {
                                    mark_of(&live_b2, &leg_b.exchange_id, &leg_b.symbol)
                                };
                                record_round_close(
                                    deps,
                                    inst,
                                    None,
                                    exit_a,
                                    exit_b,
                                    "orphan_flatten",
                                    now2,
                                    None,
                                    None,
                                );
                                adapter_a.wake_sync();
                                adapter_b.wake_sync();
                                deps.exec.bus.log(
                                    "warn",
                                    "策略",
                                    format!(
                                        "[敞口补平] 策略 {} 单边裸尾仓（A={}, B={}）全平遇最小名义拒单，已触发凑单全平归零，策略保持运行",
                                        inst.display_tag(),
                                        crate::core::util::fmt_num(net_a2),
                                        crate::core::util::fmt_num(net_b2)
                                    ),
                                );
                            }
                            Err(e2) => {
                                adapter_a.wake_sync();
                                adapter_b.wake_sync();
                                deps.exec.bus.log(
                                    "error",
                                    "策略",
                                    format!(
                                        "[敞口补平] 策略 {} 单边裸尾仓（A={}, B={}）凑单全平失败：{e2}，已停手不再循环重试",
                                        inst.display_tag(),
                                        crate::core::util::fmt_num(net_a2),
                                        crate::core::util::fmt_num(net_b2)
                                    ),
                                );
                            }
                        }
                    }
                }
                Err(e) => {
                    adapter_a.wake_sync();
                    adapter_b.wake_sync();
                    deps.exec.bus.log(
                        "error",
                        "策略",
                        format!(
                            "[敞口补平] 策略 {} 单边裸仓（A={}, B={}）本次平仓失败：{e}，已暂停开新仓并将持续自动重试直至归零",
                            inst.display_tag(),
                            crate::core::util::fmt_num(net_a2),
                            crate::core::util::fmt_num(net_b2)
                        ),
                    );
                }
            }
        }
        ExposureAnomaly::Imbalanced { a_heavier } => {
            let excess = exact_excess(net_a2, net_b2);
            let (heavy_leg, heavy_net, heavy_px, heavy_step, lighter_leg, lighter_net, lighter_px, lighter_step, lighter_lev) =
                if a_heavier {
                    (
                        leg_a,
                        net_a2,
                        mark_of(&live_a2, &leg_a.exchange_id, &leg_a.symbol),
                        step_a,
                        leg_b,
                        net_b2,
                        mark_of(&live_b2, &leg_b.exchange_id, &leg_b.symbol),
                        step_b,
                        policy.leverage_b,
                    )
                } else {
                    (
                        leg_b,
                        net_b2,
                        mark_of(&live_b2, &leg_b.exchange_id, &leg_b.symbol),
                        step_b,
                        leg_a,
                        net_a2,
                        mark_of(&live_a2, &leg_a.exchange_id, &leg_a.symbol),
                        step_a,
                        policy.leverage_a,
                    )
                };
            if is_dust_exempt(deps, &inst.id, &heavy_leg.symbol, excess, heavy_step) {
                return false;
            }
            let original_side = if heavy_net > 0.0 { "buy" } else { "sell" };
            match rescue_orphan_with_base(
                &deps.exec,
                heavy_leg,
                original_side,
                excess,
                heavy_px,
                &origin,
                policy.base_slippage_bps,
            )
            .await
            {
                Ok(_) => {
                    clear_dust_exempt(deps, &inst.id);
                    adapter_a.wake_sync();
                    adapter_b.wake_sync();
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[敞口补平] 策略 {} 经 REST 复核确认双腿不等量（A={}, B={}），已按差额补平 {} 数量 {}，策略保持运行",
                            inst.display_tag(),
                            crate::core::util::fmt_num(net_a2),
                            crate::core::util::fmt_num(net_b2),
                            heavy_leg.symbol,
                            crate::core::util::fmt_num(excess)
                        ),
                    );
                }
                Err(e) if execution::is_min_notional_rejection(&e) => {
                    let lighter_side = if lighter_net > 0.0 { "buy" } else { "sell" };
                    match execution::top_up_lighter_leg(
                        &deps.exec,
                        &lighter_leg.account_id,
                        &lighter_leg.exchange_id,
                        &lighter_leg.symbol,
                        lighter_side,
                        excess,
                        lighter_px,
                        lighter_lev,
                        &origin,
                        policy.base_slippage_bps,
                    )
                    .await
                    {
                        Ok((info, aligned_qty))
                            if info.status.is_terminal()
                                && info.filled_quantity >= aligned_qty - 0.5 * lighter_step.max(1e-9) =>
                        {
                            clear_dust_exempt(deps, &inst.id);
                            adapter_a.wake_sync();
                            adapter_b.wake_sync();
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[敞口补平] 策略 {} 较重腿差额 {} 低于最小名义，已通过较轻腿 {} 补仓对齐 {}",
                                    inst.display_tag(),
                                    crate::core::util::fmt_num(excess),
                                    lighter_leg.symbol,
                                    crate::core::util::fmt_num(info.filled_quantity)
                                ),
                            );
                            return false;
                        }
                        Ok((info, _)) if info.filled_quantity > 0.0 => {
                            clear_dust_exempt(deps, &inst.id);
                            adapter_a.wake_sync();
                            adapter_b.wake_sync();
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[敞口补平] 策略 {} 较轻腿 {} 部分补仓 {}，下轮按剩余差额继续处理",
                                    inst.display_tag(),
                                    lighter_leg.symbol,
                                    crate::core::util::fmt_num(info.filled_quantity)
                                ),
                            );
                            return true;
                        }
                        _ => {
                            record_dust_exempt(deps, &inst.id, &heavy_leg.symbol, excess);
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[敞口补平] 策略 {} 双腿不等量差额 {} 双边均低于最小名义限制，已转入持有期豁免（平仓时随整仓归零）",
                                    inst.display_tag(),
                                    crate::core::util::fmt_num(excess)
                                ),
                            );
                            return false;
                        }
                    }
                }
                Err(e) => {
                    adapter_a.wake_sync();
                    adapter_b.wake_sync();
                    deps.exec.bus.log(
                        "error",
                        "策略",
                        format!(
                            "[敞口补平] 策略 {} 双腿不等量（A={}, B={}）差额 {} 本次补平失败：{e}，下轮持续重试",
                            inst.display_tag(),
                            crate::core::util::fmt_num(net_a2),
                            crate::core::util::fmt_num(net_b2),
                            crate::core::util::fmt_num(excess)
                        ),
                    );
                }
            }
        }
        ExposureAnomaly::SameDirection => {
            let side_a = if net_a2 > 0.0 { "buy" } else { "sell" };
            let side_b = if net_b2 > 0.0 { "buy" } else { "sell" };
            let (ra, rb) = tokio::join!(
                rescue_orphan_with_base(
                    &deps.exec,
                    leg_a,
                    side_a,
                    net_a2.abs(),
                    mark_of(&live_a2, &leg_a.exchange_id, &leg_a.symbol),
                    &origin,
                    policy.base_slippage_bps,
                ),
                rescue_orphan_with_base(
                    &deps.exec,
                    leg_b,
                    side_b,
                    net_b2.abs(),
                    mark_of(&live_b2, &leg_b.exchange_id, &leg_b.symbol),
                    &origin,
                    policy.base_slippage_bps,
                ),
            );
            adapter_a.wake_sync();
            adapter_b.wake_sync();
            match (&ra, &rb) {
                (Ok(ia), Ok(ib)) => {
                    let exit_a = ia
                        .average_fill_price
                        .or(ia.price)
                        .unwrap_or_else(|| mark_of(&live_a2, &leg_a.exchange_id, &leg_a.symbol));
                    let exit_b = ib
                        .average_fill_price
                        .or(ib.price)
                        .unwrap_or_else(|| mark_of(&live_b2, &leg_b.exchange_id, &leg_b.symbol));
                    record_round_close(deps, inst, None, exit_a, exit_b, "orphan_flatten", now2, None, None);
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[敞口补平] 策略 {} 经交易所 REST 权威复核确认同向双边敞口（A={}, B={}），已双腿平仓，策略保持运行继续监控",
                            inst.display_tag(),
                            crate::core::util::fmt_num(net_a2),
                            crate::core::util::fmt_num(net_b2)
                        ),
                    );
                }
                _ => {
                    let ea = ra.as_ref().err().map(|s| s.as_str()).unwrap_or("正常");
                    let eb = rb.as_ref().err().map(|s| s.as_str()).unwrap_or("正常");
                    deps.exec.bus.log(
                        "error",
                        "策略",
                        format!(
                            "[敞口补平] 策略 {} 同向双边敞口（A={}, B={}）本次平仓未完全成功（A={ea}, B={eb}），已暂停开新仓并将持续自动重试直至归零",
                            inst.display_tag(),
                            crate::core::util::fmt_num(net_a2),
                            crate::core::util::fmt_num(net_b2),
                        ),
                    );
                }
            }
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::{AccountLive, LivePosition, PriceLevel};
    use crate::strategy::testkit::{self, FakeStrategyAdapter};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    fn make_live(
        account_id: &str,
        adapter_id: &str,
        pos: Option<LivePosition>,
        ts: i64,
    ) -> AccountLive {
        testkit::live_account(account_id, adapter_id, pos.into_iter().collect(), ts)
    }

    fn orphan_harness(
        now: i64,
    ) -> (
        RunnerDeps,
        StrategyInstance,
        Arc<FakeStrategyAdapter>,
        Arc<FakeStrategyAdapter>,
    ) {
        let env = testkit::pair_env(now, testkit::input());
        let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));
        (deps, env.instance, env.fake_a, env.fake_b)
    }

    #[test]
    fn rescue_price_crosses_correct_side_with_slippage() {
        let book = OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(90000.0, 1.0)],
            asks: vec![PriceLevel(90010.0, 1.0)],
            ts: 1000,
        };
        // Buying to close a short crosses the ask (+20 bps).
        let buy_px = aggressive_rescue_price(Some(&book), "buy", 89000.0, 20.0);
        assert!((buy_px - 90010.0 * 1.002).abs() < 1e-9, "{buy_px}");
        // Selling to close a long crosses the bid (-20 bps).
        let sell_px = aggressive_rescue_price(Some(&book), "sell", 91000.0, 20.0);
        assert!((sell_px - 90000.0 * 0.998).abs() < 1e-9, "{sell_px}");
    }

    #[tokio::test]
    async fn holding_orphan_persistent_flattens_and_disables() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);
        // Leg A holds +0.05 BTC while Leg B is flat (persistent naked leg).
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        let handled = check_holding_orphan_with_delay(
            &deps,
            &inst,
            &inst.leg_a,
            &inst.leg_b,
            20,
            RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
        )
        .await;
        assert!(handled, "persistent naked leg must be flattened");
        let placed_a = fake_a.placed.lock().unwrap().clone();
        assert_eq!(placed_a.len(), 1);
        assert_eq!(placed_a[0].side, "sell");
        assert_eq!(placed_a[0].order_type, "ioc");
        assert!(placed_a[0].reduce_only);
        assert!((placed_a[0].quantity - 0.05).abs() < 1e-12);
        assert!(fake_b.placed.lock().unwrap().is_empty());
        let saved = crate::strategy::load_strategies(&deps.db).unwrap();
        assert!(saved[0].enabled, "strategy must remain enabled to keep monitoring after orphan flatten");
    }

    #[tokio::test]
    async fn holding_orphan_transient_zero_recovers_without_flatten() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        // Initially Leg B flashes 0 while Leg A holds +0.05 BTC.
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        // Recover Leg B's position during the confirmation delay.
        let live_map = deps.exec.sync.live_map();
        let (handled, _) = tokio::join!(
            check_holding_orphan_with_delay(
                &deps,
                &inst,
                &inst.leg_a,
                &inst.leg_b,
                80,
                RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
            ),
            async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                let mut m = live_map.write().unwrap();
                m.insert(
                    "acc-b".to_string(),
                    make_live(
                        "acc-b",
                        "entropy",
                        Some(LivePosition {
                            symbol: "io:BTC".into(),
                            side: "short".into(),
                            qty: 0.05,
                            entry_price: 90000.0,
                            mark_price: 90000.0,
                            unrealized_pnl: 0.0,
                        }),
                        now,
                    ),
                );
            }
        );
        assert!(!handled, "transient zero that recovers must not flatten");
        assert!(fake_a.placed.lock().unwrap().is_empty());
        assert!(fake_b.placed.lock().unwrap().is_empty());
        let saved = crate::strategy::load_strategies(&deps.db).unwrap();
        assert!(saved[0].enabled, "strategy must remain enabled");
    }

    #[tokio::test]
    async fn rescue_orphan_escalates_4_step_slippage_ladder_on_misses() {
        let now = now_ms();
        let (deps, inst, fake_a, _fake_b) = orphan_harness(now);
        // Connected account, 0 fill fraction and IOC misses return Canceled so all 4 IOC ladder steps escalate.
        fake_a
            .ioc_miss_canceled
            .store(true, std::sync::atomic::Ordering::Relaxed);
        deps.exec
            .sync
            .live_map()
            .write()
            .unwrap()
            .insert("acc-a".to_string(), make_live("acc-a", "hyperliquid", None, now));
        let err = rescue_orphan_with_base(&deps.exec, &inst.leg_a, "buy", 0.05, 90000.0, "strategy:test", RESCUE_SLIPPAGE_LADDER_BPS[0])
            .await
            .unwrap_err();
        assert!(err.contains("4 档滑点"), "{err}");
        let placed = fake_a.placed.lock().unwrap().clone();
        assert_eq!(placed.len(), 4, "must escalate through all 4 slippage steps");
        // Prices must monotonically decrease for aggressive sell rescue.
        for w in placed.windows(2) {
            assert!(
                w[1].price.unwrap() < w[0].price.unwrap(),
                "sell rescue price must widen downwards: {:?} vs {:?}",
                w[0].price,
                w[1].price
            );
        }
    }

    #[tokio::test]
    async fn holding_orphan_detects_same_direction_double_exposure() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);
        fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert(
                "acc-b".to_string(),
                make_live(
                    "acc-b",
                    "entropy",
                    Some(LivePosition {
                        symbol: "io:BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
        }
        let handled = check_holding_orphan_with_delay(
            &deps,
            &inst,
            &inst.leg_a,
            &inst.leg_b,
            20,
            RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
        )
        .await;
        assert!(handled, "same-direction exposure must be flattened");
        assert_eq!(fake_a.placed.lock().unwrap().len(), 1);
        assert_eq!(fake_b.placed.lock().unwrap().len(), 1);
        assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    }

    #[tokio::test]
    async fn holding_orphan_aborts_when_rest_shows_hedged_despite_stale_ws_zero() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 4.46,
                        entry_price: 36.04,
                        mark_price: 36.04,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        *fake_a.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 4.46,
            entry_price: 36.04,
            mark_price: 36.04,
            unrealized_pnl: 0.0,
        }]));
        *fake_b.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
            symbol: "io:BTC".into(),
            side: "short".into(),
            qty: 4.46,
            entry_price: 36.10,
            mark_price: 36.04,
            unrealized_pnl: 0.26,
        }]));

        let handled = check_holding_orphan_with_delay(
            &deps,
            &inst,
            &inst.leg_a,
            &inst.leg_b,
            10,
            RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
        )
        .await;
        assert!(!handled, "REST-confirmed hedged position must NEVER be flattened");
        assert!(fake_a.placed.lock().unwrap().is_empty());
        assert!(fake_b.placed.lock().unwrap().is_empty());
        assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    }

    #[tokio::test]
    async fn holding_orphan_aborts_when_rest_confirm_fails() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 4.46,
                        entry_price: 36.04,
                        mark_price: 36.04,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        *fake_a.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 4.46,
            entry_price: 36.04,
            mark_price: 36.04,
            unrealized_pnl: 0.0,
        }]));
        *fake_b.rest_positions.lock().unwrap() = Some(Err("timeout".to_string()));

        let handled = check_holding_orphan_with_delay(
            &deps,
            &inst,
            &inst.leg_a,
            &inst.leg_b,
            10,
            RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
        )
        .await;
        assert!(
            handled,
            "H11: REST error must block new opens while aborting blind flatten"
        );
        assert!(fake_a.placed.lock().unwrap().is_empty());
        assert!(fake_b.placed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn holding_orphan_failure_keeps_strategy_enabled_for_auto_retry() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        fake_a
            .ioc_miss_canceled
            .store(true, std::sync::atomic::Ordering::Relaxed);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        let handled = check_holding_orphan_with_delay(
            &deps,
            &inst,
            &inst.leg_a,
            &inst.leg_b,
            10,
            RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
        )
        .await;
        assert!(handled, "failed flatten must still block new opens on this tick");
        assert!(fake_b.placed.lock().unwrap().is_empty());
        assert!(
            crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled,
            "strategy must stay enabled on flatten failure so subsequent ticks keep retrying"
        );
    }

    #[test]
    fn detect_anomaly_catches_imbalanced_opposite_legs() {
        // Real incident: Arcus +2.2 vs Lighter -187.0 (184.8 naked exposure)
        assert_eq!(
            detect_anomaly(2.2, 0.1, -187.0, 0.1),
            Some(ExposureAnomaly::Imbalanced { a_heavier: false })
        );
        assert_eq!(
            detect_anomaly(187.0, 0.1, -2.2, 0.1),
            Some(ExposureAnomaly::Imbalanced { a_heavier: true })
        );
        // Matched opposite legs stay clean
        assert_eq!(detect_anomaly(187.0, 0.1, -187.0, 0.1), None);
        // Sub-step rounding dust (< step) is ignored
        assert_eq!(detect_anomaly(10.0, 0.1, -10.05, 0.1), None);
    }

    #[test]
    fn min_notional_rejection_matches_all_venues_and_local() {
        for msg in [
            "Order must have minimum value of $10",
            "Filter failure: MIN_NOTIONAL",
            "code -4164: notional must be no smaller than 5",
            "min_quote_amount not met",
            "order value too low",
            "minOrderNotional violated",
            "below minimum size",
            "订单名义价值低于该标的最小值 $10",
        ] {
            assert!(execution::is_min_notional_rejection(msg), "should match: {msg}");
        }
        assert!(!execution::is_min_notional_rejection("request timed out"));
        assert!(!execution::is_min_notional_rejection("insufficient margin"));
    }

    #[tokio::test]
    async fn dust_step_1_min_notional_falls_back_to_step_2_lighter_top_up() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        // Leg A has $10 min_notional; Leg B has $5 min_notional (e.g. AsterDEX/Arcus).
        // Excess 0.06 @ $100 = $6 -> rejected on Leg A (< $10), succeeds on Leg B (>= $5).
        *fake_a.min_notional_usd.lock().unwrap() = Some(10.0);
        fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
        let mut row_b = deps
            .exec
            .catalog
            .get_exact("entropy", "io:BTC")
            .expect("io:BTC row");
        row_b.min_notional = Some(5.0);
        deps.exec.catalog.store(
            "entropy",
            vec![crate::core::market::MarketInfo::assemble(
                &row_b,
                &crate::core::market::Quote::default(),
            )],
        );
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "short".into(),
                        qty: 0.99,
                        entry_price: 100.0,
                        mark_price: 100.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert(
                "acc-b".to_string(),
                make_live(
                    "acc-b",
                    "entropy",
                    Some(LivePosition {
                        symbol: "io:BTC".into(),
                        side: "long".into(),
                        qty: 0.93,
                        entry_price: 100.0,
                        mark_price: 100.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
        }
        // Inject 100.0 books so IOC pricing is ~$100 (0.06 * 100 = $6).
        deps.exec.streams.inject_book(
            &("hyperliquid".into(), "BTC".into()),
            OrderBook {
                adapter_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                bids: vec![PriceLevel(99.9, 10.0)],
                asks: vec![PriceLevel(100.1, 10.0)],
                ts: now,
            },
        );
        deps.exec.streams.inject_book(
            &("entropy".into(), "io:BTC".into()),
            OrderBook {
                adapter_id: "entropy".into(),
                symbol: "io:BTC".into(),
                bids: vec![PriceLevel(99.9, 10.0)],
                asks: vec![PriceLevel(100.1, 10.0)],
                ts: now,
            },
        );

        let handled = check_holding_orphan_with_delay(
            &deps,
            &inst,
            &inst.leg_a,
            &inst.leg_b,
            10,
            RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
        )
        .await;
        assert!(!handled, "Step 2 lighter-leg top-up succeeded, should unblock strategy");
        // Leg A stopped at step 1 (1 attempt, NOT 4 ladder steps!).
        assert_eq!(fake_a.placed.lock().unwrap().len(), 1);
        // Leg B placed 1 same-direction buy (reduce_only = false) for 0.06.
        let pb = fake_b.placed.lock().unwrap().clone();
        assert_eq!(pb.len(), 1);
        assert_eq!(pb[0].side, "buy");
        assert!(!pb[0].reduce_only);
        assert!((pb[0].quantity - 0.06).abs() < 1e-9);
        assert!(deps.dust_exempt.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn dust_step_3_exempts_both_min_notional_and_retriggers_on_growth() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        *fake_a.min_notional_usd.lock().unwrap() = Some(10.0);
        *fake_b.min_notional_usd.lock().unwrap() = Some(10.0);
        deps.exec.streams.inject_book(
            &("hyperliquid".into(), "BTC".into()),
            OrderBook {
                adapter_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                bids: vec![PriceLevel(99.9, 10.0)],
                asks: vec![PriceLevel(100.1, 10.0)],
                ts: now,
            },
        );
        deps.exec.streams.inject_book(
            &("entropy".into(), "io:BTC".into()),
            OrderBook {
                adapter_id: "entropy".into(),
                symbol: "io:BTC".into(),
                bids: vec![PriceLevel(99.9, 10.0)],
                asks: vec![PriceLevel(100.1, 10.0)],
                ts: now,
            },
        );
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "short".into(),
                        qty: 0.99,
                        entry_price: 100.0,
                        mark_price: 100.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert(
                "acc-b".to_string(),
                make_live(
                    "acc-b",
                    "entropy",
                    Some(LivePosition {
                        symbol: "io:BTC".into(),
                        side: "long".into(),
                        qty: 0.98,
                        entry_price: 100.0,
                        mark_price: 100.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
        }
        let policy = RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 };
        // Round 1: Step 1 (leg A) fails min-notional -> Step 2 (leg B) fails min-notional -> Step 3 exempts & returns false.
        let h1 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
        assert!(!h1, "Step 3 exemption must not block strategy");
        assert!(deps.dust_exempt.lock().unwrap().contains_key(&inst.id));
        let rest_calls_after_1 = fake_a
            .rest_position_calls
            .load(std::sync::atomic::Ordering::SeqCst);
        let placed_a_1 = fake_a.placed.lock().unwrap().len();

        // Round 2: Pre-REST fast path returns false with ZERO new REST calls and ZERO new orders!
        let h2 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
        assert!(!h2);
        assert_eq!(
            fake_a.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst),
            rest_calls_after_1,
            "exempted dust must bypass REST fetch"
        );
        assert_eq!(fake_a.placed.lock().unwrap().len(), placed_a_1);

        // Round 3: Excess grows to 0.05 -> must re-trigger Step 1!
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.get_mut("acc-a").unwrap().positions[0].qty = 1.03;
        }
        let _ = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
        assert!(
            fake_a.placed.lock().unwrap().len() > placed_a_1,
            "grown excess must re-trigger rescue"
        );
    }

    #[tokio::test]
    async fn dust_step_5_bump_and_flatten_runs_once_and_guards_zero_fill() {
        let now = now_ms();
        let (deps, inst, fake_a, fake_b) = orphan_harness(now);
        *fake_b.min_notional_usd.lock().unwrap() = Some(10.0);
        // Simulate 0-fill IOC on bump -> must NOT send enlarged flatten order, and must NOT loop!
        fake_b
            .ioc_miss_canceled
            .store(true, std::sync::atomic::Ordering::Relaxed);
        deps.exec.streams.inject_book(
            &("entropy".into(), "io:BTC".into()),
            OrderBook {
                adapter_id: "entropy".into(),
                symbol: "io:BTC".into(),
                bids: vec![PriceLevel(99.9, 10.0)],
                asks: vec![PriceLevel(100.1, 10.0)],
                ts: now,
            },
        );
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert("acc-a".to_string(), make_live("acc-a", "hyperliquid", None, now));
            m.insert(
                "acc-b".to_string(),
                make_live(
                    "acc-b",
                    "entropy",
                    Some(LivePosition {
                        symbol: "io:BTC".into(),
                        side: "long".into(),
                        qty: 0.01,
                        entry_price: 100.0,
                        mark_price: 100.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
        }
        let policy = RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 };
        let _ = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
        // Placed: 1 reduce_only attempt (rejected min-notional) + 1 bump attempt (0 fill) = 2 orders, NO enlarged flatten!
        let pb = fake_b.placed.lock().unwrap().clone();
        assert_eq!(pb.len(), 2, "must place Step 4 reduce_only + Step 5 bump only: {pb:?}");
        assert!(pb[0].reduce_only);
        assert!(!pb[1].reduce_only);
        assert!(deps.dust_bump_tried.lock().unwrap().contains_key(&inst.id));

        // Second tick: already tried -> ZERO additional orders (no infinite loop)!
        let _ = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
        assert_eq!(fake_b.placed.lock().unwrap().len(), 2);
        assert!(fake_a.placed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn instant_strategy_rescue_uses_20bps_not_spread_10bps() {
        let now = now_ms();
        let (deps, mut inst, fake_a, _fake_b) = orphan_harness(now);
        inst.kind = "spread_instant".into();
        inst.params.hedge_slippage_bps = 10.0;
        let mut ip = testkit::instant_params();
        ip.hedge_slippage_bps = 20.0;
        inst.instant_params = Some(ip);

        let policy = crate::strategy::instant::rescue_policy(&inst);
        assert!((policy.base_slippage_bps - 20.0).abs() < 1e-9);

        fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".to_string(),
                make_live(
                    "acc-a",
                    "hyperliquid",
                    Some(LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                    }),
                    now,
                ),
            );
            m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
        }
        let handled = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
        assert!(handled);
        let placed_a = fake_a.placed.lock().unwrap().clone();
        assert_eq!(placed_a.len(), 1);
        // Best bid is 90000.0; 20 bps sell crossing => 90000 * (1 - 0.0020) = 89820.0 (vs 10 bps => 89910.0).
        let px = placed_a[0].price.unwrap();
        assert!((px - 89820.0).abs() < 1.0, "expected ~89820 (20 bps), got {px}");
    }
}