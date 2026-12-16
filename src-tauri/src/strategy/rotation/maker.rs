//! Automatic low-cost Maker + IOC hedge execution for funding-rate rotation.
//!
//! All order placements and cancellations go strictly through `crate::execution`
//! (`place_order` / `cancel_order`) with `origin = "strategy:<id>"`.

use std::time::Duration;

use rust_decimal::prelude::ToPrimitive;

use crate::core::precision::{align_down, align_up, to_decimal};
use crate::core::types::{OrderBook, OrderInfo};
use crate::execution::{self, PlaceIntent};

use super::risk::{book_mid_px, round_trip_cost_bps};
use super::{HedgeDirection, RotationParams};
use crate::strategy::guard::spec_for;
use crate::strategy::rescue::{self, PairSettlementPlan, RescuePolicy};
use crate::strategy::runtime::{top_up_isolated_legs_after_open, RunnerDeps};
use crate::strategy::StrategyInstance;

/// Default wait window (ms) for a passive Maker leg to fill before canceling & falling back to IOC.
pub const DEFAULT_MAKER_WAIT_MS: u64 = 2_000;

/// Automatic leg execution choice (no manual 3-way switch).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionLegChoice {
    /// Post passive `post_only` on leg A, hedge fills via IOC on leg B.
    MakerA,
    /// Post passive `post_only` on leg B, hedge fills via IOC on leg A.
    MakerB,
    /// Fire concurrent IOC orders on both legs.
    ConcurrentIoc,
}

fn l1_half_spread_bps(book: &OrderBook) -> Option<f64> {
    let bid = book.bids.first()?.0;
    let ask = book.asks.first()?.0;
    if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || ask <= bid {
        return None;
    }
    let mid = (bid + ask) * 0.5;
    let half = (ask - bid) * 0.5 / mid * 10_000.0;
    if half.is_finite() && half > 0.0 {
        Some(half)
    } else {
        None
    }
}

/// Pure execution leg selector: compares one-way taker cost (L1 half-spread + fee)
/// across both legs and assigns the higher-cost side as Maker when `post_only` is
/// supported and books are valid/non-crossed. Emergency closes/rollbacks always
/// use `ConcurrentIoc`.
pub fn choose_execution_legs(
    book_a: &OrderBook,
    book_b: &OrderBook,
    fee_bps_a: f64,
    fee_bps_b: f64,
    post_only_a: bool,
    post_only_b: bool,
    emergency: bool,
) -> ExecutionLegChoice {
    if emergency || (!post_only_a && !post_only_b) {
        return ExecutionLegChoice::ConcurrentIoc;
    }
    let (Some(spread_a), Some(spread_b)) = (l1_half_spread_bps(book_a), l1_half_spread_bps(book_b))
    else {
        return ExecutionLegChoice::ConcurrentIoc;
    };
    let fa = if fee_bps_a.is_finite() { fee_bps_a } else { 0.0 };
    let fb = if fee_bps_b.is_finite() { fee_bps_b } else { 0.0 };
    let cost_a = spread_a + fa;
    let cost_b = spread_b + fb;

    match (post_only_a, post_only_b) {
        (true, true) => {
            if cost_a >= cost_b {
                ExecutionLegChoice::MakerA
            } else {
                ExecutionLegChoice::MakerB
            }
        }
        (true, false) => ExecutionLegChoice::MakerA,
        (false, true) => ExecutionLegChoice::MakerB,
        (false, false) => ExecutionLegChoice::ConcurrentIoc,
    }
}

/// Passive BBO price strictly inside the book (never crosses the opposing touch).
fn passive_maker_price(book: &OrderBook, side: &str, tick: f64) -> Option<f64> {
    let bid = book.bids.first()?.0;
    let ask = book.asks.first()?.0;
    if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || ask <= bid {
        return None;
    }
    let tick_dec = to_decimal(tick);
    if side == "buy" {
        let px = if tick_dec > rust_decimal::Decimal::ZERO {
            align_down(to_decimal(bid), tick_dec).to_f64()?
        } else {
            bid
        };
        if px.is_finite() && px > 0.0 && px < ask {
            Some(px)
        } else {
            None
        }
    } else {
        let px = if tick_dec > rust_decimal::Decimal::ZERO {
            align_up(to_decimal(ask), tick_dec).to_f64()?
        } else {
            ask
        };
        if px.is_finite() && px > 0.0 && px > bid {
            Some(px)
        } else {
            None
        }
    }
}

/// Aggressive IOC limit price with slippage protection.
pub(crate) fn ioc_price(book: &OrderBook, side: &str, slippage_bps: f64) -> Option<f64> {
    let bid = book.bids.first()?.0;
    let ask = book.asks.first()?.0;
    if !bid.is_finite() || !ask.is_finite() || bid <= 0.0 || ask <= bid {
        return None;
    }
    let slip = if slippage_bps.is_finite() && slippage_bps > 0.0 {
        slippage_bps / 10_000.0
    } else {
        0.002
    };
    let px = if side == "buy" {
        ask * (1.0 + slip)
    } else {
        bid * (1.0 - slip)
    };
    if px.is_finite() && px > 0.0 {
        Some(px)
    } else {
        None
    }
}

/// Summary of a completed rotation open cycle.
#[derive(Clone, Debug)]
pub struct RotationOpenOutcome {
    pub filled_qty: f64,
    pub avg_px_a: f64,
    pub avg_px_b: f64,
    pub used_maker: bool,
}

fn fill_px_or(info: &OrderInfo, fallback: f64) -> f64 {
    info.average_fill_price
        .or(info.price)
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(fallback)
}

fn rescue_policy(params: &RotationParams, eff_lev: f64) -> RescuePolicy {
    RescuePolicy {
        base_slippage_bps: params.hedge_slippage_bps.max(1.0),
        leverage_a: eff_lev.max(1.0),
        leverage_b: eff_lev.max(1.0),
    }
}

/// Execute a rotation entry using automatic Maker+IOC selection (with timeout
/// cancel + IOC fallback), pair settlement reconciliation, and isolated-margin top-up.
#[allow(clippy::too_many_arguments)]
pub async fn execute_rotation_open(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    params: &RotationParams,
    direction: HedgeDirection,
    qty: f64,
    eff_lev: f64,
    book_a: &OrderBook,
    book_b: &OrderBook,
    post_only_a: bool,
    post_only_b: bool,
    maker_wait_ms: u64,
) -> Result<RotationOpenOutcome, String> {
    let origin = format!("strategy:{}", inst.id);
    let (side_a, side_b) = direction.leg_sides();
    let choice = choose_execution_legs(
        book_a,
        book_b,
        params.fee_bps_a,
        params.fee_bps_b,
        post_only_a,
        post_only_b,
        false,
    );

    if matches!(choice, ExecutionLegChoice::MakerA | ExecutionLegChoice::MakerB) {
        let maker_is_a = choice == ExecutionLegChoice::MakerA;
        let (maker_leg, taker_leg, maker_side, taker_side, maker_book, taker_book) = if maker_is_a {
            (&inst.leg_a, &inst.leg_b, side_a, side_b, book_a, book_b)
        } else {
            (&inst.leg_b, &inst.leg_a, side_b, side_a, book_b, book_a)
        };
        let tick_maker = spec_for(&deps.exec, maker_leg)
            .map(|s| s.tick_size)
            .unwrap_or(0.0);

        if let Some(maker_px) = passive_maker_price(maker_book, maker_side, tick_maker) {
            let maker_res = execution::place_order(
                &deps.exec,
                PlaceIntent {
                    account_id: maker_leg.account_id.clone(),
                    symbol: maker_leg.symbol.clone(),
                    side: maker_side.to_string(),
                    order_type: "post_only".to_string(),
                    quantity: qty,
                    price: maker_px,
                    reduce_only: false,
                    trigger_px: None,
                    tpsl: None,
                    is_market: None,
                    trigger_is_market: None,
                    origin: origin.clone(),
                },
            )
            .await;

            if let Ok(mut maker_info) = maker_res {
                // Poll/await fills up to `maker_wait_ms` (waking on EventBus updates).
                if !maker_info.status.is_terminal() && maker_info.filled_quantity <= 0.0 && maker_wait_ms > 0 {
                    let mut rx = deps.exec.bus.subscribe();
                    let deadline = tokio::time::Instant::now() + Duration::from_millis(maker_wait_ms);
                    loop {
                        if let Some(latest) = deps.exec.orders.get(&maker_info.client_order_id) {
                            maker_info = latest;
                            if maker_info.filled_quantity > 0.0 || maker_info.status.is_terminal() {
                                break;
                            }
                        }
                        let now_inst = tokio::time::Instant::now();
                        if now_inst >= deadline {
                            break;
                        }
                        let step = (deadline - now_inst).min(Duration::from_millis(100));
                        let _ = tokio::time::timeout(step, rx.recv()).await;
                    }
                }

                // Cancel any remaining resting quantity before hedging or falling back.
                if !maker_info.status.is_terminal() {
                    let oid = if !maker_info.order_id.is_empty() {
                        maker_info.order_id.clone()
                    } else {
                        maker_info.client_order_id.clone()
                    };
                    if let Ok(canceled) = execution::cancel_order(
                        &deps.exec,
                        &maker_leg.account_id,
                        &oid,
                        &maker_leg.symbol,
                    )
                    .await
                    {
                        maker_info = canceled;
                    } else if let Some(latest) = deps.exec.orders.get(&maker_info.client_order_id) {
                        maker_info = latest;
                    }
                }

                let filled_maker = maker_info.filled_quantity.max(0.0);
                if filled_maker > 0.0 {
                    // Immediately hedge the exact filled quantity via IOC on the opposite leg.
                    // If the taker book is temporarily invalid, pass Err into finalize_pair_open
                    // so reconcile_pair_immediately / orphan rescue handles the filled maker leg
                    // rather than returning early via `?` and leaving it naked.
                    let latest_taker_book = deps
                        .exec
                        .bus
                        .get_book(&taker_leg.exchange_id, &taker_leg.symbol)
                        .map(|b| (*b).clone())
                        .unwrap_or_else(|| taker_book.clone());
                    let taker_res = match ioc_price(
                        &latest_taker_book,
                        taker_side,
                        params.hedge_slippage_bps,
                    ) {
                        Some(hedge_px) => {
                            execution::place_order(
                                &deps.exec,
                                PlaceIntent {
                                    account_id: taker_leg.account_id.clone(),
                                    symbol: taker_leg.symbol.clone(),
                                    side: taker_side.to_string(),
                                    order_type: "ioc".to_string(),
                                    quantity: filled_maker,
                                    price: hedge_px,
                                    reduce_only: false,
                                    trigger_px: None,
                                    tpsl: None,
                                    is_market: None,
                                    trigger_is_market: None,
                                    origin: origin.clone(),
                                },
                            )
                            .await
                        }
                        None => Err("对冲腿盘口无效，无法计算 IOC 价格".to_string()),
                    };

                    let (ra, rb) = if maker_is_a {
                        (Ok(maker_info.clone()), taker_res)
                    } else {
                        (taker_res, Ok(maker_info.clone()))
                    };
                    return finalize_pair_open(
                        deps, inst, params, side_a, side_b, filled_maker, eff_lev, book_a, book_b,
                        ra, rb, true,
                    )
                    .await;
                }

                // Never fall back to concurrent IOC if Maker cancel has not confirmed a terminal status,
                // otherwise a late Maker fill + IOC fallback can double-open the Maker leg.
                if !maker_info.status.is_terminal() {
                    return Err("Maker 撤单未确认终态，放弃回退 IOC 以防重复开仓".to_string());
                }

                // 0 fill after Maker cancel: verify current books still satisfy round-trip cost before IOC fallback.
                let cur_a = deps
                    .exec
                    .bus
                    .get_book(&inst.leg_a.exchange_id, &inst.leg_a.symbol)
                    .map(|b| (*b).clone())
                    .unwrap_or_else(|| book_a.clone());
                let cur_b = deps
                    .exec
                    .bus
                    .get_book(&inst.leg_b.exchange_id, &inst.leg_b.symbol)
                    .map(|b| (*b).clone())
                    .unwrap_or_else(|| book_b.clone());
                let cost_ok = round_trip_cost_bps(
                    &cur_a,
                    &cur_b,
                    direction,
                    qty,
                    params.fee_bps_a,
                    params.fee_bps_b,
                )
                .is_some_and(|c| c <= params.max_round_trip_cost_bps);
                if !cost_ok {
                    return Err("Maker 超时未成交且当前往返成本超过上限，放弃回退 IOC".to_string());
                }
            }
        }
    }

    // Concurrent IOC fallback (or direct IOC when post_only is unavailable).
    let latest_a = deps
        .exec
        .bus
        .get_book(&inst.leg_a.exchange_id, &inst.leg_a.symbol)
        .map(|b| (*b).clone())
        .unwrap_or_else(|| book_a.clone());
    let latest_b = deps
        .exec
        .bus
        .get_book(&inst.leg_b.exchange_id, &inst.leg_b.symbol)
        .map(|b| (*b).clone())
        .unwrap_or_else(|| book_b.clone());
    let px_a = ioc_price(&latest_a, side_a, params.leg_slippage_bps)
        .ok_or_else(|| "A 腿盘口无效，无法计算 IOC 价格".to_string())?;
    let px_b = ioc_price(&latest_b, side_b, params.leg_slippage_bps)
        .ok_or_else(|| "B 腿盘口无效，无法计算 IOC 价格".to_string())?;

    let (ra, rb) = tokio::join!(
        execution::place_order(
            &deps.exec,
            PlaceIntent {
                account_id: inst.leg_a.account_id.clone(),
                symbol: inst.leg_a.symbol.clone(),
                side: side_a.to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: px_a,
                reduce_only: false,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin: origin.clone(),
            },
        ),
        execution::place_order(
            &deps.exec,
            PlaceIntent {
                account_id: inst.leg_b.account_id.clone(),
                symbol: inst.leg_b.symbol.clone(),
                side: side_b.to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: px_b,
                reduce_only: false,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin,
            },
        ),
    );

    finalize_pair_open(
        deps, inst, params, side_a, side_b, qty, eff_lev, &latest_a, &latest_b, ra, rb, false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn finalize_pair_open(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    params: &RotationParams,
    side_a: &str,
    side_b: &str,
    req_qty: f64,
    eff_lev: f64,
    book_a: &OrderBook,
    book_b: &OrderBook,
    ra: Result<OrderInfo, String>,
    rb: Result<OrderInfo, String>,
    used_maker: bool,
) -> Result<RotationOpenOutcome, String> {
    let policy = rescue_policy(params, eff_lev);
    match rescue::plan_pair_settlement(&ra, &rb, false, req_qty, req_qty) {
        PairSettlementPlan::Aligned => {}
        PairSettlementPlan::CancelThenReconcile { .. }
        | PairSettlementPlan::RescueTerminal { .. } => {
            rescue::reconcile_pair_immediately(
                deps,
                inst,
                &inst.leg_a,
                &inst.leg_b,
                &ra,
                &rb,
                policy,
            )
            .await;
        }
    }

    let fill_a = ra
        .as_ref()
        .map(|i| i.filled_quantity.max(0.0))
        .unwrap_or(0.0);
    let fill_b = rb
        .as_ref()
        .map(|i| i.filled_quantity.max(0.0))
        .unwrap_or(0.0);
    let matched = fill_a.min(fill_b);

    if matched <= 0.0 {
        let err_a = ra.err().unwrap_or_else(|| "0 成交".to_string());
        let err_b = rb.err().unwrap_or_else(|| "0 成交".to_string());
        return Err(format!("双腿开仓未形成有效对冲（A: {err_a} / B: {err_b}）"));
    }

    let fallback_a = book_mid_px(book_a).unwrap_or(0.0);
    let fallback_b = book_mid_px(book_b).unwrap_or(0.0);
    let avg_px_a = ra
        .as_ref()
        .map(|i| fill_px_or(i, fallback_a))
        .unwrap_or(fallback_a);
    let avg_px_b = rb
        .as_ref()
        .map(|i| fill_px_or(i, fallback_b))
        .unwrap_or(fallback_b);

    top_up_isolated_legs_after_open(deps, inst, side_a, side_b, matched, avg_px_a, avg_px_b).await;

    Ok(RotationOpenOutcome {
        filled_qty: matched,
        avg_px_a,
        avg_px_b,
        used_maker,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::PriceLevel;

    fn mk_book(bid: f64, ask: f64) -> OrderBook {
        OrderBook {
            adapter_id: "test".to_string(),
            symbol: "BTC".to_string(),
            bids: vec![PriceLevel(bid, 10.0)],
            asks: vec![PriceLevel(ask, 10.0)],
            ts: 1_000,
        }
    }

    #[test]
    fn choose_execution_legs_picks_higher_cost_maker_and_respects_emergency() {
        let tight = mk_book(99.99, 100.01); // 1 bps half-spread
        let wide = mk_book(99.90, 100.10); // 10 bps half-spread

        // Leg B is wider -> MakerB.
        assert_eq!(
            choose_execution_legs(&tight, &wide, 1.0, 1.0, true, true, false),
            ExecutionLegChoice::MakerB
        );
        // Leg A has much higher fee -> MakerA.
        assert_eq!(
            choose_execution_legs(&tight, &tight, 5.0, 0.5, true, true, false),
            ExecutionLegChoice::MakerA
        );
        // Emergency always uses ConcurrentIoc.
        assert_eq!(
            choose_execution_legs(&tight, &wide, 5.0, 5.0, true, true, true),
            ExecutionLegChoice::ConcurrentIoc
        );
        // Neither supports post_only -> ConcurrentIoc.
        assert_eq!(
            choose_execution_legs(&tight, &wide, 5.0, 5.0, false, false, false),
            ExecutionLegChoice::ConcurrentIoc
        );
    }
}
