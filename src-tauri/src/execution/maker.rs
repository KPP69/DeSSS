//! Maker executor: post-only on one leg, hedge the fill on the other.
//! One entry, no UI / command / strategy change. `qty` is signed:
//! positive buys the maker leg (hedge sells), negative sells it.
//! `qty` / `maker_price` must already be step / tick aligned.
//! No per-fill hedging: a partial fill stays exposed until the wait
//! ends (at most `fill_timeout`, suggested 1–2 s); only the total
//! filled quantity is hedged. The wait polls the order store
//! (`orderUpdates` already writes into it). A post-only crossing
//! rejection (`badAloPxRejected` → `Rejected`) is "no fill, no
//! exposure", never `Unresolved`. Positions flow through the D10 chain;
//! this only checks the two legs match within one step.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::core::precision::{is_aligned, to_decimal};
use crate::core::types::{LegRef, OrderBook, OrderStatus};

use super::{cancel_order, place_order, ExecDeps, PlaceIntent};

/// Both legs' books must be this fresh (same threshold as the runner).
const BOOK_STALE_MS: i64 = 10_000;
/// Quantity comparison tolerance (fills are step-aligned; this only
/// absorbs f64 → Decimal conversion noise). `Decimal::new` is not a
/// const fn in this rust_decimal version, so this is a function.
fn qty_eps() -> Decimal {
    Decimal::new(1, 9)
}

/// One maker-then-hedge execution.
#[derive(Clone, Debug)]
pub struct MakerHedgeParams {
    pub maker: LegRef,
    pub hedge: LegRef,
    /// Signed quantity: positive buys the maker leg (hedge sells),
    /// negative sells the maker leg (hedge buys).
    pub qty: Decimal,
    /// Post-only limit price on the maker leg (must be tick-aligned).
    pub maker_price: Decimal,
    /// Hedge IOC protection, in bps off the counterparty price.
    pub hedge_protection_bps: f64,
    /// How long to wait for the maker fill before cancelling.
    pub fill_timeout: Duration,
    /// H6: true when closing an existing position (passes `reduce_only` to both
    /// maker and hedge orders so closing can never flip the position or fail on
    /// zero idle isolated margin).
    pub reduce_only: bool,
}

/// Where a run failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    PreCheck,
    PlaceMaker,
    Cancel,
    Hedge,
    ReduceOnly,
}

#[derive(Clone, Debug)]
pub enum MakerHedgeOutcome {
    FilledAndHedged {
        maker_filled: Decimal,
        hedge_filled: Decimal,
        hedge_avg_px: Option<f64>,
    },
    CanceledNoFill,
    CanceledPartial {
        maker_filled: Decimal,
        hedge_filled: Decimal,
        hedge_avg_px: Option<f64>,
        /// Maker quantity that never filled.
        residual: Decimal,
    },
    Failed {
        stage: Stage,
        err: String,
    },
}

enum WaitExit {
    Filled,
    Rejected,
    Terminal,
    Timeout,
}

fn find_book(deps: &ExecDeps, leg: &LegRef) -> Option<Arc<OrderBook>> {
    deps.bus.get_book(&leg.exchange_id, &leg.symbol)
}

/// (tick, step) for a leg from the catalog (O(1) exact lookup).
fn spec_for(deps: &ExecDeps, leg: &LegRef) -> Option<(Decimal, Decimal)> {
    let ins = deps.catalog.get_exact(&leg.exchange_id, &leg.symbol)?;
    let tick = ins
        .tick_size
        .map(to_decimal)
        .filter(|t| *t > Decimal::ZERO)?;
    let step = ins
        .step_size
        .map(to_decimal)
        .filter(|s| *s > Decimal::ZERO)?;
    Some((tick, step))
}

/// Hedge / reduce-only IOC price: the counterparty price ± protection,
/// widened by `widen_ticks` ticks in the aggressive direction. `None`
/// when the leg's book is missing or stale.
fn counter_price(
    deps: &ExecDeps,
    leg: &LegRef,
    side: &str,
    protection_bps: f64,
    widen_ticks: i64,
) -> Option<Decimal> {
    let now = crate::core::util::now_ms();
    let book = find_book(deps, leg)?;
    let alive = deps
        .streams
        .last_update_at(&(leg.exchange_id.clone(), leg.symbol.clone()))
        .unwrap_or(0);
    if now - book.ts.max(alive) > BOOK_STALE_MS {
        return None;
    }
    let prot = to_decimal(protection_bps) / Decimal::new(10_000, 0);
    let tick = spec_for(deps, leg).map(|(t, _)| t).unwrap_or(Decimal::ZERO);
    if side == "sell" {
        let bid = to_decimal(book.bids.first().map(|l| l.0)?);
        Some(bid * (Decimal::ONE - prot) - tick * Decimal::from(widen_ticks))
    } else {
        let ask = to_decimal(book.asks.first().map(|l| l.0)?);
        Some(ask * (Decimal::ONE + prot) + tick * Decimal::from(widen_ticks))
    }
}

struct IocOutcome {
    filled: Decimal,
    avg_px: Option<f64>,
    settled: bool,
    status: OrderStatus,
}

/// One IOC attempt on a leg. Returns the filled quantity and whether the
/// order reached a terminal state (C8: non-terminal `Submitted`/`Unresolved`
/// must never trigger a blind retry or `close_residual`).
async fn place_ioc(
    deps: &ExecDeps,
    leg: &LegRef,
    side: &str,
    qty: Decimal,
    price: Decimal,
    reduce_only: bool,
    origin: &str,
) -> Result<IocOutcome, String> {
    let info = place_order(
        deps,
        PlaceIntent {
            account_id: leg.account_id.clone(),
            symbol: leg.symbol.clone(),
            side: side.to_string(),
            order_type: "ioc".to_string(),
            quantity: qty.to_f64().unwrap_or(0.0),
            price: price.to_f64().unwrap_or(0.0),
            reduce_only,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: origin.to_string(),
        },
    )
    .await?;
    let cloid = info.client_order_id.clone();
    let latest = deps.orders.get(&cloid).unwrap_or(info);
    Ok(IocOutcome {
        filled: to_decimal(latest.filled_quantity),
        avg_px: latest.average_fill_price.or(latest.price),
        settled: latest.status.is_terminal(),
        status: latest.status,
    })
}

/// Close the unhedged remainder on the maker leg with a reduce-only
/// IOC. `Ok(closed)` returns the filled close quantity; `Err` means
/// the order failed to place.
async fn close_residual(
    deps: &ExecDeps,
    params: &MakerHedgeParams,
    maker_side: &str,
    residual: Decimal,
    origin: &str,
) -> Result<Decimal, String> {
    // N11: use the 4-step reduce-only rescue ladder so residual exposure is
    // flattened down to `is_flat` instead of accepting a tiny partial fill.
    let residual_f = residual.to_f64().unwrap_or(0.0);
    if residual_f <= 0.0 {
        return Ok(Decimal::ZERO);
    }
    let fallback_px = params.maker_price.to_f64().unwrap_or(0.0);
    let base_slip = params
        .hedge_protection_bps
        .to_f64()
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(20.0);
    super::flatten_leg_ladder(
        deps,
        &params.maker.account_id,
        &params.maker.exchange_id,
        &params.maker.symbol,
        maker_side,
        residual_f,
        fallback_px,
        origin,
        base_slip,
    )
    .await?;
    Ok(residual)
}

pub async fn place_maker_then_hedge(
    deps: &ExecDeps,
    params: MakerHedgeParams,
    origin: &str,
) -> MakerHedgeOutcome {
    let failed = |stage: Stage, err: String| MakerHedgeOutcome::Failed { stage, err };
    let is_buy = params.qty > Decimal::ZERO;
    let qty = params.qty.abs();
    if qty <= Decimal::ZERO || params.maker_price <= Decimal::ZERO {
        return failed(Stage::PreCheck, "数量与价格必须大于 0".to_string());
    }
    let maker_side = if is_buy { "buy" } else { "sell" };
    let hedge_side = if is_buy { "sell" } else { "buy" };

    // 1) Pre-check: both books fresh, qty/price already aligned.
    let now = crate::core::util::now_ms();
    let fresh = |leg: &LegRef| {
        let Some(b) = find_book(deps, leg) else {
            return false;
        };
        let alive = deps
            .streams
            .last_update_at(&(leg.exchange_id.clone(), leg.symbol.clone()))
            .unwrap_or(0);
        now - b.ts.max(alive) <= BOOK_STALE_MS
    };
    if !fresh(&params.maker) || !fresh(&params.hedge) {
        return failed(Stage::PreCheck, "盘口不新鲜或未订阅".to_string());
    }
    let (tick, step) = match spec_for(deps, &params.maker) {
        Some(s) => s,
        None => {
            return failed(
                Stage::PreCheck,
                format!("{} 不在标的目录中", params.maker.symbol),
            )
        }
    };
    if !is_aligned(params.maker_price, tick) || !is_aligned(qty, step) {
        return failed(Stage::PreCheck, "数量或价格未按步长对齐".to_string());
    }

    // 2) Post-only limit on the maker leg, carrying the caller's origin.
    let placed = match place_order(
        deps,
        PlaceIntent {
            account_id: params.maker.account_id.clone(),
            symbol: params.maker.symbol.clone(),
            side: maker_side.to_string(),
            order_type: "post_only".to_string(),
            quantity: qty.to_f64().unwrap_or(0.0),
            price: params.maker_price.to_f64().unwrap_or(0.0),
            reduce_only: params.reduce_only,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: origin.to_string(),
        },
    )
    .await
    {
        Ok(info) => info,
        // Definite rejection (e.g. crossing the book): no fill, no
        // exposure — never Unresolved.
        Err(e) => return failed(Stage::PlaceMaker, e),
    };
    let cloid = placed.client_order_id.clone();

    // 3) Wait for the fill via event-driven `OrderStore::notifier_for`
    // (<1ms wakeup instead of 200ms polling), bounded by `deadline`.
    let deadline = Instant::now() + params.fill_timeout;
    let tokio_deadline = tokio::time::Instant::from_std(deadline);
    let notifier = deps.orders.notifier_for(&cloid);
    let mut latest = placed.clone();
    let exit = loop {
        // Register the waiter BEFORE checking `orders.get` so a fill
        // arriving between check and await cannot be missed.
        let notified = notifier.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(rec) = deps.orders.get(&cloid) {
            latest = rec;
        }
        let filled = to_decimal(latest.filled_quantity);
        if filled + qty_eps() >= qty {
            break WaitExit::Filled;
        }
        if latest.status == OrderStatus::Rejected {
            break WaitExit::Rejected;
        }
        if latest.status.is_terminal() {
            break WaitExit::Terminal;
        }
        if Instant::now() >= deadline {
            break WaitExit::Timeout;
        }
        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep_until(tokio_deadline) => {
                if let Some(rec) = deps.orders.get(&cloid) {
                    latest = rec;
                }
                let filled = to_decimal(latest.filled_quantity);
                if filled + qty_eps() >= qty {
                    break WaitExit::Filled;
                }
                break WaitExit::Timeout;
            }
        }
    };

    // 4) Timeout with the order still resting: cancel it. A cancel
    // that returns Filled lost the race — the fill stands, and no
    // second cancel is ever sent.
    let mut maker_filled = to_decimal(latest.filled_quantity);
    let mut cancel_err: Option<String> = None;
    let mut unconfirmed_cancel: Option<(String, OrderStatus)> = None;
    if matches!(exit, WaitExit::Timeout) {
        let oid = if latest.order_id.is_empty() {
            cloid.clone()
        } else {
            latest.order_id.clone()
        };
        match cancel_order(deps, &params.maker.account_id, &oid, &params.maker.symbol).await {
            Ok(info) => {
                maker_filled = maker_filled.max(to_decimal(info.filled_quantity));
                if !info.status.is_terminal() {
                    if maker_filled <= qty_eps() {
                        // H1: unconfirmed non-terminal cancel (`Open`/`Submitted`/`Unresolved`)
                        // must NEVER be reported as `CanceledNoFill`.
                        return failed(
                            Stage::Cancel,
                            format!(
                                "撤单结果未确认（当前状态：{}），禁止按无成交跳过",
                                info.status.label_zh()
                            ),
                        );
                    }
                    // Stage 1 (5.2): partial fill with non-terminal cancel — hedge
                    // `maker_filled` first, then retry cancel and escalate to
                    // `Unresolved` + `Failed` if the resting remainder is still live.
                    unconfirmed_cancel = Some((oid.clone(), info.status));
                }
            }
            Err(e) => {
                // N11: even if cancel failed, inspect the latest order state so
                // any partial fill is still hedged instead of left as naked exposure.
                if let Some(rec) = deps.orders.get(&cloid) {
                    maker_filled = maker_filled.max(to_decimal(rec.filled_quantity));
                }
                if maker_filled <= qty_eps() {
                    return failed(Stage::Cancel, e);
                }
                cancel_err = Some(e);
            }
        }
    }
    if maker_filled <= qty_eps() {
        return MakerHedgeOutcome::CanceledNoFill;
    }

    // 5) Hedge the total filled quantity with one IOC at the
    // counterparty price ± protection. If the hedge book went stale,
    // fall through to step 6 so `close_residual` still closes the
    // naked maker leg rather than leaving unhedged exposure.
    let mut hedge_filled = Decimal::ZERO;
    let mut hedge_notional = 0.0f64;
    let mut hedge_px_qty = 0.0f64;
    if let Some(price) = counter_price(
        deps,
        &params.hedge,
        hedge_side,
        params.hedge_protection_bps,
        0,
    ) {
        if let Ok(out) = place_ioc(
            deps,
            &params.hedge,
            hedge_side,
            maker_filled,
            price,
            params.reduce_only,
            origin,
        )
        .await
        {
            if !out.settled {
                // C8: never blind-retry a full hedge or dump the maker leg while
                // the first hedge IOC is still non-terminal (`Submitted`/`Unresolved`).
                return failed(
                    Stage::Hedge,
                    format!(
                        "首次对冲 IOC 仍处于非终态（{}，已成交 {}），禁止盲补与砸盘，转双边 REST 复核",
                        out.status.label_zh(),
                        out.filled
                    ),
                );
            }
            if let Some(px) = out.avg_px.filter(|p| p.is_finite() && *p > 0.0) {
                let q = out.filled.to_f64().unwrap_or(0.0);
                if q > 0.0 {
                    hedge_notional += px * q;
                    hedge_px_qty += q;
                }
            }
            hedge_filled += out.filled;
        }
    }

    // 6) Hedge short: one more IOC, one tick wider, for the remainder;
    // still short: reduce-only on the maker leg for what is left.
    if hedge_filled + qty_eps() < maker_filled {
        let remainder = maker_filled - hedge_filled;
        let widened = counter_price(
            deps,
            &params.hedge,
            hedge_side,
            params.hedge_protection_bps,
            1,
        );
        if let Some(p) = widened {
            if let Ok(out) = place_ioc(
                deps,
                &params.hedge,
                hedge_side,
                remainder,
                p,
                params.reduce_only,
                origin,
            )
            .await
            {
                if !out.settled {
                    // C8: do not fire `close_residual` while widened hedge IOC is unsettled.
                    return failed(
                        Stage::Hedge,
                        format!(
                            "加宽对冲 IOC 仍处于非终态（{}，已成交 {}），禁止砸盘，转双边 REST 复核",
                            out.status.label_zh(),
                            out.filled
                        ),
                    );
                }
                if let Some(px) = out.avg_px.filter(|p| p.is_finite() && *p > 0.0) {
                    let q = out.filled.to_f64().unwrap_or(0.0);
                    if q > 0.0 {
                        hedge_notional += px * q;
                        hedge_px_qty += q;
                    }
                }
                hedge_filled += out.filled;
            }
        }
        if hedge_filled + qty_eps() < maker_filled {
            let left = maker_filled - hedge_filled;
            match close_residual(deps, &params, maker_side, left, origin).await {
                Ok(closed) if closed > qty_eps() => {
                    // The residual was closed, but the hedge itself
                    // failed — the caller must disable the instance.
                    return failed(
                        Stage::Hedge,
                        format!(
                            "对冲未完成（已对冲 {hedge_filled}/{maker_filled}），剩余已 reduce-only 平掉 {closed}"
                        ),
                    );
                }
                Ok(_) => {
                    return failed(
                        Stage::ReduceOnly,
                        format!(
                            "对冲未完成（已对冲 {hedge_filled}/{maker_filled}），reduce-only 平仓未成交（剩余 {left}）"
                        ),
                    );
                }
                Err(e) => return failed(Stage::ReduceOnly, e),
            }
        }
    }

    // 7) The two legs must match within one step; the D10 chain owns
    // the position write-back, this is only a sanity check.
    if (maker_filled - hedge_filled).abs() >= step {
        deps.bus.log(
            "warn",
            "委托",
            format!("做市/对冲数量差超过一步长：做市 {maker_filled} vs 对冲 {hedge_filled}"),
        );
    }
    if let Some((oid, first_status)) = unconfirmed_cancel {
        match cancel_order(deps, &params.maker.account_id, &oid, &params.maker.symbol).await {
            Ok(retry_info) if retry_info.status.is_terminal() => {
                let final_filled = maker_filled.max(to_decimal(retry_info.filled_quantity));
                if final_filled > maker_filled + qty_eps() {
                    return failed(
                        Stage::Hedge,
                        format!(
                            "二次撤单期间挂单新增成交（{} -> {}），转双边 REST 复核补平",
                            maker_filled, final_filled
                        ),
                    );
                }
            }
            retry_res => {
                if let Some(mut rec) = deps.orders.get(&cloid) {
                    if !rec.status.is_terminal() {
                        rec.status = OrderStatus::Unresolved;
                        rec.updated_at = crate::core::util::now_ms();
                        deps.orders.apply_query(&rec);
                    }
                }
                let detail = match retry_res {
                    Ok(info) => format!("仍为非终态（{}）", info.status.label_zh()),
                    Err(e) => format!("二次撤单失败：{e}"),
                };
                return failed(
                    Stage::Cancel,
                    format!(
                        "挂单部分成交后撤单未确认（首次 {}，{detail}），已对冲 {hedge_filled}/{maker_filled}，剩余挂单已标为待确认",
                        first_status.label_zh()
                    ),
                );
            }
        }
    }
    if let Some(err) = cancel_err {
        return failed(
            Stage::Cancel,
            format!("撤单失败（{err}），但已对冲已成交部分 {hedge_filled}/{maker_filled}"),
        );
    }
    let hedge_avg_px = (hedge_px_qty > 0.0).then_some(hedge_notional / hedge_px_qty);
    if maker_filled + qty_eps() >= qty {
        MakerHedgeOutcome::FilledAndHedged {
            maker_filled,
            hedge_filled,
            hedge_avg_px,
        }
    } else {
        MakerHedgeOutcome::CanceledPartial {
            maker_filled,
            hedge_filled,
            hedge_avg_px,
            residual: qty - maker_filled,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::core::market::Instrument;
    use crate::core::types::{AccountLive, LivePosition, OrderBook, PriceLevel};
    use crate::core::util::now_ms;
    use crate::data_engine::realtime::RealtimeEngine;
    use crate::market::catalog::MarketCatalog;
    use crate::market::sync::SyncManager;
    use crate::store::orders::OrderStore;
    use crate::strategy::testkit::{self, FakeStrategyAdapter};
    use std::sync::Arc;

    struct Harness {
        deps: ExecDeps,
        fake_maker: Arc<FakeStrategyAdapter>,
        fake_hedge: Arc<FakeStrategyAdapter>,
    }

    /// Two accounts (acc-a/hyperliquid/BTC, acc-b/entropy/io:BTC),
    /// both connected, both books fresh, catalog rows tick 1 / step
    /// 0.001 / min 10. Maker buys on A at 91000, hedge sells on B.
    fn harness(now: i64) -> Harness {
        let (db, _dir) = testkit::temp_db();
        // Seed the instruments first: `with_db` loads them into the
        // catalog at construction, no network involved.
        let row = |exchange_id: &str, symbol: &str| Instrument {
            exchange_id: exchange_id.to_string(),
            symbol: symbol.to_string(),
            tick_size: Some(1.0),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            max_leverage: Some(40.0),
            funding_interval_h: None,
            settlement_currency: "USDC".to_string(),
            market_id: None,
            status: "trading".to_string(),
            updated_at: now,
        };
        db.replace_instruments("hyperliquid", &[row("hyperliquid", "BTC")])
            .expect("seed hl");
        db.replace_instruments("entropy", &[row("entropy", "io:BTC")])
            .expect("seed entropy");
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
        let sync = Arc::new(SyncManager::new());
        let fake_maker = Arc::new(FakeStrategyAdapter::new("hyperliquid"));
        let fake_hedge = Arc::new(FakeStrategyAdapter::new("entropy"));
        sync.insert("acc-a".to_string(), fake_maker.clone());
        sync.insert("acc-b".to_string(), fake_hedge.clone());
        for (id, ex) in [("acc-a", "hyperliquid"), ("acc-b", "entropy")] {
            let map = sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                id.to_string(),
                AccountLive {
                    account_id: id.to_string(),
                    adapter_id: ex.to_string(),
                    wallet_key: None,
                    status: "connected".to_string(),
                    latency_ms: Some(50),
                    equity_usd: 1_000_000.0,
                    available_usd: Some(1_000_000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".to_string(),
                    positions: vec![LivePosition {
                        symbol: if ex == "hyperliquid" {
                            "BTC".to_string()
                        } else {
                            "io:BTC".to_string()
                        },
                        side: "long".to_string(),
                        qty: 0.0,
                        entry_price: 0.0,
                        mark_price: 91000.0,
                        unrealized_pnl: 0.0,
                    }],
                    source: "rest".to_string(),
                    degraded: false,
                    error: None,
                    ts: now,
                },
            );
        }
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        streams.inject_book(
            &("hyperliquid".to_string(), "BTC".to_string()),
            OrderBook {
                adapter_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                bids: vec![PriceLevel(91000.0, 10.0)],
                asks: vec![PriceLevel(91010.0, 10.0)],
                ts: now,
            },
        );
        streams.inject_book(
            &("entropy".to_string(), "io:BTC".to_string()),
            OrderBook {
                adapter_id: "entropy".to_string(),
                symbol: "io:BTC".to_string(),
                bids: vec![PriceLevel(90990.0, 10.0)],
                asks: vec![PriceLevel(91000.0, 10.0)],
                ts: now,
            },
        );
        Harness {
            deps: ExecDeps {
                orders: Arc::new(OrderStore::new()),
                sync,
                streams,
                catalog,
                bus,
            },
            fake_maker,
            fake_hedge,
        }
    }

    fn params() -> MakerHedgeParams {
        MakerHedgeParams {
            maker: LegRef {
                account_id: "acc-a".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
            },
            hedge: LegRef {
                account_id: "acc-b".to_string(),
                exchange_id: "entropy".to_string(),
                symbol: "io:BTC".to_string(),
            },
            qty: Decimal::new(55, 3), // 0.055, buy maker / sell hedge
            maker_price: Decimal::new(91000, 0),
            hedge_protection_bps: 10.0,
            fill_timeout: Duration::from_millis(600),
            reduce_only: false,
        }
    }

    fn set_fraction(fake: &FakeStrategyAdapter, account: &str, fraction: f64) {
        fake.fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(account.to_string(), fraction);
    }

    #[tokio::test]
    async fn full_fill_hedges_the_filled_qty() {
        let h = harness(now_ms());
        set_fraction(&h.fake_maker, "acc-a", 1.0);
        set_fraction(&h.fake_hedge, "acc-b", 1.0);
        let outcome = place_maker_then_hedge(&h.deps, params(), "strategy:test").await;
        assert!(
            matches!(
                outcome,
                MakerHedgeOutcome::FilledAndHedged {
                    maker_filled,
                    hedge_filled,
                    ..
                } if maker_filled == Decimal::new(55, 3) && hedge_filled == Decimal::new(55, 3)
            ),
            "{outcome:?}"
        );
        // Maker placed once (post-only), hedge placed once (IOC).
        assert_eq!(
            h.fake_maker
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1
        );
        let hedge_placed = h
            .fake_hedge
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(hedge_placed.len(), 1);
        assert_eq!(hedge_placed[0].order_type, "ioc");
        assert_eq!(hedge_placed[0].side, "sell");
        assert!((hedge_placed[0].quantity - 0.055).abs() < 1e-12);
        assert!(!hedge_placed[0].reduce_only);
    }

    #[tokio::test]
    async fn timeout_no_fill_cancels_once() {
        let h = harness(now_ms());
        set_fraction(&h.fake_maker, "acc-a", 0.0);
        let outcome = place_maker_then_hedge(&h.deps, params(), "strategy:test").await;
        assert!(
            matches!(outcome, MakerHedgeOutcome::CanceledNoFill),
            "{outcome:?}"
        );
        assert_eq!(
            h.fake_maker
                .cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1,
            "exactly one cancel"
        );
        assert!(
            h.fake_hedge
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty(),
            "no hedge when nothing filled"
        );
    }

    #[tokio::test]
    async fn partial_fill_hedges_filled_part_with_correct_residual() {
        let h = harness(now_ms());
        set_fraction(&h.fake_maker, "acc-a", 0.5);
        set_fraction(&h.fake_hedge, "acc-b", 1.0);
        // Qty 0.05 so the half fill (0.025) is step-aligned; the
        // shared 0.055 would half-fill 0.0275, which no step-aligned
        // order can hedge exactly. The fake reports the partial fill
        // on the place return, so the wait exits on the terminal
        // status, not on the timeout.
        let mut p = params();
        p.qty = Decimal::new(50, 3);
        let outcome = place_maker_then_hedge(&h.deps, p, "strategy:test").await;
        assert!(
            matches!(
                outcome,
                MakerHedgeOutcome::CanceledPartial {
                    maker_filled,
                    hedge_filled,
                    residual,
                    ..
                } if maker_filled == Decimal::new(25, 3)
                    && hedge_filled == Decimal::new(25, 3)
                    && residual == Decimal::new(25, 3)
            ),
            "{outcome:?}"
        );
        let hedge_placed = h
            .fake_hedge
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(hedge_placed.len(), 1);
        assert!((hedge_placed[0].quantity - 0.025).abs() < 1e-12);
    }

    #[tokio::test]
    async fn cancel_race_filled_is_treated_as_filled_no_second_cancel() {
        let h = harness(now_ms());
        set_fraction(&h.fake_maker, "acc-a", 0.0);
        set_fraction(&h.fake_hedge, "acc-b", 1.0);
        // The fill lands just before the cancel: the fraction flips
        // mid-wait, so the cancel's reconcile query reports Filled.
        let (outcome, _) = tokio::join!(place_maker_then_hedge(&h.deps, params(), "strategy:test"), async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            set_fraction(&h.fake_maker, "acc-a", 1.0);
        });
        assert!(
            matches!(outcome, MakerHedgeOutcome::FilledAndHedged { .. }),
            "{outcome:?}"
        );
        assert_eq!(
            h.fake_maker
                .cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            1,
            "no second cancel after the race"
        );
    }

    #[tokio::test]
    async fn hedge_failure_sends_reduce_only_and_fails() {
        let h = harness(now_ms());
        set_fraction(&h.fake_maker, "acc-a", 1.0);
        h.fake_hedge
            .fail_accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-b".to_string());
        let outcome = place_maker_then_hedge(&h.deps, params(), "strategy:test").await;
        assert!(
            matches!(outcome, MakerHedgeOutcome::Failed { .. }),
            "{outcome:?}"
        );
        // The hedge IOC was tried twice, then a reduce-only on the
        // maker leg closed the residual.
        assert_eq!(
            h.fake_hedge
                .placed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .len(),
            2,
            "two hedge IOC attempts"
        );
        let maker_placed = h
            .fake_maker
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        assert_eq!(maker_placed.len(), 2, "maker + reduce-only");
        assert!(
            maker_placed[1].reduce_only,
            "second maker order is reduce-only"
        );
        assert_eq!(maker_placed[1].side, "sell", "closes the maker long");
        assert!((maker_placed[1].quantity - 0.055).abs() < 1e-12);
    }

    #[tokio::test]
    async fn stale_book_places_nothing() {
        let h = harness(now_ms());
        // Maker book 10s old: the pre-check must reject before any
        // order, not after a partial placement.
        let stale = now_ms() - BOOK_STALE_MS - 1_000;
        h.deps.streams.inject_book(
            &("hyperliquid".to_string(), "BTC".to_string()),
            OrderBook {
                adapter_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                bids: vec![PriceLevel(91000.0, 10.0)],
                asks: vec![PriceLevel(91010.0, 10.0)],
                ts: stale,
            },
        );
        let outcome = place_maker_then_hedge(&h.deps, params(), "strategy:test").await;
        assert!(
            matches!(
                outcome,
                MakerHedgeOutcome::Failed {
                    stage: Stage::PreCheck,
                    ..
                }
            ),
            "{outcome:?}"
        );
        assert!(h
            .fake_maker
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty());
        assert!(h
            .fake_hedge
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty());
    }
}
