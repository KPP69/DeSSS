//! Execution engine (phase 5A §4): the only path from a trading
//! intent to an adapter.
//!
//! Pipeline: 下单意图 → Execution Engine（内联硬安全不变量 + 精度对齐） → Adapter.
//! Nothing — no page, no command, no other module — calls an adapter's
//! `place_order` / `cancel_order` directly; every write goes through here.
//!
//! Rules the engine enforces:
//! - Prices / quantities are aligned to the catalog tick / step in
//!   Decimal before the gateway sees them (buy rounds down,
//!   sell rounds up); the gateway re-verifies alignment.
//! - While an order is Unresolved, a duplicate submission of the
//!   same intent is rejected — the user must reconcile first.
//! - A write whose outcome is unknown (`VenueError::UnknownOutcome`)
//!   becomes Unresolved and is reconciled by cloid immediately;
//!   a timeout is never treated as a fill.
//! - Cancels wait for their result: the cancel is submitted, then
//!   the order is queried — canceled / already filled /
//!   partially-filled-then-canceled / unknown are all recorded.
//! - Fills are applied once only (the delta vs. the previously
//!   recorded filled quantity), then the local position estimate is
//!   updated and a reconciliation is triggered after the grace.
//! - Gateway rejections do NOT count toward the auto-pause counter:
//!   a rejection is the gateway working, not an anomaly. Exchange
//!   failures (UnknownOutcome, definite rejections) do.


use std::sync::Arc;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::bus::EventBus;
use crate::core::error::VenueError;
use crate::core::precision::{
    align_down, align_price_for_order_type, align_price_for_side, align_up, is_aligned, to_decimal,
};
use crate::core::signing;
use crate::core::types::{OrderInfo, OrderRequest, OrderStatus};
use crate::data_engine::realtime::RealtimeEngine;
use crate::market::catalog::MarketCatalog;
use crate::market::sync::SyncManager;
use crate::store::orders::OrderStore;
use crate::venues::ExchangeAdapter;

/// Everything the engine needs, passed explicitly so the pipeline
/// stays testable without the whole app state.
#[derive(Clone)]
pub struct ExecDeps {
    pub orders: Arc<OrderStore>,
    pub sync: Arc<SyncManager>,
    pub streams: Arc<RealtimeEngine>,
    pub catalog: Arc<MarketCatalog>,
    pub bus: EventBus,
}

/// Best-effort leverage setup before opening a position. Venues that do
/// not support `set_leverage` return `VenueError::Unsupported`, which is
/// silently ignored; other errors are logged as warnings.
pub async fn ensure_leverage(deps: &ExecDeps, account_id: &str, symbol: &str, leverage: u32) {
    if leverage == 0 {
        return;
    }
    if deps.sync.cached_leverage(account_id, symbol) == Some(leverage) {
        return;
    }
    let Some(adapter) = deps.sync.adapter(account_id) else {
        return;
    };
    match adapter.set_leverage(symbol, leverage).await {
        Ok(()) | Err(VenueError::Unsupported(_)) => {
            deps.sync.set_cached_leverage(account_id, symbol, leverage);
        }
        Err(e) => {
            deps.sync.invalidate_leverage_symbol(account_id, symbol);
            log(
                deps,
                "warn",
                format!("[REST] {} 设置 {symbol} 杠杆 {leverage}x 失败：{e}", deps.bus.account_tag(account_id)),
            );
        }
    }
}

/// A manual order intent from the Trading page.
pub struct PlaceIntent {
    pub account_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: f64,
    /// Reduce-only (strategy fill-balancing; manual close / TP/SL).
    pub reduce_only: bool,
    /// Trigger (TP/SL) price — when set, the order is a trigger
    /// order (wire "t" is the trigger variant, grouping
    /// "positionTpsl"). `price` is the wire limit price `p`: for a
    /// stop-loss place_order pre-buffers it 3% beyond the trigger
    /// (SL_SLIPPAGE_BPS); for a take-profit it equals the trigger.
    pub trigger_px: Option<f64>,
    /// Trigger purpose: "tp" | "sl" (required with `trigger_px`).
    pub tpsl: Option<String>,
    /// After the trigger fires, execute at market (default true;
    /// resolved in the adapter). Ignored for non-trigger orders.
    pub is_market: Option<bool>,
    /// Explicit V3.1 market-vs-limit trigger execution flag (passed
    /// through to `OrderRequest.trigger_is_market`).
    pub trigger_is_market: Option<bool>,
    /// "manual", or "strategy:<id>" — carried onto the order record.
    pub origin: String,
}

fn log(deps: &ExecDeps, level: &str, message: String) {
    deps.bus.log(level, "委托", message);
}

fn origin_tag(origin: &str) -> &'static str {
    if origin == "manual" {
        "手动"
    } else if origin.starts_with("rescue:") {
        "补平"
    } else if origin.starts_with("strategy:") {
        "策略"
    } else {
        "系统"
    }
}

fn live_of(deps: &ExecDeps, account_id: &str) -> Option<crate::core::types::AccountLive> {
    deps.sync.get_live(account_id)
}

/// D8: stop-loss slippage buffer, in basis points (3%). For a market
/// trigger (isMarket=true) the wire limit price `p` is still the
/// worst-acceptable price after the trigger — the official SDK
/// example `basic_tpsl.py` sets the stop's limit ~3-4% beyond the
/// trigger (and the take-profit's limit equal to it). A stop whose
/// `p` equals its trigger can rest unfilled through a gap, so a
/// stop-loss gets its `p` set 3% beyond the trigger price; a
/// take-profit hugs the trigger price.
const SL_SLIPPAGE_BPS: i64 = 300;

fn write_transport_tag(adapter: &Arc<dyn ExchangeAdapter>) -> &'static str {
    if adapter.ws_healthy() && adapter.supports_ws_trading() {
        "[私有 WS]"
    } else {
        "[REST]"
    }
}

/// Shared post-response settlement for both `place_order` and each leg of
/// `place_tpsl_pair`. Ensures synchronous fills (`Filled`, `PartiallyFilled`,
/// `Canceled`/`Expired` with fill) always update `SyncManager`, wake sync,
/// persist synthetic fills, and return the freshest `OrderStore` snapshot.
#[allow(clippy::too_many_arguments)]
async fn settle_placed_order(
    deps: &ExecDeps,
    adapter: &Arc<dyn ExchangeAdapter>,
    mut info: OrderInfo,
    order: crate::core::types::Order,
    origin: &str,
    is_resting: bool,
    sent_at: std::time::Instant,
    transport: &'static str,
) -> Result<OrderInfo, String> {
    info.order_id = order.order_id.clone();
    let cloid = info.client_order_id.clone();
    match order.status {
        OrderStatus::Open => {
            info.transition(OrderStatus::Open, crate::core::util::now_ms())
                .ok();
            deps.orders.insert(info.clone());
            let label = if info.trigger_px.is_some() {
                format!(
                    "{transport} [{}] {} {} [已挂保护单] {} {} @ 触发 {}（{}）",
                    origin_tag(origin),
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    if info.side == "buy" { "买入" } else { "卖出" },
                    info.quantity,
                    info.trigger_px.unwrap_or(0.0),
                    crate::core::util::short_id(&info.order_id)
                )
            } else {
                format!(
                    "{transport} [{}] {} {} [已挂单] {} {} @ {}（{}）",
                    origin_tag(origin),
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    if info.side == "buy" { "买入" } else { "卖出" },
                    info.quantity,
                    info.price.unwrap_or(0.0),
                    crate::core::util::short_id(&info.order_id)
                )
            };
            log(deps, "info", label);
            Ok(deps.orders.get(&cloid).unwrap_or(info))
        }
        OrderStatus::Filled => {
            let order_key = if !order.order_id.is_empty() {
                order.order_id.clone()
            } else {
                info.client_order_id.clone()
            };
            let fill_qty = if order.filled_quantity > 0.0 {
                order.filled_quantity
            } else {
                order.quantity
            };
            let fill_px = order.average_fill_price.or(order.price);
            apply_cum_fill_deduped(
                deps,
                &info.account_id,
                &order_key,
                &info.symbol,
                &info.side,
                fill_qty,
                fill_px.unwrap_or(0.0),
                sent_at,
            );
            adapter.wake_sync();
            let now_ts = crate::core::util::now_ms();
            info.filled_quantity = fill_qty;
            info.average_fill_price = fill_px;
            info.remaining_quantity = 0.0;
            info.transition(OrderStatus::Filled, now_ts).ok();
            deps.orders.insert(info.clone());
            crate::reconcile::record_synthetic_fill_for(
                &deps.orders,
                &info,
                &order_key,
                &info.side,
                info.filled_quantity,
                info.average_fill_price.or(info.price).unwrap_or(0.0),
                now_ts,
            );
            crate::reconcile::log_order_outcome(&deps.bus, transport, &info);
            Ok(deps.orders.get(&cloid).unwrap_or(info))
        }
        OrderStatus::PartiallyFilled => {
            let filled = (if order.filled_quantity > 0.0 {
                order.filled_quantity
            } else {
                order.quantity
            })
            .min(info.quantity);
            let fill_px = order.average_fill_price.or(order.price);
            let order_key = if !order.order_id.is_empty() {
                order.order_id.clone()
            } else {
                info.client_order_id.clone()
            };
            if filled > 0.0 {
                apply_cum_fill_deduped(
                    deps,
                    &info.account_id,
                    &order_key,
                    &info.symbol,
                    &info.side,
                    filled,
                    fill_px.unwrap_or(0.0),
                    sent_at,
                );
                adapter.wake_sync();
                info.filled_quantity = filled;
                info.average_fill_price = fill_px;
                info.remaining_quantity = (info.quantity - filled).max(0.0);
            }
            let now_ts = crate::core::util::now_ms();
            info.transition(OrderStatus::PartiallyFilled, now_ts).ok();
            deps.orders.insert(info.clone());
            crate::reconcile::record_synthetic_fill_for(
                &deps.orders,
                &info,
                &order_key,
                &info.side,
                info.filled_quantity,
                info.average_fill_price.or(info.price).unwrap_or(0.0),
                now_ts,
            );
            crate::reconcile::log_order_outcome(&deps.bus, transport, &info);
            Ok(deps.orders.get(&cloid).unwrap_or(info))
        }
        other => {
            let now_ts = crate::core::util::now_ms();
            let filled = order.filled_quantity.min(info.quantity);
            if filled > 0.0 {
                let fill_px = order.average_fill_price.or(order.price);
                let order_key = if !order.order_id.is_empty() {
                    order.order_id.clone()
                } else {
                    info.client_order_id.clone()
                };
                apply_cum_fill_deduped(
                    deps,
                    &info.account_id,
                    &order_key,
                    &info.symbol,
                    &info.side,
                    filled,
                    fill_px.unwrap_or(0.0),
                    sent_at,
                );
                adapter.wake_sync();
                info.filled_quantity = filled;
                info.average_fill_price = fill_px;
                info.remaining_quantity = 0.0;
                crate::reconcile::record_synthetic_fill_for(
                    &deps.orders,
                    &info,
                    &order_key,
                    &info.side,
                    filled,
                    fill_px.unwrap_or(0.0),
                    now_ts,
                );
            }
            if filled > 0.0 || matches!(other, OrderStatus::Canceled | OrderStatus::Expired) {
                info.transition(other, now_ts).ok();
                crate::reconcile::log_order_outcome(&deps.bus, transport, &info);
            } else if other == OrderStatus::Submitted {
                let order_key = if !order.order_id.is_empty() {
                    order.order_id.as_str()
                } else {
                    info.client_order_id.as_str()
                };
                log(
                    deps,
                    "info",
                    format!(
                        "{transport} [{}] {} {} [已受理] {} {} @ {}（{}，待对账）",
                        origin_tag(origin),
                        deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                        info.symbol,
                        if info.side == "buy" { "买入" } else { "卖出" },
                        info.quantity,
                        info.price.unwrap_or(0.0),
                        crate::core::util::short_id(order_key)
                    ),
                );
            }
            if let Err(err) = info.transition(other, now_ts) {
                log(
                    deps,
                    "debug",
                    format!(
                        "{transport} {} {} 忽略过期状态回推（{}）：{err}",
                        deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                        info.symbol,
                        crate::core::util::short_id(&info.client_order_id)
                    ),
                );
            }
            deps.orders.insert(info.clone());
            if other == OrderStatus::Submitted {
                return Ok(confirm_order_after_submit(deps, adapter, info, is_resting).await);
            }
            if matches!(other, OrderStatus::Rejected | OrderStatus::Failed) && filled <= 0.0 {
                return Err(info
                    .error
                    .clone()
                    .unwrap_or_else(|| format!("订单终态为 {}", other.label_zh())));
            }
            Ok(deps.orders.get(&cloid).unwrap_or(info))
        }
    }
}

/// Shared error settlement for both `place_order` and each leg of `place_tpsl_pair`.
#[allow(clippy::too_many_arguments)]
async fn settle_placed_error(
    deps: &ExecDeps,
    adapter: &Arc<dyn ExchangeAdapter>,
    mut info: OrderInfo,
    origin: &str,
    is_resting: bool,
    err: VenueError,
    transport: &'static str,
) -> Result<OrderInfo, String> {
    let now_ts = crate::core::util::now_ms();
    match err {
        VenueError::UnknownOutcome(msg) | VenueError::Transport(msg) => {
            info.transition(OrderStatus::Unresolved, now_ts).ok();
            info.error = Some(msg.clone());
            deps.orders.insert(info.clone());
            log(
                deps,
                "warn",
                format!(
                    "{transport} [{}] {} {} [结果未知] {}，立即对账（{}）",
                    origin_tag(origin),
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    crate::core::util::sanitize_error(&msg),
                    crate::core::util::short_id(&info.client_order_id)
                ),
            );
            Ok(confirm_order_after_submit(deps, adapter, info, is_resting).await)
        }
        VenueError::Rejected { msg, .. } | VenueError::RateLimited { msg, .. } => {
            info.transition(OrderStatus::Rejected, now_ts).ok();
            info.error = Some(msg.clone());
            deps.orders.insert(info.clone());
            log(
                deps,
                "warn",
                format!(
                    "{transport} [{}] {} {} [被拒] {} {}：{msg}",
                    origin_tag(origin),
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    if info.side == "buy" { "买入" } else { "卖出" },
                    info.quantity
                ),
            );
            Err(msg)
        }
        e @ VenueError::Unsupported(_) => {
            info.transition(OrderStatus::Rejected, now_ts).ok();
            info.error = Some(e.to_string());
            deps.orders.insert(info.clone());
            Err(e.to_string())
        }
        VenueError::NotConnected => {
            info.transition(OrderStatus::Failed, now_ts).ok();
            info.error = Some("账户未连接".to_string());
            deps.orders.insert(info.clone());
            Err("账户未连接，无法下单".to_string())
        }
    }
}

/// Place one order through the full pipeline. Returns the order
/// record: Open / Filled / Unresolved are all `Ok` (an Unresolved
/// order is a result the user must see, not a thrown error);
/// definite failures (gateway rejection, validation, exchange
/// rejection) are `Err` with the reason.
pub async fn place_order(deps: &ExecDeps, intent: PlaceIntent) -> Result<OrderInfo, String> {
    // F6: the side is exactly "buy" or "sell" — anything else is an
    // error, never silently converted to one of them.
    if intent.side != "buy" && intent.side != "sell" {
        return Err("下单方向只能是 buy 或 sell".to_string());
    }
    // Trigger (TP/SL) validation, before any record or adapter call:
    // a trigger needs a positive trigger price and a purpose; a
    // purpose without a trigger price is a caller bug, not an order.
    if let Some(tp) = intent.trigger_px {
        if !tp.is_finite() || tp <= 0.0 {
            return Err("触发价必须大于 0".to_string());
        }
        match intent.tpsl.as_deref() {
            Some("tp") | Some("sl") => {}
            _ => return Err("触发单必须指定 tpsl 为 tp 或 sl".to_string()),
        }
    } else if intent.tpsl.is_some() {
        return Err("tpsl 需要配合 triggerPx 使用".to_string());
    }
    let now = crate::core::util::now_ms();
    let adapter = deps
        .sync
        .adapter(&intent.account_id)
        .ok_or_else(|| "账户未连接，请先在账户中心连接".to_string())?;
    let exchange_id = adapter.id().to_string();

    // The catalog stores the canonical symbol ("BTC", "io:NVDA");
    // the lookup below is case-insensitive, but everything
    // downstream uses the catalog row's symbol verbatim (rule 2.2)
    // — never the caller's spelling of it.
    let query = intent.symbol.trim();

    // Cold start: the user may order without ever visiting the Data
    // page, so this exchange's catalog can be empty. Load just this
    // one exchange (never the others) before looking the symbol up.
    // If the load fails, the lookup below reports the symbol as
    // missing, with the fetch failure already in the console log.
    if !deps.catalog.has_rows_for(&exchange_id) {
        log(
            deps,
            "info",
            format!("[REST] {} 标的目录尚未加载，正在按需拉取…", crate::core::util::exchange_label(&exchange_id)),
        );
        deps.catalog.ensure_exchange_loaded(&exchange_id).await;
    }

    // Tick / step from the catalog: O(1) exact lookup first, falling
    // back to case-insensitive search for manual inputs like "btc".
    let (symbol, tick_opt, step_opt, min_notional_opt) =
        if let Some(ins) = deps.catalog.get_exact(&exchange_id, query) {
            (ins.symbol, ins.tick_size, ins.step_size, ins.min_notional)
        } else {
            let row = deps
                .catalog
                .search(query, std::slice::from_ref(&exchange_id))
                .into_iter()
                .find(|r| r.symbol.eq_ignore_ascii_case(query))
                .ok_or_else(|| {
                    format!(
                        "{query} 不在 {} 的标的目录中",
                        crate::core::util::exchange_label(&exchange_id)
                    )
                })?;
            (row.symbol, row.tick_size, row.step_size, row.min_notional)
        };
    let tick = tick_opt
        .map(to_decimal)
        .filter(|t| *t > Decimal::ZERO)
        .ok_or_else(|| format!("{symbol} 没有可用的 tick 数据，无法对齐价格"))?;
    let step = step_opt
        .map(to_decimal)
        .filter(|s| *s > Decimal::ZERO)
        .ok_or_else(|| format!("{symbol} 没有可用的 step 数据，无法对齐数量"))?;
    let min_notional = min_notional_opt.map(to_decimal);

    // `to_decimal` maps NaN / infinity to zero, so the > 0 check
    // below is also the validity check.
    let price_dec = to_decimal(intent.price);
    let qty_dec = to_decimal(intent.quantity);
    if price_dec <= Decimal::ZERO || qty_dec <= Decimal::ZERO {
        return Err("价格和数量必须大于 0".to_string());
    }
    // D8: a stop-loss's `p` is the buffered worst-acceptable price
    // (see SL_SLIPPAGE_BPS): sell (long stop) 3% below the trigger,
    // buy (short stop) 3% above it. Decimal math, so 89000 x 0.97
    // is exactly 86330; the tick alignment below still applies.
    // Take-profit keeps `p` = trigger price.
    let trigger_is_market = intent.trigger_is_market.or(intent.is_market).unwrap_or(true);
    let price_dec = if intent.trigger_px.is_some()
        && intent.tpsl.as_deref() == Some("sl")
        && trigger_is_market
    {
        let bps = if intent.side == "sell" {
            10_000 - SL_SLIPPAGE_BPS
        } else {
            10_000 + SL_SLIPPAGE_BPS
        };
        price_dec * Decimal::new(bps, 4)
    } else {
        price_dec
    };
    // Align price directionally by order type: taker ("ioc"/"market")
    // rounds aggressively (buy UP, sell DOWN) so slippage protection is
    // never wiped out; maker ("limit"/"post_only") rounds passively
    // (buy DOWN, sell UP).
    let aligned_price =
        align_price_for_order_type(price_dec, tick, intent.side == "buy", &intent.order_type);
    // (3.1.2) a trigger price is a price too: align it the same way,
    // so a computed (or typed) trigger like 90072.18 on a tick-1
    // market is not rejected by the exchange. The stored trigger_px
    // is the aligned value. This also fixes the manual TP/SL flow,
    // which used to send the typed trigger unaligned.
    let aligned_trigger_px = intent
        .trigger_px
        .map(|tp| align_price_for_side(to_decimal(tp), tick, intent.side == "buy"));
    let aligned_qty = align_down(qty_dec, step);
    if aligned_qty <= Decimal::ZERO {
        return Err("数量对齐步长后为 0（数量小于最小步长）".to_string());
    }
    // 2.2 / H4: only open/add orders are gated by local `min_notional`;
    // `reduce_only` closes (manual close, rescue ladder, full dust clear, SL/TP)
    // always pass through to the exchange.
    if !intent.reduce_only {
        if let Some(min) = min_notional {
            if aligned_price * aligned_qty < min {
                return Err(format!("订单名义价值低于该标的最小值 ${min}", min = min));
            }
        }
    }
    if aligned_price != price_dec || aligned_qty != qty_dec {
        log(
            deps,
            "debug",
            format!(
                "[对齐] {} {} {}：价 {} → {}，量 {} → {}",
                deps.bus.account_tag_with_exchange(&intent.account_id, &exchange_id),
                symbol,
                if intent.side == "buy" { "买" } else { "卖" },
                crate::core::util::fmt_num(price_dec.to_f64().unwrap_or(intent.price)),
                crate::core::util::fmt_num(aligned_price.to_f64().unwrap_or(0.0)),
                crate::core::util::fmt_num(qty_dec.to_f64().unwrap_or(intent.quantity)),
                crate::core::util::fmt_num(aligned_qty.to_f64().unwrap_or(0.0)),
            ),
        );
    }

    if !intent.reduce_only {
        if let Some(dup) = deps.orders.has_unresolved_duplicate_exact(
            &intent.account_id,
            &symbol,
            &intent.side,
            aligned_qty.to_f64().unwrap_or(0.0),
            aligned_price.to_f64().unwrap_or(0.0),
            intent.tpsl.as_deref(),
            aligned_trigger_px.map(|d| d.to_f64().unwrap_or(0.0)),
        ) {
            return Err(format!(
                "存在未确认订单 {}（相同账户/标的/方向/数量/价格），请先查询或对账，禁止重复提交",
                crate::core::util::short_id(&dup)
            ));
        }
    }

    let cloid = signing::generate_cloid();
    let mut info = OrderInfo {
        order_id: String::new(),
        client_order_id: cloid.clone(),
        exchange_id: exchange_id.clone(),
        account_id: intent.account_id.clone(),
        symbol: symbol.clone(),
        side: intent.side.clone(),
        order_type: intent.order_type.clone(),
        status: OrderStatus::Pending,
        price: Some(aligned_price.to_f64().unwrap_or(0.0)),
        quantity: aligned_qty.to_f64().unwrap_or(0.0),
        filled_quantity: 0.0,
        remaining_quantity: aligned_qty.to_f64().unwrap_or(0.0),
        average_fill_price: None,
        error: None,
        trigger_px: aligned_trigger_px.map(|d| d.to_f64().unwrap_or(0.0)),
        tpsl: intent.tpsl.clone(),
        origin: intent.origin.clone(),
        created_at: now,
        updated_at: now,
    };

    // Only pin the stream temporarily when it is currently stale/cold;
    // if a live book is already fresh (UI, strategy, or test inject),
    // leave the stream untouched so dropping the guard never tears down
    // an active book or clears `last_update`.
    struct OrderPinGuard {
        streams: Arc<RealtimeEngine>,
        owner: String,
    }
    impl Drop for OrderPinGuard {
        fn drop(&mut self) {
            self.streams.release_all_for(&self.owner, "临时下单结束");
        }
    }
    let stream_key = (exchange_id.clone(), symbol.clone());
    // N5: reduce_only (emergency close / orphan rescue) bypasses stream pinning
    // and the 3s first-frame wait so naked positions can always exit immediately.
    let _pin_guard = if !intent.reduce_only && deps.streams.is_stale(&stream_key) {
        let pin_owner = format!("order:{cloid}");
        deps.streams
            .ensure_wanted_for(&pin_owner, vec![stream_key.clone()]);
        Some(OrderPinGuard {
            streams: deps.streams.clone(),
            owner: pin_owner,
        })
    } else {
        None
    };

    // F6: cold start — a freshly subscribed stream has no frame
    // yet. Wait up to 3s for the first one before the risk check
    // (which would only see "stale"); on timeout the order is
    // Rejected, never sent on an empty book. Skipped for reduce_only (N5).
    if !intent.reduce_only
        && !deps
            .streams
            .wait_for_first_frame(
                &(exchange_id.clone(), symbol.clone()),
                std::time::Duration::from_secs(3),
            )
            .await
    {
        let err = "行情尚未就绪，请稍后重试".to_string();
        info.transition(OrderStatus::Rejected, now).ok();
        info.error = Some(err.clone());
        deps.orders.insert(info.clone());
        return Err(err);
    }

    // Non-configurable hard safety invariants: account connected, fresh
    // book (for non-reduce-only orders), and positive aligned price/qty.
    let live = live_of(deps, &intent.account_id);
    let connected = live
        .as_ref()
        .map(|s| s.status == "connected")
        .unwrap_or(false);
    let safety_err = if !connected {
        Some("账户未连接，无法下单".to_string())
    } else if !intent.reduce_only
        && deps
            .streams
            .is_stale(&(exchange_id.clone(), symbol.clone()))
    {
        Some("行情已过期（超过 10 秒未更新），禁止下单".to_string())
    } else if aligned_qty <= Decimal::ZERO || !is_aligned(aligned_qty, step) {
        Some(format!("数量 {aligned_qty} 未按步长 {step} 对齐"))
    } else if aligned_price <= Decimal::ZERO || !is_aligned(aligned_price, tick) {
        Some(format!("价格 {aligned_price} 未按步长 {tick} 对齐"))
    } else {
        None
    };
    if let Some(e) = safety_err {
        info.transition(OrderStatus::Rejected, crate::core::util::now_ms())
            .ok();
        info.error = Some(e.clone());
        deps.orders.insert(info.clone());
        return Err(e);
    }

    let req = OrderRequest {
        exchange_id: exchange_id.clone(),
        account_id: intent.account_id.clone(),
        symbol: symbol.clone(),
        side: intent.side.clone(),
        order_type: intent.order_type.clone(),
        quantity: aligned_qty.to_f64().unwrap_or(0.0),
        price: Some(aligned_price.to_f64().unwrap_or(0.0)),
        client_order_id: Some(cloid.clone()),
        reduce_only: intent.reduce_only,
        trigger_px: aligned_trigger_px.map(|d| d.to_f64().unwrap_or(0.0)),
        tpsl: intent.tpsl.clone(),
        is_market: intent.is_market,
        trigger_is_market: intent.trigger_is_market.or(intent.is_market),
    };
    info.transition(OrderStatus::Submitted, crate::core::util::now_ms())
        .ok();
    deps.orders.insert(info.clone());

    let transport = write_transport_tag(&adapter);
    // Capture send instant BEFORE calling the exchange: if a fresh private-WS
    // account snapshot arrives while `place_order` is in flight, `sent_at`
    // will be <= `last_snapshot_at` so `fill_fresh` skips the local fill
    // estimate instead of double-counting on top of the WS snapshot.
    let sent_at = std::time::Instant::now();
    let is_resting = matches!(
        intent.order_type.as_str(),
        "post_only" | "limit" | "trigger"
    ) || intent.trigger_px.is_some();
    match adapter.place_order(req).await {
        Ok(order) => {
            settle_placed_order(
                deps,
                &adapter,
                info,
                order,
                &intent.origin,
                is_resting,
                sent_at,
                transport,
            )
            .await
        }
        Err(err) => {
            settle_placed_error(
                deps,
                &adapter,
                info,
                &intent.origin,
                is_resting,
                err,
                transport,
            )
            .await
        }
    }
}

/// Single-write-path paired `[SL, TP]` trigger-order submission.
/// Validates and aligns both intents, registers both in `OrderStore`, and
/// dispatches atomically via `adapter.place_tpsl_pair(sl_req, tp_req)` so
/// venues such as Arcus submit `[STOP_LOSS, TAKE_PROFIT]` in one `positionTpsl`
/// batch without overwriting the first leg.
pub async fn place_tpsl_pair(
    deps: &ExecDeps,
    sl: PlaceIntent,
    tp: PlaceIntent,
) -> Result<Vec<OrderInfo>, String> {
    if sl.account_id != tp.account_id {
        return Err("成对保护单必须属于同一账户".to_string());
    }
    for (idx, intent) in [&sl, &tp].iter().enumerate() {
        if intent.side != "buy" && intent.side != "sell" {
            return Err("下单方向只能是 buy 或 sell".to_string());
        }
        let Some(tpx) = intent.trigger_px else {
            return Err("成对保护单必须指定触发价 triggerPx".to_string());
        };
        if !tpx.is_finite() || tpx <= 0.0 {
            return Err("触发价必须大于 0".to_string());
        }
        let expected_tpsl = if idx == 0 { "sl" } else { "tp" };
        if intent.tpsl.as_deref() != Some(expected_tpsl) {
            return Err(format!("成对保护单第 {} 笔必须指定 tpsl={expected_tpsl}", idx + 1));
        }
    }

    let now = crate::core::util::now_ms();
    let adapter = deps
        .sync
        .adapter(&sl.account_id)
        .ok_or_else(|| "账户未连接，请先在账户中心连接".to_string())?;
    let exchange_id = adapter.id().to_string();

    if !deps.catalog.has_rows_for(&exchange_id) {
        log(
            deps,
            "info",
            format!(
                "[REST] {} 标的目录尚未加载，正在按需拉取…",
                crate::core::util::exchange_label(&exchange_id)
            ),
        );
        deps.catalog.ensure_exchange_loaded(&exchange_id).await;
    }

    let query = sl.symbol.trim();
    let (symbol, tick_opt, step_opt) = if let Some(ins) = deps.catalog.get_exact(&exchange_id, query)
    {
        (ins.symbol, ins.tick_size, ins.step_size)
    } else {
        let row = deps
            .catalog
            .search(query, std::slice::from_ref(&exchange_id))
            .into_iter()
            .find(|r| r.symbol.eq_ignore_ascii_case(query))
            .ok_or_else(|| {
                format!(
                    "{query} 不在 {} 的标的目录中",
                    crate::core::util::exchange_label(&exchange_id)
                )
            })?;
        (row.symbol, row.tick_size, row.step_size)
    };
    if !tp.symbol.trim().eq_ignore_ascii_case(query)
        && !tp.symbol.trim().eq_ignore_ascii_case(&symbol)
    {
        return Err("成对保护单必须属于同一标的".to_string());
    }
    let tick = tick_opt
        .map(to_decimal)
        .filter(|t| *t > Decimal::ZERO)
        .ok_or_else(|| format!("{symbol} 没有可用的 tick 数据，无法对齐价格"))?;
    let step = step_opt
        .map(to_decimal)
        .filter(|s| *s > Decimal::ZERO)
        .ok_or_else(|| format!("{symbol} 没有可用的 step 数据，无法对齐数量"))?;

    let live = live_of(deps, &sl.account_id);
    let connected = live
        .as_ref()
        .map(|st| st.status == "connected")
        .unwrap_or(false);
    if !connected {
        return Err("账户未连接，无法下单".to_string());
    }

    let mut prepared: Vec<(OrderRequest, OrderInfo, PlaceIntent)> = Vec::with_capacity(2);
    for intent in [sl, tp] {
        let price_dec = to_decimal(intent.price);
        let qty_dec = to_decimal(intent.quantity);
        if price_dec <= Decimal::ZERO || qty_dec <= Decimal::ZERO {
            return Err("价格和数量必须大于 0".to_string());
        }
        let trigger_is_market = intent.trigger_is_market.or(intent.is_market).unwrap_or(true);
        let price_dec = if intent.tpsl.as_deref() == Some("sl") && trigger_is_market {
            let bps = if intent.side == "sell" {
                10_000 - SL_SLIPPAGE_BPS
            } else {
                10_000 + SL_SLIPPAGE_BPS
            };
            price_dec * Decimal::new(bps, 4)
        } else {
            price_dec
        };
        let aligned_price =
            align_price_for_order_type(price_dec, tick, intent.side == "buy", &intent.order_type);
        let aligned_trigger_px = intent
            .trigger_px
            .map(|tpx| align_price_for_side(to_decimal(tpx), tick, intent.side == "buy"));
        let aligned_qty = align_down(qty_dec, step);
        if aligned_qty <= Decimal::ZERO || !is_aligned(aligned_qty, step) {
            return Err("数量对齐步长后为 0（数量小于最小步长）".to_string());
        }
        if aligned_price <= Decimal::ZERO || !is_aligned(aligned_price, tick) {
            return Err(format!("价格 {aligned_price} 未按步长 {tick} 对齐"));
        }
        if let Some(dup) = deps.orders.has_unresolved_duplicate_exact(
            &intent.account_id,
            &symbol,
            &intent.side,
            aligned_qty.to_f64().unwrap_or(0.0),
            aligned_price.to_f64().unwrap_or(0.0),
            intent.tpsl.as_deref(),
            aligned_trigger_px.map(|d| d.to_f64().unwrap_or(0.0)),
        ) {
            return Err(format!(
                "存在未确认订单 {}（相同账户/标的/方向/数量/价格），请先查询或对账，禁止重复提交",
                crate::core::util::short_id(&dup)
            ));
        }

        let cloid = signing::generate_cloid();
        let req = OrderRequest {
            exchange_id: exchange_id.clone(),
            account_id: intent.account_id.clone(),
            symbol: symbol.clone(),
            side: intent.side.clone(),
            order_type: intent.order_type.clone(),
            quantity: aligned_qty.to_f64().unwrap_or(0.0),
            price: Some(aligned_price.to_f64().unwrap_or(0.0)),
            client_order_id: Some(cloid.clone()),
            reduce_only: true,
            trigger_px: aligned_trigger_px.map(|d| d.to_f64().unwrap_or(0.0)),
            tpsl: intent.tpsl.clone(),
            is_market: intent.is_market,
            trigger_is_market: Some(trigger_is_market),
        };
        let mut info = OrderInfo {
            order_id: String::new(),
            client_order_id: cloid,
            exchange_id: exchange_id.clone(),
            account_id: intent.account_id.clone(),
            symbol: symbol.clone(),
            side: intent.side.clone(),
            order_type: intent.order_type.clone(),
            status: OrderStatus::Pending,
            price: Some(aligned_price.to_f64().unwrap_or(0.0)),
            quantity: aligned_qty.to_f64().unwrap_or(0.0),
            filled_quantity: 0.0,
            remaining_quantity: aligned_qty.to_f64().unwrap_or(0.0),
            average_fill_price: None,
            error: None,
            trigger_px: aligned_trigger_px.map(|d| d.to_f64().unwrap_or(0.0)),
            tpsl: intent.tpsl.clone(),
            origin: intent.origin.clone(),
            created_at: now,
            updated_at: now,
        };
        info.transition(OrderStatus::Submitted, now).ok();
        prepared.push((req, info, intent));
    }

    for (_, info, _) in &prepared {
        deps.orders.insert(info.clone());
    }

    let transport = write_transport_tag(&adapter);
    let mut iter = prepared.into_iter();
    let Some((sl_req, sl_info, sl_intent)) = iter.next() else {
        return Err("成对保护单构造失败".to_string());
    };
    let Some((tp_req, tp_info, tp_intent)) = iter.next() else {
        return Err("成对保护单构造失败".to_string());
    };

    let sent_at = std::time::Instant::now();
    match adapter.place_tpsl_pair(sl_req, tp_req).await {
        Ok(leg_results) => {
            let mut results = Vec::with_capacity(2);
            let mut first_err: Option<String> = None;
            let mut legs = leg_results.into_iter();
            for (info, intent) in [(sl_info, sl_intent), (tp_info, tp_intent)] {
                let leg_res = legs.next().unwrap_or_else(|| {
                    Err(VenueError::UnknownOutcome(
                        "成对保护单响应条目不足".to_string(),
                    ))
                });
                let settled = match leg_res {
                    Ok(order) => {
                        settle_placed_order(
                            deps,
                            &adapter,
                            info,
                            order,
                            &intent.origin,
                            true,
                            sent_at,
                            transport,
                        )
                        .await
                    }
                    Err(err) => {
                        settle_placed_error(
                            deps,
                            &adapter,
                            info,
                            &intent.origin,
                            true,
                            err,
                            transport,
                        )
                        .await
                    }
                };
                match settled {
                    Ok(done) => results.push(done),
                    Err(e) => {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
            }
            if results.is_empty() {
                Err(first_err.unwrap_or_else(|| "成对保护单提交失败".to_string()))
            } else {
                Ok(results)
            }
        }
        Err(err) => {
            let mut results = Vec::with_capacity(2);
            let mut first_err: Option<String> = None;
            for (info, intent) in [(sl_info, sl_intent), (tp_info, tp_intent)] {
                match settle_placed_error(
                    deps,
                    &adapter,
                    info,
                    &intent.origin,
                    true,
                    err.clone(),
                    transport,
                )
                .await
                {
                    Ok(done) => results.push(done),
                    Err(e) => {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
            }
            if results.is_empty() {
                Err(first_err.unwrap_or_else(|| err.to_string()))
            } else {
                Ok(results)
            }
        }
    }
}

/// Single deduped fill-accounting entry point (delegated to `crate::reconcile`).
#[allow(clippy::too_many_arguments)]
fn apply_cum_fill_deduped(
    deps: &ExecDeps,
    account_id: &str,
    order_key: &str,
    symbol: &str,
    side: &str,
    cum_qty: f64,
    fill_price: f64,
    fill_ts: std::time::Instant,
) {
    crate::reconcile::apply_cum_fill_deduped(
        &deps.orders,
        Some(deps.sync.as_ref()),
        &deps.bus,
        account_id,
        order_key,
        symbol,
        side,
        cum_qty,
        fill_price,
        fill_ts,
    );
}

/// Pure settlement predicate for post-submit confirmation (delegated to `crate::reconcile`).
pub fn order_is_settled(status: &OrderStatus, is_resting_order: bool) -> bool {
    crate::reconcile::order_is_settled(status, is_resting_order)
}

/// Aggressive crossing price for `reduce_only` IOC flattening.
pub fn aggressive_flatten_price(
    book: Option<&crate::core::types::OrderBook>,
    close_side: &str,
    fallback_px: f64,
    slippage_bps: f64,
) -> f64 {
    let slip = slippage_bps / 10_000.0;
    if close_side == "buy" {
        let base = book
            .and_then(|b| b.asks.first().map(|l| l.0))
            .unwrap_or(fallback_px);
        base * (1.0 + slip)
    } else {
        let base = book
            .and_then(|b| b.bids.first().map(|l| l.0))
            .unwrap_or(fallback_px);
        base * (1.0 - slip)
    }
}

/// True when an order rejection error is a deterministic minimum-notional
/// rejection from any supported venue or the local execution check.
pub fn is_min_notional_rejection(err: &str) -> bool {
    matches!(
        crate::core::error::classify_order_error(err),
        crate::core::error::OrderErrorKind::MinNotional
    )
}

/// Per-exchange slippage cap (bps) for the emergency rescue flatten ladder.
/// Delegated to the venue registry so no hardcoded venue IDs live in `execution/`.
pub(crate) fn rescue_slippage_cap_bps(exchange_id: &str) -> f64 {
    crate::venues::rescue_slippage_cap_bps(exchange_id)
}

/// Flatten `excess` on a single leg with a 4-step escalating `reduce_only` IOC
/// ladder `[base.min(cap), (base+10).min(cap), (base+20).min(cap), cap]`. Relies on
/// `execution::place_order`'s built-in WS+REST short confirmation instead of
/// duplicating order polling in upper layers.
#[allow(clippy::too_many_arguments)]
pub async fn flatten_leg_ladder(
    exec: &ExecDeps,
    account_id: &str,
    exchange_id: &str,
    symbol: &str,
    original_side: &str,
    excess: f64,
    fallback_px: f64,
    origin: &str,
    base_slippage_bps: f64,
) -> Result<OrderInfo, String> {
    let close_side = if original_side == "sell" { "buy" } else { "sell" };
    let mut step_size = exec
        .catalog
        .get_exact(exchange_id, symbol)
        .and_then(|i| i.step_size)
        .filter(|s| *s > 0.0)
        .unwrap_or(0.0);
    let cap = rescue_slippage_cap_bps(exchange_id);
    let base = if base_slippage_bps > 0.0 && base_slippage_bps.is_finite() {
        base_slippage_bps.min(cap)
    } else {
        10.0f64.min(cap)
    };
    let mut ladder = vec![
        base.min(cap),
        (base + 10.0).min(cap),
        (base + 20.0).min(cap),
        cap,
    ];
    ladder.dedup_by(|a, b| (*a - *b).abs() < 1e-9);
    let mut remaining = excess;
    let mut total_filled = 0.0f64;
    let mut total_notional = 0.0f64;
    let mut last_order: Option<OrderInfo> = None;
    let mut last_err: Option<String> = None;

    for &slip_bps in &ladder {
        if crate::core::precision::is_flat(remaining, step_size) {
            break;
        }
        // C9: only use the cached WS book if it is actually fresh; otherwise
        // fall back cleanly to `fallback_px` (mark_price / catalog quote).
        let book_key = (exchange_id.to_string(), symbol.to_string());
        let now_ms = crate::core::util::now_ms();
        let alive = exec.streams.last_update_at(&book_key).unwrap_or(0);
        let latest_book = exec.bus.get_book(exchange_id, symbol).filter(|b| {
            now_ms - b.ts.max(alive) <= crate::data_engine::realtime::STREAM_STALE_MS
        });
        let price = aggressive_flatten_price(latest_book.as_deref(), close_side, fallback_px, slip_bps);
        match place_order(
            exec,
            PlaceIntent {
                account_id: account_id.to_string(),
                symbol: symbol.to_string(),
                side: close_side.to_string(),
                order_type: "ioc".to_string(),
                quantity: remaining,
                price,
                reduce_only: true,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin: origin.to_string(),
            },
        )
        .await
        {
            Ok(info) => {
                if !info.status.is_terminal() {
                    return Err(format!(
                        "敞口补平第 {} bps 档返回{}（{}），停止加档等待对账",
                        slip_bps,
                        info.status.label_zh(),
                        crate::core::util::short_id(&info.client_order_id)
                    ));
                }
                if info.filled_quantity > 0.0 {
                    let px = info.average_fill_price.or(info.price).unwrap_or(0.0);
                    total_filled += info.filled_quantity;
                    if px > 0.0 {
                        total_notional += info.filled_quantity * px;
                    }
                }
                if step_size <= 0.0 {
                    step_size = exec
                        .catalog
                        .get_exact(exchange_id, symbol)
                        .and_then(|i| i.step_size)
                        .filter(|s| *s > 0.0)
                        .unwrap_or(0.0);
                }
                remaining = (remaining - info.filled_quantity).max(0.0);
                last_order = Some(info);
                if crate::core::precision::is_flat(remaining, step_size) {
                    let Some(mut summary) = last_order else {
                        return Err("敞口补平缺少订单回报".to_string());
                    };
                    if total_filled > 0.0 {
                        summary.quantity = excess.max(total_filled);
                        summary.filled_quantity = total_filled;
                        summary.remaining_quantity = (summary.quantity - total_filled).max(0.0);
                        if total_notional > 0.0 {
                            summary.average_fill_price = Some(total_notional / total_filled);
                        }
                    }
                    return Ok(summary);
                }
            }
            Err(e) => {
                if is_min_notional_rejection(&e) {
                    return Err(e);
                }
                if crate::core::error::classify_order_error(&e)
                    == crate::core::error::OrderErrorKind::ReduceOnlyNoPosition
                {
                    last_err = Some(e);
                    break;
                }
                last_err = Some(e);
            }
        }
    }

    if crate::core::precision::is_flat(remaining, step_size) {
        if let Some(mut summary) = last_order {
            if total_filled > 0.0 {
                summary.filled_quantity = total_filled;
                if total_notional > 0.0 {
                    summary.average_fill_price = Some(total_notional / total_filled);
                }
            }
            return Ok(summary);
        }
    }
    Err(format!(
        "敞口补平 4 档滑点后仍余 {} 未成交（最近错误：{}）",
        crate::core::util::fmt_num(remaining),
        last_err.unwrap_or_else(|| "IOC 未完全成交".to_string())
    ))
}

/// Step 2 of the 5-step dust closure: when reducing the heavier leg fails with a
/// minimum-notional rejection, attempt ONE same-direction IOC top-up on the
/// lighter leg strictly aligned DOWN to `step_size` (never rounding up) with a
/// 1.05x available-margin safety check.
#[allow(clippy::too_many_arguments)]
pub async fn top_up_lighter_leg(
    exec: &ExecDeps,
    account_id: &str,
    exchange_id: &str,
    symbol: &str,
    lighter_side: &str,
    excess: f64,
    fallback_px: f64,
    leverage: f64,
    origin: &str,
    slippage_bps: f64,
) -> Result<(OrderInfo, f64), String> {
    let step_size = exec
        .catalog
        .get_exact(exchange_id, symbol)
        .and_then(|i| i.step_size)
        .filter(|s| *s > 0.0)
        .ok_or_else(|| "较轻腿标的规格缺少有效步长".to_string())?;
    let aligned_qty = align_down(to_decimal(excess), to_decimal(step_size))
        .to_f64()
        .unwrap_or(0.0);
    if aligned_qty <= 0.0 {
        return Err("较轻腿差额补仓数量小于最小步长".to_string());
    }
    let slip = if slippage_bps > 0.0 && slippage_bps.is_finite() {
        slippage_bps.min(80.0)
    } else {
        10.0
    };
    let book_key = (exchange_id.to_string(), symbol.to_string());
    let now_ms = crate::core::util::now_ms();
    let alive = exec.streams.last_update_at(&book_key).unwrap_or(0);
    let latest_book = exec.bus.get_book(exchange_id, symbol).filter(|b| {
        now_ms - b.ts.max(alive) <= crate::data_engine::realtime::STREAM_STALE_MS
    });
    let price = aggressive_flatten_price(latest_book.as_deref(), lighter_side, fallback_px, slip);
    if !(price > 0.0 && price.is_finite()) {
        return Err("较轻腿补仓缺少有效参考价".to_string());
    }
    let eff_lev = if leverage.is_finite() && leverage > 0.0 {
        leverage
    } else {
        1.0
    };
    let req_margin = aligned_qty * price / eff_lev * 1.05;
    let avail = exec
        .sync
        .get_live(account_id)
        .and_then(|l| l.available_usd);
    match avail {
        Some(a) if a >= req_margin => {}
        Some(a) => {
            return Err(format!(
                "较轻腿可用保证金不足（需 ${req_margin:.2}，可用 ${a:.2}）"
            ));
        }
        None => return Err("无法获取较轻腿可用保证金".to_string()),
    }
    let info = place_order(
        exec,
        PlaceIntent {
            account_id: account_id.to_string(),
            symbol: symbol.to_string(),
            side: lighter_side.to_string(),
            order_type: "ioc".to_string(),
            quantity: aligned_qty,
            price,
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: origin.to_string(),
        },
    )
    .await?;
    Ok((info, aligned_qty))
}

/// Step 5 extreme fallback for a naked dust leg whose direct `reduce_only` full
/// close was rejected for minimum notional:
/// 1) Place ONE same-direction IOC bump order (`target = max(min_notional, 10) * 1.15`,
///    aligned UP to `step_size`) after verifying 1.05x available margin;
/// 2) Only if the bump order reaches terminal state with `filled_quantity > 0`,
///    immediately flatten `naked_qty + bump_info.filled_quantity` via `reduce_only`
///    `flatten_leg_ladder`. Never loops.
#[allow(clippy::too_many_arguments)]
pub async fn bump_and_flatten_leg(
    exec: &ExecDeps,
    account_id: &str,
    exchange_id: &str,
    symbol: &str,
    original_side: &str,
    naked_qty: f64,
    fallback_px: f64,
    leverage: f64,
    origin: &str,
    base_slippage_bps: f64,
) -> Result<OrderInfo, String> {
    let ins = exec
        .catalog
        .get_exact(exchange_id, symbol)
        .ok_or_else(|| "凑单清仓缺少标的目录规格".to_string())?;
    let step_size = ins
        .step_size
        .filter(|s| *s > 0.0)
        .ok_or_else(|| "凑单清仓缺少有效步长".to_string())?;
    let slip = if base_slippage_bps > 0.0 && base_slippage_bps.is_finite() {
        base_slippage_bps.min(80.0)
    } else {
        10.0
    };
    let book_key = (exchange_id.to_string(), symbol.to_string());
    let now_ms = crate::core::util::now_ms();
    let alive = exec.streams.last_update_at(&book_key).unwrap_or(0);
    let latest_book = exec.bus.get_book(exchange_id, symbol).filter(|b| {
        now_ms - b.ts.max(alive) <= crate::data_engine::realtime::STREAM_STALE_MS
    });
    let bump_px = aggressive_flatten_price(latest_book.as_deref(), original_side, fallback_px, slip);
    if !(bump_px > 0.0 && bump_px.is_finite()) {
        return Err("凑单清仓缺少有效参考价".to_string());
    }
    let target_notional = ins.min_notional.unwrap_or(10.0).max(10.0) * 1.15;
    let raw_bump_qty = target_notional / bump_px;
    let bump_qty = align_up(to_decimal(raw_bump_qty), to_decimal(step_size))
        .to_f64()
        .unwrap_or(0.0);
    if bump_qty <= 0.0 {
        return Err("凑单数量对齐后为 0".to_string());
    }
    let eff_lev = if leverage.is_finite() && leverage > 0.0 {
        leverage
    } else {
        1.0
    };
    let req_margin = bump_qty * bump_px / eff_lev * 1.05;
    let avail = exec
        .sync
        .get_live(account_id)
        .and_then(|l| l.available_usd);
    match avail {
        Some(a) if a >= req_margin => {}
        Some(a) => {
            return Err(format!(
                "凑单清仓可用保证金不足（需 ${req_margin:.2}，可用 ${a:.2}）"
            ));
        }
        None => return Err("无法获取凑单清仓可用保证金".to_string()),
    }

    let bump_info = place_order(
        exec,
        PlaceIntent {
            account_id: account_id.to_string(),
            symbol: symbol.to_string(),
            side: original_side.to_string(),
            order_type: "ioc".to_string(),
            quantity: bump_qty,
            price: bump_px,
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            origin: origin.to_string(),
        },
    )
    .await?;

    if !bump_info.status.is_terminal() || bump_info.filled_quantity <= 0.0 {
        if let Some(adapter) = exec.sync.adapter(account_id) {
            adapter.wake_sync();
        }
        return Err(format!(
            "凑单未成交或状态未决（{}，成交量 {}），中止放大平仓并等待对账",
            bump_info.status.label_zh(),
            crate::core::util::fmt_num(bump_info.filled_quantity)
        ));
    }

    let total_qty = naked_qty + bump_info.filled_quantity;
    flatten_leg_ladder(
        exec,
        account_id,
        exchange_id,
        symbol,
        original_side,
        total_qty,
        fallback_px,
        origin,
        slip,
    )
    .await
}

/// Short active confirmation cadence after a non-terminal (`Submitted` /
/// `Unresolved`) order placement — delegated to `crate::reconcile`.
async fn confirm_order_after_submit(
    deps: &ExecDeps,
    adapter: &Arc<dyn ExchangeAdapter>,
    initial: OrderInfo,
    is_resting_order: bool,
) -> OrderInfo {
    crate::reconcile::confirm_order_after_submit(
        adapter.as_ref(),
        &deps.orders,
        Some(deps.sync.as_ref()),
        &deps.bus,
        initial,
        is_resting_order,
    )
    .await
}

async fn reconcile_order(
    deps: &ExecDeps,
    adapter: &Arc<dyn ExchangeAdapter>,
    info: &OrderInfo,
) -> OrderInfo {
    crate::reconcile::reconcile_order(
        adapter.as_ref(),
        &deps.orders,
        Some(deps.sync.as_ref()),
        &deps.bus,
        info,
    )
    .await
}

/// Cancel one order and wait for the result. `order_id` is the
/// exchange oid (from the open-orders list) or a cloid. Returns the
/// merged record: Canceled, Filled (the cancel lost the race),
/// PartiallyFilled-then-Canceled (status Canceled with fills), or
/// Unresolved when the outcome could not be confirmed. Only a
/// cancel that was never attempted (no key, bad symbol) is `Err`.
pub async fn cancel_order(
    deps: &ExecDeps,
    account_id: &str,
    order_id: &str,
    symbol: &str,
) -> Result<OrderInfo, String> {
    let adapter = deps
        .sync
        .adapter(account_id)
        .ok_or_else(|| "账户未连接，请先在账户中心连接".to_string())?;
    let live = live_of(deps, account_id);
    let connected = live
        .as_ref()
        .map(|s| s.status == "connected")
        .unwrap_or(false);
    if !connected {
        return Err("账户未连接，无法撤单".to_string());
    }

    // Prefer the cloid when we know the order: cancelByCloid is the
    // stable path for an order we track; fall back to `get(order_id)`
    // when callers pass a `cloid` directly (C2).
    let (found_in_store, cancel_id, info) = match deps
        .orders
        .get_by_account_oid(account_id, order_id)
        .or_else(|| deps.orders.get(order_id))
    {
        Some(stored) => (true, stored.client_order_id.clone(), stored),
        None => (
            false,
            order_id.to_string(),
            OrderInfo {
                order_id: order_id.to_string(),
                client_order_id: order_id.to_string(),
                exchange_id: adapter.id().to_string(),
                account_id: account_id.to_string(),
                symbol: symbol.to_string(),
                side: String::new(),
                order_type: "limit".to_string(),
                status: OrderStatus::Open,
                price: None,
                quantity: 0.0,
                filled_quantity: 0.0,
                remaining_quantity: 0.0,
                average_fill_price: None,
                error: None,
                // Synthetic record for an order the store never saw:
                // no trigger info exists for it.
                trigger_px: None,
                tpsl: None,
                origin: "manual".to_string(),
                created_at: crate::core::util::now_ms(),
                updated_at: crate::core::util::now_ms(),
            },
        ),
    };

    let transport = write_transport_tag(&adapter);
    let submit = adapter.cancel_order(account_id, &cancel_id, symbol).await;
    match submit {
        Ok(()) | Err(VenueError::UnknownOutcome(_)) | Err(VenueError::Transport(_)) => {
            // The cancel was accepted, or its outcome is unknown:
            // either way the order's fate is decided by the query.
            // Never mark a Submitted order Failed solely from absence in `get_open_orders`
            // (it may have just filled); let `reconcile_order` + 5-strike UNKNOWN_OID decide.
            let updated = reconcile_order(deps, &adapter, &info).await;
            let level = if updated.status == OrderStatus::Canceled
                || updated.status == OrderStatus::Filled
            {
                "info"
            } else {
                "warn"
            };
            log(
                deps,
                level,
                format!(
                    "{transport} {} {} 撤单结果（{}）→ {}",
                    deps.bus.account_tag_with_exchange(account_id, adapter.id()),
                    symbol,
                    crate::core::util::short_id(if !updated.order_id.is_empty() {
                        updated.order_id.as_str()
                    } else {
                        updated.client_order_id.as_str()
                    }),
                    updated.status.label_zh()
                ),
            );
            Ok(updated)
        }
        Err(VenueError::Rejected { msg, .. }) => {
            // C7: a rejected cancel ("already filled / unknown order") does NOT
            // mean the order stayed unfilled. Always query REST + wake sync to
            // resolve cancel-vs-fill races even for external/post-restart orders.
            let _ = found_in_store;
            let updated = reconcile_order(deps, &adapter, &info).await;
            adapter.wake_sync();
            if updated.status.is_terminal() || updated.filled_quantity > 0.0 {
                log(
                    deps,
                    "info",
                    format!(
                        "{transport} {} {} 撤单被拒后对账确认（{}）：{}",
                        deps.bus.account_tag_with_exchange(account_id, adapter.id()),
                        symbol,
                        crate::core::util::short_id(&cancel_id),
                        updated.status.label_zh()
                    ),
                );
                return Ok(updated);
            }
            log(
                deps,
                "warn",
                format!("{transport} {} {} 撤单被拒（{}）：{msg}", deps.bus.account_tag_with_exchange(account_id, adapter.id()), symbol, crate::core::util::short_id(&cancel_id)),
            );
            Err(msg)
        }
        Err(VenueError::RateLimited { msg, .. }) => {
            // C7: never follow a 429 rate-limit with an immediate REST query.
            log(
                deps,
                "warn",
                format!("{transport} {} {} 撤单触发限频（{}）：{msg}", deps.bus.account_tag_with_exchange(account_id, adapter.id()), symbol, crate::core::util::short_id(&cancel_id)),
            );
            Err(msg)
        }
        Err(VenueError::Unsupported(_)) => {
            let msg = "该交易所撤单将在下一阶段接入".to_string();
            log(deps, "warn", format!("{transport} {} {} 撤单失败：{msg}", deps.bus.account_tag_with_exchange(account_id, adapter.id()), symbol));
            Err(msg)
        }
        Err(VenueError::NotConnected) => {
            let msg = "账户未连接，无法撤单".to_string();
            log(deps, "warn", format!("{transport} {} {} 撤单失败：{msg}", deps.bus.account_tag_with_exchange(account_id, adapter.id()), symbol));
            Err(msg)
        }
    }
}

/// Sync one account's open orders and unresolved orders with the exchange
/// (delegated to the unified `crate::reconcile` center).
pub async fn sync_open_orders(deps: &ExecDeps, account_id: &str) -> Result<Vec<OrderInfo>, String> {
    let adapter = deps
        .sync
        .adapter(account_id)
        .ok_or_else(|| "账户未连接，请先在账户中心连接".to_string())?;
    crate::reconcile::sync_open_orders_for_adapter(
        adapter.as_ref(),
        &deps.orders,
        Some(deps.sync.as_ref()),
        &deps.bus,
        account_id,
    )
    .await
}

/// Live open orders from the in-memory `OrderStore` only: the unified
/// `reconcile::run_account_reconcile_loop` owns exchange sync (20s healthy / ~5s degraded).
pub async fn list_open_orders(deps: &ExecDeps, account_id: &str) -> Result<Vec<OrderInfo>, String> {
    Ok(deps
        .orders
        .list()
        .into_iter()
        .filter(|o| {
            o.account_id == account_id
                && matches!(
                    o.status,
                    OrderStatus::Open | OrderStatus::Submitted | OrderStatus::PartiallyFilled
                )
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::core::error::{VenueResult, UNKNOWN_OID};
    use crate::core::types::Order;
    use crate::data_engine::realtime::RealtimeEngine;
    use crate::market::catalog::MarketCatalog;
    use crate::market::sync::SyncManager;
    use async_trait::async_trait;
    use std::collections::HashMap;

    fn deps_with(store: Arc<OrderStore>, sync: Arc<SyncManager>) -> ExecDeps {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        ExecDeps {
            orders: store,
            sync,
            streams: Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None)),
            catalog,
            bus,
        }
    }

    fn record(cloid: &str, status: OrderStatus) -> OrderInfo {
        OrderInfo {
            order_id: "1".to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(90000.0),
            quantity: 0.01,
            filled_quantity: 0.0,
            remaining_quantity: 0.01,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: 1000,
            updated_at: 1000,
        }
    }

    #[test]
    fn duplicate_guard_only_blocks_unresolved() {
        let store = OrderStore::new();
        let mut unresolved = record("0xaaa", OrderStatus::Unresolved);
        unresolved.price = Some(90000.0);
        store.insert(unresolved);
        store.insert(record("0xbbb", OrderStatus::Filled));

        let dup = store.has_unresolved_duplicate("acc-1", "BTC", "buy", 0.01, 90000.0);
        assert_eq!(dup.as_deref(), Some("0xaaa"));
        assert!(store
            .has_unresolved_duplicate("acc-1", "BTC", "sell", 0.01, 90000.0)
            .is_none());
        assert!(store
            .has_unresolved_duplicate("acc-1", "ETH", "buy", 0.01, 90000.0)
            .is_none());
        assert!(store
            .has_unresolved_duplicate("acc-1", "BTC", "buy", 0.02, 90000.0)
            .is_none());
    }

    #[test]
    fn apply_query_merges_authoritative_state() {
        let store = OrderStore::new();
        store.insert(record("0xaaa", OrderStatus::Submitted));
        let mut queried = record("0xaaa", OrderStatus::PartiallyFilled);
        queried.filled_quantity = 0.004;
        queried.remaining_quantity = 0.006;
        queried.average_fill_price = Some(90100.0);
        let merged = store.apply_query(&queried);
        assert_eq!(merged.status, OrderStatus::PartiallyFilled);
        assert!((merged.filled_quantity - 0.004).abs() < 1e-12);
        assert_eq!(
            store.get("0xaaa").unwrap().status,
            OrderStatus::PartiallyFilled
        );
    }

    #[test]
    fn open_list_keeps_only_live_orders() {
        let store = OrderStore::new();
        store.insert(record("0xaaa", OrderStatus::Open));
        store.insert(record("0xbbb", OrderStatus::Filled));
        store.insert(record("0xccc", OrderStatus::Unresolved));
        let open = store.list_open();
        assert_eq!(open.len(), 2);
        assert!(open.iter().all(|o| !o.status.is_terminal()));
    }

    /// Cold-start order (incident 2026-11-26): the user opened the app
    /// and ordered BTC on Hyperliquid without ever visiting the Data
    /// page, so the catalog was empty and `place_order` failed with
    /// "BTC 不在 hyperliquid 的标的目录中". The order path must now
    /// load just that one exchange's catalog on demand first.
    ///
    /// The test does one real Hyperliquid `meta` fetch (the scratch
    /// crate has network; CI never runs `cargo test`). The intent uses
    /// lowercase "btc" on purpose: the engine must normalize the symbol
    /// before matching, or the row is missed even when loaded. The order
    /// itself is expected to fail later in the pipeline — there is no
    /// live account state here, so the execution engine rejects it — but
    /// never with the catalog-missing error.
    #[tokio::test]
    async fn place_order_loads_cold_catalog_for_its_exchange() {
        use crate::bus::EventBus;
        use crate::data_engine::realtime::RealtimeEngine;
        use crate::market::catalog::MarketCatalog;
        use crate::market::sync::SyncManager;
        use crate::venues::hyperliquid::HyperliquidAdapter;

        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let sync = Arc::new(SyncManager::new());
        let adapter = Arc::new(HyperliquidAdapter::new(
            "hyperliquid",
            None,
            "0x0000000000000000000000000000000000000000".to_string(),
            "acc-1".to_string(),
            bus.clone(),
            sync.live_map(),
            sync.reconcile_state(),
            None,
            Arc::new(crate::store::orders::OrderStore::new()),
            sync.clone(),
        ));
        sync.insert("acc-1".to_string(), adapter);
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync: sync.clone(),
            streams: Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None)),
            catalog: catalog.clone(),
            bus: bus.clone(),
        };
        assert!(!catalog.has_rows_for("hyperliquid"));
        let err = place_order(
            &deps,
            PlaceIntent {
                account_id: "acc-1".to_string(),
                symbol: "btc".to_string(),
                side: "buy".to_string(),
                order_type: "limit".to_string(),
                quantity: 0.01,
                price: 90000.0,
                reduce_only: false,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin: "manual".to_string(),
            },
        )
        .await
        .unwrap_err();
        // The cold catalog must have triggered a load attempt for
        // exactly this exchange: either the rows arrived, or the
        // failure was recorded. Other exchanges are never touched.
        assert!(
            catalog.has_rows_for("hyperliquid")
                || catalog.last_refresh_error("hyperliquid").is_some(),
            "cold catalog must trigger a load attempt for hyperliquid"
        );
        assert!(!catalog.has_rows_for("entropy"));
        assert!(catalog.last_refresh_error("entropy").is_none());
        if catalog.has_rows_for("hyperliquid") {
            // The catalog stage passed; the stored record carries the
            // normalized symbol even though the intent was lowercase.
            assert!(!err.contains("标的目录"), "{err}");
            let records = deps.orders.list();
            assert_eq!(records.len(), 1);
            assert_eq!(records[0].symbol, "BTC");
        }
    }

    /// F6: an unknown side is rejected before anything else runs —
    /// no adapter call, no record, no silent conversion to buy/sell.
    #[tokio::test]
    async fn place_order_rejects_unknown_side_without_fallback() {
        let deps = deps_with(Arc::new(OrderStore::new()), Arc::new(SyncManager::new()));
        let err = place_order(
            &deps,
            PlaceIntent {
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "hold".to_string(),
                order_type: "limit".to_string(),
                quantity: 0.01,
                price: 90000.0,
                reduce_only: false,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin: "manual".to_string(),
            },
        )
        .await
        .unwrap_err();
        assert!(err.contains("buy") && err.contains("sell"), "{err}");
        assert!(deps.orders.list().is_empty());
    }

    /// PR-3.1.1: a trigger (TP/SL) intent reaches the adapter with
    /// reduce_only + trigger fields intact, and the stored record
    /// carries them (so the Trading page can show the protection).
    /// A plain reduce-only close carries reduce_only and no trigger.
    #[tokio::test]
    async fn place_order_passes_trigger_fields_to_the_adapter() {
        use crate::core::market::Instrument;
        use crate::core::types::{AccountLive, LivePosition, OrderBook, PriceLevel};
        use crate::core::util::now_ms;
        use crate::strategy::testkit::{self, FakeStrategyAdapter};

        let now = now_ms();
        let (db, _dir) = testkit::temp_db();
        let sync = Arc::new(SyncManager::new());
        let fake = Arc::new(FakeStrategyAdapter::new("hyperliquid"));
        db.insert_account(&testkit::account_row("acc-1", "hyperliquid"))
            .expect("account");
        sync.insert("acc-1".to_string(), fake.clone());
        db.replace_instruments(
            "hyperliquid",
            &[Instrument {
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                tick_size: Some(1.0),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(40.0),
                maintenance_margin_fraction: None,
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                market_id: None,
                status: "trading".to_string(),
                updated_at: now,
            }],
        )
        .expect("seed catalog");
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        // Connected, with a long 0.01 BTC to reduce.
        {
            let map = sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-1".to_string(),
                AccountLive {
                    account_id: "acc-1".to_string(),
                    adapter_id: "hyperliquid".to_string(),
                    wallet_key: None,
                    status: "connected".to_string(),
                    latency_ms: Some(50),
                    equity_usd: 10_000.0,
                    available_usd: Some(10_000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".to_string(),
                    positions: vec![LivePosition {
                        symbol: "BTC".to_string(),
                        side: "long".to_string(),
                        qty: 0.01,
                        entry_price: 90000.0,
                        mark_price: 91000.0,
                        unrealized_pnl: 10.0,
                        liquidation_px: None,
                        margin_used_usd: None,
                        is_isolated: None,
                    }],
                    source: "rest".to_string(),
                    degraded: false,
                    error: None,
                    ts: now,
                },
            );
        }
        streams.inject_book(
            &("hyperliquid".to_string(), "BTC".to_string()),
            OrderBook {
                adapter_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                bids: vec![PriceLevel(91000.0, 1.0)],
                asks: vec![PriceLevel(91010.0, 1.0)],
                ts: now,
            },
        );
        let deps = ExecDeps {
            orders: Arc::new(OrderStore::new()),
            sync: sync.clone(),
            streams: streams.clone(),
            catalog: catalog.clone(),
            bus: bus.clone(),
        };
        // A stop-loss: sell 0.01, trigger 89000, reduce-only, market.
        let info = place_order(
            &deps,
            PlaceIntent {
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "sell".to_string(),
                order_type: "trigger".to_string(),
                quantity: 0.01,
                price: 89000.0,
                reduce_only: true,
                trigger_px: Some(89000.0),
                tpsl: Some("sl".to_string()),
                is_market: Some(true),
                trigger_is_market: Some(true),
                origin: "manual".to_string(),
            },
        )
        .await
        .expect("trigger order places");
        assert_eq!(info.status, OrderStatus::Open);
        assert_eq!(info.trigger_px, Some(89000.0));
        assert_eq!(info.tpsl.as_deref(), Some("sl"));
        // Scoped block, not an explicit drop: the guard must be
        // released before the next `place_order(...).await` — a std
        // Mutex is not reentrant and holding its guard across an
        // await would also trip clippy's await_holding_lock.
        {
            let placed = fake.placed.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(placed.len(), 1);
            assert!(placed[0].reduce_only, "reduceOnly must reach the adapter");
            assert_eq!(placed[0].trigger_px, Some(89000.0));
            assert_eq!(placed[0].tpsl.as_deref(), Some("sl"));
            assert_eq!(placed[0].is_market, Some(true));
            // D8: a stop-loss's `p` is NOT the trigger price — it is
            // the trigger buffered 3% beyond it (89000 x 0.97).
            assert_eq!(placed[0].price, Some(86330.0));
        }
        // A plain reduce-only close: reduce_only rides, no trigger.
        let info = place_order(
            &deps,
            PlaceIntent {
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "sell".to_string(),
                order_type: "ioc".to_string(),
                quantity: 0.01,
                price: 90981.8,
                reduce_only: true,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin: "manual".to_string(),
            },
        )
        .await
        .expect("close places");
        assert_eq!(info.status, OrderStatus::Open);
        assert_eq!(info.trigger_px, None);
        assert_eq!(info.tpsl, None);
        // Same scoping as above: the final assertion below locks
        // `placed` again on this same thread, and a std Mutex is not
        // reentrant — holding this guard would deadlock the test.
        {
            let placed = fake.placed.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(placed.len(), 2);
            assert!(placed[1].reduce_only);
            assert_eq!(placed[1].trigger_px, None);
            assert_eq!(placed[1].tpsl, None);
        }
        // A take-profit hugs the trigger: its `p` IS the trigger.
        let info = place_order(
            &deps,
            PlaceIntent {
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "sell".to_string(),
                order_type: "trigger".to_string(),
                quantity: 0.01,
                price: 91000.0,
                reduce_only: true,
                trigger_px: Some(91000.0),
                tpsl: Some("tp".to_string()),
                is_market: Some(true),
                trigger_is_market: Some(true),
                origin: "manual".to_string(),
            },
        )
        .await
        .expect("take-profit places");
        assert_eq!(info.status, OrderStatus::Open);
        assert_eq!(info.trigger_px, Some(91000.0));
        assert_eq!(info.tpsl.as_deref(), Some("tp"));
        {
            let placed = fake.placed.lock().unwrap_or_else(|e| e.into_inner());
            assert_eq!(placed.len(), 3);
            assert_eq!(placed[2].price, Some(91000.0));
            assert_eq!(placed[2].trigger_px, Some(91000.0));
            assert_eq!(placed[2].tpsl.as_deref(), Some("tp"));
        }
        // Invalid trigger inputs fail before any adapter call.
        for (tp, tpsl, why) in [
            (Some(0.0), Some("sl".to_string()), "trigger 0"),
            (Some(89000.0), None, "tpsl missing"),
            (Some(89000.0), Some("xx".to_string()), "tpsl xx"),
            (None, Some("sl".to_string()), "tpsl without trigger"),
        ] {
            let err = place_order(
                &deps,
                PlaceIntent {
                    account_id: "acc-1".to_string(),
                    symbol: "BTC".to_string(),
                    side: "sell".to_string(),
                    order_type: "trigger".to_string(),
                    quantity: 0.01,
                    price: 89000.0,
                    reduce_only: true,
                    trigger_px: tp,
                    tpsl,
                    is_market: Some(true),
                    trigger_is_market: Some(true),
                    origin: "manual".to_string(),
                },
            )
            .await
            .unwrap_err();
            assert!(!err.is_empty(), "{why}");
        }
        assert_eq!(
            fake.placed.lock().unwrap_or_else(|e| e.into_inner()).len(),
            3,
            "invalid trigger inputs must not reach the adapter"
        );
    }

    /// D10 harness: one connected account, flat, with a fresh book and
    /// catalog row; the fake fills per `fill_fraction` (0 = resting).
    fn filled_harness() -> (
        Arc<SyncManager>,
        Arc<crate::strategy::testkit::FakeStrategyAdapter>,
        EventBus,
        Arc<MarketCatalog>,
        Arc<RealtimeEngine>,
    ) {
        use crate::core::market::Instrument;
        use crate::core::types::{AccountLive, OrderBook, PriceLevel};
        use crate::core::util::now_ms;
        use crate::strategy::testkit::{self, FakeStrategyAdapter};

        let now = now_ms();
        let (db, _dir) = testkit::temp_db();
        let sync = Arc::new(SyncManager::new());
        let fake = Arc::new(FakeStrategyAdapter::new("hyperliquid"));
        db.insert_account(&testkit::account_row("acc-1", "hyperliquid"))
            .expect("account");
        sync.insert("acc-1".to_string(), fake.clone());
        db.replace_instruments(
            "hyperliquid",
            &[Instrument {
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                tick_size: Some(1.0),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                max_leverage: Some(40.0),
                maintenance_margin_fraction: None,
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                market_id: None,
                status: "trading".to_string(),
                updated_at: now,
            }],
        )
        .expect("seed catalog");
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        {
            let map = sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-1".to_string(),
                AccountLive {
                    account_id: "acc-1".to_string(),
                    adapter_id: "hyperliquid".to_string(),
                    wallet_key: None,
                    status: "connected".to_string(),
                    latency_ms: Some(50),
                    equity_usd: 10_000.0,
                    available_usd: Some(10_000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".to_string(),
                    positions: vec![],
                    source: "rest".to_string(),
                    degraded: false,
                    error: None,
                    ts: now,
                },
            );
        }
        streams.inject_book(
            &("hyperliquid".to_string(), "BTC".to_string()),
            OrderBook {
                adapter_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                bids: vec![PriceLevel(91000.0, 1.0)],
                asks: vec![PriceLevel(91010.0, 1.0)],
                ts: now,
            },
        );
        (sync, fake, bus, catalog, streams)
    }

    fn deps_for(
        store: Arc<OrderStore>,
        sync: &Arc<SyncManager>,
        catalog: &Arc<MarketCatalog>,
        streams: &Arc<RealtimeEngine>,
        bus: &EventBus,
    ) -> ExecDeps {
        ExecDeps {
            orders: store,
            sync: sync.clone(),
            streams: streams.clone(),
            catalog: catalog.clone(),
            bus: bus.clone(),
        }
    }

    /// D10 helper: one manual buy, no trigger, no reduce-only.
    async fn place_into(
        deps: &ExecDeps,
        order_type: &str,
        qty: f64,
        price: f64,
    ) -> Result<OrderInfo, String> {
        place_order(
            deps,
            PlaceIntent {
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "buy".to_string(),
                order_type: order_type.to_string(),
                quantity: qty,
                price,
                reduce_only: false,
                trigger_px: None,
                tpsl: None,
                is_market: None,
                trigger_is_market: None,
                origin: "manual".to_string(),
            },
        )
        .await
    }

    /// D10 (a) + §2 + (e): a filled response applies the position at
    /// once (no query — the fake's order-status map is empty, so the
    /// old query path would leave the order Submitted); a partial IOC
    /// applies only totalSz; a resting order moves nothing; an
    /// exchange error is Rejected with the message verbatim.
    #[tokio::test]
    async fn filled_response_applies_position_immediately() {
        use crate::bus::AppEvent;

        let (sync, fake, bus, catalog, streams) = filled_harness();
        let mut rx = bus.subscribe();
        let set_fraction = |f: f64| {
            fake.fill_fraction
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert("acc-1".to_string(), f);
        };
        let positions = || {
            sync.live_states()
                .into_iter()
                .find(|l| l.account_id == "acc-1")
                .map(|l| l.positions)
                .unwrap_or_default()
        };
        // Full fill: position appears at once, and the UI hears it.
        set_fraction(1.0);
        let deps = deps_for(Arc::new(OrderStore::new()), &sync, &catalog, &streams, &bus);
        let info = place_into(&deps, "ioc", 0.01, 90000.0)
            .await
            .expect("fill places");
        assert_eq!(info.status, OrderStatus::Filled);
        assert!((info.filled_quantity - 0.01).abs() < 1e-12);
        assert_eq!(info.average_fill_price, Some(90000.0));
        assert_eq!(info.remaining_quantity, 0.0);
        let p = positions();
        assert_eq!(p.len(), 1);
        assert_eq!(p[0].side, "long");
        assert!((p[0].qty - 0.01).abs() < 1e-12);
        let mut saw_live = false;
        for _ in 0..8 {
            match rx.try_recv() {
                Ok(AppEvent::AccountLive(l)) if l.account_id == "acc-1" => {
                    assert_eq!(l.positions.len(), 1);
                    saw_live = true;
                    break;
                }
                Ok(_) => continue,
                Err(_) => break,
            }
        }
        assert!(saw_live, "fill must publish AccountLive at once");
        // Partial IOC: only totalSz (0.01 of 0.02) is added.
        set_fraction(0.5);
        let deps = deps_for(Arc::new(OrderStore::new()), &sync, &catalog, &streams, &bus);
        let info = place_into(&deps, "ioc", 0.02, 90000.0)
            .await
            .expect("partial places");
        assert_eq!(info.status, OrderStatus::Filled);
        assert!((info.filled_quantity - 0.01).abs() < 1e-12);
        let p = positions();
        assert_eq!(p.len(), 1);
        assert!(
            (p[0].qty - 0.02).abs() < 1e-12,
            "0.01 + 0.01, not 0.01 + 0.02"
        );
        // Resting: the position does not move.
        set_fraction(0.0);
        let deps = deps_for(Arc::new(OrderStore::new()), &sync, &catalog, &streams, &bus);
        let info = place_into(&deps, "limit", 0.01, 90000.0)
            .await
            .expect("resting places");
        assert_eq!(info.status, OrderStatus::Open);
        assert!((positions()[0].qty - 0.02).abs() < 1e-12);
        // Exchange error: Rejected, message verbatim.
        fake.fail_accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("acc-1".to_string());
        let store = Arc::new(OrderStore::new());
        let deps = deps_for(store.clone(), &sync, &catalog, &streams, &bus);
        let err = place_into(&deps, "ioc", 0.01, 90000.0).await.unwrap_err();
        assert_eq!(err, "模拟拒单");
        let rec = store.list().into_iter().next().expect("record kept");
        assert_eq!(rec.status, OrderStatus::Rejected);
        assert_eq!(rec.error.as_deref(), Some("模拟拒单"));
        assert!((positions()[0].qty - 0.02).abs() < 1e-12);
    }

    /// One exchange open-orders row, for the sync tests.
    fn exchange_order(oid: &str, cloid: &str) -> Order {
        Order {
            order_id: oid.to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 0.01,
            price: Some(90000.0),
            status: OrderStatus::Open,
            ts: 1000,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.0,
            average_fill_price: None,
        }
    }

    /// Test double for the open-orders sync: a canned open-orders
    /// list and canned order-status answers, no network.
    struct FakeOrdersAdapter {
        open: std::sync::Mutex<Vec<Order>>,
        by_cloid: std::sync::Mutex<HashMap<String, OrderInfo>>,
        by_oid: std::sync::Mutex<HashMap<u64, OrderInfo>>,
    }

    #[async_trait]
    impl ExchangeAdapter for FakeOrdersAdapter {
        fn id(&self) -> &str {
            "hyperliquid"
        }
        fn name(&self) -> &str {
            "Fake Hyperliquid"
        }
        async fn connect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn disconnect(&self) -> VenueResult<()> {
            Ok(())
        }
        async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
            Ok(self.open.lock().unwrap_or_else(|e| e.into_inner()).clone())
        }
        async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
            Err(VenueError::unsupported("下单"))
        }
        async fn cancel_order(
            &self,
            _account_id: &str,
            _order_id: &str,
            _symbol: &str,
        ) -> VenueResult<()> {
            Ok(())
        }
        async fn query_order_by_cloid(
            &self,
            _account_id: &str,
            cloid: &str,
        ) -> VenueResult<OrderInfo> {
            if cloid == "0xerr" {
                // A read-path transport failure: realistic `Transport`,
                // deliberately NOT "unknownOid" — it must never
                // strike (F4a).
                return Err(VenueError::transport(
                    "Hyperliquid 查询失败：connection reset".to_string(),
                ));
            }
            self.by_cloid
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(cloid)
                .cloned()
                .ok_or_else(|| VenueError::rejected(UNKNOWN_OID.to_string()))
        }
        async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
            self.by_oid
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&oid)
                .cloned()
                .ok_or_else(|| VenueError::rejected(UNKNOWN_OID.to_string()))
        }
    }

    #[test]
    fn merge_open_orders_reports_missing_and_imports_external() {
        let store = OrderStore::new();
        let mut a = record("0xaaa", OrderStatus::Open);
        a.order_id = "1".to_string();
        store.insert(a);
        let mut b = record("0xbbb", OrderStatus::Open);
        b.order_id = "2".to_string();
        store.insert(b);
        let mut filled = record("0xeee", OrderStatus::Filled);
        filled.order_id = "5".to_string();
        store.insert(filled);
        let mut unresolved = record("0xfff", OrderStatus::Unresolved);
        unresolved.order_id = "6".to_string();
        store.insert(unresolved);

        let (live, missing) = store.merge_open_orders(
            "acc-1",
            &[exchange_order("2", "0xbbb"), exchange_order("3", "0xccc")],
        );
        assert_eq!(live.len(), 2);
        assert_eq!(live[0].order_id, "2");
        assert_eq!(live[1].order_id, "3");
        assert_eq!(live[1].client_order_id, "0xccc");
        // Only A is missing: the Filled record is terminal, and the
        // Unresolved one is deliberately never cleaned up by a list
        // diff.
        assert_eq!(missing.len(), 1);
        assert_eq!(missing[0].client_order_id, "0xaaa");
        // The website order was imported into the store.
        assert_eq!(store.get("0xccc").unwrap().status, OrderStatus::Open);
    }

    /// End-to-end sync (real-machine incident 2026-11-26): an order
    /// canceled on the website must leave the store, and a
    /// website-placed order must appear and be cancellable.
    #[tokio::test]
    async fn sync_open_orders_imports_external_and_cleans_up_missing() {
        use crate::bus::EventBus;
        use crate::data_engine::realtime::RealtimeEngine;
        use crate::market::catalog::MarketCatalog;
        use crate::market::sync::SyncManager;

        // Local records: A (oid "1", Open) will be missing from the
        // exchange list — the fake query says Canceled. B (oid "2",
        // Open) stays listed — stays Open.
        let store = Arc::new(OrderStore::new());
        let mut a = record("0xaaa", OrderStatus::Open);
        a.order_id = "1".to_string();
        store.insert(a);
        let mut b = record("0xbbb", OrderStatus::Open);
        b.order_id = "2".to_string();
        store.insert(b);
        // A record for another account must be untouched.
        let mut other = record("0xddd", OrderStatus::Open);
        other.account_id = "acc-2".to_string();
        other.order_id = "9".to_string();
        store.insert(other);

        // Exchange list: B (still open) + C (oid "3", placed on the
        // website with a cloid) + D (oid "4", website order, no cloid).
        let fake = Arc::new(FakeOrdersAdapter {
            open: std::sync::Mutex::new(vec![
                exchange_order("2", "0xbbb"),
                exchange_order("3", "0xccc"),
                exchange_order("4", ""),
            ]),
            by_cloid: std::sync::Mutex::new(HashMap::from([("0xaaa".to_string(), {
                let mut q = record("0xaaa", OrderStatus::Canceled);
                q.order_id = "1".to_string();
                q
            })])),
            by_oid: std::sync::Mutex::new(HashMap::new()),
        });
        let sync = Arc::new(SyncManager::new());
        sync.insert("acc-1".to_string(), fake);
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let deps = ExecDeps {
            orders: store.clone(),
            sync: sync.clone(),
            streams: Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None)),
            catalog: catalog.clone(),
            bus: bus.clone(),
        };
        let live = sync_open_orders(&deps, "acc-1").await.expect("sync");
        // Live list: B + C + D, in exchange order.
        assert_eq!(live.len(), 3);
        assert_eq!(live[0].order_id, "2");
        assert_eq!(live[1].order_id, "3");
        assert_eq!(live[1].client_order_id, "0xccc");
        assert_eq!(live[2].order_id, "4");
        assert_eq!(live[2].client_order_id, "4");
        // A was queried and marked Canceled; B stayed Open; the
        // website orders were imported into the store.
        assert_eq!(store.get("0xaaa").unwrap().status, OrderStatus::Canceled);
        assert_eq!(store.get("0xbbb").unwrap().status, OrderStatus::Open);
        assert_eq!(store.get("0xccc").unwrap().status, OrderStatus::Open);
        assert_eq!(store.get("4").unwrap().status, OrderStatus::Open);
        // The other account's record was not touched.
        assert_eq!(store.get("0xddd").unwrap().status, OrderStatus::Open);
    }

    /// F4: an Unresolved record older than 3s is re-queried on the unified
    /// reconcile loop; 5 consecutive `unknownOid` strikes turn it Failed
    /// (releasing the duplicate guard), a terminal answer updates
    /// it, and a fresh Unresolved record is never touched.
    #[tokio::test]
    async fn unresolved_requery_five_strikes_turns_failed() {
        let store = Arc::new(OrderStore::new());
        let mut old = record("0xaaa", OrderStatus::Unresolved);
        old.updated_at = crate::core::util::now_ms() - 31_000;
        store.insert(old);
        let mut fresh = record("0xbbb", OrderStatus::Unresolved);
        fresh.side = "sell".to_string();
        fresh.updated_at = crate::core::util::now_ms();
        store.insert(fresh);
        // A transport failure (not unknownOid) must never strike.
        let mut err = record("0xerr", OrderStatus::Unresolved);
        err.side = "sell".to_string();
        err.updated_at = crate::core::util::now_ms() - 31_000;
        store.insert(err);
        let fake = Arc::new(FakeOrdersAdapter {
            open: std::sync::Mutex::new(vec![]),
            by_cloid: std::sync::Mutex::new(HashMap::new()),
            by_oid: std::sync::Mutex::new(HashMap::new()),
        });
        let sync = Arc::new(SyncManager::new());
        sync.insert("acc-1".to_string(), fake.clone());
        let deps = deps_with(store.clone(), sync);
        for _ in 0..4 {
            sync_open_orders(&deps, "acc-1").await.expect("sync");
            assert_eq!(store.get("0xaaa").unwrap().status, OrderStatus::Unresolved);
        }
        sync_open_orders(&deps, "acc-1").await.expect("sync");
        let failed = store.get("0xaaa").unwrap();
        assert_eq!(failed.status, OrderStatus::Failed);
        assert_eq!(
            failed.error.as_deref(),
            Some("多次查询仍无此单，请人工核对")
        );
        // Fresh record untouched, transport-error record never
        // struck, and the Failed one no longer blocks the
        // same-params order.
        assert_eq!(store.get("0xbbb").unwrap().status, OrderStatus::Unresolved);
        assert_eq!(store.get("0xerr").unwrap().status, OrderStatus::Unresolved);
        assert!(store
            .has_unresolved_duplicate("acc-1", "BTC", "buy", 0.01, 90000.0)
            .is_none());
        // A terminal answer updates the record instead of striking.
        let mut old2 = record("0xccc", OrderStatus::Unresolved);
        old2.updated_at = crate::core::util::now_ms() - 31_000;
        store.insert(old2);
        fake.by_cloid
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert("0xccc".to_string(), record("0xccc", OrderStatus::Canceled));
        sync_open_orders(&deps, "acc-1").await.expect("sync");
        assert_eq!(store.get("0xccc").unwrap().status, OrderStatus::Canceled);
    }

    /// F7: listing open orders is a pure store read — no adapter is
    /// needed (or consulted), and only open-state records come back.
    #[tokio::test]
    async fn list_open_orders_reads_the_store_only() {
        let store = Arc::new(OrderStore::new());
        store.insert(record("0xaaa", OrderStatus::Open));
        store.insert(record("0xbbb", OrderStatus::Unresolved));
        store.insert(record("0xccc", OrderStatus::Filled));
        let deps = deps_with(store, Arc::new(SyncManager::new()));
        let open = list_open_orders(&deps, "acc-1").await.expect("list");
        assert_eq!(open.len(), 1);
        assert_eq!(open[0].client_order_id, "0xaaa");
    }

    /// F4b: strikes clear explicitly on leaving Unresolved, and the
    /// 10-minute sweep drops entries that stopped updating.
    #[test]
    fn unknown_oid_strikes_clear_and_prune() {
        let store = OrderStore::new();
        assert_eq!(store.unknown_oid_strike("0xaaa", 1000), 1);
        assert_eq!(store.unknown_oid_strike("0xaaa", 2000), 2);
        store.clear_unknown_oid("0xaaa");
        assert_eq!(store.unknown_oid_strike("0xaaa", 3000), 1);
        store.unknown_oid_strike("0xold", 0);
        store.prune_unknown_oid_strikes(600_001);
        assert_eq!(store.unknown_oid_strike("0xold", 600_002), 1);
    }

    /// P0-7 regression: explicit limit stop-loss (`trigger_is_market: Some(false)`)
    /// preserves the user's exact tick-aligned limit price (NO ±3% SL_SLIPPAGE_BPS shift),
    /// whereas market stop-loss (`Some(true)`) still applies the ±3% buffer.
    #[tokio::test]
    async fn limit_stop_loss_preserves_exact_price_while_market_sl_buffers() {
        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let deps = deps_for(Arc::new(OrderStore::new()), &sync, &catalog, &streams, &bus);

        let lim = place_order(
            &deps,
            PlaceIntent {
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "sell".to_string(),
                order_type: "trigger".to_string(),
                quantity: 0.01,
                price: 59500.0,
                reduce_only: true,
                trigger_px: Some(60000.0),
                tpsl: Some("sl".to_string()),
                is_market: Some(false),
                trigger_is_market: Some(false),
                origin: "manual".to_string(),
            },
        )
        .await
        .expect("limit SL places");
        assert_eq!(lim.price, Some(59500.0));

        let mkt = place_order(
            &deps,
            PlaceIntent {
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "sell".to_string(),
                order_type: "trigger".to_string(),
                quantity: 0.01,
                price: 60000.0,
                reduce_only: true,
                trigger_px: Some(60000.0),
                tpsl: Some("sl".to_string()),
                is_market: Some(true),
                trigger_is_market: Some(true),
                origin: "manual".to_string(),
            },
        )
        .await
        .expect("market SL places");
        assert_eq!(mkt.price, Some(58200.0)); // 60000 * 0.97
    }

    #[test]
    fn rescue_slippage_cap_bps_matches_venue_registry() {
        assert!((rescue_slippage_cap_bps("hyperliquid") - 150.0).abs() < 1e-9);
        assert!((rescue_slippage_cap_bps("entropy") - 150.0).abs() < 1e-9);
        assert!((rescue_slippage_cap_bps("lighter") - 80.0).abs() < 1e-9);
        assert!((rescue_slippage_cap_bps("lighter_robinhood") - 80.0).abs() < 1e-9);
        assert!((rescue_slippage_cap_bps("arcus") - 80.0).abs() < 1e-9);
        assert!((rescue_slippage_cap_bps("ondoperps") - 80.0).abs() < 1e-9);
    }

    #[tokio::test]
    async fn flatten_leg_ladder_breaks_immediately_on_reduce_only_no_position() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use crate::core::error::{VenueError, VenueResult};
        use crate::core::types::{Order, OrderRequest};
        use crate::venues::ExchangeAdapter;

        struct ReduceOnlyNoPosAdapter {
            calls: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for ReduceOnlyNoPosAdapter {
            fn id(&self) -> &str { "hyperliquid" }
            fn name(&self) -> &str { "Hyperliquid" }
            async fn connect(&self) -> VenueResult<()> { Ok(()) }
            async fn disconnect(&self) -> VenueResult<()> { Ok(()) }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Err(VenueError::rejected("Reduce only order would increase position."))
            }
            async fn cancel_order(&self, _account_id: &str, _order_id: &str, _symbol: &str) -> VenueResult<()> {
                Ok(())
            }
        }

        let (sync, _fake, bus, catalog, streams) = filled_harness();
        let adapter = Arc::new(ReduceOnlyNoPosAdapter { calls: AtomicUsize::new(0) });
        sync.insert("acc-1".to_string(), adapter.clone());
        let deps = deps_for(Arc::new(OrderStore::new()), &sync, &catalog, &streams, &bus);
        let res = flatten_leg_ladder(
            &deps,
            "acc-1",
            "hyperliquid",
            "BTC",
            "buy",
            0.1,
            60000.0,
            "rescue:test",
            10.0,
        )
        .await;
        assert!(res.is_err());
        assert_eq!(
            adapter.calls.load(Ordering::SeqCst),
            1,
            "ReduceOnlyNoPosition must abort ladder after first rejection without escalating"
        );
    }

    #[tokio::test]
    async fn place_tpsl_pair_batches_sl_tp_via_arcus_shape_and_records_order_store() {
        use crate::core::market::Instrument;
        use crate::core::types::{AccountLive, Order};
        use crate::core::util::now_ms;
        use crate::reconcile::ReconcileState;
        use crate::strategy::testkit;
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct PairBatchAdapter {
            single_calls: AtomicUsize,
            pair_calls: AtomicUsize,
            captured_body: std::sync::Mutex<Option<String>>,
            arcus: crate::venues::arcus::ArcusAdapter,
        }
        #[async_trait::async_trait]
        impl ExchangeAdapter for PairBatchAdapter {
            fn id(&self) -> &str {
                "arcus"
            }
            fn name(&self) -> &str {
                "Arcus"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
                self.single_calls.fetch_add(1, Ordering::SeqCst);
                Err(VenueError::rejected("must use place_tpsl_pair".to_string()))
            }
            async fn place_tpsl_pair(
                &self,
                sl: OrderRequest,
                tp: OrderRequest,
            ) -> VenueResult<Vec<VenueResult<Order>>> {
                self.pair_calls.fetch_add(1, Ordering::SeqCst);
                let markets_json = serde_json::json!({
                    "markets": [{
                        "marketDisplayName": "ETH-USD",
                        "marketId": 2,
                        "markPrice": "2000.0",
                        "tickTiers": [{"tick": "0.1"}],
                        "tickSize": "0.1",
                        "stepSize": "0.01",
                        "atomicResolution": -6,
                        "quantumConversionExponent": -6,
                        "subticksPerTick": 100000
                    }]
                });
                let market = crate::venues::arcus::order::parse_all_market_rows(&markets_json)
                    .into_iter()
                    .next()
                    .expect("parse arcus market")
                    .1;
                let (body_str, _sig, _meta) = self.arcus.build_position_tpsl_batch_body(
                    &market,
                    &[sl.clone(), tp.clone()],
                    1_700_000_000_000_000_000,
                    1_703_456_000_000_000,
                )?;
                *self.captured_body.lock().unwrap() = Some(body_str);
                let mk_ord = |req: &OrderRequest, oid: &str| Order {
                    order_id: oid.to_string(),
                    client_order_id: req.client_order_id.clone().unwrap_or_default(),
                    exchange_id: "arcus".to_string(),
                    account_id: req.account_id.clone(),
                    symbol: req.symbol.clone(),
                    side: req.side.clone(),
                    order_type: req.order_type.clone(),
                    status: OrderStatus::Open,
                    price: req.price,
                    quantity: req.quantity,
                    filled_quantity: 0.0,
                    average_fill_price: None,
                    trigger_px: req.trigger_px,
                    tpsl: req.tpsl.clone(),
                    ts: 1_000,
                };
                Ok(vec![Ok(mk_ord(&sl, "arcus-sl-1")), Ok(mk_ord(&tp, "arcus-tp-1"))])
            }
            async fn cancel_order(&self, _: &str, _: &str, _: &str) -> VenueResult<()> {
                Ok(())
            }
        }

        let now = now_ms();
        let (db, _dir) = testkit::temp_db();
        let bus = EventBus::new(16);
        let orders = Arc::new(OrderStore::new());
        let reconcile = Arc::new(ReconcileState::new());
        let sync = Arc::new(SyncManager::new());
        let arcus = crate::venues::arcus::ArcusAdapter::new(
            "arcus",
            "0x1111111111111111111111111111111111111111".to_string(),
            "acc-arcus".to_string(),
            Arc::new(
                crate::venues::arcus::sign::ArcusSigner::from_seed(&[0x11; 32]).expect("signer"),
            ),
            bus.clone(),
            sync.live_map(),
            orders.clone(),
            reconcile,
        );
        let adapter = Arc::new(PairBatchAdapter {
            single_calls: AtomicUsize::new(0),
            pair_calls: AtomicUsize::new(0),
            captured_body: std::sync::Mutex::new(None),
            arcus,
        });
        sync.insert("acc-arcus".to_string(), adapter.clone());
        db.replace_instruments(
            "arcus",
            &[Instrument {
                exchange_id: "arcus".to_string(),
                symbol: "ETH-USD".to_string(),
                tick_size: Some(0.1),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                maintenance_margin_fraction: Some(0.025),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDG".to_string(),
                market_id: Some(2),
                status: "trading".to_string(),
                updated_at: now,
            }],
        )
        .expect("seed catalog");
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        {
            let map = sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-arcus".to_string(),
                AccountLive {
                    account_id: "acc-arcus".to_string(),
                    adapter_id: "arcus".to_string(),
                    wallet_key: None,
                    status: "connected".to_string(),
                    latency_ms: Some(20),
                    equity_usd: 10_000.0,
                    available_usd: Some(10_000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDG".to_string(),
                    positions: vec![],
                    error: None,
                    source: "rest".to_string(),
                    degraded: false,
                    ts: now,
                },
            );
        }
        let deps = ExecDeps {
            orders: orders.clone(),
            sync,
            streams,
            catalog,
            bus,
        };

        let sl = PlaceIntent {
            account_id: "acc-arcus".to_string(),
            symbol: "ETH-USD".to_string(),
            side: "sell".to_string(),
            order_type: "trigger".to_string(),
            quantity: 1.0,
            price: 1900.0,
            reduce_only: true,
            trigger_px: Some(1900.0),
            tpsl: Some("sl".to_string()),
            is_market: Some(true),
            trigger_is_market: Some(true),
            origin: "strategy:rot-1".to_string(),
        };
        let tp = PlaceIntent {
            account_id: "acc-arcus".to_string(),
            symbol: "ETH-USD".to_string(),
            side: "sell".to_string(),
            order_type: "trigger".to_string(),
            quantity: 1.0,
            price: 2100.0,
            reduce_only: true,
            trigger_px: Some(2100.0),
            tpsl: Some("tp".to_string()),
            is_market: Some(true),
            trigger_is_market: Some(true),
            origin: "strategy:rot-1".to_string(),
        };

        let out = place_tpsl_pair(&deps, sl, tp).await.expect("place_tpsl_pair ok");
        assert_eq!(out.len(), 2);
        assert_eq!(adapter.single_calls.load(Ordering::SeqCst), 0);
        assert_eq!(adapter.pair_calls.load(Ordering::SeqCst), 1);

        let body_str = adapter.captured_body.lock().unwrap().clone().expect("batch body");
        let parsed: serde_json::Value = serde_json::from_str(&body_str).expect("valid json");
        assert_eq!(parsed["grouping"], "positionTpsl");
        let arr = parsed["orders"].as_array().expect("orders array");
        assert_eq!(arr.len(), 2);
        assert_eq!(arr[0]["tpslType"], "STOP_LOSS");
        assert_eq!(arr[1]["tpslType"], "TAKE_PROFIT");
        assert_eq!(arr[0]["isPositionTPSL"], true);
        assert_eq!(arr[1]["isPositionTPSL"], true);
        assert_eq!(arr[0]["quantity"], "0");
        assert_eq!(arr[1]["quantity"], "0");

        let stored = orders.list_open();
        assert_eq!(stored.len(), 2);
        assert!(stored
            .iter()
            .any(|o| o.order_id == "arcus-sl-1" && o.tpsl.as_deref() == Some("sl")));
        assert!(stored
            .iter()
            .any(|o| o.order_id == "arcus-tp-1" && o.tpsl.as_deref() == Some("tp")));
    }

    #[tokio::test]
    async fn place_tpsl_pair_partial_rejection_preserves_live_sl_and_accounts_sync_fill() {
        struct PartialTpslAdapter {
            mode: &'static str,
        }
        #[async_trait]
        impl ExchangeAdapter for PartialTpslAdapter {
            fn id(&self) -> &str {
                "hyperliquid"
            }
            fn name(&self) -> &str {
                "Hyperliquid"
            }
            async fn connect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn disconnect(&self) -> VenueResult<()> {
                Ok(())
            }
            async fn get_open_orders(&self, _: &str) -> VenueResult<Vec<Order>> {
                Ok(vec![])
            }
            async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
                if self.mode == "partial_reject" {
                    if req.tpsl.as_deref() == Some("sl") {
                        Ok(Order {
                            order_id: "sl-live-1".to_string(),
                            client_order_id: req.client_order_id.unwrap_or_default(),
                            exchange_id: "hyperliquid".to_string(),
                            account_id: req.account_id,
                            symbol: req.symbol,
                            side: req.side,
                            order_type: req.order_type,
                            status: OrderStatus::Open,
                            price: req.price,
                            quantity: req.quantity,
                            filled_quantity: 0.0,
                            average_fill_price: None,
                            trigger_px: req.trigger_px,
                            tpsl: req.tpsl,
                            ts: 100,
                        })
                    } else {
                        Err(VenueError::rejected("invalid tp trigger".to_string()))
                    }
                } else {
                    Ok(Order {
                        order_id: format!("oid-{}", req.tpsl.as_deref().unwrap_or("x")),
                        client_order_id: req.client_order_id.unwrap_or_default(),
                        exchange_id: "hyperliquid".to_string(),
                        account_id: req.account_id,
                        symbol: req.symbol,
                        side: req.side,
                        order_type: req.order_type,
                        status: if req.tpsl.as_deref() == Some("sl") {
                            OrderStatus::Filled
                        } else {
                            OrderStatus::Open
                        },
                        price: req.price,
                        quantity: req.quantity,
                        filled_quantity: if req.tpsl.as_deref() == Some("sl") {
                            req.quantity
                        } else {
                            0.0
                        },
                        average_fill_price: Some(1900.0),
                        trigger_px: req.trigger_px,
                        tpsl: req.tpsl,
                        ts: 100,
                    })
                }
            }
            async fn cancel_order(&self, _: &str, _: &str, _: &str) -> VenueResult<()> {
                Ok(())
            }
        }

        // Case 1: SL succeeds (Open), TP rejects -> SL MUST remain Open in OrderStore, NOT Rejected.
        let now = crate::core::util::now_ms();
        let (db, _dir) = crate::strategy::testkit::temp_db();
        let bus = EventBus::new(16);
        let orders = Arc::new(OrderStore::new());
        let sync = Arc::new(SyncManager::new());
        let adapter: Arc<dyn ExchangeAdapter> = Arc::new(PartialTpslAdapter {
            mode: "partial_reject",
        });
        sync.insert("acc-1".to_string(), adapter);
        db.replace_instruments(
            "hyperliquid",
            &[crate::core::market::Instrument {
                exchange_id: "hyperliquid".to_string(),
                symbol: "ETH".to_string(),
                tick_size: Some(0.1),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                maintenance_margin_fraction: Some(0.025),
                funding_interval_h: Some(1.0),
                settlement_currency: "USD".to_string(),
                market_id: None,
                status: "trading".to_string(),
                updated_at: now,
            }],
        )
        .unwrap();
        let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
        sync.live_map().write().unwrap().insert(
            "acc-1".to_string(),
            crate::core::types::AccountLive {
                account_id: "acc-1".to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: None,
                status: "connected".to_string(),
                error: None,
                equity_usd: 5000.0,
                available_usd: Some(5000.0),
                pnl_usd: Some(0.0),
                currency: "USD".to_string(),
                source: "test".to_string(),
                positions: vec![crate::core::types::LivePosition {
                    symbol: "ETH".to_string(),
                    side: "long".to_string(),
                    qty: 0.5,
                    entry_price: 2000.0,
                    mark_price: 2000.0,
                    unrealized_pnl: 0.0,
                    liquidation_px: None,
                    margin_used_usd: None,
                    is_isolated: None,
                }],
                latency_ms: Some(10),
                degraded: false,
                ts: now,
            },
        );
        let deps = ExecDeps {
            sync: sync.clone(),
            catalog: catalog.clone(),
            streams: Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), Some(sync.clone()))),
            orders: orders.clone(),
            bus: bus.clone(),
        };
        let mk = |tpx: f64, kind: &str| PlaceIntent {
            account_id: "acc-1".to_string(),
            symbol: "ETH".to_string(),
            side: "sell".to_string(),
            order_type: "trigger".to_string(),
            quantity: 0.5,
            price: tpx,
            reduce_only: true,
            trigger_px: Some(tpx),
            tpsl: Some(kind.to_string()),
            is_market: Some(true),
            trigger_is_market: Some(true),
            origin: "strategy:s1".to_string(),
        };
        let res = place_tpsl_pair(&deps, mk(1900.0, "sl"), mk(2100.0, "tp"))
            .await
            .expect("live SL preserved");
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].order_id, "sl-live-1");
        assert_eq!(res[0].status, OrderStatus::Open);
        assert_eq!(
            orders.get(&res[0].client_order_id).unwrap().status,
            OrderStatus::Open
        );

        // Case 2: Synchronous Filled on SL leg updates OrderStore filled_quantity and SyncManager position.
        sync.insert(
            "acc-1".to_string(),
            Arc::new(PartialTpslAdapter { mode: "sync_fill" }),
        );
        let res2 = place_tpsl_pair(&deps, mk(1900.0, "sl"), mk(2100.0, "tp"))
            .await
            .expect("sync fill ok");
        assert_eq!(res2.len(), 2);
        assert_eq!(res2[0].status, OrderStatus::Filled);
        assert!((res2[0].filled_quantity - 0.5).abs() < 1e-12);
        assert_eq!(res2[0].average_fill_price, Some(1900.0));
        // Long 0.5 ETH sold 0.5 ETH -> flat!
        assert!(sync.get_live("acc-1").unwrap().positions.is_empty());
    }

}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{aggressive_flatten_price, order_is_settled};
    use crate::core::types::{OrderBook, OrderStatus, PriceLevel};

    proptest! {
        #[test]
        fn prop_order_settle_predicate_distinguishes_resting_and_ioc(
            status in prop_oneof![
                Just(OrderStatus::Pending),
                Just(OrderStatus::Submitted),
                Just(OrderStatus::Open),
                Just(OrderStatus::PartiallyFilled),
                Just(OrderStatus::Filled),
                Just(OrderStatus::Canceled),
                Just(OrderStatus::Rejected),
                Just(OrderStatus::Expired),
                Just(OrderStatus::Failed),
                Just(OrderStatus::Unresolved),
            ],
            is_resting in any::<bool>(),
        ) {
            let settled = order_is_settled(&status, is_resting);
            if status.is_terminal() {
                prop_assert!(settled);
            } else if status == OrderStatus::Open {
                prop_assert_eq!(settled, is_resting);
            } else {
                prop_assert!(!settled);
            }
        }

        #[test]
        fn prop_aggressive_flatten_price_crosses_book_monotonically(
            bid in 10.0f64..100_000.0,
            spread in 0.01f64..50.0,
            slip1 in 0.0f64..75.0,
            slip2 in 75.0f64..150.0,
        ) {
            let ask = bid + spread;
            let book = OrderBook {
                adapter_id: "test".to_string(),
                symbol: "BTC".to_string(),
                bids: vec![PriceLevel(bid, 10.0)],
                asks: vec![PriceLevel(ask, 10.0)],
                ts: 1000,
            };
            let buy1 = aggressive_flatten_price(Some(&book), "buy", ask, slip1);
            let buy2 = aggressive_flatten_price(Some(&book), "buy", ask, slip2);
            prop_assert!(buy1 >= ask && buy2 >= buy1);

            let sell1 = aggressive_flatten_price(Some(&book), "sell", bid, slip1);
            let sell2 = aggressive_flatten_price(Some(&book), "sell", bid, slip2);
            prop_assert!(sell1 <= bid && sell2 <= sell1);
        }
    }
}
