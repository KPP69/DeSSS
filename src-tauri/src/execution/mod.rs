//! Execution engine (phase 5A §4): the only path from a trading
//! intent to an adapter.
//!
//! Pipeline (spec §3 §4): 下单意图 → Risk Engine（允许/拒绝） →
//! Execution Engine → Adapter. Nothing — no page, no command, no
//! other module — calls an adapter's `place_order` / `cancel_order`
//! directly; every write goes through here.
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

pub mod maker;

use std::sync::Arc;

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::bus::{AppEvent, EventBus};
use crate::core::error::{VenueError, UNKNOWN_OID};
use crate::core::precision::{
    align_down, align_price_for_order_type, align_price_for_side, is_aligned, to_decimal,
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

/// Place one order through the full pipeline. Returns the order
/// record: Open / Filled / Unresolved are all `Ok` (an Unresolved
/// order is a result the user must see, not a thrown error);
/// definite failures (gateway rejection, validation, exchange
/// rejection) are `Err` with the reason.
fn write_transport_tag(adapter: &Arc<dyn ExchangeAdapter>) -> &'static str {
    if adapter.ws_healthy() && adapter.id() != "asterdex" {
        "[私有 WS]"
    } else {
        "[REST]"
    }
}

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
            format!("[REST] {} 品种目录尚未加载，正在按需拉取…", crate::core::util::exchange_label(&exchange_id)),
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
                .ok_or_else(|| format!("{query} 不在 {exchange_id} 的品种目录中"))?;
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
    let price_dec = if intent.trigger_px.is_some() && intent.tpsl.as_deref() == Some("sl") {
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
                return Err(format!("订单名义价值低于该品种最小值 ${min}", min = min));
            }
        }
    }
    if aligned_price != price_dec || aligned_qty != qty_dec {
        log(
            deps,
            "info",
            format!(
                "[对齐] {} {} {}：价 {} → {}，量 {} → {}",
                deps.bus.account_tag_with_exchange(&intent.account_id, &exchange_id),
                symbol,
                if intent.side == "buy" { "买" } else { "卖" },
                price_dec, aligned_price, qty_dec, aligned_qty
            ),
        );
    }

    if let Some(dup) = deps.orders.has_unresolved_duplicate(
        &intent.account_id,
        &symbol,
        &intent.side,
        aligned_qty.to_f64().unwrap_or(0.0),
        aligned_price.to_f64().unwrap_or(0.0),
    ) {
        return Err(format!(
            "存在未确认订单 {dup}（相同账户/品种/方向/数量/价格），请先查询或对账，禁止重复提交"
        ));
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
    deps.orders.insert(info.clone());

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
            self.streams.release_all_for(&self.owner);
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
    match adapter.place_order(req).await {
        Ok(order) => {
            info.order_id = order.order_id.clone();
            match order.status {
                OrderStatus::Open => {
                    info.transition(OrderStatus::Open, crate::core::util::now_ms())
                        .ok();
                    deps.orders.insert(info.clone());
                    log(
                        deps,
                        "info",
                        format!(
                            "{transport} {} {} [已挂单] {} {} @ {}（{}）",
                            deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                            info.symbol,
                            if info.side == "buy" {
                                "买入"
                            } else {
                                "卖出"
                            },
                            info.quantity,
                            info.price.unwrap_or(0.0),
                            crate::core::util::short_id(&info.order_id)
                        ),
                    );
                    Ok(info)
                }
                OrderStatus::Filled => {
                    // D10: the response already is the fill — the
                    // adapter carries totalSz/avgPx in quantity/price.
                    // Apply it to the position at once and record it,
                    // so the userFills copy is recognised, not
                    // re-applied. No order-status query: the snapshot
                    // corrects within 5s if this disagrees.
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
                    // C6: schedule post-grace authoritative REST sync (coalesced inside RestPollLoop).
                    adapter.wake_sync();
                    let now_ts = crate::core::util::now_ms();
                    info.filled_quantity = fill_qty;
                    info.average_fill_price = fill_px;
                    info.remaining_quantity = 0.0;
                    info.transition(OrderStatus::Filled, now_ts).ok();
                    deps.orders.insert(info.clone());
                    if info.filled_quantity > 0.0 {
                        deps.orders.record_synthetic_fill(
                            &info.client_order_id,
                            crate::core::types::TradeInfo {
                                trade_id: format!("local:{order_key}"),
                                exchange_id: info.exchange_id.clone(),
                                order_id: info.order_id.clone(),
                                client_order_id: info.client_order_id.clone(),
                                account_id: info.account_id.clone(),
                                symbol: info.symbol.clone(),
                                side: info.side.clone(),
                                price: info.average_fill_price.or(info.price).unwrap_or(0.0),
                                quantity: info.filled_quantity,
                                fee: None,
                                fee_currency: None,
                                timestamp: now_ts,
                            },
                        );
                    }
                    log(
                        deps,
                        "info",
                        format!(
                            "{transport} {} {} [已成交] {} {} @ {}（{}）",
                            deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                            info.symbol,
                            if info.side == "buy" {
                                "买入"
                            } else {
                                "卖出"
                            },
                            info.filled_quantity,
                            info.average_fill_price.unwrap_or(0.0),
                            crate::core::util::short_id(&info.order_id)
                        ),
                    );
                    Ok(info)
                }
                OrderStatus::PartiallyFilled => {
                    // N12: record synchronous partial fill quantity & D10 position update.
                    let filled = (if order.filled_quantity > 0.0 {
                        order.filled_quantity
                    } else {
                        order.quantity
                    })
                    .min(info.quantity);
                    let fill_px = order.average_fill_price.or(order.price);
                    if filled > 0.0 {
                        apply_cum_fill_deduped(
                            deps,
                            &info.account_id,
                            if !order.order_id.is_empty() {
                                order.order_id.as_str()
                            } else {
                                info.client_order_id.as_str()
                            },
                            &info.symbol,
                            &info.side,
                            filled,
                            fill_px.unwrap_or(0.0),
                            sent_at,
                        );
                        // C6: schedule post-grace authoritative REST sync.
                        adapter.wake_sync();
                        info.filled_quantity = filled;
                        info.average_fill_price = fill_px;
                        info.remaining_quantity = (info.quantity - filled).max(0.0);
                    }
                    let now_ts = crate::core::util::now_ms();
                    info.transition(OrderStatus::PartiallyFilled, now_ts).ok();
                    deps.orders.insert(info.clone());
                    if info.filled_quantity > 0.0 {
                        let order_key = if !order.order_id.is_empty() {
                            order.order_id.as_str()
                        } else {
                            info.client_order_id.as_str()
                        };
                        deps.orders.record_synthetic_fill(
                            &info.client_order_id,
                            crate::core::types::TradeInfo {
                                trade_id: format!("local:{order_key}"),
                                exchange_id: info.exchange_id.clone(),
                                order_id: info.order_id.clone(),
                                client_order_id: info.client_order_id.clone(),
                                account_id: info.account_id.clone(),
                                symbol: info.symbol.clone(),
                                side: info.side.clone(),
                                price: info.average_fill_price.or(info.price).unwrap_or(0.0),
                                quantity: info.filled_quantity,
                                fee: None,
                                fee_currency: None,
                                timestamp: now_ts,
                            },
                        );
                    }
                    log(
                        deps,
                        "info",
                        format!(
                            "{transport} {} {} [部分成交] {} {}/{} @ {}（{}）",
                            deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                            info.symbol,
                            if info.side == "buy" { "买入" } else { "卖出" },
                            info.filled_quantity,
                            info.quantity,
                            info.average_fill_price.or(info.price).unwrap_or(0.0),
                            crate::core::util::short_id(if !info.order_id.is_empty() {
                                info.order_id.as_str()
                            } else {
                                info.client_order_id.as_str()
                            })
                        ),
                    );
                    Ok(info)
                }
                other => {
                    // Partial-fill IOC / reduce-only orders (e.g. Lighter `canceled-reduce-only`)
                    // terminate as `Canceled`/`Expired` with `filled_quantity > 0.0`.
                    // Always account for the filled portion so strategies never misread
                    // a closed leg as 0-fill and trigger a false orphan rescue.
                    let now_ts = crate::core::util::now_ms();
                    let filled = order.filled_quantity.min(info.quantity);
                    if filled > 0.0 {
                        let fill_px = order.average_fill_price.or(order.price);
                        let order_key = if !order.order_id.is_empty() {
                            order.order_id.as_str()
                        } else {
                            info.client_order_id.as_str()
                        };
                        apply_cum_fill_deduped(
                            deps,
                            &info.account_id,
                            order_key,
                            &info.symbol,
                            &info.side,
                            filled,
                            fill_px.unwrap_or(0.0),
                            sent_at,
                        );
                        // C6: schedule post-grace authoritative REST sync.
                        adapter.wake_sync();
                        info.filled_quantity = filled;
                        info.average_fill_price = fill_px;
                        info.remaining_quantity = 0.0;
                        deps.orders.record_synthetic_fill(
                            &info.client_order_id,
                            crate::core::types::TradeInfo {
                                trade_id: format!("local:{order_key}"),
                                exchange_id: info.exchange_id.clone(),
                                order_id: info.order_id.clone(),
                                client_order_id: info.client_order_id.clone(),
                                account_id: info.account_id.clone(),
                                symbol: info.symbol.clone(),
                                side: info.side.clone(),
                                price: fill_px.unwrap_or(0.0),
                                quantity: filled,
                                fee: None,
                                fee_currency: None,
                                timestamp: now_ts,
                            },
                        );
                        log(
                            deps,
                            "info",
                            format!(
                                "{transport} {} {} [部分成交已撤余量] {} {} @ {}（{}）",
                                deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                                info.symbol,
                                if info.side == "buy" { "买入" } else { "卖出" },
                                info.filled_quantity,
                                info.average_fill_price.unwrap_or(0.0),
                                crate::core::util::short_id(order_key)
                            ),
                        );
                    } else if matches!(other, OrderStatus::Canceled | OrderStatus::Expired) {
                        let order_key = if !order.order_id.is_empty() {
                            order.order_id.as_str()
                        } else {
                            info.client_order_id.as_str()
                        };
                        log(
                            deps,
                            "info",
                            format!(
                                "{transport} {} {} [未成交已撤] {} {}（{}）",
                                deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                                info.symbol,
                                if info.side == "buy" { "买入" } else { "卖出" },
                                info.quantity,
                                crate::core::util::short_id(order_key)
                            ),
                        );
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
                                "{transport} {} {} [已受理] {} {} @ {}（{}，待对账）",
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
                            "warn",
                            format!(
                                "{transport} {} {} 订单状态迁移被拒（{}）：{err}",
                                deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                                info.symbol,
                                crate::core::util::short_id(&info.client_order_id)
                            ),
                        );
                    }
                    deps.orders.insert(info.clone());
                    if other == OrderStatus::Submitted {
                        let is_resting = matches!(
                            intent.order_type.as_str(),
                            "post_only" | "limit"
                        );
                        return Ok(confirm_order_after_submit(deps, &adapter, info, is_resting).await);
                    }
                    Ok(info)
                }
            }
        }
        Err(VenueError::UnknownOutcome(msg)) | Err(VenueError::Transport(msg)) => {
            // The order may have landed: Unresolved, then reconcile
            // by cloid right away.
            info.transition(OrderStatus::Unresolved, crate::core::util::now_ms())
                .ok();
            info.error = Some(msg.clone());
            deps.orders.insert(info.clone());
            log(
                deps,
                "warn",
                format!(
                    "{transport} {} {} [结果未知] {}，立即对账（{}）",
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    crate::core::util::sanitize_error(&msg),
                    crate::core::util::short_id(&info.client_order_id)
                ),
            );
            let is_resting = matches!(
                intent.order_type.as_str(),
                "post_only" | "limit"
            );
            Ok(confirm_order_after_submit(deps, &adapter, info, is_resting).await)
        }
        Err(VenueError::Rejected { msg, .. }) | Err(VenueError::RateLimited { msg, .. }) => {
            // A definite exchange rejection.
            info.transition(OrderStatus::Rejected, crate::core::util::now_ms())
                .ok();
            info.error = Some(msg.clone());
            deps.orders.insert(info.clone());
            log(
                deps,
                "warn",
                format!(
                    "{transport} {} {} [被拒] {} {}：{msg}",
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    if info.side == "buy" { "买入" } else { "卖出" },
                    info.quantity
                ),
            );
            Err(msg)
        }
        Err(e @ VenueError::Unsupported(_)) => {
            // The venue does not implement ordering: definitely not
            // sent, same treatment as a rejection.
            info.transition(OrderStatus::Rejected, crate::core::util::now_ms())
                .ok();
            info.error = Some(e.to_string());
            deps.orders.insert(info.clone());
            Err(e.to_string())
        }
        Err(VenueError::NotConnected) => {
            info.transition(OrderStatus::Failed, crate::core::util::now_ms())
                .ok();
            info.error = Some("账户未连接".to_string());
            deps.orders.insert(info.clone());
            Err("账户未连接，无法下单".to_string())
        }
    }
}

/// Authoritative order state, by whatever id the record has: a cloid
/// (`0x…`) goes to `query_order_by_cloid`, a numeric oid to
/// `query_order_by_oid`. The two id forms must never be confused —
/// the exchange rejects a decimal oid sent as a string, which used
/// to make the post-cancel reconcile of an oid-only order silently
/// keep the old state (real-machine incident 2026-11-26).
async fn query_order_latest(
    adapter: &Arc<dyn ExchangeAdapter>,
    info: &OrderInfo,
) -> Result<OrderInfo, VenueError> {
    if !info.client_order_id.is_empty() && info.client_order_id.starts_with("0x") {
        adapter
            .query_order_by_cloid(&info.account_id, &info.client_order_id)
            .await
    } else if let Ok(oid) = info.order_id.parse::<u64>() {
        adapter.query_order_by_oid(&info.account_id, oid).await
    } else if let Ok(oid) = info.client_order_id.parse::<u64>() {
        adapter.query_order_by_oid(&info.account_id, oid).await
    } else if !info.client_order_id.is_empty() {
        // Non-0x string client_order_id (e.g. Arcus website UUID clientId or
        // 16-char hex orderId): delegate to adapter's cloid lookup.
        adapter
            .query_order_by_cloid(&info.account_id, &info.client_order_id)
            .await
    } else if !info.order_id.is_empty() {
        adapter
            .query_order_by_cloid(&info.account_id, &info.order_id)
            .await
    } else {
        Err(VenueError::rejected(
            "该订单没有可用的订单号，无法查询最新状态".to_string(),
        ))
    }
}

/// Reconcile one order against the exchange: query its authoritative
/// state, apply it to the store (fills once, delta only) and update
/// the local position estimate (published at once — D10 deleted the
/// post-fire extra REST poll; the snapshot corrects within 5s).
/// Returns the merged record; on any query failure the order stays
/// exactly as it was (Unresolved is never guessed away).
/// Single deduped fill-accounting entry point (N4): ensures every execution
/// path (`place_order`, `reconcile_order`, `reconcile_unresolved_orders`)
/// passes through `note_applied_cum_fill` + `fill_fresh` before mutating
/// `SyncManager` positions.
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
    let delta = deps.orders.note_applied_cum_fill(account_id, order_key, cum_qty);
    if delta > 0.0 {
        // Also register time-0 placeholder for numeric oids (Hyperliquid/Entropy)
        // so the arriving WS `userFills` frame dedups cleanly instead of double-counting.
        if let Ok(oid_num) = order_key.parse::<u64>() {
            deps.orders.note_applied_fill(account_id, oid_num, delta, 0);
        }
        if deps.orders.fill_fresh(account_id, fill_ts) {
            if let Some(live) = deps
                .sync
                .apply_fill(account_id, symbol, side, delta, fill_price)
            {
                deps.bus.publish(AppEvent::AccountLive(live));
            }
        }
    }
}


/// Pure settlement predicate for post-submit confirmation:
/// - `ioc` / `market` orders settle only on a terminal status.
/// - `post_only` / `limit` orders settle on `Open` OR any terminal status.
pub fn order_is_settled(status: &OrderStatus, is_resting_order: bool) -> bool {
    status.is_terminal() || (is_resting_order && *status == OrderStatus::Open)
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

/// Flatten `excess` on a single leg with a 4-step escalating `reduce_only` IOC
/// ladder `[base, base*2.5, base*5.0, 150.0]` (capped at 150 bps). Relies on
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
    let step_size = exec
        .catalog
        .get_exact(exchange_id, symbol)
        .and_then(|i| i.step_size)
        .filter(|s| *s > 0.0)
        .unwrap_or(0.0);
    let base = if base_slippage_bps > 0.0 && base_slippage_bps.is_finite() {
        base_slippage_bps.min(150.0)
    } else {
        20.0
    };
    let ladder = [
        base,
        (base * 2.5).min(150.0),
        (base * 5.0).min(150.0),
        150.0,
    ];
    let mut remaining = excess;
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
                        "孤腿补平第 {} bps 档返回{}（{}），停止加档等待对账",
                        slip_bps,
                        info.status.label_zh(),
                        crate::core::util::short_id(&info.client_order_id)
                    ));
                }
                remaining = (remaining - info.filled_quantity).max(0.0);
                last_order = Some(info);
                if crate::core::precision::is_flat(remaining, step_size) {
                    return Ok(last_order.unwrap());
                }
            }
            Err(e) => {
                last_err = Some(e);
            }
        }
    }

    if crate::core::precision::is_flat(remaining, step_size) {
        if let Some(info) = last_order {
            return Ok(info);
        }
    }
    Err(format!(
        "孤腿补平 4 档滑点后仍余 {remaining} 未成交（最近错误：{}）",
        last_err.unwrap_or_else(|| "IOC 未完全成交".to_string())
    ))
}

/// Short active confirmation cadence after a non-terminal (`Submitted` /
/// `Unresolved`) order placement (`0.3s → 0.5s → 0.8s → 1.2s`).
async fn confirm_order_after_submit(
    deps: &ExecDeps,
    adapter: &Arc<dyn ExchangeAdapter>,
    initial: OrderInfo,
    is_resting_order: bool,
) -> OrderInfo {
    let cloid = initial.client_order_id.clone();
    let is_settled = |st: &OrderStatus| order_is_settled(st, is_resting_order);
    if is_settled(&initial.status) {
        return initial;
    }

    #[cfg(test)]
    const DELAYS_MS: [u64; 4] = [20, 30, 40, 50];
    #[cfg(not(test))]
    const DELAYS_MS: [u64; 4] = [300, 500, 800, 1200];

    let notifier = deps.orders.notifier_for(&cloid);
    let mut latest = initial;

    for delay_ms in DELAYS_MS {
        let notified = notifier.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if let Some(cur) = deps.orders.get(&cloid) {
            latest = cur;
            if is_settled(&latest.status) {
                adapter.wake_sync();
                return latest;
            }
        }

        let woke_by_ws = tokio::select! {
            _ = notified => true,
            _ = tokio::time::sleep(std::time::Duration::from_millis(delay_ms)) => false,
        };

        if let Some(cur) = deps.orders.get(&cloid) {
            latest = cur;
            if is_settled(&latest.status) {
                adapter.wake_sync();
                return latest;
            }
        }

        if woke_by_ws {
            continue;
        }

        latest = reconcile_order(deps, adapter, &latest).await;
        if is_settled(&latest.status) {
            adapter.wake_sync();
            return latest;
        }
    }
    adapter.wake_sync();
    latest
}

async fn reconcile_order(
    deps: &ExecDeps,
    adapter: &Arc<dyn ExchangeAdapter>,
    info: &OrderInfo,
) -> OrderInfo {
    let prev_filled = deps
        .orders
        .get(&info.client_order_id)
        .map(|o| o.filled_quantity)
        .unwrap_or(0.0);
    let query_at = std::time::Instant::now();
    match query_order_latest(adapter, info).await {
        Ok(queried) => {
            let merged = deps.orders.apply_query(&queried);
            let delta = (merged.filled_quantity - prev_filled).max(0.0);
            if delta > 0.0 {
                let mut recorded_real = false;
                if let Ok(fills) = adapter
                    .query_fills(&info.account_id, &info.client_order_id)
                    .await
                {
                    if !fills.is_empty() {
                        deps.orders.record_fills(&info.client_order_id, fills);
                        recorded_real = true;
                    }
                }
                // C2: prefer the exchange-queried side when available so a
                // synthetic cancel record (side == "") never inverts BUY -> SELL.
                let fill_side = if !merged.side.is_empty() {
                    merged.side.as_str()
                } else {
                    info.side.as_str()
                };
                if !recorded_real && merged.filled_quantity > 0.0 {
                    let order_key_f = if !merged.order_id.is_empty() {
                        merged.order_id.as_str()
                    } else {
                        info.client_order_id.as_str()
                    };
                    deps.orders.record_synthetic_fill(
                        &info.client_order_id,
                        crate::core::types::TradeInfo {
                            trade_id: format!("local:{order_key_f}"),
                            exchange_id: info.exchange_id.clone(),
                            order_id: merged.order_id.clone(),
                            client_order_id: info.client_order_id.clone(),
                            account_id: info.account_id.clone(),
                            symbol: info.symbol.clone(),
                            side: fill_side.to_string(),
                            price: merged.average_fill_price.or(merged.price).unwrap_or(0.0),
                            quantity: merged.filled_quantity,
                            fee: None,
                            fee_currency: None,
                            timestamp: crate::core::util::now_ms(),
                        },
                    );
                }
                let order_key = if !merged.order_id.is_empty() {
                    merged.order_id.as_str()
                } else {
                    info.client_order_id.as_str()
                };
                apply_cum_fill_deduped(
                    deps,
                    &info.account_id,
                    order_key,
                    &info.symbol,
                    fill_side,
                    merged.filled_quantity,
                    merged
                        .average_fill_price
                        .unwrap_or(merged.price.unwrap_or(0.0)),
                    query_at,
                );
                // C6: schedule post-grace authoritative REST sync.
                adapter.wake_sync();
                log(
                    deps,
                    "info",
                    format!(
                        "[REST] {} {} [对账完成] {} {}/{} @ {}（{}）",
                        deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                        info.symbol,
                        merged.status.label_zh(),
                        merged.filled_quantity,
                        merged.quantity,
                        merged.average_fill_price.or(merged.price).unwrap_or(0.0),
                        crate::core::util::short_id(&info.client_order_id),
                    ),
                );
            } else if merged.status.is_terminal() && merged.status != info.status {
                log(
                    deps,
                    "info",
                    format!(
                        "[REST] {} {} [对账完成] {} {}/{}（{}）",
                        deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                        info.symbol,
                        merged.status.label_zh(),
                        merged.filled_quantity,
                        merged.quantity,
                        crate::core::util::short_id(&info.client_order_id),
                    ),
                );
            }
            merged
        }
        Err(VenueError::Rejected { msg, .. }) if msg == UNKNOWN_OID => {
            log(
                deps,
                "warn",
                format!(
                    "[REST] {} {} 订单 {} 在交易所暂无记录，保持{}",
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    crate::core::util::short_id(&info.client_order_id),
                    info.status.label_zh()
                ),
            );
            deps.orders
                .get(&info.client_order_id)
                .unwrap_or_else(|| info.clone())
        }
        Err(e) => {
            log(
                deps,
                "warn",
                format!(
                    "[REST] {} {} 订单 {} 对账查询失败（{e}），保持{}",
                    deps.bus.account_tag_with_exchange(&info.account_id, &info.exchange_id),
                    info.symbol,
                    crate::core::util::short_id(&info.client_order_id),
                    info.status.label_zh()
                ),
            );
            deps.orders
                .get(&info.client_order_id)
                .unwrap_or_else(|| info.clone())
        }
    }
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
        .get_by_oid(order_id)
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
            let mut updated = reconcile_order(deps, &adapter, &info).await;
            // Zombie Submitted cleanup: if a local Submitted order still cannot
            // be found on the exchange after cancel AND is absent from live open
            // orders (older than 15s), mark it Failed so it never sticks forever.
            let now = crate::core::util::now_ms();
            if updated.status == OrderStatus::Submitted && now - updated.created_at > 15_000 {
                if let Ok(live_open) = adapter.get_open_orders(account_id).await {
                    let still_live = live_open.iter().any(|o| {
                        (!updated.order_id.is_empty() && o.order_id == updated.order_id)
                            || (!o.client_order_id.is_empty()
                                && o.client_order_id == updated.client_order_id)
                    });
                    if !still_live {
                        updated.transition(OrderStatus::Failed, now).ok();
                        updated.error =
                            Some("交易所无此订单记录，已清理本地残留".to_string());
                        deps.orders.insert(updated.clone());
                        deps.orders.clear_unknown_oid(&updated.client_order_id);
                        log(
                            deps,
                            "warn",
                            format!(
                                "{transport} {} {} 撤单清理（{}）：交易所无记录，已标记为失败并移出委托",
                                deps.bus.account_tag_with_exchange(account_id, adapter.id()),
                                symbol,
                                crate::core::util::short_id(&updated.client_order_id)
                            ),
                        );
                        return Ok(updated);
                    }
                }
            }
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
            // mean the order stayed unfilled. Query REST to resolve cancel-vs-fill
            // races before surfacing an error.
            if found_in_store {
                let updated = reconcile_order(deps, &adapter, &info).await;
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
            log(deps, "warn", format!("[REST] {} {} 撤单失败：{msg}", deps.bus.account_tag_with_exchange(account_id, adapter.id()), symbol));
            Err(msg)
        }
    }
}

/// Re-query Unresolved records older than 30s (F4): the 10s
/// open-orders task calls this after the list sync. A terminal
/// answer updates the record; each `unknownOid` is one strike and
/// the 5th turns the record Failed — the duplicate guard then
/// releases the same-params order on its own. Any other query
/// failure is ignored (retried next cycle, never counted).
async fn reconcile_unresolved(
    deps: &ExecDeps,
    adapter: &Arc<dyn ExchangeAdapter>,
    account_id: &str,
) {
    let now = crate::core::util::now_ms();
    deps.orders.prune_unknown_oid_strikes(now);
    let stale: Vec<OrderInfo> = deps
        .orders
        .list()
        .into_iter()
        .filter(|o| {
            o.account_id == account_id
                && matches!(o.status, OrderStatus::Unresolved | OrderStatus::Submitted)
                && now - o.updated_at > 3_000
        })
        .collect();
    for record in stale {
        let prev_filled = record.filled_quantity;
        match query_order_latest(adapter, &record).await {
            Ok(queried)
                if queried.status.is_terminal()
                    || queried.status == OrderStatus::PartiallyFilled =>
            {
                let merged = deps.orders.apply_query(&queried);
                if queried.status.is_terminal() {
                    deps.orders.clear_unknown_oid(&record.client_order_id);
                }
                if merged.filled_quantity > prev_filled {
                    let order_key = if !merged.order_id.is_empty() {
                        merged.order_id.as_str()
                    } else {
                        record.client_order_id.as_str()
                    };
                    let delta = deps.orders.note_applied_cum_fill(
                        &record.account_id,
                        order_key,
                        merged.filled_quantity,
                    );
                    if delta > 0.0
                        && deps
                            .orders
                            .fill_fresh(&record.account_id, std::time::Instant::now())
                    {
                        let px = merged
                            .average_fill_price
                            .unwrap_or(merged.price.unwrap_or(0.0));
                        if let Some(live) = deps.sync.apply_fill(
                            &record.account_id,
                            &record.symbol,
                            &record.side,
                            delta,
                            px,
                        ) {
                            deps.bus.publish(AppEvent::AccountLive(live));
                        }
                    }
                }
                log(
                    deps,
                    "info",
                    format!(
                        "[REST] {} {} [对账完成] {} {}/{} @ {}（{}）",
                        deps.bus.account_tag_with_exchange(&record.account_id, &record.exchange_id),
                        record.symbol,
                        merged.status.label_zh(),
                        merged.filled_quantity,
                        merged.quantity,
                        merged.average_fill_price.or(merged.price).unwrap_or(0.0),
                        crate::core::util::short_id(&record.client_order_id),
                    ),
                );
            }
            Ok(_) => {}
            Err(VenueError::Rejected { msg, .. }) if msg == UNKNOWN_OID => {
                if deps.orders.unknown_oid_strike(&record.client_order_id, now) >= 5 {
                    let mut failed = record.clone();
                    failed.transition(OrderStatus::Failed, now).ok();
                    failed.error = Some("多次查询仍无此单，请人工核对".to_string());
                    deps.orders.insert(failed);
                    deps.orders.clear_unknown_oid(&record.client_order_id);
                    log(
                        deps,
                        "warn",
                        format!(
                            "[REST] {} {} [对账失败] 多次查询仍无记录，已标失败（{}）",
                            deps.bus.account_tag_with_exchange(&record.account_id, &record.exchange_id),
                            record.symbol,
                            crate::core::util::short_id(&record.client_order_id),
                        ),
                    );
                }
            }
            Err(_) => {}
        }
    }
}

/// Sync one account's open orders with the exchange (the periodic
/// poll's job, and what the Trading page's refresh calls): the
/// exchange's live list is the only source of truth. Local Open /
/// Submitted / PartiallyFilled records that are gone from it are
/// queried for their final state (Canceled / Filled / …) and
/// updated; a failed query leaves the record untouched, never
/// guessed. Website-placed orders are imported into the store by
/// the merge, so they show up and can be cancelled.
pub async fn sync_open_orders(deps: &ExecDeps, account_id: &str) -> Result<Vec<OrderInfo>, String> {
    let adapter = deps
        .sync
        .adapter(account_id)
        .ok_or_else(|| "账户未连接，请先在账户中心连接".to_string())?;
    let exchange = adapter
        .get_open_orders(account_id)
        .await
        .map_err(|e| e.to_string())?;
    let (live, missing) = deps.orders.merge_open_orders(account_id, &exchange);
    for record in missing {
        // The exchange no longer lists this order: ask for its final
        // state. `reconcile_order` keeps the record unchanged when
        // the query fails (unknownOid / network), so this never
        // deletes or guesses an order away.
        let updated = reconcile_order(deps, &adapter, &record).await;
        if updated.status != record.status {
            log(
                deps,
                "info",
                format!(
                    "[REST] {} {} 订单 {} 已不在挂单中，状态更新为 {}",
                    deps.bus.account_tag_with_exchange(&record.account_id, &record.exchange_id),
                    record.symbol,
                    crate::core::util::short_id(&record.client_order_id),
                    updated.status.label_zh()
                ),
            );
        }
    }
    reconcile_unresolved(deps, &adapter, account_id).await;
    Ok(live)
}

/// Live open orders from the store only (F7): the 10s background
/// task owns the exchange sync, so this never touches the network.
/// The page may lag the exchange by up to 10s.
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
    use crate::core::error::VenueResult;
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
    /// "BTC 不在 hyperliquid 的品种目录中". The order path must now
    /// load just that one exchange's catalog on demand first.
    ///
    /// The test does one real Hyperliquid `meta` fetch (the scratch
    /// crate has network; CI never runs `cargo test`). The intent uses
    /// lowercase "btc" on purpose: the engine must normalize the symbol
    /// before matching, or the row is missed even when loaded. The order
    /// itself is expected to fail later in the pipeline — there is no
    /// live account state here, so the risk gateway rejects it — but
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
            assert!(!err.contains("品种目录"), "{err}");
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

    /// F4: an Unresolved record older than 30s is re-queried on the
    /// 10s sync; 5 consecutive `unknownOid` strikes turn it Failed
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
}
