//! Arcus account WebSocket (Phase 2):
//! - Single private WS per connected account (`wss://api.arcus.xyz/v1/ws`).
//! - Verified official docs (`docs.arcus.xyz/api-reference/account/account.md`,
//!   `trading/orderoperations.md`):
//!   - No auth required at subscribe time — pass lowercase master EVM address as `id`
//!     with `accountIndex: 0`.
//!   - `account`: snapshot on subscribe + periodic 5s re-snapshots (equity, freeCollateral,
//!     netDeposits, positions).
//!   - `orders`: real-time order lifecycle updates.
//!   - `userFills`: real-time fills (N4 dedup).
//!   - `orderOperations` (`type: "post"` with monotonic numeric `id`): WS order placement /
//!     cancel with transparent REST fallback on disconnect.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;

use super::{ArcusAdapter, Snapshot};
use crate::bus::AppEvent;
use crate::core::types::{LivePosition, OrderInfo, OrderStatus};
use crate::core::util::f64_from;
use crate::net::ws::connect_ws;

pub const ARCUS_WS_URL: &str = "wss://api.arcus.xyz/v1/ws";
pub const DEGRADED_AFTER: Duration = Duration::from_secs(30);
pub const SILENCE_DISCONNECT: Duration = Duration::from_secs(60);

const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
const PING_INTERVAL: Duration = Duration::from_secs(25);
const HEALTH_TICK: Duration = Duration::from_secs(1);

impl ArcusAdapter {
    pub(crate) async fn ws_loop(&self) {
        let mut backoff = BACKOFF_START;
        let mut attempt = 0u32;
        while self.running.load(Ordering::SeqCst) {
            let started = Instant::now();
            let res = self.ws_once(attempt).await;
            {
                let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
                st.on_disconnect();
            }
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            if started.elapsed() >= Duration::from_secs(60) {
                backoff = BACKOFF_START;
            }
            if let Err(e) = res {
                self.log("warn", format!("Arcus 私有 WS 断开（{e}），{backoff:?} 后重连"));
            }
            attempt = attempt.saturating_add(1);
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = self.stop.notified() => break,
            }
            backoff = (backoff * 2).min(BACKOFF_MAX);
        }
    }

    async fn ws_once(&self, attempt: u32) -> Result<(), String> {
        let (mut ws, _) = connect_ws(ARCUS_WS_URL, Duration::from_secs(10), &self.bus)
            .await
            .map_err(|e| format!("连接失败：{e}"))?;

        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_connect(Instant::now());
        }

        // Reconnect snapshot via REST first.
        self.poll_account().await;

        let addr = self.address.to_lowercase();
        for ch in ["account", "orders", "userFills"] {
            let sub = json!({
                "type": "subscribe",
                "channel": ch,
                "id": addr,
                "accountIndex": 0,
            });
            ws.send(Message::Text(sub.to_string().into()))
                .await
                .map_err(|e| format!("订阅 {ch} 失败：{e}"))?;
        }

        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_frame(Instant::now());
        }

        if attempt == 0 {
            self.log(
                "info",
                format!("账户 {} Arcus 私有 WS 已连接（{ARCUS_WS_URL}）", self.account_id),
            );
        } else {
            self.log(
                "info",
                format!("账户 {} Arcus 私有 WS 已重连（第 {attempt} 次）", self.account_id),
            );
        }

        let mut post_rx = self.ws_post.attach();
        struct PostDetach<'a>(&'a crate::venues::common::WsPostHub);
        impl<'a> Drop for PostDetach<'a> {
            fn drop(&mut self) {
                self.0.detach("Arcus 私有 WS 已断开");
            }
        }
        let _post_guard = PostDetach(&self.ws_post);

        let mut health_tick = tokio::time::interval(HEALTH_TICK);
        health_tick.tick().await;
        let mut ping_tick = tokio::time::interval(PING_INTERVAL);
        ping_tick.tick().await;

        loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            self.note_ws_frame();
                            self.on_ws_text(&text);
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            self.note_ws_frame();
                            let _ = ws.send(Message::Pong(payload)).await;
                        }
                        Some(Ok(Message::Pong(_))) => {
                            self.note_ws_frame();
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => return Err(format!("读取失败：{e}")),
                        None => return Err("连接已关闭".to_string()),
                    }
                }
                Some(req) = post_rx.recv() => {
                    let id = req.id;
                    let payload = req.payload;
                    self.ws_post.register_pending(id.clone(), req.reply);
                    if let Err(e) = ws.send(Message::Text(payload.into())).await {
                        self.ws_post.resolve(&id, Err(format!("WS 发送失败：{e}")));
                        return Err(format!("写入失败：{e}"));
                    }
                }
                _ = health_tick.tick() => {
                    let now = Instant::now();
                    let (degraded, zombie) = {
                        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
                        st.degraded = st.is_degraded_at(now);
                        (st.degraded, st.is_zombie_at(now))
                    };
                    if !degraded {
                        self.touch_live_ts();
                    }
                    if zombie {
                        let _ = ws.close(None).await;
                        return Err("私有 WS 60 秒无帧，主动重连".to_string());
                    }
                }
                _ = ping_tick.tick() => {
                    if let Err(e) = ws.send(Message::Ping(Vec::new().into())).await {
                        return Err(format!("Ping 发送失败：{e}"));
                    }
                }
                _ = self.stop.notified() => {
                    let _ = ws.close(None).await;
                    return Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                let _ = ws.close(None).await;
                return Ok(());
            }
        }
    }

    fn note_ws_frame(&self) {
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        st.on_frame(Instant::now());
    }

    pub(crate) fn on_ws_text(&self, text: &str) {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return;
        };

        // Check RPC response (`orderOperations` `type: "post"`).
        if v.get("status").and_then(|s| s.as_u64()).is_some() {
            let id = crate::venues::common::id_str(&v["id"]);
            if !id.is_empty() && self.ws_post.resolve(&id, Ok(v.clone())) {
                return;
            }
        }

        let channel = v["channel"].as_str().unwrap_or("");
        let data = v.get("contents").or_else(|| v.get("data")).unwrap_or(&v);
        match channel {
            "account" => self.on_account_frame(data),
            "orders" => self.on_orders_frame(data),
            "userFills" => self.on_fills_frame(data),
            _ => {}
        }
    }

    fn on_account_frame(&self, data: &Value) {
        let now = Instant::now();
        // Arcus `account` snapshot carries `equity`, `freeCollateral`, `positions`.
        if data.get("equity").is_none() && data.get("positions").is_none() {
            return;
        }
        let prev = self.snapshot.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let equity = data
            .get("equity")
            .map(f64_from)
            .unwrap_or(prev.equity_usd);
        let available = data
            .get("freeCollateral")
            .or_else(|| data.get("availableMargin"))
            .map(f64_from)
            .unwrap_or(prev.available_usd);
        let pnl = data
            .get("netDeposits")
            .map(|nd| equity - f64_from(nd))
            .unwrap_or(prev.pnl_usd);

        let positions = if let Some(arr) = data["positions"].as_array() {
            arr.iter()
                .filter_map(|p| {
                    let size = f64_from(&p["size"]);
                    if size.abs() <= 1e-12 {
                        return None;
                    }
                    let side = match p["side"].as_str() {
                        Some("SHORT" | "short" | "SELL" | "sell") => "short",
                        Some("LONG" | "long" | "BUY" | "buy") => "long",
                        _ => if size < 0.0 { "short" } else { "long" },
                    };
                    let symbol = p["market"]
                        .as_str()
                        .or_else(|| p["symbol"].as_str())
                        .unwrap_or("")
                        .to_string();
                    if symbol.is_empty() {
                        return None;
                    }
                    Some(LivePosition {
                        symbol,
                        side: side.to_string(),
                        qty: size.abs(),
                        entry_price: f64_from(&p["entryPrice"]),
                        mark_price: f64_from(&p["markPrice"]),
                        unrealized_pnl: f64_from(&p["unrealizedPnl"]),
                    })
                })
                .collect()
        } else {
            prev.positions
        };

        *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = Snapshot {
            equity_usd: equity,
            available_usd: available,
            pnl_usd: pnl,
            positions,
        };
        self.orders.note_snapshot(&self.account_id, now);
        self.publish_live_with_source("ws");
    }

    fn on_orders_frame(&self, data: &Value) {
        let items: Vec<&Value> = if let Some(arr) = data.as_array() {
            arr.iter().collect()
        } else if let Some(arr) = data["orders"].as_array() {
            arr.iter().collect()
        } else if data.is_object() && (data.get("orderId").is_some() || data.get("id").is_some()) {
            vec![data]
        } else {
            return;
        };

        for o in items {
            let oid = crate::venues::common::id_str(o.get("orderId").unwrap_or(&o["id"]));
            let cloid = o["clientOrderId"]
                .as_str()
                .or_else(|| o["clientId"].as_str())
                .unwrap_or("")
                .to_ascii_lowercase();
            let symbol = o["market"]
                .as_str()
                .or_else(|| o["symbol"].as_str())
                .unwrap_or("")
                .to_string();
            if (oid.is_empty() && cloid.is_empty()) || symbol.is_empty() {
                continue;
            }
            let qty = f64_from(o.get("originalSize").or_else(|| o.get("size")).unwrap_or(&o["quantity"]));
            let filled = f64_from(o.get("filledSize").unwrap_or(&o["filledQuantity"]));
            let remaining = (qty - filled).max(0.0);
            let status = match o["status"].as_str().unwrap_or("").to_ascii_uppercase().as_str() {
                "FILLED" => OrderStatus::Filled,
                "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
                "OPEN" | "PLACED" | "NEW" => {
                    if filled > 0.0 {
                        OrderStatus::PartiallyFilled
                    } else {
                        OrderStatus::Open
                    }
                }
                "CANCELED" | "CANCELLED" | "EXPIRED" | "MARGIN_CANCELED" => OrderStatus::Canceled,
                "REJECTED" | "ERROR" => OrderStatus::Rejected,
                _ => OrderStatus::Unresolved,
            };
            let side = match o["side"]
                .as_str()
                .or_else(|| o["orderSide"].as_str())
                .unwrap_or("")
                .to_ascii_uppercase()
                .as_str()
            {
                "SELL" | "SHORT" => "sell",
                _ => "buy",
            };
            let px = f64_from(&o["price"]);
            let avg = f64_from(&o["avgFillPrice"]);
            let ts = crate::venues::common::to_ms(
                o["updatedAt"]
                    .as_i64()
                    .or_else(|| o["timestamp"].as_i64())
                    .unwrap_or_else(crate::core::util::now_ms),
            );
            let info = OrderInfo {
                order_id: oid.clone(),
                client_order_id: if cloid.is_empty() { oid } else { cloid },
                exchange_id: self.id.clone(),
                account_id: self.account_id.clone(),
                symbol,
                side: side.to_string(),
                order_type: o["timeInForce"]
                    .as_str()
                    .unwrap_or("limit")
                    .to_ascii_lowercase(),
                status,
                price: if px > 0.0 { Some(px) } else { None },
                quantity: qty,
                filled_quantity: filled,
                remaining_quantity: remaining,
                average_fill_price: if avg > 0.0 { Some(avg) } else { None },
                trigger_px: None,
                tpsl: None,
                error: None,
                origin: String::new(),
                created_at: ts,
                updated_at: ts,
            };
            self.orders.apply_query(&info);
        }
    }

    fn on_fills_frame(&self, data: &Value) {
        let items: Vec<&Value> = if let Some(arr) = data.as_array() {
            arr.iter().collect()
        } else if let Some(arr) = data["fills"].as_array() {
            arr.iter().collect()
        } else if data.is_object() && (data.get("size").is_some() || data.get("price").is_some()) {
            vec![data]
        } else {
            return;
        };
        let now = Instant::now();
        for f in items {
            let symbol = f["market"]
                .as_str()
                .or_else(|| f["symbol"].as_str())
                .unwrap_or("")
                .to_string();
            let qty = f64_from(f.get("size").unwrap_or(&f["quantity"]));
            let px = f64_from(&f["price"]);
            if symbol.is_empty() || qty <= 0.0 || px <= 0.0 {
                continue;
            }
            let side = match f["side"].as_str().unwrap_or("").to_ascii_uppercase().as_str() {
                "SELL" | "SHORT" => "sell",
                _ => "buy",
            };
            let oid = crate::venues::common::id_str(f.get("orderId").unwrap_or(&f["id"]))
                .parse::<u64>()
                .unwrap_or(0);
            let ts = crate::venues::common::to_ms(
                f["timestamp"]
                    .as_i64()
                    .or_else(|| f["createdAt"].as_i64())
                    .unwrap_or_else(crate::core::util::now_ms),
            );
            let fresh = self
                .orders
                .note_applied_fill(&self.account_id, oid, qty, ts);
            if fresh && self.orders.fill_fresh(&self.account_id, now) {
                if let Some(live) =
                    self.sync
                        .apply_fill(&self.account_id, &symbol, side, qty, px)
                {
                    self.bus.publish(AppEvent::AccountLive(live));
                }
            }
        }
    }
}
