//! Lighter / Lighter RH account WebSocket (Phase 2):
//! - Single private WS per connected account (`wss://{host}/stream`).
//! - Channels:
//!   - `account_all/{account_index}` (no auth): real-time positions & balances
//!   - `account_all_trades/{account_index}` (no auth): real-time fills (N4 dedup)
//!   - `account_all_orders/{account_index}` (with DLL `auth_token`): live order updates
//! - Order placement / cancel / leverage RPC: `jsonapi/sendtx` over the same socket
//!   via `WsPostHub`, with transparent REST `/api/v1/sendTx` fallback on disconnect.
//! - Enforces N1 (`WsSessionState` reset on connect/disconnect), N4 (fill dedup),
//!   and N14 (90s silence zombie teardown).

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;

use super::{LighterAdapter, Snapshot};
use crate::bus::AppEvent;
use crate::core::types::LivePosition;
use crate::core::util::f64_from;
use crate::net::ws::connect_ws_tagged;

/// Silence after which the account counts as degraded (idle accounts receive
/// WS Pong every 25s, so 45s means a genuinely stalled socket).
pub const DEGRADED_AFTER: Duration = Duration::from_secs(45);
/// Silence after which a half-open socket is actively closed and reconnected (N14).
pub const SILENCE_DISCONNECT: Duration = Duration::from_secs(90);

const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
const PING_INTERVAL: Duration = Duration::from_secs(25);
const HEALTH_TICK: Duration = Duration::from_secs(1);
/// Lighter DLL `auth_token` expires after 7h; rotate gracefully at 5h (E5).
const ROTATE_INTERVAL: Duration = Duration::from_secs(5 * 60 * 60);

impl LighterAdapter {
    /// Main private WS reconnect loop (runs alongside `rest_loop`).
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
                self.log("warn", format!("[私有 WS] 断开（{e}），{backoff:?} 后重连"));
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
        let url = self.network.ws_url();
        let (mut ws, _) = connect_ws_tagged(url, Duration::from_secs(10), &self.bus, "私有 WS")
            .await
            .map_err(|e| format!("连接失败：{e}"))?;

        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_connect(Instant::now());
        }

        // Reconnect snapshot via REST on reconnects; initial connect already
        // polls concurrently in `rest_loop`, so subscribe immediately without
        // stalling the fresh WS socket behind a 20s HTTP timeout.
        if attempt > 0 {
            self.poll_account().await;
        }

        // Subscribe to account channels.
        let mut subs = vec![
            json!({
                "type": "subscribe",
                "channel": format!("account_all/{}", self.account_index)
            }),
            json!({
                "type": "subscribe",
                "channel": format!("account_all_trades/{}", self.account_index)
            }),
        ];
        let signer = self.signer.clone();
        match tokio::time::timeout(
            Duration::from_secs(10),
            tokio::task::spawn_blocking(move || signer.auth_token()),
        )
        .await
        {
            Ok(Ok(Ok(token))) => {
                subs.push(json!({
                    "type": "subscribe",
                    "channel": format!("account_all_orders/{}", self.account_index),
                    "auth": token
                }));
            }
            Ok(Ok(Err(e))) => {
                self.log("warn", format!("[私有 WS] 账户 {} 获取订单订阅鉴权失败，暂以 REST 兜底挂单：{e}", self.account_id));
            }
            Ok(Err(e)) => {
                self.log("warn", format!("[私有 WS] 账户 {} 鉴权线程异常：{e}", self.account_id));
            }
            Err(_) => {
                self.log("warn", format!("[私有 WS] 账户 {} 获取订单订阅鉴权超时（10s），暂以 REST 兜底挂单", self.account_id));
            }
        }
        for sub in subs {
            ws.send(Message::Text(sub.to_string().into()))
                .await
                .map_err(|e| format!("订阅失败：{e}"))?;
        }

        if attempt == 0 {
            self.log(
                "info",
                format!("[私有 WS] 账户 {} 已连接（{url}）", self.account_id),
            );
        } else {
            self.log(
                "info",
                format!("[私有 WS] 账户 {} 已重连（第 {attempt} 次）", self.account_id),
            );
        }

        let (mut post_rx, _post_guard) = self.ws_post.attach_guard("Lighter 私有 WS 已断开");

        let mut health_tick = tokio::time::interval(HEALTH_TICK);
        health_tick.tick().await;
        let mut ping_tick = tokio::time::interval(PING_INTERVAL);
        ping_tick.tick().await;
        let rotate_deadline = tokio::time::sleep(ROTATE_INTERVAL);
        tokio::pin!(rotate_deadline);

        loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            self.note_ws_frame();
                            if let Some(pong) = self.on_ws_text(&text) {
                                let _ = ws.send(Message::Text(pong.into())).await;
                            }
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
                        return Err("私有 WS 90 秒无帧，主动重连".to_string());
                    }
                }
                _ = ping_tick.tick() => {
                    if let Err(e) = ws.send(Message::Ping(Vec::new().into())).await {
                        return Err(format!("Ping 发送失败：{e}"));
                    }
                }
                _ = &mut rotate_deadline => {
                    self.log("info", "[私有 WS] 已运行 5 小时，主动轮换连接以刷新 auth_token".to_string());
                    let _ = ws.close(None).await;
                    return Ok(());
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

    /// Dispatch one incoming text frame; returns an optional application-level pong JSON.
    pub(crate) fn on_ws_text(&self, text: &str) -> Option<String> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return None;
        };
        let msg_type = v["type"].as_str().unwrap_or("");
        if msg_type == "ping" {
            return Some(r#"{"type":"pong"}"#.to_string());
        }

        // Check if this is a reply to an outbound `jsonapi/sendtx` request.
        let req_id = v
            .get("id")
            .or_else(|| v.get("data").and_then(|d| d.get("id")))
            .map(crate::venues::common::id_str)
            .unwrap_or_default();
        if !req_id.is_empty() && self.ws_post.resolve(&req_id, Ok(v.clone())) {
            return None;
        }

        if msg_type == "error" || v.get("error").is_some() {
            self.log("warn", format!("[私有 WS] 服务端返回错误：{text}"));
            return None;
        }

        let channel = v["channel"].as_str().unwrap_or("");
        if msg_type.contains("account_all_orders") || channel.starts_with("account_all_orders") {
            self.on_orders_frame(&v);
        } else if msg_type.contains("account_all_trades") || channel.starts_with("account_all_trades") {
            self.on_trades_frame(&v);
        } else if msg_type.contains("account_all") || channel.starts_with("account_all") {
            self.on_account_all_frame(&v);
        }
        None
    }

    fn on_account_all_frame(&self, v: &Value) {
        let now = Instant::now();
        let sym_map = self
            .symbols
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();

        // Extract positions map or array.
        let mut positions = Vec::new();
        let mut pnl_sum = 0.0f64;
        let mut has_pnl = false;

        let parse_pos = |p: &Value, positions: &mut Vec<LivePosition>, pnl_sum: &mut f64, has_pnl: &mut bool| {
            let qty = f64_from(&p["position"]).abs();
            if qty <= 1e-12 {
                return;
            }
            let sign = p["sign"].as_i64().unwrap_or(1);
            let side = if sign < 0 { "short" } else { "long" }.to_string();
            let market_id = p["market_id"].as_u64().unwrap_or(0);
            let symbol = p["symbol"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .or_else(|| sym_map.get(&market_id).cloned())
                .unwrap_or_else(|| format!("market-{market_id}"));
            let entry_price = f64_from(&p["avg_entry_price"]);
            let unrealized_pnl = f64_from(&p["unrealized_pnl"]);
            if p.get("unrealized_pnl").is_some() {
                *has_pnl = true;
                *pnl_sum += unrealized_pnl;
            }
            let mark_price = if entry_price > 0.0 && qty > 0.0 {
                if sign < 0 {
                    (entry_price - unrealized_pnl / qty).max(0.0)
                } else {
                    (entry_price + unrealized_pnl / qty).max(0.0)
                }
            } else {
                entry_price
            };
            positions.push(LivePosition {
                symbol,
                side,
                qty,
                entry_price,
                mark_price,
                unrealized_pnl,
            });
        };

        if let Some(obj) = v["positions"].as_object() {
            for (_, p) in obj {
                parse_pos(p, &mut positions, &mut pnl_sum, &mut has_pnl);
            }
        } else if let Some(arr) = v["positions"].as_array() {
            for p in arr {
                parse_pos(p, &mut positions, &mut pnl_sum, &mut has_pnl);
            }
        } else {
            return;
        }

        let prev = self.snapshot.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let equity = v
            .get("total_asset_value")
            .or_else(|| v.get("collateral"))
            .map(f64_from)
            .filter(|x| *x > 0.0)
            .unwrap_or(prev.equity);
        let available = v
            .get("available_balance")
            .map(f64_from)
            .filter(|x| *x >= 0.0)
            .unwrap_or(prev.available);

        *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = Snapshot {
            equity,
            available,
            pnl: if has_pnl { Some(pnl_sum) } else { prev.pnl },
            positions,
        };
        self.orders.note_snapshot(&self.account_id, now);
        self.publish_live_with_source("ws");
    }

    fn on_orders_frame(&self, v: &Value) {
        let Some(orders_val) = v.get("orders") else {
            return;
        };
        let mut items: Vec<&Value> = Vec::new();
        if let Some(obj) = orders_val.as_object() {
            for (_, arr) in obj {
                if let Some(a) = arr.as_array() {
                    items.extend(a.iter());
                }
            }
        } else if let Some(arr) = orders_val.as_array() {
            items.extend(arr.iter());
        }
        for item in items {
            let info = self.parse_order_object(item, "");
            if !info.order_id.is_empty() || !info.client_order_id.is_empty() {
                self.orders.apply_query(&info);
            }
        }
    }

    fn on_trades_frame(&self, v: &Value) {
        let Some(trades_val) = v.get("trades") else {
            return;
        };
        let mut items: Vec<&Value> = Vec::new();
        if let Some(obj) = trades_val.as_object() {
            for (_, arr) in obj {
                if let Some(a) = arr.as_array() {
                    items.extend(a.iter());
                }
            }
        } else if let Some(arr) = trades_val.as_array() {
            items.extend(arr.iter());
        }
        if items.is_empty() {
            return;
        }
        let now = Instant::now();
        let sym_map = self
            .symbols
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        for t in items {
            let ask_acc = t["ask_account_id"].as_u64().unwrap_or(0);
            let bid_acc = t["bid_account_id"].as_u64().unwrap_or(0);
            let (side, oid) = if bid_acc == self.account_index {
                ("buy", t["bid_id"].as_u64().unwrap_or(0))
            } else if ask_acc == self.account_index {
                ("sell", t["ask_id"].as_u64().unwrap_or(0))
            } else {
                continue;
            };
            let qty = f64_from(&t["size"]);
            let px = f64_from(&t["price"]);
            let ts = crate::venues::common::to_ms(t["timestamp"].as_i64().unwrap_or(0));
            let market_id = t["market_id"].as_u64().unwrap_or(0);
            let Some(symbol) = sym_map.get(&market_id).cloned() else {
                continue;
            };
            if qty <= 0.0 || px <= 0.0 {
                continue;
            }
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
