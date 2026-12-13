//! Lighter & RH Lighter private account WebSocket
//! (`wss://mainnet.zklighter.elliot.ai/stream` & `wss://api.rh.lighter.xyz/stream`):
//! - Subscribes to `user_stats/{account_index}`, `account_all_positions/{account_index}`,
//!   plus authenticated `account_all_orders/{account_index}` and `account_all_trades/{account_index}`
//!   when the DLL signer can produce an auth token.
//! - Also multiplexes outbound `jsonapi/sendtx` RPC frames over the same socket
//!   via `WsRpcHub`.
//! - Keepalive: responds to `{"type":"ping"}` with `{"type":"pong"}`, sends WS
//!   protocol `Message::Ping` every 20s (does NOT count against Lighter's rate
//!   limit), rotates proactively every 6h to renew the 7h DLL auth token, and
//!   reconnects immediately on `{"type":"shutdown"}`.
//! - Unified REST reconciliation runs every 20s while healthy and switches to
//!   1.05s takeover when degraded/disconnected (30s degraded / 50s disconnect).

use crate::venues::common::AccountWsLifecycle;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use super::LighterAdapter;
use crate::core::types::{LivePosition, Order, TradeInfo};
use crate::core::util::{f64_from, now_ms};
use crate::net::ws::{connect_ws_tagged, WsBackoff, WS_CONNECT_TIMEOUT};
use crate::venues::common::{id_str, to_ms};

const HEALTH_TICK: Duration = Duration::from_secs(1);
/// WS protocol Ping every 20s (does not consume Lighter app rate limit).
const PING_INTERVAL: Duration = Duration::from_secs(20);
/// Proactively reconnect every 6h to renew the 7h DLL auth token seamlessly.
const AUTH_REFRESH_LIFETIME: Duration = Duration::from_secs(6 * 3600);
pub(crate) const LIGHTER_DEGRADED_AFTER: Duration = Duration::from_secs(30);
pub(crate) const LIGHTER_SILENCE_DISCONNECT: Duration = Duration::from_secs(50);

/// Merge a Lighter `account_all_positions` `positions` map/array into
/// `existing`. Full `subscribed/` frames replace `existing`; incremental
/// `update/` frames only upsert/remove the symbols explicitly carried in the
/// frame (never wiping untouched positions on empty `{}` or other-market
/// updates).
pub(crate) fn merge_ws_positions(
    existing: &mut Vec<LivePosition>,
    positions_val: &Value,
    symbol_for: &dyn Fn(u64) -> String,
    is_snapshot: bool,
) -> Option<f64> {
    if is_snapshot {
        let (positions, pnl) = parse_ws_positions(positions_val, symbol_for);
        *existing = positions;
        return pnl;
    }
    let entries: Vec<(Option<&str>, &Value)> = if let Some(map) = positions_val.as_object() {
        map.iter().map(|(k, v)| (Some(k.as_str()), v)).collect()
    } else if let Some(arr) = positions_val.as_array() {
        arr.iter().map(|v| (None, v)).collect()
    } else {
        return Some(existing.iter().map(|p| p.unrealized_pnl).sum());
    };
    if entries.is_empty() {
        return Some(existing.iter().map(|p| p.unrealized_pnl).sum());
    }
    for (key_opt, p) in entries {
        let symbol = p["symbol"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .or_else(|| {
                p.get("market_id")
                    .or_else(|| p.get("market_index"))
                    .and_then(|m| {
                        m.as_u64()
                            .or_else(|| m.as_str().and_then(|s| s.parse::<u64>().ok()))
                    })
                    .or_else(|| key_opt.and_then(|k| k.parse::<u64>().ok()))
                    .map(symbol_for)
            })
            .unwrap_or_default();
        if symbol.is_empty() {
            continue;
        }
        let qty_raw = f64_from(&p["position"]);
        if qty_raw == 0.0 {
            existing.retain(|pos| pos.symbol != symbol);
            continue;
        }
        let sign = p["sign"]
            .as_i64()
            .unwrap_or(if qty_raw >= 0.0 { 1 } else { -1 });
        let qty = qty_raw.abs();
        let entry = f64_from(&p["avg_entry_price"]);
        let value = f64_from(&p["position_value"]);
        let mark = if qty > 0.0 && value != 0.0 {
            value / qty
        } else {
            entry
        };
        let upnl = f64_from(&p["unrealized_pnl"]);
        let next = LivePosition {
            symbol: symbol.clone(),
            side: if sign >= 0 {
                "long".to_string()
            } else {
                "short".to_string()
            },
            qty,
            entry_price: entry,
            mark_price: mark,
            unrealized_pnl: upnl,
        };
        if let Some(slot) = existing.iter_mut().find(|pos| pos.symbol == symbol) {
            *slot = next;
        } else {
            existing.push(next);
        }
    }
    Some(existing.iter().map(|p| p.unrealized_pnl).sum())
}

/// Parse a `user_stats` frame (`subscribed/user_stats` or `update/user_stats`)
/// into `(equity, available)`.
pub(crate) fn parse_user_stats(v: &Value) -> Option<(f64, f64)> {
    let stats = v.get("stats")?;
    if stats.is_null() {
        return None;
    }
    let total = stats
        .get("total_stats")
        .filter(|t| t.is_object())
        .unwrap_or(stats);
    let equity = f64_from(&total["portfolio_value"]);
    let available = f64_from(&total["available_balance"]);
    Some((equity, available))
}

/// Parse a Lighter `account_all_positions` `positions` map (`{market_id: Position}`)
/// into `(positions, Option<pnl_sum>)`.
pub(crate) fn parse_ws_positions(
    positions_val: &Value,
    symbol_for: &dyn Fn(u64) -> String,
) -> (Vec<LivePosition>, Option<f64>) {
    let mut out = Vec::new();
    let mut pnl_sum = 0.0;
    let mut pnl_known = true;
    let items: Vec<&Value> = if let Some(map) = positions_val.as_object() {
        map.values().collect()
    } else if let Some(arr) = positions_val.as_array() {
        arr.iter().collect()
    } else {
        return (out, Some(0.0));
    };
    for p in items {
        let qty_raw = f64_from(&p["position"]);
        if qty_raw == 0.0 {
            continue;
        }
        let symbol = p["symbol"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .or_else(|| {
                p.get("market_id")
                    .or_else(|| p.get("market_index"))
                    .and_then(|m| {
                        m.as_u64()
                            .or_else(|| m.as_str().and_then(|s| s.parse::<u64>().ok()))
                    })
                    .map(symbol_for)
            })
            .unwrap_or_default();
        let sign = p["sign"]
            .as_i64()
            .unwrap_or(if qty_raw >= 0.0 { 1 } else { -1 });
        let qty = qty_raw.abs();
        let entry = f64_from(&p["avg_entry_price"]);
        let value = f64_from(&p["position_value"]);
        let mark = if qty > 0.0 && value != 0.0 {
            value / qty
        } else {
            entry
        };
        let upnl = f64_from(&p["unrealized_pnl"]);
        if p["unrealized_pnl"].is_number()
            || p["unrealized_pnl"]
                .as_str()
                .is_some_and(|s| s.trim().parse::<f64>().is_ok())
        {
            pnl_sum += upnl;
        } else {
            pnl_known = false;
        }
        out.push(LivePosition {
            symbol,
            side: if sign >= 0 {
                "long".to_string()
            } else {
                "short".to_string()
            },
            qty,
            entry_price: entry,
            mark_price: mark,
            unrealized_pnl: upnl,
        });
    }
    (out, pnl_known.then_some(pnl_sum))
}

impl LighterAdapter {
    async fn ws_subscriptions(&self) -> Vec<String> {
        let idx = self.account_index;
        let mut subs = vec![
            serde_json::json!({
                "type": "subscribe",
                "channel": format!("user_stats/{idx}"),
            })
            .to_string(),
            serde_json::json!({
                "type": "subscribe",
                "channel": format!("account_all_positions/{idx}"),
            })
            .to_string(),
        ];
        if let Ok(token) = self.signer.auth_token_async().await {
            subs.push(
                serde_json::json!({
                    "type": "subscribe",
                    "channel": format!("account_all_orders/{idx}"),
                    "auth": token,
                })
                .to_string(),
            );
            subs.push(
                serde_json::json!({
                    "type": "subscribe",
                    "channel": format!("account_all_trades/{idx}"),
                    "auth": token,
                })
                .to_string(),
            );
        }
        subs
    }

    pub(crate) async fn ws_loop(&self) {
        let mut backoff = WsBackoff::new();
        let mut attempt = 0u32;
        while self.running.load(Ordering::SeqCst) {
            let started = Instant::now();
            let outcome = self.ws_once(attempt).await;
            self.ws_rpc.detach("Lighter 私有 WS 已断开");
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            backoff.maybe_reset(started.elapsed());
            let (reason, fast_reconnect) = match outcome {
                Ok(()) => ("意外结束".to_string(), false),
                Err((e, fast)) => (e, fast),
            };
            let wait = if fast_reconnect {
                Duration::from_millis(500)
            } else {
                backoff.next_delay()
            };
            self.log(
                "warn",
                format!(
                    "[私有 WS] {} [断线] {}，切换 1.05s REST 接管，{} 后重连",
                    self.account_tag(),
                    crate::core::util::sanitize_error(&reason),
                    crate::net::ws::format_delay(wait)
                ),
            );
            self.mark_ws_disconnected();
            attempt += 1;
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = self.stop.notified() => break,
            }
        }
    }

    async fn ws_once(&self, attempt: u32) -> Result<(), (String, bool)> {
        let url = self.network.ws_url();
        let (mut ws, _) =
            connect_ws_tagged(url, WS_CONNECT_TIMEOUT, &self.bus, "账户", "私有 WS")
                .await
                .map_err(|e| (format!("账户 WS 连接失败：{e}"), false))?;
        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_connect(Instant::now());
        }
        // C6: WS reconnect baseline poll always bypasses 5s post-fill grace.
        self.poll_account_force().await;
        if attempt > 0 && self.check_cool().is_ok() {
            let _ = crate::reconcile::sync_open_orders_for_adapter(
                self,
                &self.orders,
                self.sync.as_deref(),
                &self.bus,
                &self.account_id,
            )
            .await;
        }
        for sub in self.ws_subscriptions().await {
            crate::net::ws::ws_send_timeout(&mut ws, Message::Text(sub.into()))
                .await
                .map_err(|e| (format!("账户 WS 订阅失败：{e}"), false))?;
        }
        let (rpc_tx, mut rpc_rx) = mpsc::unbounded_channel::<String>();
        self.ws_rpc.attach(rpc_tx);
        if attempt == 0 {
            self.log("info", format!("[私有 WS] {} 已连接", self.account_tag()));
        } else {
            self.log(
                "info",
                format!("[私有 WS] {} [已恢复] 重连成功（第 {attempt} 次），已同步持仓与挂单", self.account_tag()),
            );
        }
        let mut health_tick = tokio::time::interval(HEALTH_TICK);
        health_tick.tick().await;
        let mut ping_tick = tokio::time::interval(PING_INTERVAL);
        ping_tick.tick().await;
        let mut auth_refresh = tokio::time::interval(AUTH_REFRESH_LIFETIME);
        auth_refresh.tick().await;
        loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            if let Some(reply) = self.on_ws_text(&text)? {
                                if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Text(reply.into())).await {
                                    self.ws_rpc.detach("Lighter 私有 WS 心跳回复超时");
                                    return Err((format!("账户 WS 心跳回复发送失败：{e}"), false));
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            self.note_ws_frame();
                            if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Pong(payload)).await {
                                self.ws_rpc.detach("Lighter 私有 WS Pong 发送超时");
                                return Err((format!("账户 WS Pong 发送失败：{e}"), false));
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            self.note_ws_frame();
                        }
                        Some(Ok(Message::Close(_))) => {
                            return Err(("服务端关闭连接".to_string(), false));
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => return Err((format!("账户 WS 读取失败：{e}"), false)),
                        None => return Err(("账户 WS 已关闭".to_string(), false)),
                    }
                }
                outbound = rpc_rx.recv() => {
                    if let Some(frame) = outbound {
                        if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Text(frame.into())).await {
                            self.ws_rpc.detach("Lighter 私有 WS RPC 发送超时");
                            return Err((format!("账户 WS RPC 发送失败：{e}"), false));
                        }
                    }
                }
                _ = ping_tick.tick() => {
                    if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Ping(Vec::new().into())).await {
                        self.ws_rpc.detach("Lighter 私有 WS 心跳发送超时");
                        return Err((format!("账户 WS 心跳发送失败：{e}"), false));
                    }
                }
                _ = auth_refresh.tick() => {
                    self.ws_rpc.detach("Lighter 认证令牌满 6 小时轮换");
                    crate::net::ws::ws_close_timeout(&mut ws).await;
                    return Err(("认证令牌满 6 小时，主动无缝重连续签".to_string(), true));
                }
                _ = health_tick.tick() => {
                    self.ws_health_tick();
                    let zombie = self
                        .ws_state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .is_zombie_at(Instant::now());
                    if zombie {
                        self.ws_rpc.detach("Lighter 私有 WS 僵尸连接重连");
                        crate::net::ws::ws_close_timeout(&mut ws).await;
                        return Err(("账户 WS 50 秒无帧，主动重连".to_string(), false));
                    }
                }
                _ = self.stop.notified() => {
                    self.ws_rpc.detach("Lighter 私有 WS 已停止");
                    crate::net::ws::ws_close_timeout(&mut ws).await;
                    return Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                self.ws_rpc.detach("Lighter 私有 WS 已停止");
                crate::net::ws::ws_close_timeout(&mut ws).await;
                return Ok(());
            }
        }
    }

    /// Returns `Ok(Some(reply_json))` when an app-level `{"type":"pong"}` is needed,
    /// or `Err((reason, fast_reconnect))` on `shutdown`.
    fn on_ws_text(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return Ok(None);
        };
        // Correlate `jsonapi/sendtx` responses by `id`.
        if let Some(id_val) = v.get("id") {
            let rid = id_str(id_val);
            if !rid.is_empty() && self.ws_rpc.resolve(&rid, v.clone()) {
                self.note_ws_frame();
                return Ok(None);
            }
        }
        let msg_type = v["type"].as_str().unwrap_or("");
        match msg_type {
            "ping" => {
                self.note_ws_frame();
                return Ok(Some(r#"{"type":"pong"}"#.to_string()));
            }
            "pong" | "connected" => {
                self.note_ws_frame();
                return Ok(None);
            }
            "shutdown" => {
                return Err(("服务端通知 shutdown，立即重连".to_string(), true));
            }
            "subscribed/user_stats" | "update/user_stats" => {
                self.on_user_stats_frame(&v);
            }
            "subscribed/account_all_positions" | "update/account_all_positions" => {
                let is_snap = msg_type.starts_with("subscribed/");
                self.on_positions_frame(&v, Instant::now(), is_snap);
            }
            "subscribed/account_all_orders" | "update/account_all_orders" => {
                let is_snap = msg_type.starts_with("subscribed/");
                self.on_orders_frame(&v, is_snap);
            }
            "subscribed/account_all_trades" | "update/account_all_trades" => {
                self.on_trades_frame(&v);
            }
            _ => {
                if v.get("error").is_some() {
                    self.log(
                        "warn",
                        format!("[私有 WS] {} 报错：{}", self.account_tag(), v["error"]),
                    );
                }
            }
        }
        Ok(None)
    }

    fn on_user_stats_frame(&self, v: &Value) {
        let Some((equity, available)) = parse_user_stats(v) else {
            return;
        };
        self.note_ws_frame();
        {
            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            snap.equity = equity;
            snap.available = available;
        }
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.publish_live("ws");
    }

    fn on_positions_frame(&self, v: &Value, recv: Instant, is_snapshot: bool) {
        let Some(pos_val) = v.get("positions") else {
            return;
        };
        self.note_ws_frame();
        {
            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            let pnl = merge_ws_positions(
                &mut snap.positions,
                pos_val,
                &|id| self.symbol_for(id),
                is_snapshot,
            );
            snap.pnl = pnl;
        }
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.orders.note_snapshot(&self.account_id, recv);
        self.publish_live("ws");
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(sess) = st.session.as_mut() {
            if sess.first_frame_ms.is_none() {
                let connect_ms = recv.saturating_duration_since(sess.connected_at).as_millis();
                sess.first_frame_ms = Some(connect_ms);
                let apply_ms = recv.elapsed().as_millis();
                drop(st);
                self.log(
                    "info",
                    format!(
                        "[私有 WS] {} 首帧：连接后 {connect_ms}ms，帧到持仓 {apply_ms}ms",
                        self.account_tag()
                    ),
                );
            }
        }
    }

    fn on_orders_frame(&self, v: &Value, is_snapshot: bool) {
        let Some(orders_map) = v["orders"].as_object() else {
            return;
        };
        self.note_ws_frame();
        let mut open_orders: Vec<Order> = Vec::new();
        for list in orders_map.values() {
            if let Some(arr) = list.as_array() {
                for item in arr {
                    let mut info = self.parse_order_object(item, "");
                    // H14: Lighter WS carries its 48-bit decimal `client_order_index`,
                    // not DeSSS's 128-bit `0x...` `client_order_id`. Correlate back to
                    // the tracked local record by `order_id` so WS updates update the
                    // live strategy/manual order instead of spawning `"external"` dupes.
                    if let Some(tracked) = (!info.order_id.is_empty())
                        .then(|| self.orders.get_by_account_oid(&self.account_id, &info.order_id))
                        .flatten()
                    {
                        info.client_order_id = tracked.client_order_id;
                        info.origin = tracked.origin;
                    }
                    if info.origin.is_empty() {
                        info.origin = "external".to_string();
                    }
                    if info.client_order_id.is_empty() {
                        info.client_order_id = info.order_id.clone();
                    }
                    if !info.status.is_terminal() {
                        open_orders.push(Order::from(&info));
                    }
                    if !info.client_order_id.is_empty() {
                        self.orders.apply_query(&info);
                    }
                }
            }
        }
        if is_snapshot {
            let _ = self.orders.merge_open_orders(&self.account_id, &open_orders);
        }
    }

    fn on_trades_frame(&self, v: &Value) {
        let Some(trades_map) = v["trades"].as_object() else {
            return;
        };
        self.note_ws_frame();
        let mut by_cloid: Vec<(String, Vec<TradeInfo>)> = Vec::new();
        for (mid_str, list) in trades_map {
            let sym_fallback = mid_str
                .parse::<u64>()
                .map(|id| self.symbol_for(id))
                .unwrap_or_default();
            if let Some(arr) = list.as_array() {
                for t in arr {
                    let qty = f64_from(&t["size"]);
                    if qty <= 0.0 {
                        continue;
                    }
                    let ask_acc = t["ask_account_id"].as_u64();
                    let bid_acc = t["bid_account_id"].as_u64();
                    let (side, order_id) = if ask_acc == Some(self.account_index) {
                        ("sell", id_str(&t["ask_id"]))
                    } else if bid_acc == Some(self.account_index) {
                        ("buy", id_str(&t["bid_id"]))
                    } else {
                        let is_ask = t["is_maker_ask"].as_bool().unwrap_or(false);
                        (if is_ask { "sell" } else { "buy" }, id_str(&t["trade_id"]))
                    };
                    let cloid = self
                        .orders
                        .get_by_account_oid(&self.account_id, &order_id)
                        .map(|o| o.client_order_id)
                        .unwrap_or_else(|| order_id.clone());
                    let symbol = t["symbol"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| sym_fallback.clone());
                    let fill = TradeInfo {
                        trade_id: id_str(&t["trade_id"]),
                        exchange_id: self.id.clone(),
                        order_id,
                        client_order_id: cloid.clone(),
                        account_id: self.account_id.clone(),
                        symbol,
                        side: side.to_string(),
                        price: f64_from(&t["price"]),
                        quantity: qty,
                        fee: None,
                        fee_currency: Some(self.network.currency().to_string()),
                        timestamp: t["timestamp"].as_i64().map(to_ms).unwrap_or_else(now_ms),
                    };
                    match by_cloid.iter_mut().find(|(c, _)| *c == cloid) {
                        Some((_, vec)) => vec.push(fill),
                        None => by_cloid.push((cloid, vec![fill])),
                    }
                }
            }
        }
        for (cloid, vec) in by_cloid {
            self.orders.append_fills(&cloid, vec);
        }
    }

    fn note_ws_frame(&self) {
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        let was_degraded = st.degraded;
        st.on_frame(Instant::now());
        if was_degraded {
            st.degraded = false;
            drop(st);
            self.publish_live("ws");
            self.log("info", format!("[私有 WS] {} 数据已恢复", self.account_tag()));
        }
    }

}


impl crate::venues::common::AccountWsLifecycle for LighterAdapter {
    fn ws_state_lock(&self) -> &std::sync::Mutex<crate::venues::common::AccountWsState> {
        &self.ws_state
    }
    fn live_map_ref(&self) -> &std::sync::RwLock<std::collections::HashMap<String, crate::core::types::AccountLive>> {
        &self.live
    }
    fn ws_account_id(&self) -> &str {
        &self.account_id
    }
    fn ws_account_tag(&self) -> String {
        self.account_tag()
    }
    fn ws_log(&self, level: &str, msg: String) {
        self.log(level, msg);
    }
    fn ws_publish_live(&self, source: &'static str) {
        self.publish_live(source);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_user_stats_extracts_total_stats_equity_and_available() {
        let frame = serde_json::json!({
            "type": "update/user_stats",
            "stats": {
                "portfolio_value": "100.0",
                "available_balance": "80.0",
                "total_stats": {
                    "portfolio_value": "2500.5",
                    "available_balance": "1900.25"
                }
            }
        });
        let (eq, avail) = parse_user_stats(&frame).expect("stats");
        assert!((eq - 2500.5).abs() < 1e-6);
        assert!((avail - 1900.25).abs() < 1e-6);
    }

    #[test]
    fn parse_ws_positions_maps_market_index_and_sums_pnl() {
        let pos_map = serde_json::json!({
            "0": {
                "market_id": 0,
                "position": "0.25",
                "sign": 1,
                "avg_entry_price": "60000",
                "position_value": "15250",
                "unrealized_pnl": "250"
            },
            "1": {
                "market_id": 1,
                "position": "0",
                "sign": 1
            }
        });
        let (positions, pnl) = parse_ws_positions(&pos_map, &|id| {
            if id == 0 {
                "BTC".to_string()
            } else {
                format!("M{id}")
            }
        });
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].symbol, "BTC");
        assert_eq!(positions[0].side, "long");
        assert!((positions[0].mark_price - 61000.0).abs() < 1e-6);
        assert_eq!(pnl, Some(250.0));
    }

    #[test]
    fn merge_ws_positions_preserves_untouched_symbols_on_incremental_update() {
        let mut existing = vec![LivePosition {
            symbol: "SOXL".into(),
            side: "short".into(),
            qty: 4.46,
            entry_price: 36.10,
            mark_price: 36.05,
            unrealized_pnl: 0.22,
        }];
        let sym_fn = |id: u64| match id {
            1 => "BTC".to_string(),
            2 => "SOXL".to_string(),
            _ => format!("M{id}"),
        };
        merge_ws_positions(&mut existing, &serde_json::json!({}), &sym_fn, false);
        assert_eq!(existing.len(), 1);
        assert_eq!(existing[0].symbol, "SOXL");

        let other = serde_json::json!({
            "1": {
                "market_id": 1,
                "position": "0.1",
                "sign": 1,
                "avg_entry_price": "90000",
                "position_value": "9100",
                "unrealized_pnl": "100"
            }
        });
        merge_ws_positions(&mut existing, &other, &sym_fn, false);
        assert_eq!(existing.len(), 2);
        assert!(existing.iter().any(|p| p.symbol == "SOXL" && (p.qty - 4.46).abs() < 1e-9));
        assert!(existing.iter().any(|p| p.symbol == "BTC" && (p.qty - 0.1).abs() < 1e-9));

        let close_soxl = serde_json::json!({ "2": { "market_id": 2, "position": "0" } });
        merge_ws_positions(&mut existing, &close_soxl, &sym_fn, false);
        assert_eq!(existing.len(), 1);
        assert_eq!(existing[0].symbol, "BTC");
    }
}
