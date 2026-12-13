//! Arcus private account WebSocket (`wss://api.arcus.xyz/v1/ws`):
//! - Subscribes to `account` (re-snapshots every 5s), `orders`, and `userFills`
//!   using public address auth (`id: "<eth_address>"`).
//! - Also multiplexes outbound signed RPC writes (`placeOrder`, `cancelOrder`,
//!   `setLeverage`) over the same socket via `WsRpcHub`.
//! - Keepalive: 20s WS protocol Ping + passive `{"type":"pong"}` reply;
//!   30s degraded / 50s silence disconnect; 20s healthy REST / 1s degraded takeover.

use crate::venues::common::AccountWsLifecycle;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use super::rest::parse_position;
use super::{ArcusAdapter, Snapshot};
use crate::core::types::{Order, TradeInfo};
use crate::core::util::{f64_from, now_ms};
use crate::net::ws::{connect_ws_tagged, WsBackoff, WS_CONNECT_TIMEOUT};
use crate::venues::common::{id_str, to_ms};

pub const ARCUS_WS_URL: &str = "wss://api.arcus.xyz/v1/ws";
const HEALTH_TICK: Duration = Duration::from_secs(1);
const PING_INTERVAL: Duration = Duration::from_secs(20);

/// Parse an Arcus WS `account` `contents` object into a `Snapshot`.
/// Accepts both `accountEquity` (WS docs) and `equity` (REST shape).
pub(crate) fn parse_ws_account_contents(contents: &Value) -> Option<Snapshot> {
    let eq_val = contents
        .get("accountEquity")
        .or_else(|| contents.get("equity"))?;
    if eq_val.is_null() {
        return None;
    }
    let equity_usd = f64_from(eq_val);
    let available_usd = f64_from(&contents["freeCollateral"]);
    let pnl_usd = equity_usd - f64_from(&contents["netDeposits"]);
    let mut positions = Vec::new();
    if let Some(map) = contents["positions"].as_object() {
        for p in map.values() {
            if let Some(pos) = parse_position(p) {
                positions.push(pos);
            }
        }
    } else if let Some(arr) = contents["positions"].as_array() {
        for p in arr {
            if let Some(pos) = parse_position(p) {
                positions.push(pos);
            }
        }
    }
    Some(Snapshot {
        equity_usd,
        available_usd,
        pnl_usd,
        positions,
    })
}

/// Parse one Arcus `userFills` row into `TradeInfo`.
pub(crate) fn parse_ws_fill(
    f: &Value,
    exchange_id: &str,
    account_id: &str,
    cloid_of_oid: &dyn Fn(&str) -> Option<String>,
) -> Option<TradeInfo> {
    let order_id = id_str(&f["orderId"]);
    if order_id.is_empty() {
        return None;
    }
    let client_order_id = f["clientId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or_else(|| cloid_of_oid(&order_id))
        .unwrap_or_else(|| order_id.clone());
    let qty = f64_from(&f["size"]);
    if qty <= 0.0 {
        return None;
    }
    let ts = f["createdAt"]
        .as_i64()
        .or_else(|| f["timestamp"].as_i64())
        .map(to_ms)
        .unwrap_or_else(now_ms);
    Some(TradeInfo {
        trade_id: id_str(&f["tradeId"]),
        exchange_id: exchange_id.to_string(),
        order_id,
        client_order_id,
        account_id: account_id.to_string(),
        symbol: f["marketDisplayName"].as_str().unwrap_or("").to_string(),
        side: f["side"].as_str().unwrap_or("").to_ascii_lowercase(),
        price: f64_from(&f["price"]),
        quantity: qty,
        fee: Some(f64_from(&f["fee"])),
        fee_currency: Some("USDG".to_string()),
        timestamp: ts,
    })
}

impl ArcusAdapter {
    fn ws_subscriptions(&self) -> [String; 3] {
        let addr = self.address.to_lowercase();
        [
            serde_json::json!({
                "type": "subscribe",
                "channel": "account",
                "id": addr,
            })
            .to_string(),
            serde_json::json!({
                "type": "subscribe",
                "channel": "orders",
                "id": addr,
                "nRecentClosed": 50,
            })
            .to_string(),
            serde_json::json!({
                "type": "subscribe",
                "channel": "userFills",
                "id": addr,
            })
            .to_string(),
        ]
    }

    pub(crate) async fn ws_loop(&self) {
        let mut backoff = WsBackoff::new();
        let mut attempt = 0u32;
        while self.running.load(Ordering::SeqCst) {
            let started = Instant::now();
            let outcome = self.ws_once(attempt).await;
            self.ws_rpc.detach("Arcus 私有 WS 已断开");
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            backoff.maybe_reset(started.elapsed());
            let wait = backoff.next_delay();
            match outcome {
                Ok(()) => {
                    self.log(
                        "warn",
                        format!(
                            "[私有 WS] {} [断线] 连接结束，切换 1s REST 接管，{} 后重连",
                            self.account_tag(),
                            crate::net::ws::format_delay(wait)
                        ),
                    );
                }
                Err(e) => {
                    self.log(
                        "warn",
                        format!(
                            "[私有 WS] {} [断线] {}，切换 1s REST 接管，{} 后重连",
                            self.account_tag(),
                            crate::core::util::sanitize_error(&e),
                            crate::net::ws::format_delay(wait)
                        ),
                    );
                }
            }
            self.mark_ws_disconnected();
            attempt += 1;
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = self.stop.notified() => break,
            }
        }
    }

    async fn ws_once(&self, attempt: u32) -> Result<(), String> {
        let (mut ws, _) =
            connect_ws_tagged(ARCUS_WS_URL, WS_CONNECT_TIMEOUT, &self.bus, "账户", "私有 WS")
                .await
                .map_err(|e| format!("账户 WS 连接失败：{e}"))?;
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
        for sub in self.ws_subscriptions() {
            crate::net::ws::ws_send_timeout(&mut ws, Message::Text(sub.into()))
                .await
                .map_err(|e| format!("账户 WS 订阅失败：{e}"))?;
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
        loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            if let Some(reply) = self.on_ws_text(&text) {
                                if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Text(reply.into())).await {
                                    self.ws_rpc.detach("Arcus 私有 WS 心跳回复超时");
                                    return Err(format!("账户 WS 心跳回复发送失败：{e}"));
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            self.note_ws_frame();
                            if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Pong(payload)).await {
                                self.ws_rpc.detach("Arcus 私有 WS Pong 发送超时");
                                return Err(format!("账户 WS Pong 发送失败：{e}"));
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            self.note_ws_frame();
                        }
                        Some(Ok(Message::Close(_))) => {
                            return Err("账户 WS 收到关闭帧".to_string());
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => return Err(format!("账户 WS 读取失败：{e}")),
                        None => return Err("账户 WS 已关闭".to_string()),
                    }
                }
                outbound = rpc_rx.recv() => {
                    if let Some(frame) = outbound {
                        if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Text(frame.into())).await {
                            self.ws_rpc.detach("Arcus 私有 WS RPC 发送超时");
                            return Err(format!("账户 WS RPC 发送失败：{e}"));
                        }
                    }
                }
                _ = ping_tick.tick() => {
                    if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Ping(Vec::new().into())).await {
                        self.ws_rpc.detach("Arcus 私有 WS 心跳发送超时");
                        return Err(format!("账户 WS 心跳发送失败：{e}"));
                    }
                }
                _ = health_tick.tick() => {
                    self.ws_health_tick();
                    let zombie = self
                        .ws_state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .is_zombie_at(Instant::now());
                    if zombie {
                        self.ws_rpc.detach("Arcus 私有 WS 僵尸连接重连");
                        crate::net::ws::ws_close_timeout(&mut ws).await;
                        return Err("账户 WS 50 秒无帧，主动重连".to_string());
                    }
                }
                _ = self.stop.notified() => {
                    self.ws_rpc.detach("Arcus 私有 WS 已停止");
                    crate::net::ws::ws_close_timeout(&mut ws).await;
                    return Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                self.ws_rpc.detach("Arcus 私有 WS 已停止");
                crate::net::ws::ws_close_timeout(&mut ws).await;
                return Ok(());
            }
        }
    }

    fn on_ws_text(&self, text: &str) -> Option<String> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return None;
        };
        // Correlate RPC responses (`{method, id, status, result/error}`).
        if v.get("method").is_some() || (v.get("status").is_some() && v.get("id").is_some()) {
            let rid = id_str(&v["id"]);
            if !rid.is_empty() && self.ws_rpc.resolve(&rid, v.clone()) {
                self.note_ws_frame();
                return None;
            }
        }
        let msg_type = v["type"].as_str().unwrap_or("");
        if msg_type == "ping" {
            self.note_ws_frame();
            return Some(r#"{"type":"pong"}"#.to_string());
        }
        if msg_type == "pong" {
            self.note_ws_frame();
            return None;
        }
        if msg_type == "error" {
            let rid = id_str(&v["id"]);
            if !rid.is_empty() && self.ws_rpc.resolve(&rid, v.clone()) {
                return None;
            }
            self.log(
                "error",
                format!(
                    "[私有 WS] {} 报错：{}",
                    self.account_tag(),
                    v["message"].as_str().unwrap_or(&v.to_string())
                ),
            );
            return None;
        }
        if msg_type != "subscribed" && msg_type != "channel_data" {
            return None;
        }
        let channel = v["channel"].as_str().unwrap_or("");
        let contents = &v["contents"];
        let recv = Instant::now();
        match channel {
            "account" => self.on_account_frame(contents, recv),
            "orders" => self.on_orders_frame(contents),
            "userFills" => self.on_fills_frame(contents),
            _ => {}
        }
        None
    }

    fn on_account_frame(&self, contents: &Value, recv: Instant) {
        let Some(mut snap) = parse_ws_account_contents(contents) else {
            return;
        };
        self.note_ws_frame();
        {
            let mut cur = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            let has_positions = contents
                .get("positions")
                .and_then(|v| v.as_object())
                .is_some();
            let is_snapshot = contents
                .get("isSnapshot")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            if !has_positions {
                snap.positions = cur.positions.clone();
            } else if !is_snapshot {
                let mut merged = cur.positions.clone();
                if let Some(map) = contents["positions"].as_object() {
                    for p in map.values() {
                        let sym = p["marketDisplayName"]
                            .as_str()
                            .or_else(|| p["market"].as_str())
                            .unwrap_or("");
                        if sym.is_empty() {
                            continue;
                        }
                        if f64_from(&p["size"]).abs() == 0.0 {
                            merged.retain(|x| x.symbol != sym);
                        }
                    }
                }
                for next in snap.positions {
                    if let Some(slot) = merged.iter_mut().find(|x| x.symbol == next.symbol) {
                        *slot = next;
                    } else {
                        merged.push(next);
                    }
                }
                snap.positions = merged;
            }
            *cur = snap;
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

    fn on_orders_frame(&self, contents: &Value) {
        self.note_ws_frame();
        if let Some(open_arr) = contents["openOrders"].as_array() {
            let open: Vec<Order> = open_arr
                .iter()
                .map(|o| Order::from(&self.parse_order_object(o)))
                .collect();
            let _ = self.orders.merge_open_orders(&self.account_id, &open);
        }
        if let Some(arr) = contents["orders"].as_array() {
            for item in arr {
                let mut info = self.parse_order_object(item);
                if info.origin.is_empty() {
                    info.origin = "external".to_string();
                }
                if !info.client_order_id.is_empty() || !info.order_id.is_empty() {
                    if info.client_order_id.is_empty() {
                        info.client_order_id = info.order_id.clone();
                    }
                    self.orders.apply_query(&info);
                }
            }
        } else if contents.get("order").is_some() || contents.get("orderId").is_some() {
            let mut info = self.parse_order_object(contents);
            if info.origin.is_empty() {
                info.origin = "external".to_string();
            }
            if info.client_order_id.is_empty() {
                info.client_order_id = info.order_id.clone();
            }
            if !info.client_order_id.is_empty() {
                self.orders.apply_query(&info);
            }
        }
    }

    fn on_fills_frame(&self, contents: &Value) {
        let Some(arr) = contents["fills"].as_array() else {
            return;
        };
        if arr.is_empty() {
            return;
        }
        self.note_ws_frame();
        let mut by_cloid: Vec<(String, Vec<TradeInfo>)> = Vec::new();
        for f in arr {
            if let Some(fill) = parse_ws_fill(f, &self.id, &self.account_id, &|oid| {
                self.orders
                    .get_by_account_oid(&self.account_id, oid)
                    .map(|o| o.client_order_id)
            }) {
                match by_cloid.iter_mut().find(|(c, _)| *c == fill.client_order_id) {
                    Some((_, v)) => v.push(fill),
                    None => by_cloid.push((fill.client_order_id.clone(), vec![fill])),
                }
            }
        }
        for (cloid, v) in by_cloid {
            self.orders.append_fills(&cloid, v);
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


impl crate::venues::common::AccountWsLifecycle for ArcusAdapter {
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
    fn parse_ws_account_contents_handles_ws_equity_and_positions() {
        let contents = serde_json::json!({
            "isSnapshot": true,
            "accountEquity": "10250.00",
            "freeCollateral": "9500.00",
            "netDeposits": "10000.00",
            "positions": {
                "1": {
                    "marketId": 1,
                    "marketDisplayName": "BTC-USD",
                    "side": "LONG",
                    "size": "0.1",
                    "averageEntryPrice": "64500.00",
                    "markPx": "65000.00",
                    "unrealizedPnl": "50.00"
                }
            }
        });
        let snap = parse_ws_account_contents(&contents).expect("snap");
        assert!((snap.equity_usd - 10250.0).abs() < 1e-6);
        assert!((snap.available_usd - 9500.0).abs() < 1e-6);
        assert!((snap.pnl_usd - 250.0).abs() < 1e-6);
        assert_eq!(snap.positions.len(), 1);
        assert_eq!(snap.positions[0].symbol, "BTC-USD");
        assert_eq!(snap.positions[0].side, "long");
    }

    #[test]
    fn parse_ws_fill_extracts_trade_fields() {
        let f = serde_json::json!({
            "tradeId": "18001653",
            "orderId": "78ca798fe0ba44f6",
            "marketDisplayName": "BTC-USD",
            "clientId": "c1",
            "side": "SELL",
            "size": "0.01",
            "price": "50000.0",
            "fee": "0.25",
            "createdAt": 1700000000000i64
        });
        let trade = parse_ws_fill(&f, "arcus", "acc1", &|_| None).expect("fill");
        assert_eq!(trade.trade_id, "18001653");
        assert_eq!(trade.client_order_id, "c1");
        assert_eq!(trade.side, "sell");
        assert!((trade.price - 50000.0).abs() < 1e-6);
    }
}
