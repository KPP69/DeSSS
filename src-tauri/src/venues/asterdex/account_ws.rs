//! AsterDEX Futures V3 private account WebSocket (`wss://fstream.asterdex.com/ws/<listenKey>`):
//! - Acquires `listenKey` via EIP-712 signed `POST /fapi/v3/listenKey`.
//! - Renews `listenKey` every 25 minutes via `PUT /fapi/v3/listenKey`.
//! - Reconnects proactively before the 24h connection limit (23h) and
//!   immediately on `listenKeyExpired`.
//! - Handles `ACCOUNT_UPDATE` (position & balance deltas) and
//!   `ORDER_TRADE_UPDATE` (order status + trade fills).
//! - Keepalive: 20s protocol Ping; 30s degraded / 50s silence disconnect;
//!   unified 20s healthy REST / 1s degraded takeover.
//! - Note: AsterDEX V3 has no WS order placement API; orders stay on REST.

use crate::venues::common::AccountWsLifecycle;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use super::AsterdexAdapter;
use crate::core::types::{LivePosition, OrderInfo, OrderStatus, TradeInfo};
use crate::core::util::{f64_from, now_ms};
use crate::net::ws::{connect_ws_tagged, WsBackoff, WS_CONNECT_TIMEOUT};
use crate::venues::common::id_str;

const ASTER_WS_BASE: &str = "wss://fstream.asterdex.com/ws";
const HEALTH_TICK: Duration = Duration::from_secs(1);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const LISTEN_KEY_KEEPALIVE: Duration = Duration::from_secs(25 * 60);
const MAX_CONN_LIFETIME: Duration = Duration::from_secs(23 * 3600);
pub(crate) const ASTER_DEGRADED_AFTER: Duration = Duration::from_secs(30);
pub(crate) const ASTER_SILENCE_DISCONNECT: Duration = Duration::from_secs(50);

pub(crate) fn map_ws_order_status(status: &str, _filled: f64) -> OrderStatus {
    // H12: keep strict terminal parity with REST `asterdex/order.rs::map_order_status`.
    // Partially-filled CANCELED/EXPIRED IOC orders are terminal, NEVER non-terminal `PartiallyFilled`.
    match status {
        "NEW" => OrderStatus::Open,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" => OrderStatus::Canceled,
        "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Expired,
        "REJECTED" => OrderStatus::Rejected,
        _ => OrderStatus::Unresolved,
    }
}

/// Merge an `ACCOUNT_UPDATE` `a.P[]` position delta list into `positions`.
/// Updates or inserts non-zero positions; removes positions whose `pa == 0`.
pub(crate) fn merge_account_update_positions(
    positions: &mut Vec<LivePosition>,
    updates: &[Value],
) {
    for p in updates {
        let symbol = p["s"].as_str().unwrap_or("");
        if symbol.is_empty() {
            continue;
        }
        let amt = f64_from(&p["pa"]);
        let ps = p["ps"].as_str().unwrap_or("BOTH").to_ascii_uppercase();
        let target_side = match ps.as_str() {
            "LONG" => "long",
            "SHORT" => "short",
            _ => {
                if amt >= 0.0 {
                    "long"
                } else {
                    "short"
                }
            }
        };
        if amt == 0.0 {
            positions.retain(|pos| {
                if pos.symbol != symbol {
                    return true;
                }
                if ps == "LONG" || ps == "SHORT" {
                    pos.side != target_side
                } else {
                    false
                }
            });
            continue;
        }
        let entry = f64_from(&p["ep"]);
        let upnl = f64_from(&p["up"]);
        if let Some(existing) = positions.iter_mut().find(|pos| {
            pos.symbol == symbol && (ps == "BOTH" || pos.side == target_side)
        }) {
            existing.side = target_side.to_string();
            existing.qty = amt.abs();
            if entry > 0.0 {
                existing.entry_price = entry;
            }
            existing.unrealized_pnl = upnl;
        } else {
            positions.push(LivePosition {
                symbol: symbol.to_string(),
                side: target_side.to_string(),
                qty: amt.abs(),
                entry_price: entry,
                mark_price: entry,
                unrealized_pnl: upnl,
            });
        }
    }
}

/// Parse an `ORDER_TRADE_UPDATE` `o` object into `(OrderInfo, Option<TradeInfo>)`.
pub(crate) fn parse_order_trade_update(
    o: &Value,
    exchange_id: &str,
    account_id: &str,
) -> Option<(OrderInfo, Option<TradeInfo>)> {
    let symbol = o["s"].as_str().unwrap_or("");
    if symbol.is_empty() {
        return None;
    }
    let order_id = id_str(&o["i"]);
    let cloid = o["c"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| order_id.clone());
    let side = o["S"].as_str().unwrap_or("").to_ascii_lowercase();
    let qty = f64_from(&o["q"]);
    let filled = f64_from(&o["z"]);
    let price = f64_from(&o["p"]);
    let avg = f64_from(&o["ap"]);
    let status_str = o["X"].as_str().unwrap_or("");
    let exec_type = o["x"].as_str().unwrap_or("");
    let ts = o["T"].as_i64().unwrap_or_else(now_ms);
    let order_type = match o["o"].as_str().unwrap_or("") {
        "MARKET" => "market",
        "STOP" | "STOP_MARKET" | "TAKE_PROFIT" | "TAKE_PROFIT_MARKET" => "trigger",
        _ => "limit",
    }
    .to_string();
    let stop_px = f64_from(&o["sp"]);
    let info = OrderInfo {
        order_id: order_id.clone(),
        client_order_id: cloid.clone(),
        exchange_id: exchange_id.to_string(),
        account_id: account_id.to_string(),
        symbol: symbol.to_string(),
        side: side.clone(),
        order_type,
        status: map_ws_order_status(status_str, filled),
        price: if price > 0.0 { Some(price) } else { None },
        quantity: qty,
        filled_quantity: filled,
        remaining_quantity: (qty - filled).max(0.0),
        average_fill_price: if avg > 0.0 { Some(avg) } else { None },
        trigger_px: if stop_px > 0.0 { Some(stop_px) } else { None },
        tpsl: None,
        error: None,
        origin: "external".to_string(),
        created_at: ts,
        updated_at: ts,
    };
    let last_qty = f64_from(&o["l"]);
    let fill = if exec_type == "TRADE" && last_qty > 0.0 {
        Some(TradeInfo {
            trade_id: id_str(&o["t"]),
            exchange_id: exchange_id.to_string(),
            order_id,
            client_order_id: cloid,
            account_id: account_id.to_string(),
            symbol: symbol.to_string(),
            side,
            price: f64_from(&o["L"]),
            quantity: last_qty,
            fee: Some(f64_from(&o["n"])),
            fee_currency: o["N"].as_str().map(|s| s.to_string()),
            timestamp: ts,
        })
    } else {
        None
    };
    Some((info, fill))
}

impl AsterdexAdapter {
    async fn create_listen_key(&self) -> Result<String, String> {
        let (status, body) = self
            .signed_request(reqwest::Method::POST, "/fapi/v3/listenKey", "")
            .await?;
        if !status.is_success() {
            let snippet: String = body.chars().take(200).collect();
            return Err(format!("获取 listenKey 失败（HTTP {status}）：{snippet}"));
        }
        let v: Value =
            serde_json::from_str(&body).map_err(|e| format!("listenKey 响应解析失败：{e}"))?;
        v["listenKey"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .ok_or_else(|| "listenKey 响应缺少 listenKey 字段".to_string())
    }

    async fn keepalive_listen_key(&self) -> Result<(), String> {
        let (status, body) = self
            .signed_request(reqwest::Method::PUT, "/fapi/v3/listenKey", "")
            .await?;
        if !status.is_success() {
            let snippet: String = body.chars().take(200).collect();
            return Err(format!("续期 listenKey 失败（HTTP {status}）：{snippet}"));
        }
        Ok(())
    }

    async fn close_listen_key(&self) {
        let _ = self
            .signed_request(reqwest::Method::DELETE, "/fapi/v3/listenKey", "")
            .await;
    }

    pub(crate) async fn ws_loop(&self) {
        let mut backoff = WsBackoff::new();
        let mut attempt = 0u32;
        while self.running.load(Ordering::SeqCst) {
            let started = Instant::now();
            let outcome = self.ws_once(attempt).await;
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
                    "[私有 WS] {} [断线] {}，切换 1s REST 接管，{} 后重连",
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
        if let Err(e) = self.check_cool() {
            return Err((format!("{e}"), false));
        }
        let listen_key = self
            .create_listen_key()
            .await
            .map_err(|e| (e, false))?;
        let url = format!("{ASTER_WS_BASE}/{listen_key}");
        let (mut ws, _) =
            connect_ws_tagged(&url, WS_CONNECT_TIMEOUT, &self.bus, "账户", "私有 WS")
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
        self.note_ws_frame();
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
        let mut keepalive_tick = tokio::time::interval(LISTEN_KEY_KEEPALIVE);
        keepalive_tick.tick().await;
        let mut lifetime = tokio::time::interval(MAX_CONN_LIFETIME);
        lifetime.tick().await;

        loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            if let Err(reason) = self.on_ws_text(&text) {
                                crate::net::ws::ws_close_timeout(&mut ws).await;
                                return Err((reason, true));
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            self.note_ws_frame();
                            if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Pong(payload)).await {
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
                _ = ping_tick.tick() => {
                    if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Ping(Vec::new().into())).await {
                        return Err((format!("账户 WS 心跳发送失败：{e}"), false));
                    }
                }
                _ = keepalive_tick.tick() => {
                    if let Err(e) = self.keepalive_listen_key().await {
                        self.log("warn", format!("[私有 WS] {} {e}", self.account_tag()));
                    }
                }
                _ = lifetime.tick() => {
                    crate::net::ws::ws_close_timeout(&mut ws).await;
                    return Err(("连接达到 23 小时上限，主动轮换".to_string(), true));
                }
                _ = health_tick.tick() => {
                    self.ws_health_tick();
                    let zombie = self
                        .ws_state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .is_zombie_at(Instant::now());
                    if zombie {
                        crate::net::ws::ws_close_timeout(&mut ws).await;
                        return Err(("账户 WS 50 秒无帧，主动重连".to_string(), false));
                    }
                }
                _ = self.stop.notified() => {
                    crate::net::ws::ws_close_timeout(&mut ws).await;
                    let _ = tokio::time::timeout(Duration::from_secs(2), self.close_listen_key()).await;
                    return Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                crate::net::ws::ws_close_timeout(&mut ws).await;
                let _ = tokio::time::timeout(Duration::from_secs(2), self.close_listen_key()).await;
                return Ok(());
            }
        }
    }

    /// Returns `Err(reason)` when `listenKeyExpired` arrives so caller reconnects immediately.
    fn on_ws_text(&self, text: &str) -> Result<(), String> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return Ok(());
        };
        let event = v["e"].as_str().unwrap_or("");
        match event {
            "listenKeyExpired" => {
                return Err("listenKey 已过期，立即重新获取并重连".to_string());
            }
            "ACCOUNT_UPDATE" => {
                self.note_ws_frame();
                let a = &v["a"];
                if let Some(p_arr) = a["P"].as_array() {
                    let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                    merge_account_update_positions(&mut snap.positions, p_arr);
                    snap.pnl_usd = snap.positions.iter().map(|p| p.unrealized_pnl).sum();
                }
                self.orders.note_snapshot(&self.account_id, Instant::now());
                self.publish_live("ws");
                // Wake REST once to reconcile exact multi-asset margin & available balance.
                if a["B"].as_array().is_some_and(|b| !b.is_empty()) {
                    self.wake.notify_one();
                }
            }
            "ORDER_TRADE_UPDATE" => {
                self.note_ws_frame();
                if let Some((info, fill)) =
                    parse_order_trade_update(&v["o"], &self.id, &self.account_id)
                {
                    self.orders.apply_query(&info);
                    if let Some(f) = fill {
                        let cid = f.client_order_id.clone();
                        self.orders.append_fills(&cid, vec![f]);
                    }
                }
            }
            _ => {
                self.note_ws_frame();
            }
        }
        Ok(())
    }

    fn note_ws_frame(&self) {
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        let was_degraded = st.degraded;
        st.on_frame(Instant::now());
        if was_degraded {
            st.degraded = false;
            drop(st);
            self.log("info", format!("[私有 WS] {} 数据已恢复", self.account_tag()));
        }
    }

}


impl crate::venues::common::AccountWsLifecycle for AsterdexAdapter {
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
    fn merge_account_update_positions_inserts_updates_and_removes_zero() {
        let mut positions = vec![LivePosition {
            symbol: "ETHUSDT".into(),
            side: "long".into(),
            qty: 1.0,
            entry_price: 3000.0,
            mark_price: 3050.0,
            unrealized_pnl: 50.0,
        }];
        let updates = vec![
            serde_json::json!({"s": "BTCUSDT", "pa": "-0.5", "ep": "65000", "up": "120", "ps": "BOTH"}),
            serde_json::json!({"s": "ETHUSDT", "pa": "0", "ep": "0", "up": "0", "ps": "BOTH"}),
        ];
        merge_account_update_positions(&mut positions, &updates);
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].symbol, "BTCUSDT");
        assert_eq!(positions[0].side, "short");
        assert!((positions[0].qty - 0.5).abs() < 1e-6);
    }

    #[test]
    fn parse_order_trade_update_produces_order_and_fill() {
        let o = serde_json::json!({
            "s": "BTCUSDT",
            "c": "cloid-1",
            "S": "BUY",
            "o": "LIMIT",
            "q": "0.1",
            "p": "64000",
            "ap": "64000",
            "x": "TRADE",
            "X": "FILLED",
            "i": 123456,
            "l": "0.1",
            "z": "0.1",
            "L": "64000",
            "N": "USDT",
            "n": "1.2",
            "T": 1700000000000i64,
            "t": 999
        });
        let (info, fill) = parse_order_trade_update(&o, "asterdex", "acc1").expect("parsed");
        assert_eq!(info.client_order_id, "cloid-1");
        assert_eq!(info.status, OrderStatus::Filled);
        let fill = fill.expect("fill");
        assert_eq!(fill.trade_id, "999");
        assert!((fill.quantity - 0.1).abs() < 1e-6);
    }
}
