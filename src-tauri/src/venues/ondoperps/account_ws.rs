//! Ondo Perps private account WebSocket (`wss://api.ondoperps.xyz/ws`):
//! - Authenticates with signed `{"op":"login",...}` and awaits `{"type":"loggedIn"}`.
//! - Subscribes to `balancePerps`, `positionsPerps`, `ordersPerps`, and `fillsPerps`.
//! - Sends `{"op":"ping"}` every 20s (beats 30s WS_DEGRADED_AFTER; server idle timeout is 180s).
//! - Shares `AccountWsLifecycle` for degraded/zombie detection and REST fallback.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use super::rest::{parse_balance, parse_position};
use super::stream::ONDOPERPS_WS_URL;
use super::OndoPerpsAdapter;
use crate::core::types::{LivePosition, TradeInfo};
use crate::core::util::{f64_from, now_ms};
use crate::net::ws::{connect_ws_tagged, WsBackoff, WS_CONNECT_TIMEOUT};
use crate::venues::common::{id_str, to_ms, AccountWsLifecycle};

const HEALTH_TICK: Duration = Duration::from_secs(1);
const PING_INTERVAL: Duration = Duration::from_secs(20);
const LOGIN_TIMEOUT: Duration = Duration::from_secs(10);

fn parse_fill_ts(f: &Value) -> i64 {
    if let Some(s) = f["time"].as_str() {
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
            return dt.timestamp_millis();
        }
    }
    if let Some(n) = f["time"].as_i64() {
        return to_ms(n);
    }
    now_ms()
}

/// Parse one Ondo Perps fill object (shared by `fillsPerps` WS and `GET /v1/perps/orders/{id}/fills`).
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
    let client_order_id = f["clientOrderId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or_else(|| cloid_of_oid(&order_id))
        .unwrap_or_else(|| order_id.clone());
    let qty = f64_from(&f["size"]);
    if qty <= 0.0 {
        return None;
    }
    Some(TradeInfo {
        trade_id: id_str(&f["id"]),
        exchange_id: exchange_id.to_string(),
        order_id,
        client_order_id,
        account_id: account_id.to_string(),
        symbol: f["market"].as_str().unwrap_or("").to_string(),
        side: f["side"].as_str().unwrap_or("").to_ascii_lowercase(),
        price: f64_from(&f["price"]),
        quantity: qty,
        fee: Some(f64_from(&f["fee"])),
        fee_currency: Some("USD".to_string()),
        timestamp: parse_fill_ts(f),
    })
}

/// Replace existing positions with a full WS `"snapshot"`/`"partial"` frame:
/// any symbol omitted from the snapshot is dropped (prevents retaining phantom
/// closed positions after reconnect).
pub(crate) fn replace_ws_positions(arr: &[Value]) -> Vec<LivePosition> {
    let mut next = Vec::with_capacity(arr.len());
    for p in arr {
        let sym = p["market"].as_str().unwrap_or("");
        if sym.is_empty() || f64_from(&p["netQuantity"]).abs() == 0.0 {
            continue;
        }
        if let Some(pos) = parse_position(p) {
            if let Some(slot) = next.iter_mut().find(|x: &&mut LivePosition| x.symbol == pos.symbol) {
                *slot = pos;
            } else {
                next.push(pos);
            }
        }
    }
    next
}

/// Merge incoming `positionsPerps` rows into existing positions by symbol:
/// `netQuantity == 0` removes that symbol; non-zero upserts it; untouched symbols
/// are preserved (for incremental `"update"` WS frames).
pub(crate) fn merge_ws_positions(existing: &[LivePosition], arr: &[Value]) -> Vec<LivePosition> {
    let mut merged = existing.to_vec();
    for p in arr {
        let sym = p["market"].as_str().unwrap_or("");
        if sym.is_empty() {
            continue;
        }
        if f64_from(&p["netQuantity"]).abs() == 0.0 {
            merged.retain(|x| x.symbol != sym);
        } else if let Some(next) = parse_position(p) {
            if let Some(slot) = merged.iter_mut().find(|x| x.symbol == next.symbol) {
                *slot = next;
            } else {
                merged.push(next);
            }
        }
    }
    merged
}

impl OndoPerpsAdapter {
    fn private_subscriptions() -> [String; 4] {
        [
            serde_json::json!({ "op": "subscribe", "channel": "balancePerps" }).to_string(),
            serde_json::json!({ "op": "subscribe", "channel": "positionsPerps" }).to_string(),
            serde_json::json!({ "op": "subscribe", "channel": "ordersPerps" }).to_string(),
            serde_json::json!({ "op": "subscribe", "channel": "fillsPerps" }).to_string(),
        ]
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
        let (mut ws, _) = connect_ws_tagged(
            ONDOPERPS_WS_URL,
            WS_CONNECT_TIMEOUT,
            &self.bus,
            "账户",
            "私有 WS",
        )
        .await
        .map_err(|e| format!("账户 WS 连接失败：{e}"))?;

        // Authenticate via signed login frame and wait for loggedIn confirmation.
        let login = self.signer.ws_login_frame(super::sign::adjusted_now_ms());
        crate::net::ws::ws_send_timeout(&mut ws, Message::Text(login.into()))
            .await
            .map_err(|e| format!("账户 WS 登录发送失败：{e}"))?;

        let login_deadline = Instant::now() + LOGIN_TIMEOUT;
        loop {
            let rem = login_deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err("账户 WS 登录确认超时".to_string());
            }
            let frame = tokio::select! {
                _ = self.stop.notified() => {
                    crate::net::ws::ws_close_timeout(&mut ws).await;
                    return Ok(());
                }
                res = tokio::time::timeout(rem, ws.next()) => {
                    res.map_err(|_| "账户 WS 登录确认超时".to_string())?
                }
            };
            match frame {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                        match v["type"].as_str().unwrap_or("") {
                            "loggedIn" => break,
                            "error" => {
                                let msg = v["msg"]
                                    .as_str()
                                    .or_else(|| v["message"].as_str())
                                    .unwrap_or(&text);
                                super::sign::sync_clock_from_error_msg(msg);
                                return Err(format!("账户 WS 登录失败：{msg}"));
                            }
                            _ => {}
                        }
                    }
                }
                Some(Ok(Message::Ping(p))) => {
                    let _ = crate::net::ws::ws_send_timeout(&mut ws, Message::Pong(p)).await;
                }
                Some(Err(e)) => return Err(format!("账户 WS 登录读取失败：{e}")),
                None => return Err("账户 WS 登录前连接已关闭".to_string()),
                _ => {}
            }
        }

        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_connect(Instant::now());
        }
        // Baseline REST poll on connect / reconnect (bypasses post-fill grace).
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
        for sub in Self::private_subscriptions() {
            crate::net::ws::ws_send_timeout(&mut ws, Message::Text(sub.into()))
                .await
                .map_err(|e| format!("账户 WS 订阅失败：{e}"))?;
        }
        if attempt == 0 {
            self.log("info", format!("[私有 WS] {} 已连接", self.account_tag()));
        } else {
            self.log(
                "info",
                format!(
                    "[私有 WS] {} [已恢复] 重连成功（第 {attempt} 次），已同步持仓与挂单",
                    self.account_tag()
                ),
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
                            self.on_ws_text(&text);
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            self.note_ws_frame();
                            if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Pong(payload)).await {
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
                _ = ping_tick.tick() => {
                    if let Err(e) = crate::net::ws::ws_send_timeout(
                        &mut ws,
                        Message::Text(r#"{"op":"ping"}"#.to_string().into()),
                    )
                    .await
                    {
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
                        crate::net::ws::ws_close_timeout(&mut ws).await;
                        return Err("账户 WS 50 秒无帧，主动重连".to_string());
                    }
                }
                _ = self.stop.notified() => {
                    crate::net::ws::ws_close_timeout(&mut ws).await;
                    return Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                crate::net::ws::ws_close_timeout(&mut ws).await;
                return Ok(());
            }
        }
    }

    fn on_ws_text(&self, text: &str) {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return;
        };
        let msg_type = v["type"].as_str().unwrap_or("");
        match msg_type {
            "pong" | "subscribed" | "unsubscribed" | "loggedIn" => {
                self.note_ws_frame();
                return;
            }
            "error" => {
                self.log(
                    "error",
                    format!(
                        "[私有 WS] {} 报错：{}",
                        self.account_tag(),
                        v["msg"]
                            .as_str()
                            .or_else(|| v["message"].as_str())
                            .unwrap_or(text)
                    ),
                );
                return;
            }
            "update" | "snapshot" | "partial" => {}
            _ => return,
        }
        let is_snapshot = matches!(msg_type, "snapshot" | "partial");
        let channel = v["channel"].as_str().unwrap_or("");
        let data = &v["data"];
        let recv = Instant::now();
        match channel {
            "balancePerps" => self.on_balance_frame(data, recv),
            "positionsPerps" => self.on_positions_frame(data, is_snapshot, recv),
            "ordersPerps" => self.on_orders_frame(data),
            "fillsPerps" => self.on_fills_frame(data),
            _ => {}
        }
    }

    fn on_balance_frame(&self, data: &Value, recv: Instant) {
        let bal_obj = data.as_array().and_then(|a| a.first()).unwrap_or(data);
        let Ok((equity, available, pnl)) = parse_balance(bal_obj) else {
            return;
        };
        self.note_ws_frame();
        {
            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            snap.equity_usd = equity;
            snap.available_usd = available;
            snap.pnl_usd = pnl;
        }
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.orders.note_snapshot(&self.account_id, recv);
        self.publish_live("ws");
        self.maybe_log_first_frame(recv);
    }

    fn on_positions_frame(&self, data: &Value, is_snapshot: bool, recv: Instant) {
        let Some(arr) = data.as_array() else {
            return;
        };
        self.note_ws_frame();
        {
            let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            snap.positions = if is_snapshot {
                replace_ws_positions(arr)
            } else {
                merge_ws_positions(&snap.positions, arr)
            };
        }
        *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.orders.note_snapshot(&self.account_id, recv);
        self.publish_live("ws");
        self.maybe_log_first_frame(recv);
    }

    fn on_orders_frame(&self, data: &Value) {
        let Some(arr) = data.as_array() else {
            return;
        };
        self.note_ws_frame();
        for item in arr {
            let mut info = self.parse_order_object(item);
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

    fn on_fills_frame(&self, data: &Value) {
        let Some(arr) = data.as_array() else {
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
                match by_cloid
                    .iter_mut()
                    .find(|(c, _)| *c == fill.client_order_id)
                {
                    Some((_, v)) => v.push(fill),
                    None => by_cloid.push((fill.client_order_id.clone(), vec![fill])),
                }
            }
        }
        for (cloid, v) in by_cloid {
            self.orders.append_fills(&cloid, v);
        }
    }

    fn maybe_log_first_frame(&self, recv: Instant) {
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

    fn note_ws_frame(&self) {
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        let was_degraded = st.degraded;
        st.on_frame(Instant::now());
        if was_degraded {
            st.degraded = false;
            drop(st);
            self.publish_live("ws");
            self.log(
                "info",
                format!("[私有 WS] {} 数据已恢复", self.account_tag()),
            );
        }
    }
}

impl AccountWsLifecycle for OndoPerpsAdapter {
    fn ws_state_lock(&self) -> &std::sync::Mutex<crate::venues::common::AccountWsState> {
        &self.ws_state
    }
    fn live_map_ref(
        &self,
    ) -> &std::sync::RwLock<std::collections::HashMap<String, crate::core::types::AccountLive>> {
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
    fn parses_ws_fill_event() {
        let f = serde_json::json!({
            "id": "fill_001",
            "orderId": "197ec08e001658690721be129e7fa595",
            "clientOrderId": "cloid-123",
            "market": "AAPL-USD.P",
            "price": "227.50",
            "size": "5.00",
            "side": "buy",
            "fee": "0.57",
            "time": "2026-12-10T12:30:00Z"
        });
        let trade = parse_ws_fill(&f, "ondoperps", "acc1", &|_| None).expect("fill");
        assert_eq!(trade.trade_id, "fill_001");
        assert_eq!(trade.order_id, "197ec08e001658690721be129e7fa595");
        assert_eq!(trade.client_order_id, "cloid-123");
        assert_eq!(trade.symbol, "AAPL-USD.P");
        assert_eq!(trade.side, "buy");
        assert_eq!(trade.price, 227.5);
        assert_eq!(trade.quantity, 5.0);
        assert_eq!(trade.fee, Some(0.57));
        assert_eq!(trade.fee_currency.as_deref(), Some("USD"));
    }

    #[test]
    fn merges_incremental_positions_without_wiping_untouched_symbols() {
        let initial = vec![
            LivePosition {
                symbol: "AAPL-USD.P".into(),
                side: "long".into(),
                qty: 10.0,
                entry_price: 220.0,
                mark_price: 225.0,
                unrealized_pnl: 50.0,
            },
            LivePosition {
                symbol: "NVDA-USD.P".into(),
                side: "short".into(),
                qty: 5.0,
                entry_price: 130.0,
                mark_price: 128.0,
                unrealized_pnl: 10.0,
            },
        ];
        // Update NVDA to 0 (closed) and add BTC; AAPL is omitted (incremental) and must survive.
        let delta = vec![
            serde_json::json!({
                "market": "NVDA-USD.P",
                "direction": "short",
                "netQuantity": "0",
                "averageEntryPrice": "130.0",
                "markPrice": "128.0",
                "unrealizedPnl": "0"
            }),
            serde_json::json!({
                "market": "BTC-USD.P",
                "direction": "long",
                "netQuantity": "0.5",
                "averageEntryPrice": "95000.0",
                "markPrice": "96000.0",
                "unrealizedPnl": "500.0"
            }),
        ];
        let merged = merge_ws_positions(&initial, &delta);
        assert_eq!(merged.len(), 2);
        assert!(merged.iter().any(|p| p.symbol == "AAPL-USD.P" && p.qty == 10.0));
        assert!(merged.iter().any(|p| p.symbol == "BTC-USD.P" && p.qty == 0.5));
        assert!(!merged.iter().any(|p| p.symbol == "NVDA-USD.P"));
    }

    proptest::proptest! {
        /// P0-12 invariant: `"snapshot"` replacement (`replace_ws_positions`) drops
        /// omitted closed positions completely (no phantom positions), while
        /// `"update"` (`merge_ws_positions`) preserves untouched symbols.
        #[test]
        fn prop_ondo_ws_snapshot_replaces_and_update_merges(
            keep_qty in 0.1f64..100.0,
            drop_qty in 0.1f64..100.0,
        ) {
            let existing = vec![
                LivePosition {
                    symbol: "AAPL-USD.P".into(),
                    side: "long".into(),
                    qty: drop_qty,
                    entry_price: 200.0,
                    mark_price: 201.0,
                    unrealized_pnl: 1.0,
                },
                LivePosition {
                    symbol: "NVDA-USD.P".into(),
                    side: "short".into(),
                    qty: keep_qty,
                    entry_price: 130.0,
                    mark_price: 129.0,
                    unrealized_pnl: 1.0,
                },
            ];
            let snap_rows = vec![serde_json::json!({
                "market": "NVDA-USD.P",
                "direction": "short",
                "netQuantity": format!("-{keep_qty}"),
                "averageEntryPrice": "130.0",
                "markPrice": "129.0",
                "unrealizedPnl": "1.0"
            })];
            let replaced = replace_ws_positions(&snap_rows);
            proptest::prop_assert_eq!(replaced.len(), 1);
            proptest::prop_assert_eq!(replaced[0].symbol.as_str(), "NVDA-USD.P");

            let merged = merge_ws_positions(&existing, &snap_rows);
            proptest::prop_assert_eq!(merged.len(), 2);
            proptest::prop_assert!(merged.iter().any(|p| p.symbol == "AAPL-USD.P"));
        }
    }
}
