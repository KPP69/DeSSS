//! AsterDEX V3 User Data Stream (Phase 2):
//! - `POST /fapi/v3/listenKey` → `wss://fstream.asterdex.com/ws/<listenKey>`
//! - Keepalive `PUT /fapi/v3/listenKey` every 45 minutes (< 60m expiry)
//! - Graceful rotation every 23 hours (< 24h forced server disconnect)
//! - `DELETE /fapi/v3/listenKey` best-effort on stop
//! - Orders remain REST `/fapi/v3/order` (verified: AsterDEX V3 has no WS order API).
//! - Events ordered monotonically by `E`; fills deduplicated via N4 (`note_applied_fill`).

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use super::AsterdexAdapter;
use crate::bus::AppEvent;
use crate::core::types::{LivePosition, OrderInfo, OrderStatus};
use crate::core::util::f64_from;
use crate::net::ws::connect_ws;

pub const ASTER_WS_BASE: &str = "wss://fstream.asterdex.com/ws";
pub const DEGRADED_AFTER: Duration = Duration::from_secs(45);
pub const SILENCE_DISCONNECT: Duration = Duration::from_secs(90);

const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
const PING_INTERVAL: Duration = Duration::from_secs(25);
const HEALTH_TICK: Duration = Duration::from_secs(1);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(45 * 60);
const ROTATE_INTERVAL: Duration = Duration::from_secs(23 * 60 * 60);

impl AsterdexAdapter {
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
                self.log("warn", format!("AsterDEX 私有 WS 断开（{e}），{backoff:?} 后重连"));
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
        let listen_key = self
            .create_listen_key_v3()
            .await
            .map_err(|e| format!("申请 listenKey 失败：{e}"))?;
        let url = format!("{ASTER_WS_BASE}/{listen_key}");
        let (mut ws, _) = connect_ws(&url, Duration::from_secs(10), &self.bus)
            .await
            .map_err(|e| format!("连接失败：{e}"))?;

        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_connect(Instant::now());
        }

        // Initial REST snapshot so positions/equity start aligned before incremental events.
        self.poll_account().await;

        {
            let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            st.on_frame(Instant::now());
        }

        if attempt == 0 {
            self.log(
                "info",
                format!("账户 {} AsterDEX 私有 WS 已连接", self.account_id),
            );
        } else {
            self.log(
                "info",
                format!("账户 {} AsterDEX 私有 WS 已重连（第 {attempt} 次）", self.account_id),
            );
        }

        let mut health_tick = tokio::time::interval(HEALTH_TICK);
        health_tick.tick().await;
        let mut ping_tick = tokio::time::interval(PING_INTERVAL);
        ping_tick.tick().await;
        let mut keepalive_tick = tokio::time::interval(KEEPALIVE_INTERVAL);
        keepalive_tick.tick().await;
        let rotate_deadline = tokio::time::sleep(ROTATE_INTERVAL);
        tokio::pin!(rotate_deadline);

        let mut last_event_e = 0i64;

        let result = loop {
            tokio::select! {
                msg = ws.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            self.note_ws_frame();
                            if self.on_ws_text(&text, &mut last_event_e) {
                                let _ = ws.close(None).await;
                                break Err("listenKey 已过期，重新申请并重连".to_string());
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
                        Some(Err(e)) => break Err(format!("读取失败：{e}")),
                        None => break Err("连接已关闭".to_string()),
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
                        break Err("私有 WS 90 秒无帧，主动重连".to_string());
                    }
                }
                _ = ping_tick.tick() => {
                    if let Err(e) = ws.send(Message::Ping(Vec::new().into())).await {
                        break Err(format!("Ping 发送失败：{e}"));
                    }
                }
                _ = keepalive_tick.tick() => {
                    if let Err(e) = self.keepalive_listen_key_v3().await {
                        self.log("warn", format!("AsterDEX listenKey 续期失败：{e}"));
                    }
                }
                _ = &mut rotate_deadline => {
                    self.log("info", "AsterDEX 私有 WS 已运行 23 小时，主动轮换连接".to_string());
                    let _ = ws.close(None).await;
                    break Ok(());
                }
                _ = self.stop.notified() => {
                    let _ = ws.close(None).await;
                    let _ = self.delete_listen_key_v3().await;
                    break Ok(());
                }
            }
            if !self.running.load(Ordering::SeqCst) {
                let _ = ws.close(None).await;
                let _ = self.delete_listen_key_v3().await;
                break Ok(());
            }
        };
        result
    }

    fn note_ws_frame(&self) {
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        st.on_frame(Instant::now());
    }

    /// Returns `true` if `listenKeyExpired` was received.
    pub(crate) fn on_ws_text(&self, text: &str, last_event_e: &mut i64) -> bool {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return false;
        };
        let ev = v["e"].as_str().unwrap_or("");
        let event_e = v["E"].as_i64().unwrap_or(0);
        match ev {
            "listenKeyExpired" => true,
            "ACCOUNT_UPDATE" => {
                if event_e > 0 && event_e < *last_event_e {
                    return false;
                }
                if event_e > 0 {
                    *last_event_e = event_e;
                }
                self.on_account_update(&v["a"]);
                false
            }
            "ORDER_TRADE_UPDATE" => {
                self.on_order_trade_update(&v["o"], event_e);
                false
            }
            _ => false,
        }
    }

    fn on_account_update(&self, a: &Value) {
        let now = Instant::now();
        let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner()).clone();

        // Update positions from `a.P`.
        if let Some(pos_arr) = a["P"].as_array() {
            for p in pos_arr {
                let symbol = p["s"].as_str().unwrap_or("").to_string();
                if symbol.is_empty() {
                    continue;
                }
                let amt = f64_from(&p["pa"]);
                let entry = f64_from(&p["ep"]);
                let upnl = f64_from(&p["up"]);
                snap.positions.retain(|existing| existing.symbol != symbol);
                if amt.abs() > 1e-12 {
                    let side = if amt < 0.0 { "short" } else { "long" }.to_string();
                    let mark = if entry > 0.0 {
                        if amt < 0.0 {
                            (entry - upnl / amt.abs()).max(0.0)
                        } else {
                            (entry + upnl / amt.abs()).max(0.0)
                        }
                    } else {
                        entry
                    };
                    snap.positions.push(LivePosition {
                        symbol,
                        side,
                        qty: amt.abs(),
                        entry_price: entry,
                        mark_price: mark,
                        unrealized_pnl: upnl,
                    });
                }
            }
            snap.pnl_usd = snap.positions.iter().map(|p| p.unrealized_pnl).sum();
        }

        // `a.B` is a delta of changed assets only (e.g. may contain only BNB fee).
        // Update equity only when the primary USD settlement asset is present.
        if let Some(bal_arr) = a["B"].as_array() {
            let is_usd_asset = |asset: &str| {
                matches!(asset, "USDT" | "USDC" | "USDF" | "BUSD" | "USD")
            };
            let mut matched_wb: Option<(String, f64)> = None;
            for b in bal_arr {
                let Some(asset) = b["a"].as_str() else {
                    continue;
                };
                if !is_usd_asset(asset) {
                    continue;
                }
                if !snap.currency.is_empty() && snap.currency != asset {
                    continue;
                }
                let wb = f64_from(&b["wb"]);
                if wb >= 0.0 {
                    matched_wb = Some((asset.to_string(), wb));
                    break;
                }
            }
            if let Some((asset, wb)) = matched_wb {
                if snap.currency.is_empty() {
                    snap.currency = asset;
                }
                snap.equity_usd = wb + snap.pnl_usd;
            }
        }

        *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = snap;
        self.orders.note_snapshot(&self.account_id, now);
        self.publish_live_with_source("ws");
    }

    fn on_order_trade_update(&self, o: &Value, event_e: i64) {
        let symbol = o["s"].as_str().unwrap_or("").to_string();
        if symbol.is_empty() {
            return;
        }
        let oid = crate::venues::common::id_str(&o["i"]);
        let cloid = o["c"].as_str().unwrap_or("").to_string();
        let qty = f64_from(&o["q"]);
        let filled = f64_from(&o["z"]);
        let remaining = (qty - filled).max(0.0);
        let status = match o["X"].as_str().unwrap_or("") {
            "NEW" => OrderStatus::Open,
            "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
            "FILLED" => OrderStatus::Filled,
            "CANCELED" | "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Canceled,
            "REJECTED" => OrderStatus::Rejected,
            _ => OrderStatus::Unresolved,
        };
        let side = match o["S"].as_str().unwrap_or("") {
            "SELL" => "sell",
            _ => "buy",
        };
        let px = f64_from(&o["p"]);
        let avg = f64_from(&o["ap"]);
        let ts = if event_e > 0 {
            event_e
        } else {
            crate::core::util::now_ms()
        };
        let info = OrderInfo {
            order_id: oid.clone(),
            client_order_id: if cloid.is_empty() { oid.clone() } else { cloid },
            exchange_id: self.id.clone(),
            account_id: self.account_id.clone(),
            symbol: symbol.clone(),
            side: side.to_string(),
            order_type: o["f"].as_str().unwrap_or("limit").to_ascii_lowercase(),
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

        // Apply incremental fill immediately on execution type == TRADE (N4 dedup).
        if o["x"].as_str() == Some("TRADE") {
            let last_qty = f64_from(&o["l"]);
            let last_px = f64_from(&o["L"]);
            let trade_ts = o["T"].as_i64().unwrap_or(ts);
            let oid_num = oid.parse::<u64>().unwrap_or(0);
            if last_qty > 0.0 && last_px > 0.0 {
                let now = Instant::now();
                let fresh = self
                    .orders
                    .note_applied_fill(&self.account_id, oid_num, last_qty, trade_ts);
                if fresh && self.orders.fill_fresh(&self.account_id, now) {
                    if let Some(live) =
                        self.sync
                            .apply_fill(&self.account_id, &symbol, side, last_qty, last_px)
                    {
                        self.bus.publish(AppEvent::AccountLive(live));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};
    use crate::bus::EventBus;
    use crate::store::orders::OrderStore;
    use crate::market::reconcile::ReconcileState;
    use crate::market::sync::SyncManager;

    #[test]
    fn stress_10000_asterdex_account_ws_delta_and_order_frames() {
        let bus = EventBus::new(64);
        let live = Arc::new(RwLock::new(HashMap::new()));
        let orders = Arc::new(OrderStore::new());
        let reconcile = Arc::new(ReconcileState::new());
        let sync = Arc::new(SyncManager::new());
        let adapter = AsterdexAdapter::new_agent(
            "asterdex",
            "acc-stress".into(),
            "0x0000000000000000000000000000000000000001".into(),
            "0x0000000000000000000000000000000000000002".into(),
            [1u8; 32],
            bus,
            live,
            orders,
            reconcile,
            sync,
        );
        {
            let mut snap = adapter.snapshot.lock().unwrap();
            snap.currency = "USDT".into();
            snap.equity_usd = 10_000.0;
        }

        let mut last_e = 1_000i64;
        for i in 0..10_000i64 {
            match i % 5 {
                0 => {
                    // Non-USD fee delta (BNB only) MUST NOT overwrite USDT equity_usd
                    let frame = serde_json::json!({
                        "e": "ACCOUNT_UPDATE",
                        "E": 2_000 + i,
                        "a": {
                            "B": [{"a": "BNB", "wb": "0.15"}],
                            "P": []
                        }
                    });
                    assert!(!adapter.on_ws_text(&frame.to_string(), &mut last_e));
                    let snap = adapter.snapshot.lock().unwrap().clone();
                    assert_eq!(snap.currency, "USDT");
                    assert!(snap.equity_usd >= 9_000.0, "BNB fee delta corrupted equity: {}", snap.equity_usd);
                }
                1 => {
                    // Out-of-order ACCOUNT_UPDATE (E < last_e) MUST be ignored
                    let prev_eq = adapter.snapshot.lock().unwrap().equity_usd;
                    let frame = serde_json::json!({
                        "e": "ACCOUNT_UPDATE",
                        "E": last_e - 10,
                        "a": {
                            "B": [{"a": "USDT", "wb": "1.0"}],
                            "P": []
                        }
                    });
                    assert!(!adapter.on_ws_text(&frame.to_string(), &mut last_e));
                    assert!((adapter.snapshot.lock().unwrap().equity_usd - prev_eq).abs() < 1e-9);
                }
                2 => {
                    // Valid USDT + position update (long/short flip & close)
                    let pa = match i % 3 {
                        0 => "0.5",
                        1 => "-0.25",
                        _ => "0",
                    };
                    let frame = serde_json::json!({
                        "e": "ACCOUNT_UPDATE",
                        "E": 2_000 + i,
                        "a": {
                            "B": [{"a": "USDT", "wb": "10000.0"}],
                            "P": [{"s": "BTCUSDT", "pa": pa, "ep": "50000.0", "up": "12.5"}]
                        }
                    });
                    assert!(!adapter.on_ws_text(&frame.to_string(), &mut last_e));
                    let snap = adapter.snapshot.lock().unwrap().clone();
                    assert!(snap.equity_usd.is_finite() && snap.equity_usd >= 9_900.0);
                }
                3 => {
                    // ORDER_TRADE_UPDATE including duplicate TRADE fill (N4 dedup)
                    let frame = serde_json::json!({
                        "e": "ORDER_TRADE_UPDATE",
                        "E": 2_000 + i,
                        "o": {
                            "s": "BTCUSDT",
                            "c": format!("cloid-{i}"),
                            "S": if i % 2 == 0 { "BUY" } else { "SELL" },
                            "f": "IOC",
                            "q": "0.1",
                            "p": "50000",
                            "ap": "50001",
                            "x": "TRADE",
                            "X": "FILLED",
                            "i": 1000 + (i % 50),
                            "l": "0.1",
                            "L": "50001",
                            "z": "0.1",
                            "T": 1796324400000i64
                        }
                    });
                    assert!(!adapter.on_ws_text(&frame.to_string(), &mut last_e));
                }
                _ => {
                    // listenKeyExpired must return true; malformed JSON must return false without panic
                    assert!(adapter.on_ws_text(r#"{"e":"listenKeyExpired","E":9999999}"#, &mut last_e));
                    assert!(!adapter.on_ws_text("{malformed", &mut last_e));
                }
            }
        }
    }
}
