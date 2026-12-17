//! Lighter & RH Lighter private account WebSocket
//! (`wss://mainnet.zklighter.elliot.ai/stream` & `wss://api.rh.lighter.xyz/stream`):
//! - Subscribes to `user_stats/{account_index}`, `account_all_positions/{account_index}`,
//!   plus authenticated `account_all_orders/{account_index}` and `account_all_trades/{account_index}`
//!   using a pure-Rust signed auth token.
//! - Also multiplexes outbound `jsonapi/sendtx` RPC frames over the same socket
//!   via `WsRpcHub`.
//! - Keepalive: responds to `{"type":"ping"}` with `{"type":"pong"}`, sends WS
//!   protocol `Message::Ping` every 20s (does NOT count against Lighter's rate
//!   limit), rotates proactively every 6h to renew the 7h auth token, and
//!   reconnects immediately on `{"type":"shutdown"}`.
//! - Unified REST reconciliation runs every 20s while healthy and switches to
//!   1.05s takeover when degraded/disconnected (30s degraded / 50s disconnect).

use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::LighterAdapter;
use crate::core::types::{LivePosition, Order, TradeInfo};
use crate::core::util::{f64_from, now_ms};
use crate::venues::common::{
    id_str, run_private_ws_loop, to_ms, PrivateWsHandler, WsRpcHub,
};

const HEALTH_TICK: Duration = Duration::from_secs(1);
/// WS protocol Ping every 20s (does not consume Lighter app rate limit).
const PING_INTERVAL: Duration = Duration::from_secs(20);
/// Proactively reconnect every 6h to renew the 7h auth token seamlessly.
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
        let liq_px = crate::core::market::opt_f64(&p["liquidation_price"]).filter(|v| *v > 0.0);
        let imf_bps = crate::core::market::opt_f64(&p["initial_margin_fraction"]).filter(|v| *v > 0.0);
        let margin_used = crate::core::market::opt_f64(&p["allocated_margin"])
            .filter(|v| *v > 0.0)
            .or_else(|| imf_bps.map(|imf| (qty * mark) * imf / 10_000.0));
        let is_isolated = p["margin_mode"].as_i64().map(|m| m == 1);
        let leverage = crate::core::market::opt_f64(&p["leverage"])
            .filter(|v| *v > 0.0)
            .or_else(|| imf_bps.map(|imf| 10_000.0 / imf));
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
            liquidation_price: liq_px,
            margin_used,
            is_isolated,
            leverage,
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
        let liq_px = crate::core::market::opt_f64(&p["liquidation_price"]).filter(|v| *v > 0.0);
        let imf_bps = crate::core::market::opt_f64(&p["initial_margin_fraction"]).filter(|v| *v > 0.0);
        let margin_used = crate::core::market::opt_f64(&p["allocated_margin"])
            .filter(|v| *v > 0.0)
            .or_else(|| imf_bps.map(|imf| (qty * mark) * imf / 10_000.0));
        let is_isolated = p["margin_mode"].as_i64().map(|m| m == 1);
        let leverage = crate::core::market::opt_f64(&p["leverage"])
            .filter(|v| *v > 0.0)
            .or_else(|| imf_bps.map(|imf| 10_000.0 / imf));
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
            liquidation_price: liq_px,
            margin_used,
            is_isolated,
            leverage,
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
        run_private_ws_loop(self).await;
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
                        "error",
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
                    "debug",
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
                    // Lighter WS carries its 48-bit decimal `client_order_index`, not
                    // DeUn's 128-bit `0x...` `client_order_id`. Correlate via
                    // `client_index_to_cloid` first (works even before `order_id` is
                    // known, waking `notifier_for(&cloid)` in 0ms), then fall back to
                    // `order_id` lookup.
                    let cidx = item.get("client_order_index").and_then(|v| {
                        v.as_i64()
                            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
                    });
                    if let Some(cloid) = cidx.and_then(|idx| self.cloid_for_client_index(idx)) {
                        info.client_order_id = cloid.clone();
                        if let Some(tracked) = self.orders.get(&cloid) {
                            info.origin = tracked.origin;
                        }
                    } else if let Some(tracked) = (!info.order_id.is_empty())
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

#[async_trait::async_trait]
impl PrivateWsHandler for LighterAdapter {
    fn ws_url(&self) -> &str {
        self.network.ws_url()
    }
    fn running_flag(&self) -> &AtomicBool {
        &self.running
    }
    fn stop_notify(&self) -> &tokio::sync::Notify {
        &self.stop
    }
    fn ws_bus(&self) -> &crate::bus::EventBus {
        &self.bus
    }
    fn ws_venue_label(&self) -> &'static str {
        "Lighter"
    }
    fn ws_rpc_hub(&self) -> Option<&WsRpcHub> {
        Some(&self.ws_rpc)
    }
    fn rest_takeover_label(&self) -> &'static str {
        "1.05s"
    }
    fn ping_interval(&self) -> Duration {
        PING_INTERVAL
    }
    fn health_tick_interval(&self) -> Duration {
        HEALTH_TICK
    }
    fn auth_refresh_interval(&self) -> Option<Duration> {
        Some(AUTH_REFRESH_LIFETIME)
    }
    async fn baseline_sync(&self, attempt: u32) {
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
    }
    async fn build_subscriptions(&self) -> Vec<String> {
        self.ws_subscriptions().await
    }
    fn on_ws_text_frame(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        self.on_ws_text(text)
    }
    fn on_ws_control_frame(&self) {
        self.note_ws_frame();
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
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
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

    #[tokio::test]
    async fn baseline_on_orders_frame_client_order_index_correlates_cloid_and_wakes_notifier() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::core::types::{OrderInfo, OrderStatus};
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::lighter::sign::{cloid_to_client_order_index, LighterSigner};
        use crate::venues::lighter::{LighterAdapter, LighterNetwork};

        let bus = EventBus::new(16);
        let live = Arc::new(RwLock::new(HashMap::new()));
        let orders = Arc::new(OrderStore::new());
        let reconcile = Arc::new(ReconcileState::new());
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 4, 10, sk.to_string()).expect("signer"));
        let adapter = LighterAdapter::new(
            "lighter",
            LighterNetwork::Mainnet,
            10,
            4,
            signer,
            "acc-lighter-1".into(),
            bus,
            live,
            orders.clone(),
            reconcile,
        );

        let cloid = "0x00112233445566778899aabbccddeeff".to_string();
        let cidx = cloid_to_client_order_index(&cloid).expect("client_order_index");
        adapter.remember_client_index(cidx, &cloid);
        orders.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.clone(),
            exchange_id: "lighter".into(),
            account_id: "acc-lighter-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status: OrderStatus::Submitted,
            price: Some(60000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "strategy:s1".into(),
            created_at: 1,
            updated_at: 1,
            reduce_only: false,
            is_position_tpsl: false,
        });

        let notify = orders.notifier_for(&cloid);
        let mut fut = Box::pin(notify.notified());
        fut.as_mut().enable();

        let frame = serde_json::json!({
            "type": "update/account_all_orders",
            "orders": {
                "1": [{
                    "order_index": 999888,
                    "client_order_index": cidx,
                    "market_index": 1,
                    "market_symbol": "BTC",
                    "is_ask": false,
                    "type": "limit",
                    "time_in_force": "immediate-or-cancel",
                    "status": "filled",
                    "price": "60000",
                    "initial_base_amount": "0.1",
                    "filled_base_amount": "0.1",
                    "remaining_base_amount": "0",
                    "filled_quote_amount": "6000",
                    "timestamp": 1700000000
                }]
            }
        });
        adapter.on_orders_frame(&frame, false);

        let t0 = Instant::now();
        let woke = tokio::time::timeout(Duration::from_millis(20), fut).await.is_ok();
        let wake_ms = t0.elapsed().as_millis();
        let stored = orders.get(&cloid).expect("stored order");
        assert!(
            woke && wake_ms < 20 && stored.status == OrderStatus::Filled && stored.origin == "strategy:s1",
            "woke={woke}, wake_ms={wake_ms}, status={:?}, filled={}, origin={}",
            stored.status,
            stored.filled_quantity,
            stored.origin
        );

        // Also verify string-encoded client_order_index and bounded 512 map cap.
        let cloid2 = "0xffeeddccbbaa99887766554433221100".to_string();
        let cidx2 = cloid_to_client_order_index(&cloid2).expect("cidx2");
        adapter.remember_client_index(cidx2, &cloid2);
        orders.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: cloid2.clone(),
            exchange_id: "lighter".into(),
            account_id: "acc-lighter-1".into(),
            symbol: "BTC".into(),
            side: "sell".into(),
            order_type: "limit".into(),
            status: OrderStatus::Open,
            price: Some(61000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 2,
            updated_at: 2,
            reduce_only: false,
            is_position_tpsl: false,
        });
        let notify2 = orders.notifier_for(&cloid2);
        let mut fut2 = Box::pin(notify2.notified());
        fut2.as_mut().enable();
        let cancel_frame = serde_json::json!({
            "type": "update/account_all_orders",
            "orders": {
                "1": [{
                    "order_index": 999889,
                    "client_order_index": cidx2.to_string(),
                    "market_index": 1,
                    "market_symbol": "BTC",
                    "is_ask": true,
                    "type": "limit",
                    "time_in_force": "good-till-time",
                    "status": "canceled",
                    "price": "61000",
                    "initial_base_amount": "0.1",
                    "filled_base_amount": "0",
                    "remaining_base_amount": "0",
                    "filled_quote_amount": "0",
                    "timestamp": 1700000001
                }]
            }
        });
        adapter.on_orders_frame(&cancel_frame, false);
        assert!(tokio::time::timeout(Duration::from_millis(20), fut2).await.is_ok());
        let stored2 = orders.get(&cloid2).expect("stored2");
        assert_eq!(stored2.status, OrderStatus::Canceled);
        assert_eq!(stored2.origin, "manual");

        for i in 0..600i64 {
            adapter.remember_client_index(10_000 + i, &format!("0x{i:032x}"));
        }
        assert!(adapter.client_index_to_cloid.lock().unwrap().len() <= 512);
    }
}
