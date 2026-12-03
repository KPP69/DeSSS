//! Arcus account reads (PR-1.3 commit 2): REST polling only, no
//! market WS is opened for an account. Moved verbatim from
//! `adapters/arcus.rs`.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;

use super::order::map_order_error;
use super::{ArcusAdapter, Snapshot, ARCUS_REST_URL};
use crate::bus::AppEvent;
use crate::core::error::{VenueError, VenueResult};
use crate::core::types::{
    AccountLive, LivePosition, Order, OrderInfo, OrderRequest, TradeInfo,
};
use crate::core::util::{RwLockExt, {f64_from, now_ms}};
use crate::venues::ExchangeAdapter;

const POLL_INTERVAL: Duration = Duration::from_secs(10);

/// Side of one position: the `side` literal when it parses
/// (case-insensitive `LONG` / `SHORT`), else the sign of `size`.
fn parse_side(side: &Value, size: f64) -> &'static str {
    match side.as_str().map(|s| s.to_ascii_lowercase()) {
        Some(s) if s == "long" => "long",
        Some(s) if s == "short" => "short",
        _ => {
            if size >= 0.0 {
                "long"
            } else {
                "short"
            }
        }
    }
}

/// Parse one `Position` object (shared by `/v1/account`,
/// `/v1/positions` and the WS `positions` snapshot).
fn parse_position(p: &Value) -> Option<LivePosition> {
    let size = f64_from(&p["size"]);
    if size == 0.0 {
        return None;
    }
    Some(LivePosition {
        symbol: p["marketDisplayName"].as_str().unwrap_or("").to_string(),
        side: parse_side(&p["side"], size).to_string(),
        qty: size.abs(),
        entry_price: f64_from(&p["averageEntryPrice"]),
        mark_price: f64_from(&p["markPx"]),
        unrealized_pnl: f64_from(&p["unrealizedPnl"]),
    })
}

/// Parse a `/v1/account` payload into
/// (equity, available, pnl, positions). PnL is derived: there is no
/// total-PnL field on the endpoint.
fn parse_account(v: &Value) -> Result<(f64, f64, f64, Vec<LivePosition>), String> {
    if v.get("equity").is_none() {
        return Err("账户数据格式异常（缺少 equity）".to_string());
    }
    let equity = f64_from(&v["equity"]);
    let available = f64_from(&v["freeCollateral"]);
    let pnl = equity - f64_from(&v["netDeposits"]);
    let mut positions = Vec::new();
    if let Some(map) = v["positions"].as_object() {
        for p in map.values() {
            if let Some(pos) = parse_position(p) {
                positions.push(pos);
            }
        }
    }
    Ok((equity, available, pnl, positions))
}

impl ArcusAdapter {
    /// Latency is always one measured round-trip: the last REST request
    /// time. Frame staleness and wall-clock subtraction are never used —
    /// a stale frame timestamp is what made latency run away to 1.5M ms.
    fn latency_ms(&self) -> Option<u64> {
        self.last_rest_rtt
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .map(|r| r.as_millis() as u64)
    }
    pub(crate) fn log(&self, level: &str, message: String) {
        self.bus.log(level, self.name(), message);
    }
    pub(crate) fn touch_live_ts(&self) {
        let mut map = self.live.write_ok();
        if let Some(entry) = map.get_mut(&self.account_id) {
            entry.ts = now_ms();
            entry.degraded = false;
        }
    }

    pub(crate) fn publish_live(&self) {
        self.publish_live_with_source("rest");
    }

    pub(crate) fn publish_live_with_source(&self, source: &str) {
        let snap = self
            .snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let (status, error) = if source == "ws" {
            ("connected".to_string(), None)
        } else {
            (
                crate::core::util::live_status(
                    self.rest_ok.load(Ordering::SeqCst),
                    self.last_error
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .is_some(),
                )
                .to_string(),
                self.last_error
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone(),
            )
        };
        let live = AccountLive {
            account_id: self.account_id.clone(),
            adapter_id: self.id.clone(),
            wallet_key: None,
            status,
            latency_ms: self.latency_ms(),
            equity_usd: snap.equity_usd,
            available_usd: Some(snap.available_usd),
            pnl_usd: Some(snap.pnl_usd),
            currency: "USDG".to_string(),
            positions: snap.positions,
            source: source.to_string(),
            degraded: self.ws_state.lock().unwrap_or_else(|e| e.into_inner()).degraded,
            error,
            ts: now_ms(),
        };
        self.live.write_ok().insert(self.account_id.clone(), live.clone());
        self.bus.publish(AppEvent::AccountLive(live));
    }
    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        self.rest_ok.store(ok, Ordering::SeqCst);
        if let Some(r) = rtt {
            *self.last_rest_rtt.lock().unwrap_or_else(|e| e.into_inner()) = Some(r);
        }
        self.publish_live();
    }
    /// One REST read of the account (no auth — address only).
    async fn fetch_account_state(&self) -> Result<Snapshot, String> {
        let url = format!(
            "{ARCUS_REST_URL}/v1/account?address={}&accountIndex=0",
            self.address
        );
        let resp = crate::net::send_read(|| self.http.get(&url))
            .await
            .map_err(|e| format!("Arcus 账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            let snippet: String = body.chars().take(200).collect();
            return Err(format!("Arcus 账户接口返回 HTTP {status}：{snippet}"));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("账户响应解析失败：{e}"))?;
        let (equity, available, pnl, positions) = parse_account(&v)?;
        Ok(Snapshot {
            equity_usd: equity,
            available_usd: available,
            pnl_usd: pnl,
            positions,
        })
    }
    pub(crate) async fn poll_account(&self) {
        // Post-fill grace (spec §3): a poll landing inside the window
        // would return a pre-fill snapshot and overwrite the fresh
        // local estimate — skip the round entirely.
        if self.reconcile.in_grace(&self.account_id) {
            return;
        }
        if self.check_cool().is_err() {
            return;
        }
        let started = Instant::now();
        let res = match tokio::time::timeout(Duration::from_secs(20), self.fetch_account_state()).await {
            Ok(r) => r,
            Err(_) => Err("Arcus 账户请求超时（20s）".to_string()),
        };
        match res {
            Ok(snap) => {
                let first_ok = !self.rest_ok.load(Ordering::SeqCst);
                let elapsed = started.elapsed();
                *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = snap;
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
                self.set_rest(true, Some(elapsed));
                if first_ok {
                    self.log(
                        "info",
                        format!("[REST] 账户 {} 首轮同步成功（{}ms）", self.account_id, elapsed.as_millis()),
                    );
                }
            }
            Err(e) => {
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(e.clone());
                self.log("error", format!("[REST] 账户轮询失败：{e}"));
                self.set_rest(false, None);
            }
        }
    }
    /// REST poll loop.
    async fn rest_loop(&self) {
        self.poll_account().await;
        let mut tick = tokio::time::interval(POLL_INTERVAL);
        tick.tick().await;
        while self.running.load(Ordering::SeqCst) {
            // Either the 10s tick or an out-of-cycle wake (position
            // reconciliation) triggers the next poll.
            let woken = tokio::select! {
                _ = tick.tick() => false,
                _ = self.wake.notified() => true,
            };
            if !self.running.load(Ordering::SeqCst) {
                break;
            }
            let ws_degraded = self.ws_state.lock().unwrap_or_else(|e| e.into_inner()).degraded;
            let due = self
                .last_poll
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .map(|t| t.elapsed() >= if ws_degraded { POLL_INTERVAL } else { Duration::from_secs(60) })
                .unwrap_or(true);
            if woken || due {
                self.poll_account().await;
                *self.last_poll.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
            }
        }
    }
}

impl ArcusAdapter {
    /// One signed Arcus request (place/cancel are POST): the
    /// canonical JSON is signed, the HTTP body is a separate JSON.
    /// `ts_ns` is the ONE timestamp — it must equal the `ct` in the
    /// canonical message and the `X-Timestamp` header. A 429 or 5xx
    /// records the 2-minute cool-down but is still returned, so the
    /// caller maps it. Transport failures are `Err(String)`.
    async fn signed_request(
        &self,
        method: reqwest::Method,
        path: &str,
        canonical_msg: &str,
        http_body: &str,
        ts_ns: i64,
    ) -> Result<(reqwest::StatusCode, String), String> {
        let signature = self.signer.sign_hex(canonical_msg.as_bytes());
        let url = format!("{ARCUS_REST_URL}{path}?address={}", self.address);
        let req = if method == reqwest::Method::POST {
            self.http.post(&url)
        } else {
            self.http.delete(&url)
        }
        .header("X-API-Key", self.signer.public_key_hex())
        .header("X-Timestamp", ts_ns.to_string())
        .header("X-Signature", signature)
        .header("Content-Type", "application/json")
        .body(http_body.to_string());
        let resp = crate::net::send_write(req)
            .await
            .map_err(|e| format!("Arcus {path} 请求失败：{}", crate::net::http_error(&e)))?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if status.as_u16() == 429 || status.is_server_error() {
            self.cool_down.note(Some(status.as_u16() as i64), 120);
            let msg = if status.as_u16() == 429 {
                "Arcus 触发限流（429），已冷却 2 分钟".to_string()
            } else {
                format!("Arcus 服务异常（HTTP {}），已冷却 2 分钟", status.as_u16())
            };
            self.log("error", msg);
        }
        Ok((status, body))
    }

    /// One signed POST order request: errors map to `VenueError`;
    /// transport / 5xx / unparseable body → UnknownOutcome.
    /// Also inspects HTTP 200 JSON responses for REJECTED / ERROR /
    /// MARGIN_CANCELED statuses.
    pub(crate) async fn signed_post(
        &self,
        path: &str,
        canonical_msg: &str,
        http_body: &str,
        ts_ns: i64,
    ) -> VenueResult<Value> {
        let ws_method = match path {
            "/v1/placeOrder" => Some("placeOrder"),
            "/v1/cancelOrder" => Some("cancelOrder"),
            "/v1/batchPlaceOrders" => Some("batchPlaceOrders"),
            _ => None,
        };
        if let Some(method) = ws_method {
            if let Ok(payload_val) = serde_json::from_str::<Value>(http_body) {
                let ws_id = self.ws_post.next_req_id();
                let signature = self.signer.sign_hex(canonical_msg.as_bytes());
                let ws_frame = serde_json::json!({
                    "type": "post",
                    "id": ws_id,
                    "request": {
                        "apiKey": self.signer.public_key_hex(),
                        "timestamp": ts_ns.to_string(),
                        "signature": signature,
                        "type": method,
                        "payload": payload_val,
                    }
                });
                match self
                    .ws_post
                    .request(ws_id.to_string(), ws_frame.to_string(), Duration::from_secs(10))
                    .await
                {
                    Ok(v) => {
                        let code = v["status"].as_u64().unwrap_or(500) as u16;
                        let st = reqwest::StatusCode::from_u16(code)
                            .unwrap_or(reqwest::StatusCode::INTERNAL_SERVER_ERROR);
                        if code == 429 || code >= 500 {
                            self.cool_down.note(Some(code as i64), 120);
                        }
                        if !st.is_success() {
                            let err_str = v.get("error").map(|e| e.to_string()).unwrap_or_else(|| v.to_string());
                            return Err(match map_order_error(st, &err_str) {
                                VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                                other => other,
                            });
                        }
                        let res = v.get("result").cloned().unwrap_or(v);
                        if matches!(
                            res["status"].as_str(),
                            Some("REJECTED" | "ERROR" | "MARGIN_CANCELED")
                        ) {
                            return Err(map_order_error(st, &res.to_string()));
                        }
                        return Ok(res);
                    }
                    Err(crate::venues::common::WsPostError::NotConnected)
                    | Err(crate::venues::common::WsPostError::SendFailed) => {}
                    Err(crate::venues::common::WsPostError::Timeout) => {
                        return Err(VenueError::UnknownOutcome(format!(
                            "Arcus WS {method} 超时未收到确认，订单状态未知"
                        )));
                    }
                    Err(crate::venues::common::WsPostError::Closed(msg)) => {
                        return Err(VenueError::UnknownOutcome(format!(
                            "Arcus WS {method} 途中连接断开，订单状态未知：{msg}"
                        )));
                    }
                }
            }
        }
        let (status, body) = self
            .signed_request(reqwest::Method::POST, path, canonical_msg, http_body, ts_ns)
            .await
            .map_err(VenueError::UnknownOutcome)?;
        if !status.is_success() {
            return Err(match map_order_error(status, &body) {
                VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                other => other,
            });
        }
        let v: Value = serde_json::from_str(&body)
            .map_err(|e| VenueError::UnknownOutcome(format!("Arcus {path} 响应解析失败：{e}")))?;
        if matches!(
            v["status"].as_str(),
            Some("REJECTED" | "ERROR" | "MARGIN_CANCELED")
        ) {
            return Err(map_order_error(status, &body));
        }
        Ok(v)
    }

    /// One Scheme 2 legacy signed POST (e.g. `/v1/setLeverage`): signs
    /// `"{ts_ns}{action}{body_json}"` and posts with `?address=<lower>`.
    pub(crate) async fn signed_legacy_post(
        &self,
        path: &str,
        action: &str,
        body_json: &str,
        ts_ns: i64,
    ) -> VenueResult<Value> {
        let signature = self.signer.sign_legacy_action(ts_ns, action, body_json);
        let url = format!(
            "{ARCUS_REST_URL}{path}?address={}",
            self.address.to_lowercase()
        );
        let req = self
            .http
            .post(&url)
            .header("X-API-Key", self.signer.public_key_hex())
            .header("X-Timestamp", ts_ns.to_string())
            .header("X-Signature", signature)
            .header("Content-Type", "application/json")
            .body(body_json.to_string());
        let resp = crate::net::send_write(req)
            .await
            .map_err(|e| {
                VenueError::UnknownOutcome(format!(
                    "Arcus {path} 请求失败：{}",
                    crate::net::http_error(&e)
                ))
            })?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if status.as_u16() == 429 || status.is_server_error() {
            self.cool_down.note(Some(status.as_u16() as i64), 120);
            let msg = if status.as_u16() == 429 {
                "Arcus 触发限流（429），已冷却 2 分钟".to_string()
            } else {
                format!("Arcus 服务异常（HTTP {}），已冷却 2 分钟", status.as_u16())
            };
            self.log("error", msg);
        }
        if !status.is_success() {
            return Err(match map_order_error(status, &body) {
                VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                other => other,
            });
        }
        if body.trim().is_empty() {
            return Ok(Value::Null);
        }
        let v: Value = serde_json::from_str(&body)
            .map_err(|e| VenueError::UnknownOutcome(format!("Arcus {path} 响应解析失败：{e}")))?;
        if matches!(
            v["status"].as_str(),
            Some("REJECTED" | "ERROR" | "MARGIN_CANCELED")
        ) {
            return Err(map_order_error(status, &body));
        }
        Ok(v)
    }

    /// One unsigned read (openOrders / order / fills): `?address=`
    /// only, no signature. Errors map to `VenueError`.
    pub(crate) async fn unsigned_get(&self, path: &str) -> VenueResult<Value> {
        let url = format!("{ARCUS_REST_URL}{path}");
        let resp = crate::net::send_read(|| self.http.get(&url))
            .await
            .map_err(|e| VenueError::transport(format!("Arcus {path} 请求失败：{e}")))?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(map_order_error(status, &body));
        }
        serde_json::from_str(&body)
            .map_err(|e| VenueError::transport(format!("Arcus {path} 响应解析失败：{e}")))
    }

    /// 429/5xx cool-down: the venue is unavailable for 2 minutes;
    /// order calls fail fast until it lapses.
    pub(crate) fn check_cool(&self) -> VenueResult<()> {
        self.cool_down.check("Arcus")
    }
}

#[async_trait]
impl ExchangeAdapter for ArcusAdapter {
    fn id(&self) -> &str {
        &self.id
    }
    fn name(&self) -> &str {
        "Arcus"
    }

    async fn connect(&self) -> VenueResult<()> {
        self.running.store(true, Ordering::SeqCst);
        let http = self.http.clone();
        let bus = self.bus.clone();
        let adapter_name = self.name().to_string();
        tokio::spawn(async move {
            let url = format!("{ARCUS_REST_URL}/v1/time");
            if let Ok(v) = crate::core::market::get_json(&http, &url).await {
                let raw_ts = v
                    .get("timeNs")
                    .or_else(|| v.get("serverTime"))
                    .or_else(|| v.get("timestamp"))
                    .or_else(|| v.get("time"))
                    .and_then(|n| {
                        n.as_i64()
                            .or_else(|| n.as_str().and_then(|s| s.parse::<i64>().ok()))
                    })
                    .unwrap_or(0);
                if raw_ts > 0 {
                    let server_ms = crate::venues::common::to_ms(raw_ts);
                    let skew_ms = (server_ms - now_ms()).abs();
                    if skew_ms > 30_000 {
                        bus.log(
                            "warn",
                            &adapter_name,
                            format!(
                                "Arcus 时钟偏差过大（{skew_ms}ms > 30000ms），签名请求可能被拒，请校准系统时间"
                            ),
                        );
                    }
                }
            }
        });
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        self.running.store(false, Ordering::SeqCst);
        self.stop.notify_waiters();
        self.wake.notify_waiters();
        Ok(())
    }

    fn ws_degraded(&self) -> bool {
        self.ws_state.lock().unwrap_or_else(|e| e.into_inner()).degraded
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        self.open_orders_arcus().await
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        self.place_order_arcus(req).await
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        self.cancel_order_arcus(order_id, symbol).await
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        self.query_order_by_cloid_arcus(cloid).await
    }

    async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_oid_arcus(oid).await
    }

    async fn query_fills(&self, _account_id: &str, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.query_fills_arcus(cloid).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.set_leverage_arcus(symbol, leverage).await
    }

    async fn run(&self) {
        // Account sync is REST polling only: no market WS is opened for
        // an account (public market data comes from the on-demand
        // catalog, never from a per-account connection).
        tokio::join!(self.rest_loop(), self.ws_loop());
    }

    fn wake_sync(&self) {
        self.wake.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_parse_derives_pnl_and_positions() {
        let v = serde_json::json!({
            "accountIndex": 0,
            "address": "0x0000000000000000000000000000000000000001",
            "equity": "101000",
            "freeCollateral": "90000",
            "netDeposits": "100000",
            "positions": {
                "1": {"marketDisplayName": "BTC-USD", "side": "LONG", "size": "0.5",
                      "averageEntryPrice": "60000", "markPx": "61000",
                      "unrealizedPnl": "500"},
                "2": {"marketDisplayName": "ETH-USD", "side": "short", "size": "-2",
                      "averageEntryPrice": "3000", "markPx": "2900",
                      "unrealizedPnl": "200"}
            }
        });
        let (equity, available, pnl, positions) = parse_account(&v).expect("parse");
        assert!((equity - 101000.0).abs() < 1e-9);
        assert!((available - 90000.0).abs() < 1e-9);
        assert!((pnl - 1000.0).abs() < 1e-9);
        assert_eq!(positions.len(), 2);
        assert_eq!(positions[0].side, "long");
        assert_eq!(positions[1].side, "short");
        assert!((positions[1].qty - 2.0).abs() < 1e-9);
    }

    #[test]
    fn account_parse_rejects_unexpected_shape() {
        let v = serde_json::json!({"code": 403, "msg": "forbidden"});
        assert!(parse_account(&v).is_err());
    }

    #[test]
    fn side_falls_back_to_size_sign() {
        assert_eq!(parse_side(&Value::Null, 1.5), "long");
        assert_eq!(parse_side(&Value::Null, -1.5), "short");
        assert_eq!(parse_side(&serde_json::json!("weird"), -1.0), "short");
    }

    use crate::bus::EventBus;
    use crate::market::reconcile::ReconcileState;
    use crate::store::orders::OrderStore;
    use crate::venues::arcus::sign::ArcusSigner;
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    #[test]
    fn cool_down_gate_blocks_then_lapses() {
        let a = ArcusAdapter::new(
            "arcus",
            "0x1111111111111111111111111111111111111111".to_string(),
            "acc-1".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
            EventBus::new(16),
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(OrderStore::new()),
            Arc::new(ReconcileState::new()),
            Arc::new(crate::market::sync::SyncManager::new()),
        );
        assert!(a.check_cool().is_ok());
        a.cool_down
            .set_for_test(Some(Instant::now() + Duration::from_secs(120)), Some(429));
        let e = a.check_cool().unwrap_err();
        assert!(matches!(
            e,
            VenueError::Rejected {
                code: Some(429),
                ..
            }
        ));
        assert!(e.to_string().contains("冷却"));
        a.cool_down
            .set_for_test(Some(Instant::now() + Duration::from_secs(120)), Some(503));
        let e5 = a.check_cool().unwrap_err();
        assert!(matches!(
            e5,
            VenueError::Rejected {
                code: Some(503),
                ..
            }
        ));
        assert!(e5.to_string().contains("服务异常"));
        a.cool_down
            .set_for_test(Some(Instant::now() - Duration::from_secs(1)), Some(429));
        assert!(a.check_cool().is_ok());
    }
}
