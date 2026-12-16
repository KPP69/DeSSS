//! Arcus account REST sync, balance/position parsing, and fallback polling
//! (private account WS and WS trading live in `account_ws.rs` / `order.rs`).

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;

use super::order::map_order_error;
use super::{ArcusAdapter, Snapshot, ARCUS_REST_URL};
use crate::core::error::{VenueError, VenueResult};
use crate::core::types::{LivePosition, Order, OrderInfo, OrderRequest, TradeInfo};
use crate::core::util::{f64_from, now_ms, opt_f64_from};
use crate::venues::ExchangeAdapter;

const POLL_INTERVAL: Duration = Duration::from_secs(1);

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
pub(crate) fn parse_position(p: &Value) -> Option<LivePosition> {
    let size = f64_from(&p["size"]);
    if size == 0.0 {
        return None;
    }
    let margin_used_usd = opt_f64_from(&p["marginUsed"])
        .or_else(|| opt_f64_from(&p["initialMargin"]))
        .filter(|&v| v >= 0.0);
    let is_isolated = p["marginMode"].as_str().and_then(|s| {
        if s.eq_ignore_ascii_case("ISOLATED") {
            Some(true)
        } else if s.eq_ignore_ascii_case("CROSS") {
            Some(false)
        } else {
            None
        }
    });
    Some(LivePosition {
        symbol: p["marketDisplayName"].as_str().unwrap_or("").to_string(),
        side: parse_side(&p["side"], size).to_string(),
        qty: size.abs(),
        entry_price: f64_from(&p["averageEntryPrice"]),
        mark_price: f64_from(&p["markPx"]),
        unrealized_pnl: f64_from(&p["unrealizedPnl"]),
        liquidation_px: None,
        margin_used_usd,
        is_isolated,
    })
}

/// Conservative worst-case fractional price move `x` until cross-margin
/// liquidation when all cross positions move adversely simultaneously:
/// `x = (equity - N*mmf - other_mm) / (N + other_notional + N*mmf + other_mm)`.
/// Values `<= 0` clamp to `0.0`; non-finite or invalid inputs return `None`.
pub fn cross_liquidation_distance(
    equity: f64,
    pos_notional: f64,
    pos_mmf: f64,
    other_notional: f64,
    other_mm: f64,
) -> Option<f64> {
    if !equity.is_finite()
        || !pos_notional.is_finite()
        || !pos_mmf.is_finite()
        || !other_notional.is_finite()
        || !other_mm.is_finite()
        || pos_notional <= 0.0
        || pos_mmf <= 0.0
        || pos_mmf >= 1.0
        || other_notional < 0.0
        || other_mm < 0.0
    {
        return None;
    }
    let pos_mm = pos_notional * pos_mmf;
    let denom = pos_notional + other_notional + pos_mm + other_mm;
    if !denom.is_finite() || denom <= 0.0 {
        return None;
    }
    let x = (equity - pos_mm - other_mm) / denom;
    if !x.is_finite() {
        return None;
    }
    Some(x.max(0.0))
}

/// Estimate an Arcus position's liquidation price when the API omits
/// `liquidationPx`, handling both isolated and cross-margin positions.
pub fn estimate_arcus_liquidation_px(
    pos: &LivePosition,
    mmf: f64,
    account_equity: f64,
    all_positions: &[LivePosition],
    mmf_lookup: impl Fn(&str) -> Option<f64>,
) -> Option<f64> {
    if !pos.qty.is_finite()
        || pos.qty <= 0.0
        || !pos.mark_price.is_finite()
        || pos.mark_price <= 0.0
        || !mmf.is_finite()
        || mmf <= 0.0
        || mmf >= 1.0
    {
        return None;
    }
    let is_long = pos.side.eq_ignore_ascii_case("long");
    let is_short = pos.side.eq_ignore_ascii_case("short");
    if !is_long && !is_short {
        return None;
    }

    match pos.is_isolated {
        None => return None,
        Some(true) => {
            let margin = pos
                .margin_used_usd
                .filter(|m| m.is_finite() && *m >= 0.0)?;
            if !pos.entry_price.is_finite() || pos.entry_price <= 0.0 {
                return None;
            }
            let s = pos.qty;
            if is_long {
                let liq = (s * pos.entry_price - margin) / (s * (1.0 - mmf));
                if !liq.is_finite() || liq <= 0.0 {
                    return None;
                }
                return Some(liq.min(pos.mark_price));
            } else {
                let liq = (margin + s * pos.entry_price) / (s * (1.0 + mmf));
                if !liq.is_finite() || liq <= 0.0 {
                    return None;
                }
                return Some(liq.max(pos.mark_price));
            }
        }
        Some(false) => {}
    }
    {
        let pos_notional = pos.qty * pos.mark_price;
        let mut skipped_self = false;
        let mut other_notional = 0.0;
        let mut other_mm = 0.0;
        let mut isolated_locked_equity = 0.0;
        for other in all_positions {
            if other.is_isolated == Some(true) {
                let iso_margin = other
                    .margin_used_usd
                    .filter(|m| m.is_finite() && *m >= 0.0)?;
                let iso_upnl = if other.unrealized_pnl.is_finite() {
                    other.unrealized_pnl
                } else {
                    0.0
                };
                isolated_locked_equity += (iso_margin + iso_upnl).max(0.0);
                continue;
            }
            if !skipped_self
                && other.symbol == pos.symbol
                && other.side.eq_ignore_ascii_case(&pos.side)
                && (other.qty - pos.qty).abs() <= 1e-12
            {
                skipped_self = true;
                continue;
            }
            if !other.qty.is_finite()
                || other.qty <= 0.0
                || !other.mark_price.is_finite()
                || other.mark_price <= 0.0
            {
                continue;
            }
            let n = other.qty * other.mark_price;
            let m = mmf_lookup(&other.symbol)
                .filter(|v| v.is_finite() && *v > 0.0 && *v < 1.0)
                .unwrap_or(mmf);
            other_notional += n;
            other_mm += n * m;
        }
        let cross_equity = (account_equity - isolated_locked_equity).max(0.0);
        let x = cross_liquidation_distance(
            cross_equity,
            pos_notional,
            mmf,
            other_notional,
            other_mm,
        )?;
        if is_long {
            let liq = pos.mark_price * (1.0 - x);
            if liq.is_finite() && liq > 0.0 && liq <= pos.mark_price {
                Some(liq)
            } else {
                None
            }
        } else {
            let liq = pos.mark_price * (1.0 + x);
            if liq.is_finite() && liq >= pos.mark_price {
                Some(liq)
            } else {
                None
            }
        }
    }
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
    pub(crate) fn account_tag(&self) -> String {
        self.bus.account_tag_with_exchange(&self.account_id, &self.id)
    }

    pub(crate) fn log(&self, level: &str, message: String) {
        self.bus.log(level, "账户", message);
    }

    pub(crate) fn publish_live(&self, _source: &str) {
        let snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner()).clone();
        crate::venues::common::publish_ws_or_rest_live(
            &self.live,
            &self.bus,
            &self.ws_state,
            &self.rest_ok,
            &self.last_error,
            &self.last_rest_rtt,
            &self.account_id,
            &self.id,
            snap.equity_usd,
            Some(snap.available_usd),
            Some(snap.pnl_usd),
            "USDG".to_string(),
            snap.positions,
        );
    }

    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        crate::venues::common::record_rest_state(&self.rest_ok, &self.last_rest_rtt, ok, rtt);
        self.publish_live("rest");
    }
    /// One REST read of the account (no auth — address only).
    async fn fetch_account_state(&self) -> Result<Snapshot, String> {
        let url = format!(
            "{ARCUS_REST_URL}/v1/account?address={}&accountIndex=0",
            self.address
        );
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(|e| format!("Arcus 账户请求失败：{e}"))?;
        if let Some(d) = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
        {
            super::sign::sync_clock_from_http_date(d);
        }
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
    pub(crate) async fn poll_account_force(&self) {
        self.poll_account_inner(true).await;
    }
    async fn poll_account_inner(&self, force: bool) {
        if !force && self.reconcile.in_grace(&self.account_id) {
            return;
        }
        if self.check_cool().is_err() {
            return;
        }
        *self.last_poll.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        let started = Instant::now();
        match self.fetch_account_state().await {
            Ok(snap) => {
                *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = snap;
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
                self.orders.note_snapshot(&self.account_id, started);
                self.set_rest(true, Some(started.elapsed()));
            }
            Err(e) => {
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(e.clone());
                self.log("error", format!("[REST] {} 账户轮询失败：{e}", self.account_tag()));
                self.set_rest(false, None);
            }
        }
    }
    /// Unified REST reconciliation loop (`reconcile/`): healthy WS → 20s full reconcile,
    /// degraded WS → 1s takeover + open orders every 5 ticks (~5s).
    async fn rest_loop(&self) {
        crate::reconcile::run_account_reconcile_loop(
            &self.account_id,
            POLL_INTERVAL,
            &self.running,
            &self.wake,
            &self.stop,
            &self.last_poll,
            &self.reconcile,
            || self.ws_healthy(),
            |force| self.poll_account_inner(force),
            || async {
                if self.check_cool().is_err() {
                    return;
                }
                let _ = crate::reconcile::sync_open_orders_for_adapter(
                    self,
                    &self.orders,
                    self.sync.as_deref(),
                    &self.bus,
                    &self.account_id,
                )
                .await;
            },
        )
        .await;
    }
}

impl ArcusAdapter {
    /// One signed Arcus request (place/cancel are POST): the
    /// canonical JSON is signed, the HTTP body is a separate JSON.
    /// `ts_ns` is the ONE timestamp — it must equal the `ct` in the
    /// canonical message and the `X-Timestamp` header. A 429 or 5xx
    /// records the 2-minute cool-down but is still returned, so the
    /// caller maps it. Transport failures are `Err(String)`.
    async fn signed_request_with_signature(
        &self,
        method: reqwest::Method,
        path: &str,
        signature: &str,
        http_body: &str,
        ts_ns: i64,
    ) -> Result<(reqwest::StatusCode, String), String> {
        let url = format!("{ARCUS_REST_URL}{path}?address={}", self.address);
        let req = if method == reqwest::Method::POST {
            self.http().post(&url)
        } else {
            self.http().delete(&url)
        }
        .header("X-API-Key", self.signer.public_key_hex())
        .header("X-Timestamp", ts_ns.to_string())
        .header("X-Signature", signature)
        .header("Content-Type", "application/json")
        .body(http_body.to_string());
        let resp = crate::net::send_write(req)
            .await
            .map_err(|e| format!("Arcus {path} 请求失败：{}", crate::net::http_error(&e)))?;
        if let Some(d) = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
        {
            super::sign::sync_clock_from_http_date(d);
        }
        let status = resp.status();
        let body = resp.text().await.map_err(|e| {
            format!("Arcus {path} 读取响应体失败：{}", crate::net::http_error(&e))
        })?;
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
    /// Attempt a signed Arcus write over the live private WS (`type: "post"`).
    /// Returns `Ok(Some(value))` when handled by WS, `Ok(None)` when WS is not
    /// connected (caller falls back to REST), or `Err(VenueError)` on rejection/timeout.
    /// Synchronously sign and enqueue a private WS RPC frame onto the FIFO
    /// outbound channel (called under `write_lock` so timestamps stay strictly
    /// monotonic without holding `write_lock` across the network RTT).
    pub(crate) fn try_enqueue_ws_post(
        &self,
        action_type: &str,
        canonical_msg: &str,
        payload_json: &str,
        ts_ns: i64,
    ) -> VenueResult<Option<crate::venues::common::WsRpcWaiter>> {
        if !self.ws_rpc.is_connected() {
            return Ok(None);
        }
        let signature = self.signer.sign_hex(canonical_msg.as_bytes());
        self.try_enqueue_ws_post_signed(action_type, payload_json, ts_ns, &signature)
    }

    pub(crate) fn try_enqueue_ws_post_signed(
        &self,
        action_type: &str,
        payload_json: &str,
        ts_ns: i64,
        signature: &str,
    ) -> VenueResult<Option<crate::venues::common::WsRpcWaiter>> {
        if !self.ws_rpc.is_connected() {
            return Ok(None);
        }
        let payload: Value = serde_json::from_str(payload_json).map_err(|e| {
            VenueError::rejected(format!("Arcus WS 请求体构造失败：{e}"))
        })?;
        let req_id = self.ws_rpc_seq.fetch_add(1, Ordering::Relaxed);
        let frame = serde_json::json!({
            "type": "post",
            "id": req_id,
            "request": {
                "type": action_type,
                "payload": payload,
                "apiKey": self.signer.public_key_hex(),
                "timestamp": ts_ns.to_string(),
                "signature": signature,
            },
        })
        .to_string();
        match self.ws_rpc.enqueue(req_id.to_string(), frame) {
            Ok(waiter) => Ok(Some(waiter)),
            Err(crate::venues::common::WsRpcErr::NotConnected) => Ok(None),
            Err(crate::venues::common::WsRpcErr::Timeout) => Err(VenueError::UnknownOutcome(
                format!("Arcus 私有 WS {action_type} 3s 超时，状态未知"),
            )),
            Err(crate::venues::common::WsRpcErr::Disconnected(reason)) => {
                Err(VenueError::UnknownOutcome(format!(
                    "Arcus 私有 WS {action_type} 期间断开（{reason}），状态未知"
                )))
            }
        }
    }

    /// Await an already-enqueued WS RPC waiter outside `write_lock`.
    pub(crate) async fn await_ws_post(
        action_type: &str,
        waiter: crate::venues::common::WsRpcWaiter,
    ) -> VenueResult<Value> {
        match waiter.wait(Duration::from_secs(3)).await {
            Ok(v) => {
                let code = v["status"].as_u64().unwrap_or(200) as u16;
                if v["type"].as_str() == Some("error") || code >= 400 {
                    let st = reqwest::StatusCode::from_u16(code)
                        .unwrap_or(reqwest::StatusCode::BAD_REQUEST);
                    let raw = v.to_string();
                    return Err(match map_order_error(st, &raw) {
                        VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                        other => other,
                    });
                }
                let result = v.get("result").cloned().unwrap_or(v);
                if matches!(
                    result["status"].as_str(),
                    Some("REJECTED" | "ERROR" | "MARGIN_CANCELED")
                ) {
                    return Err(map_order_error(reqwest::StatusCode::OK, &result.to_string()));
                }
                Ok(result)
            }
            Err(crate::venues::common::WsRpcErr::NotConnected) => Err(VenueError::UnknownOutcome(
                format!("Arcus 私有 WS {action_type} 未连接，状态未知"),
            )),
            Err(crate::venues::common::WsRpcErr::Timeout) => Err(VenueError::UnknownOutcome(
                format!("Arcus 私有 WS {action_type} 3s 超时，状态未知"),
            )),
            Err(crate::venues::common::WsRpcErr::Disconnected(reason)) => {
                Err(VenueError::UnknownOutcome(format!(
                    "Arcus 私有 WS {action_type} 期间断开（{reason}），状态未知"
                )))
            }
        }
    }

    pub(crate) async fn signed_post(
        &self,
        path: &str,
        canonical_msg: &str,
        http_body: &str,
        ts_ns: i64,
    ) -> VenueResult<Value> {
        let signature = self.signer.sign_hex(canonical_msg.as_bytes());
        self.signed_post_with_signature(path, &signature, http_body, ts_ns)
            .await
    }

    pub(crate) async fn signed_post_with_signature(
        &self,
        path: &str,
        signature: &str,
        http_body: &str,
        ts_ns: i64,
    ) -> VenueResult<Value> {
        let (status, body) = self
            .signed_request_with_signature(
                reqwest::Method::POST,
                path,
                signature,
                http_body,
                ts_ns,
            )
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
            .http()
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
        if let Some(d) = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
        {
            super::sign::sync_clock_from_http_date(d);
        }
        let status = resp.status();
        let body = resp.text().await.map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Arcus {path} 读取响应体失败：{}",
                crate::net::http_error(&e)
            ))
        })?;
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
        let resp = crate::net::send_read(|| self.http().get(&url))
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
        let http = self.http();
        let bus = self.bus.clone();
        let markets_cache = Arc::clone(&self.markets);
        let prewarm_http = http.clone();
        tokio::spawn(async move {
            let url = format!("{ARCUS_REST_URL}/v1/markets");
            if let Ok(v) = crate::core::market::get_json(&prewarm_http, &url).await {
                let rows = super::order::parse_all_market_rows(&v);
                if !rows.is_empty() {
                    let now = Instant::now();
                    let mut cache = markets_cache.lock().unwrap_or_else(|e| e.into_inner());
                    for (sym, row) in rows {
                        cache.insert(sym, (Arc::new(row), now));
                    }
                }
            }
        });
        tokio::spawn(async move {
            let url = format!("{ARCUS_REST_URL}/v1/time");
            if let Ok(v) = crate::core::market::get_json(&http, &url).await {
                let raw_ts = v
                    .get("serverTime")
                    .or_else(|| v.get("timestamp"))
                    .or_else(|| v.get("time"))
                    .and_then(|n| n.as_i64())
                    .unwrap_or(0);
                if raw_ts > 0 {
                    let server_ms = crate::venues::common::to_ms(raw_ts);
                    let skew_ms = (server_ms - now_ms()).abs();
                    if skew_ms > 30_000 {
                        bus.log(
                            "warn",
                            "账户",
                            format!(
                                "[REST] Arcus 时钟偏差过大（{skew_ms}ms > 30000ms），签名请求可能被拒，请校准系统时间"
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
        self.wake.notify_waiters();
        self.stop.notify_waiters();
        Ok(())
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        self.open_orders_arcus().await
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        self.place_order_arcus(req).await
    }

    async fn place_tpsl_pair(
        &self,
        sl: OrderRequest,
        tp: OrderRequest,
    ) -> VenueResult<Vec<VenueResult<Order>>> {
        self.place_position_tpsl_batch_arcus(&[sl, tp]).await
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
        tokio::join!(self.rest_loop(), self.ws_loop());
    }

    fn supports_ws_trading(&self) -> bool {
        true
    }

    fn ws_healthy(&self) -> bool {
        self.ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_healthy()
    }

    fn ws_degraded(&self) -> bool {
        self.ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .degraded
    }

    fn wake_sync(&self) {
        self.wake.notify_one();
    }

    async fn fetch_positions_rest(&self) -> Result<Option<Vec<crate::core::types::LivePosition>>, String> {
        self.fetch_account_state().await.map(|s| Some(s.positions))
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
    use crate::reconcile::ReconcileState;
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
        );
        assert!(a.check_cool().is_ok());
        a.cool_down
            .set_for_test(Some(Instant::now() + Duration::from_secs(120)), Some(429));
        let e = a.check_cool().unwrap_err();
        assert!(matches!(
            e,
            VenueError::RateLimited {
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


    #[test]
    fn parse_position_populates_margin_and_mode_without_liq_px() {
        let p = serde_json::json!({
            "marketDisplayName": "BTC-USD",
            "side": "LONG",
            "size": "0.5",
            "averageEntryPrice": "60000",
            "markPx": "61000",
            "unrealizedPnl": "500",
            "marginUsed": "3000",
            "marginMode": "ISOLATED"
        });
        let pos = parse_position(&p).expect("pos");
        assert_eq!(pos.liquidation_px, None);
        assert_eq!(pos.margin_used_usd, Some(3000.0));
        assert_eq!(pos.is_isolated, Some(true));

        let p_cross = serde_json::json!({
            "marketDisplayName": "ETH-USD",
            "side": "SHORT",
            "size": "-2.0",
            "averageEntryPrice": "3000",
            "markPx": "2950",
            "unrealizedPnl": "100",
            "initialMargin": "600",
            "marginMode": "CROSS"
        });
        let pos2 = parse_position(&p_cross).expect("pos2");
        assert_eq!(pos2.liquidation_px, None);
        assert_eq!(pos2.margin_used_usd, Some(600.0));
        assert_eq!(pos2.is_isolated, Some(false));
    }

    #[test]
    fn arcus_liquidation_estimation_isolated_and_cross() {
        let iso_long = LivePosition {
            symbol: "BTC-USD".into(),
            side: "long".into(),
            qty: 1.0,
            entry_price: 100.0,
            mark_price: 100.0,
            unrealized_pnl: 0.0,
            liquidation_px: None,
            margin_used_usd: Some(20.0),
            is_isolated: Some(true),
        };
        let liq_l = estimate_arcus_liquidation_px(&iso_long, 0.05, 100.0, &[], |_| None).unwrap();
        assert!((liq_l - 80.0 / 0.95).abs() < 1e-9);

        let iso_short = LivePosition {
            symbol: "BTC-USD".into(),
            side: "short".into(),
            qty: 1.0,
            entry_price: 100.0,
            mark_price: 100.0,
            unrealized_pnl: 0.0,
            liquidation_px: None,
            margin_used_usd: Some(20.0),
            is_isolated: Some(true),
        };
        let liq_s = estimate_arcus_liquidation_px(&iso_short, 0.05, 100.0, &[], |_| None).unwrap();
        assert!((liq_s - 120.0 / 1.05).abs() < 1e-9);

        let cross_pos = LivePosition {
            symbol: "BTC-USD".into(),
            side: "long".into(),
            qty: 1.0,
            entry_price: 100.0,
            mark_price: 100.0,
            unrealized_pnl: 0.0,
            liquidation_px: None,
            margin_used_usd: Some(10.0),
            is_isolated: Some(false),
        };
        let other = LivePosition {
            symbol: "ETH-USD".into(),
            side: "short".into(),
            qty: 1.0,
            entry_price: 50.0,
            mark_price: 50.0,
            unrealized_pnl: 0.0,
            liquidation_px: None,
            margin_used_usd: Some(5.0),
            is_isolated: Some(false),
        };
        let all = vec![cross_pos.clone(), other];
        let liq_c = estimate_arcus_liquidation_px(&cross_pos, 0.05, 40.0, &all, |sym| {
            if sym == "ETH-USD" { Some(0.04) } else { Some(0.05) }
        })
        .unwrap();
        let expected_x = 33.0 / 157.0;
        assert!((liq_c - 100.0 * (1.0 - expected_x)).abs() < 1e-9);
        assert_eq!(cross_liquidation_distance(100.0, 100.0, 0.0, 0.0, 0.0), None);
        assert_eq!(cross_liquidation_distance(100.0, 100.0, 1.0, 0.0, 0.0), None);
    }

    mod liq_prop_tests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            #[test]
            fn prop_cross_liquidation_distance_monotonic_and_nonneg(
                equity in 0.0f64..1_000_000.0f64,
                extra_equity in 0.0f64..500_000.0f64,
                notional in 10.0f64..500_000.0f64,
                mmf in 0.005f64..0.25f64,
                other_notional in 0.0f64..500_000.0f64,
                other_mmf in 0.005f64..0.25f64,
            ) {
                let other_mm = other_notional * other_mmf;
                let d1 = cross_liquidation_distance(equity, notional, mmf, other_notional, other_mm).unwrap();
                let d_more_eq = cross_liquidation_distance(equity + extra_equity, notional, mmf, other_notional, other_mm).unwrap();
                let d_no_other = cross_liquidation_distance(equity, notional, mmf, 0.0, 0.0).unwrap();
                prop_assert!(d1.is_finite() && d1 >= 0.0);
                prop_assert!(d_more_eq + 1e-12 >= d1);
                prop_assert!(d_no_other + 1e-12 >= d1);
            }

            #[test]
            fn prop_isolated_liquidation_satisfies_exact_margin_equation(
                qty in 0.01f64..100.0f64,
                entry in 1.0f64..100_000.0f64,
                mmf in 0.005f64..0.2f64,
                lev in 2.0f64..20.0f64,
                is_long in any::<bool>(),
            ) {
                let margin = (qty * entry) / lev;
                let pos = LivePosition {
                    symbol: "BTC-USD".into(),
                    side: if is_long { "long".into() } else { "short".into() },
                    qty,
                    entry_price: entry,
                    mark_price: entry,
                    unrealized_pnl: 0.0,
                    liquidation_px: None,
                    margin_used_usd: Some(margin),
                    is_isolated: Some(true),
                };
                let maint_req = qty * entry * mmf;
                let p_liq = estimate_arcus_liquidation_px(&pos, mmf, margin, &[], |_| None)
                    .expect("isolated liq must be Some for valid inputs");
                if margin <= maint_req {
                    prop_assert!((p_liq - entry).abs() <= 1e-12);
                } else if is_long {
                    prop_assert!(p_liq < entry && p_liq > 0.0);
                    let lhs = margin + qty * (p_liq - entry);
                    let rhs = qty * p_liq * mmf;
                    prop_assert!((lhs - rhs).abs() <= 1e-6 * (qty * entry).max(1.0));
                } else {
                    prop_assert!(p_liq > entry);
                    let lhs = margin + qty * (entry - p_liq);
                    let rhs = qty * p_liq * mmf;
                    prop_assert!((lhs - rhs).abs() <= 1e-6 * (qty * entry).max(1.0));
                }
            }
        }
    }

    #[test]
    fn estimate_arcus_liquidation_px_deducts_isolated_equity_and_clamps_breached() {
        let iso_pos = LivePosition {
            symbol: "ETH-USD".to_string(),
            side: "long".to_string(),
            qty: 1.0,
            entry_price: 2000.0,
            mark_price: 2000.0,
            unrealized_pnl: 0.0,
            liquidation_px: None,
            margin_used_usd: Some(8_000.0),
            is_isolated: Some(true),
        };
        let cross_pos = LivePosition {
            symbol: "BTC-USD".to_string(),
            side: "long".to_string(),
            qty: 1.0,
            entry_price: 20_000.0,
            mark_price: 20_000.0,
            unrealized_pnl: 0.0,
            liquidation_px: None,
            margin_used_usd: Some(1_000.0),
            is_isolated: Some(false),
        };
        let all = vec![iso_pos.clone(), cross_pos.clone()];
        // Account equity $10,000 minus $8,000 isolated = $2,000 cross equity -> liq ~$19,047.62 (NOT $11,428.57).
        let liq = estimate_arcus_liquidation_px(&cross_pos, 0.05, 10_000.0, &all, |_| Some(0.05))
            .expect("cross liq");
        assert!(liq > 18_500.0 && liq < 19_500.0, "got {liq}");

        // Unknown is_isolated: None must return None (never assume cross).
        let mut unknown = cross_pos.clone();
        unknown.is_isolated = None;
        assert!(estimate_arcus_liquidation_px(&unknown, 0.05, 10_000.0, &all, |_| Some(0.05)).is_none());

        // Breached isolated long clamps to mark_price (0% distance) instead of None.
        let breached_iso = LivePosition {
            symbol: "ETH-USD".to_string(),
            side: "long".to_string(),
            qty: 1.0,
            entry_price: 2000.0,
            mark_price: 1800.0,
            unrealized_pnl: -200.0,
            liquidation_px: None,
            margin_used_usd: Some(100.0),
            is_isolated: Some(true),
        };
        let breached_liq =
            estimate_arcus_liquidation_px(&breached_iso, 0.05, 100.0, std::slice::from_ref(&breached_iso), |_| Some(0.05))
                .expect("breached iso clamped");
        assert!((breached_liq - 1800.0).abs() < 1e-9);
    }
}
