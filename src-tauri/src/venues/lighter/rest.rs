//! Lighter / RH Lighter account REST sync, balance/position parsing, and
//! fallback polling (private account WS and WS trading live in `account_ws.rs` / `order.rs`).

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;

use super::{LighterAdapter, LighterNetwork, Snapshot};
use crate::core::error::{VenueError, VenueResult};
use crate::core::types::{LivePosition, Order, OrderInfo, OrderRequest, TradeInfo};
use crate::core::util::{f64_from, opt_f64_from};

/// Extract Lighter position risk fields shared by REST and account WS payloads:
/// `(liquidation_px, margin_used_usd, is_isolated)`.
pub(crate) fn parse_lighter_pos_risk(p: &Value) -> (Option<f64>, Option<f64>, Option<bool>) {
    let liquidation_px = opt_f64_from(&p["liquidation_price"]).filter(|&v| v > 0.0);
    let margin_used_usd = opt_f64_from(&p["allocated_margin"]).filter(|&v| v >= 0.0);
    let is_isolated = p["margin_mode"]
        .as_i64()
        .or_else(|| {
            p["margin_mode"]
                .as_str()
                .and_then(|s| s.trim().parse::<i64>().ok())
        })
        .and_then(|m| match m {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        });
    (liquidation_px, margin_used_usd, is_isolated)
}
use crate::venues::ExchangeAdapter;

const POLL_INTERVAL: Duration = Duration::from_millis(1050);

fn u64_from(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// Parse the market list from a `GET /api/v1/orderBooks` response, lenient
/// about the wire shape: the outer list is `order_books` (snake_case) on
/// the live API, with `orderBooks` accepted as a fallback. Only active
/// perpetual markets are kept (`market_type == "perp"` when present,
/// `status == "active"` when present). Returns symbol -> market_id.
fn parse_order_books(v: &Value) -> Result<Vec<(String, u64)>, String> {
    let list = v
        .get("order_books")
        .or_else(|| v.get("orderBooks"))
        .and_then(|l| l.as_array())
        .ok_or_else(|| {
            let keys: Vec<&str> = v
                .as_object()
                .map(|o| o.keys().map(|k| k.as_str()).collect())
                .unwrap_or_default();
            format!("no order_books/orderBooks array in response (top-level keys: {keys:?})")
        })?;
    let mut out = Vec::new();
    for m in list {
        if let Some(t) = m.get("market_type").and_then(|t| t.as_str()) {
            if t != "perp" {
                continue;
            }
        }
        if let Some(s) = m.get("status").and_then(|s| s.as_str()) {
            if s != "active" {
                continue;
            }
        }
        let Some(sym) = m.get("symbol").and_then(|s| s.as_str()) else {
            continue;
        };
        let Some(mid) = m.get("market_id").and_then(u64_from) else {
            continue;
        };
        out.push((sym.to_string(), mid));
    }
    Ok(out)
}

/// First `n` characters of a response body (char-boundary safe), for error
/// messages that would otherwise hide the real payload.
fn body_snippet(text: &str, n: usize) -> &str {
    match text.char_indices().nth(n) {
        Some((i, _)) => &text[..i],
        None => text,
    }
}

impl LighterAdapter {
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
            snap.equity,
            Some(snap.available),
            snap.pnl,
            self.network.currency().to_string(),
            snap.positions,
        );
    }

    /// REST state changed: record it and republish.
    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        crate::venues::common::record_rest_state(&self.rest_ok, &self.last_rest_rtt, ok, rtt);
        self.publish_live("rest");
    }
    pub(crate) fn symbol_for(&self, market_id: u64) -> String {
        if let Some(sym) = self
            .catalog
            .as_ref()
            .and_then(|c| c.symbol_for_market_id(&self.id, market_id))
        {
            return sym;
        }
        self.symbols
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&market_id)
            .cloned()
            .unwrap_or_else(|| format!("market-{market_id}"))
    }

    fn has_market_mapping(&self) -> bool {
        self.catalog
            .as_ref()
            .is_some_and(|c| c.has_rows_for(&self.id))
            || !self
                .symbols
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
    }
    /// Resolve BTC/ETH market ids from the public market list. Market ids
    /// differ between deployments and over time, so they are never hardcoded.
    async fn fetch_markets(&self) -> Result<(), String> {
        let url = format!("{}/api/v1/orderBooks", self.network.rest_base());
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(|e| format!("Lighter 盘口请求失败：{e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "lighter orderBooks returned HTTP {}",
                resp.status()
            ));
        }
        let text = resp
            .text()
            .await
            .map_err(|e| format!("Lighter 盘口读取失败：{}", crate::net::http_error(&e)))?;
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            format!(
                "Lighter 盘口响应不是有效 JSON（{e}）；内容：{}",
                body_snippet(&text, 500)
            )
        })?;
        let parsed = parse_order_books(&v).map_err(|e| {
            format!(
                "lighter orderBooks: {e}; body: {}",
                body_snippet(&text, 500)
            )
        })?;
        let mut names = HashMap::new();
        for (sym, mid) in parsed {
            names.entry(mid).or_insert(sym);
        }
        if names.is_empty() {
            return Err(format!(
                "lighter market list has no active perps; body: {}",
                body_snippet(&text, 500)
            ));
        }
        *self.symbols.lock().unwrap_or_else(|e| e.into_inner()) = names;
        Ok(())
    }
    /// One REST read of the public account endpoint.
    async fn fetch_account(&self) -> Result<Snapshot, String> {
        let url = format!(
            "{}/api/v1/account?by=index&value={}",
            self.network.rest_base(),
            self.account_index
        );
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(|e| format!("Lighter 账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            return Err(format!("lighter account returned HTTP {}", resp.status()));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("账户响应解析失败：{e}"))?;
        let Some(acc) = v["accounts"].as_array().and_then(|a| a.first()) else {
            return Err(format!("Lighter 账户 {} 不存在", self.account_index));
        };
        let (equity, available, pnl, positions) = self.parse_account(acc);
        Ok(Snapshot {
            equity,
            available,
            pnl,
            positions,
        })
    }
    /// Parse one `/api/v1/account` account object (pure except
    /// for the market-id -> symbol lookup): equity, available, PnL
    /// and the kept positions. The account object carries no
    /// `unrealized_pnl` (verified live 2026-11-27 against mainnet
    /// accounts 0-13), so PnL is summed from the kept positions:
    /// a kept position without the field makes the sum
    /// untrustworthy and PnL is `None`; no positions at all is a
    /// real zero (`Some(0.0)`). A future account-level field, if
    /// one ever appears, is ignored on purpose.
    fn parse_account(&self, acc: &Value) -> (f64, f64, Option<f64>, Vec<LivePosition>) {
        let equity = f64_from(&acc["total_asset_value"]);
        let available = f64_from(&acc["available_balance"]);
        let mut positions = Vec::new();
        let mut pnl_sum = 0.0;
        let mut pnl_known = true;
        if let Some(list) = acc["positions"].as_array() {
            for p in list {
                let qty_raw = f64_from(&p["position"]);
                if qty_raw == 0.0 {
                    continue;
                }
                let symbol = p["symbol"]
                    .as_str()
                    .map(|s| s.to_string())
                    .or_else(|| u64_from(&p["market_id"]).map(|id| self.symbol_for(id)))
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
                let (liquidation_px, margin_used_usd, is_isolated) = parse_lighter_pos_risk(p);
                positions.push(LivePosition {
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
                    liquidation_px,
                    margin_used_usd,
                    is_isolated,
                });
            }
        }
        (equity, available, pnl_known.then_some(pnl_sum), positions)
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
        match self.fetch_account().await {
            Ok(mut snap) => {
                // C5: if shared `self.live` is already flat (local `apply_fill` or private WS
                // cleared positions on intentional close), skip flash-0 stickiness.
                let live_is_empty = self
                    .live
                    .read()
                    .ok()
                    .and_then(|m| m.get(&self.account_id).map(|l| l.positions.is_empty()))
                    .unwrap_or(false);
                {
                    let mut cur = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                    let mut streak = self.empty_pos_streak.lock().unwrap_or_else(|e| e.into_inner());
                    if !snap.positions.is_empty() || live_is_empty {
                        *streak = 0;
                    } else if !cur.positions.is_empty() {
                        *streak = streak.saturating_add(1);
                        if *streak < 2 {
                            snap.positions = cur.positions.clone();
                        }
                    } else {
                        *streak = 0;
                    }
                    *cur = snap;
                }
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

    /// Unified REST reconciliation loop (`reconcile/`): healthy WS → 20s reconciliation,
    /// degraded WS → 1.05s takeover (rate-limit safe), `wake_sync` coalesced across 5s grace.
    async fn rest_loop(&self) {
        if !self.has_market_mapping() {
            if let Err(e) = self.fetch_markets().await {
                self.log(
                    "warn",
                    format!("[REST] {} 市场列表读取失败，持仓可能显示市场编号：{e}", self.account_tag()),
                );
            }
        }
        crate::reconcile::run_account_reconcile_loop(
            &self.account_id,
            POLL_INTERVAL,
            &self.running,
            &self.wake,
            &self.stop,
            &self.last_poll,
            &self.reconcile,
            || self.ws_healthy(),
            |force| async move {
                if !self.has_market_mapping() {
                    if let Err(e) = self.fetch_markets().await {
                        self.log(
                            "warn",
                            format!("[REST] {} 市场列表重试读取失败，持仓可能显示市场编号：{e}", self.account_tag()),
                        );
                    }
                }
                self.poll_account_inner(force).await;
            },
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
    /// 429/5xx cool-down: order calls and account polling pause until it lapses.
    pub(crate) fn check_cool(&self) -> VenueResult<()> {
        self.cool_down.check("Lighter")
    }
    /// Record a 2-minute cool-down after a 429/5xx.
    fn note_cool(&self, code: i64) {
        self.cool_down.note(Some(code), super::order::COOL_DOWN_SECS);
    }
    /// The `{code, message}` envelope: a non-200 code is a
    /// rejection (e.g. 20001: auth missing).
    fn ensure_code_ok(v: &Value) -> VenueResult<()> {
        match v.get("code").and_then(|c| c.as_i64()) {
            Some(200) | None => Ok(()),
            Some(code) => Err(VenueError::Rejected {
                code: Some(code),
                msg: v["message"]
                    .as_str()
                    .unwrap_or("Lighter 接口返回错误")
                    .to_string(),
            }),
        }
    }
    /// Parse a response body as JSON, enforcing the
    /// `{code, message}` envelope. 429/5xx notes the cool-down
    /// before the error is returned.
    async fn json_body(&self, resp: reqwest::Response) -> VenueResult<Value> {
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| crate::net::http_error(&e))
            .map_err(VenueError::transport)?;
        if status.as_u16() == 429 || status.is_server_error() {
            self.note_cool(status.as_u16() as i64);
        }
        if !status.is_success() {
            return Err(super::order::map_order_error(status, &text));
        }
        let v: Value = serde_json::from_str(&text)
            .map_err(|e| VenueError::transport(format!("Lighter 响应不是有效 JSON（{e}）")))?;
        Self::ensure_code_ok(&v)?;
        Ok(v)
    }
    /// One authenticated GET (order reads): the Authorization header
    /// carries a fresh auth token from the DLL. A token failure is
    /// pre-send (the read was never sent).
    pub(crate) async fn authed_get(&self, path: &str) -> VenueResult<Value> {
        let token = self
            .signer
            .auth_token_async()
            .await
            .map_err(VenueError::rejected)?;
        let url = format!("{}{}", self.network.rest_base(), path);
        let resp =
            crate::net::send_read(|| self.http().get(&url).header("Authorization", token.clone()))
                .await
                .map_err(VenueError::transport)?;
        self.json_body(resp).await
    }
    /// One public GET (nextNonce, orderBookDetails, trades).
    pub(crate) async fn get_json_read(&self, path: &str) -> VenueResult<Value> {
        let url = format!("{}{}", self.network.rest_base(), path);
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(VenueError::transport)?;
        self.json_body(resp).await
    }
    /// One sendTx POST (form `tx_type` + `tx_info`). Sent once,
    /// plainly — never retried: a retried write can execute twice.
    /// A transport failure is `UnknownOutcome` (the tx may have
    /// been accepted). Returns the accepted tx hash.
    pub(crate) async fn post_send_tx(&self, tx_type: u8, tx_info: &str) -> VenueResult<String> {
        // Primary path: send signed transaction over the live private WS (`jsonapi/sendtx`)
        // with a 3s timeout; seamlessly fall back to REST when WS is not connected.
        if self.ws_rpc.is_connected() {
            let tx_info_val: Value = serde_json::from_str(tx_info)
                .unwrap_or_else(|_| Value::String(tx_info.to_string()));
            let req_id = self.ws_rpc_seq.fetch_add(1, Ordering::Relaxed).to_string();
            let frame = serde_json::json!({
                "type": "jsonapi/sendtx",
                "data": {
                    "id": req_id,
                    "tx_type": tx_type,
                    "tx_info": tx_info_val,
                },
            })
            .to_string();
            match self
                .ws_rpc
                .call(req_id, frame, Duration::from_secs(3))
                .await
            {
                Ok(v) => {
                    if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
                        let code = err["code"].as_i64();
                        let msg = err["message"]
                            .as_str()
                            .unwrap_or(&err.to_string())
                            .to_string();
                        return Err(VenueError::Rejected { code, msg });
                    }
                    Self::ensure_code_ok(&v)?;
                    if let Some(hash) = v.get("tx_hash").and_then(|h| h.as_str()) {
                        return Ok(hash.to_string());
                    }
                    return Err(VenueError::UnknownOutcome(
                        "Lighter WS sendtx 响应缺少 tx_hash，订单状态未知".to_string(),
                    ));
                }
                Err(crate::venues::common::WsRpcErr::NotConnected) => {
                    // Socket closed before send; fall through to REST below.
                }
                Err(crate::venues::common::WsRpcErr::Timeout) => {
                    return Err(VenueError::UnknownOutcome(
                        "Lighter 私有 WS sendtx 3s 超时，订单状态未知".to_string(),
                    ));
                }
                Err(crate::venues::common::WsRpcErr::Disconnected(reason)) => {
                    return Err(VenueError::UnknownOutcome(format!(
                        "Lighter 私有 WS sendtx 期间断开（{reason}），订单状态未知"
                    )));
                }
            }
        }
        let url = format!("{}/api/v1/sendTx", self.network.rest_base());
        let req = self
            .http()
            .post(&url)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .form(&[
                ("tx_type", tx_type.to_string()),
                ("tx_info", tx_info.to_string()),
            ]);
        let resp = crate::net::send_write(req).await.map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Lighter sendTx 发送失败：{}",
                crate::net::http_error(&e)
            ))
        })?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Lighter sendTx 响应读取失败，订单状态未知：{}",
                crate::net::http_error(&e)
            ))
        })?;
        if status.as_u16() == 429 {
            self.note_cool(429);
            return Err(super::order::map_order_error(status, &text));
        }
        if status.is_server_error() {
            self.note_cool(status.as_u16() as i64);
            return Err(VenueError::UnknownOutcome(format!(
                "Lighter sendTx 返回 HTTP {status}，订单状态未知"
            )));
        }
        if !status.is_success() {
            return Err(super::order::map_order_error(status, &text));
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Lighter sendTx 响应不是有效 JSON（{e}），订单状态未知"
            ))
        })?;
        Self::ensure_code_ok(&v)?;
        v.get("tx_hash")
            .and_then(|h| h.as_str())
            .map(|h| h.to_string())
            .ok_or_else(|| {
                VenueError::UnknownOutcome("Lighter sendTx 响应缺少 tx_hash".to_string())
            })
    }
}

#[async_trait]
impl ExchangeAdapter for LighterAdapter {
    fn id(&self) -> &str {
        &self.id
    }
    fn name(&self) -> &str {
        if self.network == LighterNetwork::Robinhood {
            "RH Lighter"
        } else {
            "Lighter"
        }
    }

    async fn connect(&self) -> VenueResult<()> {
        self.running.store(true, Ordering::SeqCst);
        let rest_base = self.network.rest_base();
        let precision_cache = std::sync::Arc::clone(&self.precision);
        let http_prec = self.http();
        tokio::spawn(async move {
            let url = format!("{rest_base}/api/v1/orderBookDetails");
            if let Ok(v) = crate::core::market::get_json(&http_prec, &url).await {
                let rows = super::order::parse_all_precisions(&v);
                if !rows.is_empty() {
                    let mut cache = precision_cache.lock().unwrap_or_else(|e| e.into_inner());
                    for (sym, row) in rows {
                        cache.insert(sym, std::sync::Arc::new(row));
                    }
                }
            }
        });
        let nonce_key = self.nonce_key();
        if !super::order::has_cached_nonce(nonce_key) {
            let account_index = self.account_index;
            let api_key_index = self.api_key_index;
            let http_nonce = self.http();
            tokio::spawn(async move {
                let url = format!(
                    "{rest_base}/api/v1/nextNonce?account_index={account_index}&api_key_index={api_key_index}"
                );
                if let Ok(v) = crate::core::market::get_json(&http_nonce, &url).await {
                    if let Some(fetched) = v.get("nonce").and_then(|n| n.as_i64()) {
                        super::order::prewarm_nonce_if_absent(nonce_key, fetched);
                    }
                }
            });
        }
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        self.running.store(false, Ordering::SeqCst);
        self.wake.notify_waiters();
        self.stop.notify_waiters();
        Ok(())
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        self.open_orders_lighter().await
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        self.place_order_lighter(req).await
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        self.cancel_order_lighter(order_id, symbol).await
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        self.query_order_by_cloid_lighter(cloid).await
    }

    async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_oid_lighter(oid).await
    }

    async fn query_fills(&self, _account_id: &str, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.query_fills_lighter(cloid).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.set_leverage_lighter(symbol, leverage).await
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
        if !self.has_market_mapping() {
            let _ = self.fetch_markets().await;
        }
        self.fetch_account().await.map(|s| Some(s.positions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, RwLock};

    use crate::bus::EventBus;
    use crate::reconcile::ReconcileState;

    #[test]
    fn network_endpoints_are_distinct() {
        assert_eq!(
            LighterNetwork::Mainnet.rest_base(),
            "https://mainnet.zklighter.elliot.ai"
        );
        assert_eq!(LighterNetwork::Mainnet.chain_id(), 304);
        assert_eq!(LighterNetwork::Mainnet.currency(), "USDC");
        assert_eq!(
            LighterNetwork::Robinhood.rest_base(),
            "https://api.rh.lighter.xyz"
        );
        assert_eq!(LighterNetwork::Robinhood.chain_id(), 466324);
        assert_eq!(LighterNetwork::Robinhood.currency(), "USDG");
    }

    #[test]
    fn order_books_parses_snake_case_and_filters_perps() {
        let v = serde_json::json!({
            "code": 200,
            "order_books": [
                {"symbol": "BTC", "market_id": 1, "market_type": "perp", "status": "active"},
                {"symbol": "ETH", "market_id": 0, "market_type": "perp", "status": "active"},
                {"symbol": "BTC/USDC", "market_id": 2049, "market_type": "spot", "status": "active"},
                {"symbol": "SOL", "market_id": 2, "market_type": "perp", "status": "inactive"}
            ]
        });
        let parsed = parse_order_books(&v).expect("parse");
        assert_eq!(parsed.len(), 2);
        assert!(parsed.contains(&("BTC".to_string(), 1)));
        assert!(parsed.contains(&("ETH".to_string(), 0)));
    }

    #[test]
    fn order_books_accepts_camel_case_fallback_and_reports_keys() {
        let v = serde_json::json!({
            "orderBooks": [
                {"symbol": "BTC", "market_id": 1},
                {"symbol": "ETH", "market_id": 0}
            ]
        });
        assert_eq!(parse_order_books(&v).expect("parse").len(), 2);
        let bad = serde_json::json!({"code": 200, "total": 0});
        let err = parse_order_books(&bad).unwrap_err();
        assert!(
            err.contains("order_books"),
            "error must name the expected fields: {err}"
        );
        assert!(
            err.contains("code"),
            "error must list the keys present: {err}"
        );
    }

    fn test_adapter() -> LighterAdapter {
        LighterAdapter::new(
            "lighter",
            LighterNetwork::Mainnet,
            0,
            4,
            Arc::new(
                crate::venues::lighter::sign::LighterSigner::new(
                    304,
                    4,
                    0,
                    format!("0x{}", "11".repeat(40)),
                )
                .unwrap(),
            ),
            "acc-1".to_string(),
            EventBus::new(16),
            Arc::new(RwLock::new(HashMap::new())),
            Arc::new(crate::store::orders::OrderStore::new()),
            Arc::new(ReconcileState::new()),
        )
    }

    #[test]
    fn ensure_code_ok_rejects_the_auth_missing_envelope() {
        // 20001: the order reads need an auth token (verified live
        // 2026-11-28) — a 200 HTTP with this code is a rejection.
        let v = serde_json::json!({"code":20001,"message":"invalid param : auth query param and Authorization header are empty"});
        let e = LighterAdapter::ensure_code_ok(&v).unwrap_err();
        assert!(
            matches!(
                e,
                VenueError::Rejected {
                    code: Some(20001),
                    ..
                }
            ),
            "{e:?}"
        );
        assert!(e.pre_send());
        // code 200 passes; a missing code passes.
        assert!(LighterAdapter::ensure_code_ok(&serde_json::json!({"code":200})).is_ok());
        assert!(LighterAdapter::ensure_code_ok(&serde_json::json!({})).is_ok());
    }

    #[test]
    fn parse_account_sums_position_pnl_and_ignores_account_level_field() {
        // Shape mirrors the real /api/v1/account response (verified
        // live 2026-11-27): the account object has no
        // unrealized_pnl; positions carry it as a string. The
        // account-level "999" below must be ignored.
        let acc = serde_json::json!({
            "total_asset_value": 1000.0,
            "available_balance": 800.0,
            "unrealized_pnl": "999",
            "positions": [
                {"symbol": "BTC", "position": "0.1", "sign": 1,
                 "avg_entry_price": "90000", "position_value": "9500",
                 "unrealized_pnl": "500.000000"},
                {"symbol": "ETH", "position": "-2", "sign": -1,
                 "avg_entry_price": "3000", "position_value": "5800",
                 "unrealized_pnl": -200.5}
            ]
        });
        let (equity, available, pnl, positions) = test_adapter().parse_account(&acc);
        assert_eq!(equity, 1000.0);
        assert_eq!(available, 800.0);
        assert_eq!(pnl, Some(299.5));
        assert_eq!(positions.len(), 2);
        assert_eq!(positions[0].unrealized_pnl, 500.0);
    }

    #[test]
    fn parse_account_pnl_is_none_when_a_position_lacks_the_field() {
        let acc = serde_json::json!({
            "total_asset_value": 1000.0,
            "available_balance": 800.0,
            "positions": [
                {"symbol": "BTC", "position": "0.1", "sign": 1,
                 "avg_entry_price": "90000", "position_value": "9500",
                 "unrealized_pnl": "10"},
                {"symbol": "ETH", "position": "2", "sign": 1,
                 "avg_entry_price": "3000", "position_value": "6000"}
            ]
        });
        let (_, _, pnl, positions) = test_adapter().parse_account(&acc);
        assert_eq!(pnl, None);
        assert_eq!(positions.len(), 2);
    }

    #[test]
    fn parse_account_pnl_is_zero_when_no_positions() {
        let acc = serde_json::json!({
            "total_asset_value": 500.0,
            "available_balance": 500.0,
            "positions": []
        });
        let (_, _, pnl, positions) = test_adapter().parse_account(&acc);
        assert_eq!(pnl, Some(0.0));
        assert!(positions.is_empty());
    }


    #[test]
    fn parse_account_populates_position_risk_fields() {
        let acc = serde_json::json!({
            "total_asset_value": 1000.0,
            "available_balance": 700.0,
            "positions": [
                {
                    "symbol": "BTC",
                    "sign": 1,
                    "position": "0.05",
                    "avg_entry_price": "60000",
                    "position_value": "3050",
                    "unrealized_pnl": "50",
                    "liquidation_price": "52000.5",
                    "allocated_margin": "300.25",
                    "margin_mode": 1
                },
                {
                    "symbol": "ETH",
                    "sign": -1,
                    "position": "1.0",
                    "avg_entry_price": "3000",
                    "position_value": "2950",
                    "unrealized_pnl": "50",
                    "liquidation_price": "0",
                    "allocated_margin": "0",
                    "margin_mode": 0
                }
            ]
        });
        let (_, _, _, positions) = test_adapter().parse_account(&acc);
        assert_eq!(positions.len(), 2);
        assert_eq!(positions[0].liquidation_px, Some(52000.5));
        assert_eq!(positions[0].margin_used_usd, Some(300.25));
        assert_eq!(positions[0].is_isolated, Some(true));
        assert_eq!(positions[1].liquidation_px, None);
        assert_eq!(positions[1].margin_used_usd, Some(0.0));
        assert_eq!(positions[1].is_isolated, Some(false));
    }
}
