//! Shared venue formatting, parsing, and cool-down helpers.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use rust_decimal::Decimal;
use serde_json::Value;

use crate::core::error::{VenueError, VenueResult};

/// Format a `Decimal` as a plain decimal string: strips trailing zeros,
/// normalizes `-0` to `"0"`, and never emits scientific notation.
pub fn format_decimal(d: Decimal) -> String {
    let n = d.normalize();
    if n.is_zero() {
        return "0".to_string();
    }
    n.to_string()
}

/// Format a finite `f64` via `Decimal::try_from`, rejecting `NaN` and
/// infinities.
pub fn format_f64_decimal(v: f64) -> Result<String, String> {
    if !v.is_finite() {
        return Err("数值必须为有限实数".to_string());
    }
    let d = Decimal::try_from(v).map_err(|e| format!("数值无法转换为十进制：{e}"))?;
    Ok(format_decimal(d))
}

/// An id field that may be a JSON number or string on the wire (`orderId`,
/// `order_index`, `tradeId`, `id`): render without quotes.
pub(crate) fn id_str(v: &Value) -> String {
    v.as_u64()
        .map(|n| n.to_string())
        .or_else(|| v.as_i64().map(|n| n.to_string()))
        .unwrap_or_else(|| v.as_str().unwrap_or("").to_string())
}

/// Normalize a Unix timestamp (seconds, milliseconds, microseconds, or nanoseconds) to ms.
pub(crate) fn to_ms(ts: i64) -> i64 {
    if ts > 100_000_000_000_000_000 {
        ts / 1_000_000
    } else if ts > 100_000_000_000_000 {
        ts / 1000
    } else if ts > 100_000_000_000 {
        ts
    } else {
        ts * 1000
    }
}

/// Shared 418/429/5xx cool-down gate across REST-polled venues.
#[derive(Default)]
pub(crate) struct CoolDown {
    state: Mutex<Option<(Instant, Option<i64>)>>,
}

impl CoolDown {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn note(&self, code: Option<i64>, secs: u64) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((Instant::now() + Duration::from_secs(secs), code));
    }

    pub(crate) fn check(&self, venue_name: &str) -> VenueResult<()> {
        let entry = *self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((until, code)) = entry {
            if Instant::now() < until {
                let msg = match code {
                    Some(418) => format!("{venue_name} 触发 IP 限流（418），冷却中，请 2 分钟后再试"),
                    Some(429) => format!("{venue_name} 触发限流，冷却中，请 2 分钟后再试"),
                    _ => format!("{venue_name} 服务异常，冷却中，请 2 分钟后再试"),
                };
                return Err(VenueError::Rejected { code, msg });
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_for_test(&self, until: Option<Instant>, code: Option<i64>) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = until.map(|u| (u, code));
    }
}


use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-connection session timestamps (N1). Replaced wholesale on every
/// connect/disconnect so a previous dead socket's `last_frame` can never leak
/// into a freshly dialed session.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SessionTimestamps {
    pub(crate) connected_at: Instant,
    pub(crate) last_frame: Option<Instant>,
}

/// Shared Private WS connection health state (N1 + N14).
pub(crate) struct WsSessionState {
    pub(crate) session: Option<SessionTimestamps>,
    pub(crate) degraded: bool,
    pub(crate) degraded_after: Duration,
    pub(crate) silence_disconnect: Duration,
}

impl WsSessionState {
    pub(crate) fn new(degraded_after: Duration, silence_disconnect: Duration) -> Self {
        Self {
            session: None,
            degraded: true,
            degraded_after,
            silence_disconnect,
        }
    }

    pub(crate) fn on_connect(&mut self, now: Instant) {
        self.session = Some(SessionTimestamps {
            connected_at: now,
            last_frame: None,
        });
    }

    pub(crate) fn on_frame(&mut self, now: Instant) {
        match &mut self.session {
            Some(s) => s.last_frame = Some(now),
            None => {
                self.session = Some(SessionTimestamps {
                    connected_at: now,
                    last_frame: Some(now),
                });
            }
        }
        self.degraded = false;
    }

    pub(crate) fn on_disconnect(&mut self) {
        self.session = None;
        self.degraded = true;
    }

    pub(crate) fn is_degraded_at(&self, now: Instant) -> bool {
        let Some(s) = self.session else {
            return true;
        };
        match s.last_frame {
            Some(t) => now.saturating_duration_since(t) >= self.degraded_after,
            None => true,
        }
    }

    pub(crate) fn is_zombie_at(&self, now: Instant) -> bool {
        let Some(s) = self.session else {
            return false;
        };
        let anchor = s.last_frame.unwrap_or(s.connected_at);
        now.saturating_duration_since(anchor) >= self.silence_disconnect
    }
}

/// One outbound WS RPC request (order placement / cancel / leverage).
pub(crate) struct WsPostReq {
    pub(crate) id: String,
    pub(crate) payload: String,
    pub(crate) reply: tokio::sync::oneshot::Sender<Result<Value, String>>,
}

/// Outcome of a WS RPC attempt. Only `NotConnected` and `SendFailed`
/// are safe to transparently fall back to REST (request never hit the wire);
/// `Timeout` / `Closed` mean the frame may already have reached the venue
/// and MUST map to `UnknownOutcome` to prevent double orders.
#[derive(Debug)]
pub(crate) enum WsPostError {
    NotConnected,
    SendFailed,
    Timeout,
    Closed(String),
}

/// Per-adapter hub for sending RPC requests over the active Private WS.
pub(crate) struct WsPostHub {
    next_id: AtomicU64,
    tx: Mutex<Option<tokio::sync::mpsc::UnboundedSender<WsPostReq>>>,
    pending: Mutex<HashMap<String, tokio::sync::oneshot::Sender<Result<Value, String>>>>,
}

impl Default for WsPostHub {
    fn default() -> Self {
        Self::new()
    }
}

impl WsPostHub {
    pub(crate) fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            tx: Mutex::new(None),
            pending: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn next_req_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Attach a freshly connected Private WS loop; returns the receiver it polls.
    pub(crate) fn attach(&self) -> tokio::sync::mpsc::UnboundedReceiver<WsPostReq> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
        rx
    }

    /// Attach a Private WS loop and return an RAII guard that detaches with
    /// `reason` on every exit path (normal close, timeout, panic, or drop).
    pub(crate) fn attach_guard(
        &self,
        reason: &'static str,
    ) -> (tokio::sync::mpsc::UnboundedReceiver<WsPostReq>, WsPostGuard<'_>) {
        (self.attach(), WsPostGuard { hub: self, reason })
    }

    /// Detach on disconnect and fail all in-flight waiters with `Closed`.
    pub(crate) fn detach(&self, reason: &str) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        for (_, sender) in map.drain() {
            let _ = sender.send(Err(reason.to_string()));
        }
    }

    /// Register a waiter before sending on the socket (called inside WS loop).
    pub(crate) fn register_pending(
        &self,
        id: String,
        reply: tokio::sync::oneshot::Sender<Result<Value, String>>,
    ) {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, reply);
    }

    /// Complete a pending waiter if `id` matches; returns true if matched.
    pub(crate) fn resolve(&self, id: &str, result: Result<Value, String>) -> bool {
        if let Some(sender) = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id)
        {
            let _ = sender.send(result);
            true
        } else {
            false
        }
    }

    /// Send an RPC request over the active WS and await its response.
    pub(crate) async fn request(
        &self,
        id: String,
        payload: String,
        timeout: Duration,
    ) -> Result<Value, WsPostError> {
        let tx = {
            self.tx
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .ok_or(WsPostError::NotConnected)?
        };
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        tx.send(WsPostReq {
            id: id.clone(),
            payload,
            reply: reply_tx,
        })
        .map_err(|_| WsPostError::SendFailed)?;
        match tokio::time::timeout(timeout, reply_rx).await {
            Ok(Ok(Ok(v))) => Ok(v),
            Ok(Ok(Err(e))) => Err(WsPostError::Closed(e)),
            Ok(Err(_)) => Err(WsPostError::Closed("WS 连接已断开".to_string())),
            Err(_) => {
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&id);
                Err(WsPostError::Timeout)
            }
        }
    }
}


/// RAII detach guard for [`WsPostHub`]: guarantees in-flight RPC waiters fail
/// promptly with `Closed` whenever a Private WS loop exits.
pub(crate) struct WsPostGuard<'a> {
    hub: &'a WsPostHub,
    reason: &'static str,
}

impl Drop for WsPostGuard<'_> {
    fn drop(&mut self) {
        self.hub.detach(self.reason);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::dec;

    #[test]
    fn format_decimal_strips_trailing_zeros_and_negative_zero() {
        assert_eq!(format_decimal(dec!(90000.000)), "90000");
        assert_eq!(format_decimal(dec!(0.0100)), "0.01");
        assert_eq!(format_decimal(dec!(-0.000)), "0");
        assert_eq!(format_decimal(dec!(0.00000001)), "0.00000001");
        assert_eq!(format_decimal(dec!(-12.3400)), "-12.34");
    }

    #[test]
    fn format_f64_decimal_handles_normal_and_non_finite() {
        assert_eq!(format_f64_decimal(90000.0).unwrap(), "90000");
        assert_eq!(format_f64_decimal(-0.0).unwrap(), "0");
        assert_eq!(format_f64_decimal(0.00001).unwrap(), "0.00001");
        assert!(format_f64_decimal(f64::NAN).is_err());
        assert!(format_f64_decimal(f64::INFINITY).is_err());
        assert!(format_f64_decimal(f64::NEG_INFINITY).is_err());
    }

    #[test]
    fn ws_session_state_n1_n14_invariants_under_10000_transitions() {
        let base = Instant::now();
        let mut st = WsSessionState::new(Duration::from_secs(30), Duration::from_secs(60));
        assert!(st.is_degraded_at(base));
        assert!(!st.is_zombie_at(base));

        for cycle in 0u64..10_000 {
            let t0 = base + Duration::from_secs(cycle * 100);
            st.on_connect(t0);
            // N1: freshly connected with no frame yet must STILL be degraded, never leaking prior session
            assert!(st.is_degraded_at(t0));
            assert!(!st.is_zombie_at(t0 + Duration::from_secs(59)));
            assert!(st.is_zombie_at(t0 + Duration::from_secs(60)));

            let t1 = t0 + Duration::from_secs(2);
            st.on_frame(t1);
            assert!(!st.is_degraded_at(t1 + Duration::from_secs(29)));
            assert!(st.is_degraded_at(t1 + Duration::from_secs(30)));
            assert!(st.is_zombie_at(t1 + Duration::from_secs(60)));

            st.on_disconnect();
            assert!(st.is_degraded_at(t1));
            assert!(!st.is_zombie_at(t1 + Duration::from_secs(120)));
        }
    }

    #[tokio::test]
    async fn ws_post_hub_high_concurrency_stress_no_leaks_or_hangs() {
        let hub = std::sync::Arc::new(WsPostHub::new());
        let mut rx = hub.attach();
        let hub_srv = hub.clone();
        // Server task: resolves even IDs, drops odd IDs to trigger timeout/detach cleanup
        let srv = tokio::spawn(async move {
            let mut count = 0usize;
            while let Some(req) = rx.recv().await {
                count += 1;
                let id = req.id.clone();
                hub_srv.register_pending(id.clone(), req.reply);
                if count % 2 == 0 {
                    assert!(hub_srv.resolve(&id, Ok(serde_json::json!({"ok": id}))));
                }
            }
        });

        let mut handles = Vec::new();
        for i in 0..200u64 {
            let h = hub.clone();
            handles.push(tokio::spawn(async move {
                let id = h.next_req_id().to_string();
                let res = h
                    .request(id.clone(), format!(r#"{{"i":{i}}}"#), Duration::from_millis(40))
                    .await;
                matches!(res, Ok(_) | Err(WsPostError::Timeout) | Err(WsPostError::Closed(_)))
            }));
        }
        for h in handles {
            assert!(h.await.unwrap());
        }
        hub.detach("stress done");
        let _ = srv.await;
        assert!(hub.pending.lock().unwrap().is_empty(), "pending map must have zero leaked entries");
    }

    #[tokio::test]
    async fn ws_post_hub_10000_request_storm_no_leaks_or_double_orders() {
        let hub = std::sync::Arc::new(WsPostHub::new());
        let mut total_ok = 0usize;
        let mut total_not_connected = 0usize;
        let mut total_closed = 0usize;

        // 100 reconnect epochs x 100 requests = 10,000 total RPC requests
        for epoch in 0..100usize {
            if epoch % 5 == 0 {
                // Disconnected phase: every request MUST return NotConnected (safe to fallback REST)
                for _ in 0..100 {
                    let id = hub.next_req_id().to_string();
                    match hub.request(id, "{}".into(), Duration::from_millis(20)).await {
                        Err(WsPostError::NotConnected) => total_not_connected += 1,
                        other => panic!("expected NotConnected while detached, got {other:?}"),
                    }
                }
                continue;
            }
            let mut rx = hub.attach();
            let hub_srv = hub.clone();
            let detach_mid = epoch % 4 == 0;
            let srv = tokio::spawn(async move {
                let mut seen = 0usize;
                while let Some(req) = rx.recv().await {
                    seen += 1;
                    hub_srv.register_pending(req.id.clone(), req.reply);
                    if detach_mid && seen > 50 {
                        hub_srv.detach("mid-flight disconnect");
                        break;
                    }
                    hub_srv.resolve(&req.id, Ok(serde_json::json!({"ok": true})));
                    if seen == 100 {
                        break;
                    }
                }
            });
            let mut handles = Vec::with_capacity(100);
            for _ in 0..100 {
                let h = hub.clone();
                handles.push(tokio::spawn(async move {
                    let id = h.next_req_id().to_string();
                    h.request(id, "{}".into(), Duration::from_millis(200)).await
                }));
            }
            for h in handles {
                match h.await.unwrap() {
                    Ok(_) => total_ok += 1,
                    Err(WsPostError::NotConnected) | Err(WsPostError::SendFailed) => total_not_connected += 1,
                    Err(WsPostError::Closed(_)) => total_closed += 1,
                    Err(WsPostError::Timeout) => panic!("unexpected timeout in fast storm"),
                }
            }
            let _ = srv.await;
            hub.detach("epoch end");
            assert_eq!(hub.pending.lock().unwrap().len(), 0);
        }
        assert_eq!(total_ok + total_not_connected + total_closed, 10_000);
        assert!(total_ok > 5_000);
        assert!(total_not_connected >= 2_000);
        assert!(total_closed > 0);
    }
}
