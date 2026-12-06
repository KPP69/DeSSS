//! Shared venue formatting, parsing, and cool-down helpers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};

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

/// Normalize a Unix timestamp (seconds, milliseconds, or microseconds) to ms.
pub(crate) fn to_ms(ts: i64) -> i64 {
    if ts > 100_000_000_000_000 {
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
                // M16: surface 418/429 cool-downs as `RateLimited` so C7 never fires a
                // follow-up REST query during an active rate-limit window.
                if matches!(code, Some(418) | Some(429)) {
                    return Err(VenueError::RateLimited { code, msg });
                }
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


/// Per-connection session timestamps for private account WebSockets.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AccountWsSession {
    pub(crate) connected_at: Instant,
    pub(crate) last_frame: Option<Instant>,
    pub(crate) first_frame_ms: Option<u128>,
}

/// Shared private account WebSocket health state machine.
/// Starts degraded until the first live frame arrives; degrades when
/// disconnected or silent past `degraded_after`; flags zombie sockets
/// silent past `silence_disconnect`.
pub(crate) struct AccountWsState {
    pub(crate) session: Option<AccountWsSession>,
    pub(crate) degraded: bool,
    pub(crate) degraded_after: Duration,
    pub(crate) silence_disconnect: Duration,
}

impl Default for AccountWsState {
    fn default() -> Self {
        Self::new(
            crate::net::ws::WS_DEGRADED_AFTER,
            crate::net::ws::WS_SILENCE_DISCONNECT,
        )
    }
}

impl AccountWsState {
    pub(crate) fn new(degraded_after: Duration, silence_disconnect: Duration) -> Self {
        Self {
            session: None,
            degraded: true,
            degraded_after,
            silence_disconnect,
        }
    }

    pub(crate) fn on_connect(&mut self, now: Instant) {
        self.session = Some(AccountWsSession {
            connected_at: now,
            last_frame: None,
            first_frame_ms: None,
        });
    }

    pub(crate) fn on_frame(&mut self, now: Instant) {
        match &mut self.session {
            Some(s) => s.last_frame = Some(now),
            None => {
                self.session = Some(AccountWsSession {
                    connected_at: now,
                    last_frame: Some(now),
                    first_frame_ms: None,
                });
            }
        }
    }

    pub(crate) fn on_disconnect(&mut self) {
        self.session = None;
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

    pub(crate) fn is_healthy(&self) -> bool {
        !self.degraded && self.session.is_some()
    }
}

/// Shared outbound RPC hub for sending signed write frames (place/cancel/leverage)
/// over an active private WebSocket and awaiting correlated responses by `id`
/// with a bounded timeout (default 3s) before falling back to REST.
#[derive(Default)]
pub(crate) struct WsRpcHub {
    tx: Mutex<Option<mpsc::UnboundedSender<String>>>,
    pending: Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>,
}

impl WsRpcHub {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Attach a fresh WS outbound channel when a private WS session connects.
    pub(crate) fn attach(&self, tx: mpsc::UnboundedSender<String>) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
    }

    /// Detach on disconnect and fail all in-flight RPC waiters immediately so
    /// callers can fall back or reconcile without waiting for timeout.
    pub(crate) fn detach(&self, reason: &str) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        for (_, waiter) in map.drain() {
            let _ = waiter.send(Err(reason.to_string()));
        }
    }

    /// True when an outbound WS channel is currently attached.
    pub(crate) fn is_connected(&self) -> bool {
        self.tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|t| !t.is_closed())
    }

    /// Resolve a pending RPC waiter by stringified request `id`.
    /// Returns `true` if a waiter matched.
    pub(crate) fn resolve(&self, id: &str, payload: Value) -> bool {
        let waiter = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        if let Some(w) = waiter {
            let _ = w.send(Ok(payload));
            true
        } else {
            false
        }
    }

    /// Send one JSON frame over the attached WS and wait up to `timeout` for
    /// the matching `id` response. Returns `Err(WsRpcErr::NotConnected)` if no
    /// WS is attached (safe to fall back to REST before any wire send), or
    /// `Err(WsRpcErr::Timeout)` / `Err(WsRpcErr::Disconnected(_))` after send.
    pub(crate) async fn call(
        &self,
        id: String,
        frame: String,
        timeout: Duration,
    ) -> Result<Value, WsRpcErr> {
        let tx = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        let Some(tx) = tx else {
            return Err(WsRpcErr::NotConnected);
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone(), resp_tx);
        if tx.send(frame).is_err() {
            self.pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&id);
            return Err(WsRpcErr::NotConnected);
        }
        match tokio::time::timeout(timeout, resp_rx).await {
            Ok(Ok(Ok(val))) => Ok(val),
            Ok(Ok(Err(reason))) => Err(WsRpcErr::Disconnected(reason)),
            Ok(Err(_)) => Err(WsRpcErr::Disconnected("WS RPC 通道已关闭".to_string())),
            Err(_) => {
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&id);
                Err(WsRpcErr::Timeout)
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum WsRpcErr {
    /// WS was not connected — frame was never sent, safe to fall back to REST.
    NotConnected,
    /// Frame was sent on the wire, but no response arrived within timeout.
    Timeout,
    /// Socket dropped while awaiting response.
    Disconnected(String),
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
    fn account_ws_state_tracks_degraded_and_zombie_thresholds() {
        let mut st = AccountWsState::new(Duration::from_secs(10), Duration::from_secs(60));
        let t0 = Instant::now();
        assert!(st.is_degraded_at(t0));
        assert!(!st.is_zombie_at(t0));
        st.on_connect(t0);
        assert!(st.is_degraded_at(t0));
        st.on_frame(t0 + Duration::from_secs(1));
        st.degraded = false;
        assert!(st.is_healthy());
        assert!(!st.is_degraded_at(t0 + Duration::from_secs(10)));
        assert!(st.is_degraded_at(t0 + Duration::from_secs(11)));
        assert!(!st.is_zombie_at(t0 + Duration::from_secs(60)));
        assert!(st.is_zombie_at(t0 + Duration::from_secs(61)));
        st.on_disconnect();
        assert!(!st.is_healthy());
        assert!(st.is_degraded_at(t0 + Duration::from_secs(2)));
    }

    #[tokio::test]
    async fn ws_rpc_hub_resolves_and_detaches_cleanly() {
        let hub = WsRpcHub::new();
        assert!(!hub.is_connected());
        assert!(matches!(
            hub.call("1".into(), "{}".into(), Duration::from_millis(50)).await,
            Err(WsRpcErr::NotConnected)
        ));
        let (tx, mut rx) = mpsc::unbounded_channel();
        hub.attach(tx);
        assert!(hub.is_connected());
        let h_task = tokio::spawn(async move {
            let sent = rx.recv().await.unwrap();
            assert_eq!(sent, r#"{"id":1}"#);
        });
        let call_fut = hub.call("1".into(), r#"{"id":1}"#.into(), Duration::from_secs(1));
        let resolve_fut = async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(hub.resolve("1", serde_json::json!({"ok": true})));
        };
        let (res, _) = tokio::join!(call_fut, resolve_fut);
        h_task.await.unwrap();
        assert_eq!(res.unwrap()["ok"], true);
        hub.detach("closed");
        assert!(!hub.is_connected());
    }

    /// C6 / D2 / P5: verify `run_rest_poll_loop` runs an initial poll, coalesces
    /// wakes arriving during post-fill grace into 1 poll after grace ends, and
    /// aborts immediately on `stop.notify_waiters()`.
    #[tokio::test]
    async fn rest_poll_loop_coalesces_wakes_and_stops_cleanly() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::Arc;

        let running = Arc::new(AtomicBool::new(true));
        let wake = Arc::new(tokio::sync::Notify::new());
        let stop = Arc::new(tokio::sync::Notify::new());
        let last_poll = Arc::new(Mutex::new(None));
        let reconcile = Arc::new(crate::market::reconcile::ReconcileState::new());
        let polls = Arc::new(AtomicUsize::new(0));

        // Put `acc-1` near the end of its 5s grace (4.92s ago => ~80ms left).
        reconcile.note_fill_at("acc-1", Instant::now() - Duration::from_millis(4920));

        let r2 = Arc::clone(&running);
        let w2 = Arc::clone(&wake);
        let s2 = Arc::clone(&stop);
        let lp2 = Arc::clone(&last_poll);
        let rec2 = Arc::clone(&reconcile);
        let p2 = Arc::clone(&polls);
        let handle = tokio::spawn(async move {
            run_rest_poll_loop(
                "acc-1",
                Duration::from_millis(20),
                &r2,
                &w2,
                &s2,
                &lp2,
                &rec2,
                || true, // healthy WS: 30s cadence won't fire on its own
                || {
                    let lp = Arc::clone(&lp2);
                    let p = Arc::clone(&p2);
                    async move {
                        *lp.lock().unwrap() = Some(Instant::now());
                        p.fetch_add(1, Ordering::SeqCst);
                    }
                },
            )
            .await;
        });

        // Wait for initial poll, then fire multiple wakes inside grace.
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        wake.notify_one();
        tokio::time::sleep(Duration::from_millis(10)).await;
        wake.notify_one();

        // Wait past the ~80ms remaining grace + 20ms min-gap.
        tokio::time::sleep(Duration::from_millis(160)).await;
        assert_eq!(
            polls.load(Ordering::SeqCst),
            2,
            "multiple wakes during grace must coalesce into exactly 1 post-grace poll"
        );

        // Stop must exit the loop promptly.
        running.store(false, Ordering::SeqCst);
        stop.notify_waiters();
        tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("loop exits promptly on stop")
            .expect("task clean");
    }
}


/// Healthy private-WS periodic REST reconciliation cadence (30s):
/// keeps live state verified without burning 10s rate-limit budgets, while
/// degraded / disconnected WS keeps 1s (Lighter 1.05s) takeover cadence.
pub(crate) const HEALTHY_REST_POLL_INTERVAL: Duration = Duration::from_secs(30);

/// Shared REST account poll loop across all 4 venues (D2 + P5 + C6):
/// - Healthy private WS: reconcile every `HEALTHY_REST_POLL_INTERVAL` (30s).
/// - Degraded / disconnected private WS: poll every `poll_interval` (1s; Lighter 1.05s)
///   so positions are never blind during WS drops.
/// - `wake_sync` during 5s post-fill grace: coalesce inside the loop by waiting
///   `grace_remaining_ms` (interruptible by `stop`) instead of dropping the wake
///   or spawning per-fill timers — turning N fills inside 5s into 1 authoritative REST sync.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_rest_poll_loop<F, Fut, H>(
    account_id: &str,
    poll_interval: Duration,
    running: &AtomicBool,
    wake: &tokio::sync::Notify,
    stop: &tokio::sync::Notify,
    last_poll: &Mutex<Option<Instant>>,
    reconcile: &crate::market::reconcile::ReconcileState,
    ws_healthy: H,
    mut poll_once: F,
) where
    H: Fn() -> bool,
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    poll_once().await;
    let mut tick = tokio::time::interval(poll_interval);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    while running.load(Ordering::SeqCst) {
        let woken = tokio::select! {
            _ = tick.tick() => false,
            _ = wake.notified() => true,
            _ = stop.notified() => break,
        };
        if !running.load(Ordering::SeqCst) {
            break;
        }
        let due = last_poll
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .map(|t| t.elapsed() >= HEALTHY_REST_POLL_INTERVAL)
            .unwrap_or(true);
        if !woken && ws_healthy() && !due {
            continue;
        }
        if woken {
            // C6: wait out any active post-fill grace window inside the loop
            // (re-checking in case another fill extended the window) so N fills
            // within 5s coalesce into 1 post-grace authoritative REST sync.
            loop {
                let grace_ms = reconcile.grace_remaining_ms(account_id);
                if grace_ms <= 0 {
                    break;
                }
                let sleep_dur = Duration::from_millis(grace_ms as u64 + 5);
                tokio::select! {
                    _ = tokio::time::sleep(sleep_dur) => {}
                    _ = stop.notified() => return,
                }
                if !running.load(Ordering::SeqCst) {
                    return;
                }
            }
            let wait = last_poll
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .and_then(|t| poll_interval.checked_sub(t.elapsed()));
            if let Some(d) = wait {
                tokio::select! {
                    _ = tokio::time::sleep(d) => {}
                    _ = stop.notified() => return,
                }
            }
            // C6: drain any extra permit stored on `wake` while we waited out
            // grace / min-gap so N fills during grace produce exactly 1 poll.
            tokio::select! {
                biased;
                _ = wake.notified() => {}
                _ = std::future::ready(()) => {}
            }
        }
        if !running.load(Ordering::SeqCst) {
            break;
        }
        poll_once().await;
    }
}

/// Shared private-WS disconnect / degrade / health-tick / heartbeat lifecycle
/// across all 4 venue `account_ws` adapters (eliminates 4x identical state-machine code).
pub(crate) trait AccountWsLifecycle {
    fn ws_state_lock(&self) -> &Mutex<AccountWsState>;
    fn live_map_ref(&self) -> &std::sync::RwLock<HashMap<String, crate::core::types::AccountLive>>;
    fn ws_account_id(&self) -> &str;
    fn ws_account_tag(&self) -> String;
    fn ws_log(&self, level: &str, msg: String);
    fn ws_publish_live(&self, source: &'static str);

    fn mark_ws_disconnected(&self) {
        {
            let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
            st.on_disconnect();
        }
        self.set_ws_degraded("WS 已断开");
    }

    fn set_ws_degraded(&self, reason: &str) {
        let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
        if st.degraded {
            return;
        }
        st.degraded = true;
        drop(st);
        self.ws_log(
            "warn",
            format!(
                "[私有 WS] {} 数据降级：{reason}，切换 REST 兜底",
                self.ws_account_tag()
            ),
        );
        self.ws_publish_live("rest");
    }

    fn ws_health_tick(&self) {
        let now = Instant::now();
        let degraded_now = self
            .ws_state_lock()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_degraded_at(now);
        if degraded_now {
            self.set_ws_degraded("WS 10 秒无帧");
        } else {
            self.touch_live_ts();
        }
    }

    fn touch_live_ts(&self) {
        if let Ok(mut map) = self.live_map_ref().write() {
            if let Some(entry) = map.get_mut(self.ws_account_id()) {
                entry.ts = crate::core::util::now_ms();
            }
        }
    }
}
