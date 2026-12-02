use crate::core::types::{AccountLive, OrderBook, OrderInfo};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::broadcast;
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum AppEvent {
    Book(OrderBook),
    AccountLive(AccountLive),
    OrderUpdate(OrderInfo),
    Log(LogEntry),
    /// The market catalog stored new rows (background refresh or
    /// staleness fallback): the Data page re-searches once.
    CatalogUpdated,
}
/// One runtime log line (console drawer). Kept in the bus so a refresh
/// can restore the recent console via the runtime snapshot.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogEntry {
    pub level: String,
    pub source: String,
    pub message: String,
    pub ts: i64,
}
#[derive(Clone)]
pub struct EventBus {
    tx: broadcast::Sender<AppEvent>,
    latest_books: Arc<RwLock<HashMap<(String, String), Arc<OrderBook>>>>,
    recent_logs: Arc<Mutex<std::collections::VecDeque<LogEntry>>>,
}
impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self {
            tx,
            latest_books: Default::default(),
            recent_logs: Default::default(),
        }
    }
    pub fn publish(&self, e: AppEvent) {
        if let AppEvent::Book(b) = &e {
            if let Ok(mut m) = self.latest_books.write() {
                m.insert(
                    (b.adapter_id.clone(), b.symbol.clone()),
                    Arc::new(b.clone()),
                );
            }
        }
        let _ = self.tx.send(e);
    }
    pub fn subscribe(&self) -> broadcast::Receiver<AppEvent> {
        self.tx.subscribe()
    }
    /// O(1) lookup of the latest cached book for `(adapter_id, symbol)`.
    pub fn get_book(&self, adapter_id: &str, symbol: &str) -> Option<Arc<OrderBook>> {
        let m = self.latest_books.read().ok()?;
        m.get(&(adapter_id.to_string(), symbol.to_string())).cloned()
    }
    /// One runtime log line for the in-app console drawer (level:
    /// "info" | "warn" | "error"). Retained (newest 300) so a refresh
    /// restores the console, and published so the drawer sees it live.
    /// URL query parameters are cut before the line is stored: a signed
    /// request's `signature` must never land in the console (see
    /// `crate::net::redact_url_query`).
    pub fn log(&self, level: &str, source: &str, message: String) {
        let message = crate::net::redact_url_query(&message);
        let line = LogEntry {
            level: level.to_string(),
            source: source.to_string(),
            message,
            ts: chrono::Utc::now().timestamp_millis(),
        };
        if let Ok(mut logs) = self.recent_logs.lock() {
            logs.push_back(line.clone());
            while logs.len() > 300 {
                logs.pop_front();
            }
        }
        self.publish(AppEvent::Log(line));
    }
    /// Latest book per market, for the runtime snapshot after a refresh.
    pub fn snapshot_books(&self) -> Vec<OrderBook> {
        self.latest_books
            .read()
            .map(|m| m.values().map(|b| (**b).clone()).collect())
            .unwrap_or_default()
    }
    /// Recent log lines, newest first, for the runtime snapshot.
    pub fn snapshot_logs(&self) -> Vec<LogEntry> {
        self.recent_logs
            .lock()
            .map(|logs| logs.iter().rev().cloned().collect())
            .unwrap_or_default()
    }
}
impl Default for EventBus {
    fn default() -> Self {
        Self::new(4096)
    }
}
