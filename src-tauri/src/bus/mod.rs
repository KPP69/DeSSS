use crate::core::util::{MutexExt, RwLockExt};
use crate::core::types::{AccountLive, OrderBook, OrderInfo};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::{broadcast, Notify};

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

type BookMap = HashMap<String, HashMap<String, Arc<OrderBook>>>;
type NotifyMap = HashMap<String, HashMap<String, Arc<Notify>>>;

/// Dual-channel EventBus (v4.0):
/// - Control events (`OrderUpdate`, `AccountLive`, `Log`, `CatalogUpdated`) flow
///   on `control_tx` so high-frequency orderbook traffic can never lag or drop
///   critical order/account updates.
/// - OrderBook snapshots are stored in a two-level `HashMap` for zero-allocation
///   `get_book(exchange, symbol)` reads, broadcast on `book_tx` for UI forwarding,
///   and wake per-key `Notify` handles in `<1ms` for event-driven strategy actors.
#[derive(Clone)]
pub struct EventBus {
    control_tx: broadcast::Sender<AppEvent>,
    book_tx: broadcast::Sender<OrderBook>,
    latest_books: Arc<RwLock<BookMap>>,
    book_notifiers: Arc<RwLock<NotifyMap>>,
    recent_logs: Arc<Mutex<VecDeque<LogEntry>>>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(16);
        let (control_tx, _) = broadcast::channel(cap);
        let (book_tx, _) = broadcast::channel(cap);
        Self {
            control_tx,
            book_tx,
            latest_books: Default::default(),
            book_notifiers: Default::default(),
            recent_logs: Default::default(),
        }
    }

    pub fn publish(&self, e: AppEvent) {
        if let AppEvent::Book(b) = e {
            let arc_book = Arc::new(b.clone());
            { let mut m = self.latest_books.write_ok();
                m.entry(b.adapter_id.clone())
                    .or_default()
                    .insert(b.symbol.clone(), arc_book);
            }
            { let n = self.book_notifiers.read_ok();
                if let Some(notify) = n.get(&b.adapter_id).and_then(|s| s.get(&b.symbol)) {
                    notify.notify_waiters();
                }
            }
            let _ = self.book_tx.send(b);
            return;
        }
        let _ = self.control_tx.send(e);
    }

    /// Subscribe to control events (`AccountLive`, `OrderUpdate`, `Log`, `CatalogUpdated`).
    pub fn subscribe(&self) -> broadcast::Receiver<AppEvent> {
        self.control_tx.subscribe()
    }

    /// Subscribe to orderbook frames (separate channel so book floods never lag control events).
    pub fn subscribe_books(&self) -> broadcast::Receiver<OrderBook> {
        self.book_tx.subscribe()
    }

    /// Per-`(adapter_id, symbol)` wakeup notifier for event-driven strategy actors (`<1ms`).
    pub fn book_notify(&self, adapter_id: &str, symbol: &str) -> Arc<Notify> {
        { let r = self.book_notifiers.read_ok();
            if let Some(n) = r.get(adapter_id).and_then(|s| s.get(symbol)) {
                return Arc::clone(n);
            }
        }
        let mut w = self
            .book_notifiers
            .write()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            w.entry(adapter_id.to_string())
                .or_default()
                .entry(symbol.to_string())
                .or_insert_with(|| Arc::new(Notify::new())),
        )
    }

    /// Zero-allocation O(1) lookup of the latest cached book for `(adapter_id, symbol)`.
    pub fn get_book(&self, adapter_id: &str, symbol: &str) -> Option<Arc<OrderBook>> {
        let m = self.latest_books.read_ok();
        m.get(adapter_id)?.get(symbol).cloned()
    }

    /// One runtime log line for the in-app console drawer (level:
    /// "info" | "warn" | "error"). Retained (newest 300) so a refresh
    /// restores the console, and published so the drawer sees it live.
    pub fn log(&self, level: &str, source: &str, message: String) {
        let message = crate::net::redact_url_query(&message);
        let line = LogEntry {
            level: level.to_string(),
            source: source.to_string(),
            message,
            ts: chrono::Utc::now().timestamp_millis(),
        };
        { let mut logs = self.recent_logs.lock_ok();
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
            .map(|m| {
                m.values()
                    .flat_map(|by_sym| by_sym.values().map(|b| (**b).clone()))
                    .collect()
            })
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
