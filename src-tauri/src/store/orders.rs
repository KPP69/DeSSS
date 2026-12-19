//! Order records + fills: in-memory cache with optional SQLite persistence
//! for terminal orders (`order_history`) and live `AppEvent::OrderUpdate`
//! push over the `EventBus`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use crate::bus::{AppEvent, EventBus};
use crate::core::types::{Order, OrderInfo, OrderStatus, TradeInfo};
use crate::data_engine::DataEngine;

/// Maximum number of terminal orders retained in RAM before evicting oldest.
const MAX_TERMINAL_ORDERS: usize = 500;

/// Maximum number of per-order fill watermarks retained in RAM so WS-only
/// operation without local terminal orders stays bounded.
const MAX_FILL_WATERMARKS: usize = 2048;

/// Dust epsilon for cumulative fill watermark comparisons (prevents IEEE 754
/// `0.1 + 0.2 - 0.3` phantom deltas).
const FILL_WATERMARK_EPS: f64 = 1e-12;

/// Unified per-`(account_id, order_key)` fill deduplication ledger covering
/// both cumulative REST/HTTP fill totals (`note_applied_cum_fill`) and
/// individual WS trade executions (`note_applied_trade_fill`).
#[derive(Debug, Clone, Default)]
struct OrderFillWatermark {
    applied_cum_qty: f64,
    ws_fill_sum: f64,
    seen_trade_ids: HashSet<String>,
    last_seq: u64,
}

/// RAII guard marking a `client_order_id` as having an in-flight `place_order`
/// network call so background reconciliation does not strike `UNKNOWN_OID`
/// before the exchange responds.
pub struct InFlightGuard<'a> {
    store: &'a OrderStore,
    cloid: String,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        crate::core::util::lock_recover(&self.store.in_flight_writes).remove(&self.cloid);
    }
}

/// Order store: the execution engine owns it. Orders are keyed by client
/// order id (cloid); fills are kept per cloid. When constructed with
/// [`OrderStore::with_runtime`], terminal orders are persisted to SQLite
/// `order_history` (hydrated up to 500 on startup) and every order mutation
/// emits `AppEvent::OrderUpdate` on the bus.
pub struct OrderStore {
    orders: RwLock<HashMap<String, OrderInfo>>,
    fills: RwLock<HashMap<String, Vec<TradeInfo>>>,
    /// `unknownOid` strikes per cloid (F4): (count, last strike ms).
    /// In-memory, cumulative, reset on restart.
    unresolved_attempts: std::sync::Mutex<HashMap<String, (u32, i64)>>,
    /// Unified per-`(account_id, order_key)` fill-dedup ledger. Preserved across
    /// `note_snapshot` so partial fills spanning a snapshot never double-count
    /// pre-snapshot volume; pruned boundedly (`MAX_FILL_WATERMARKS`) and on
    /// terminal order eviction.
    fill_watermarks: std::sync::Mutex<HashMap<(String, String), OrderFillWatermark>>,
    /// Monotonic touch counter for bounded LRU/FIFO pruning of `fill_watermarks`.
    fill_watermark_seq: std::sync::atomic::AtomicU64,
    /// Client order IDs currently inside an in-flight `adapter.place_order` call.
    in_flight_writes: std::sync::Mutex<HashSet<String>>,
    /// D10 §4/§5: local receipt time of the latest snapshot, per
    /// account (monotonic clock — exchange timestamps drift).
    last_snapshot_at: std::sync::Mutex<HashMap<String, Instant>>,
    /// B1: per-cloid wakeups for maker-then-hedge / fill waiters.
    order_notifiers: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Notify>>>,
    /// B6: secondary index `(account_id, order_id) -> client_order_id` for O(1)
    /// account-isolated lookups (prevents cross-venue/cross-account oid collisions).
    oid_to_cloid: RwLock<HashMap<(String, String), String>>,
    /// P4: FIFO queue of terminal order `client_order_id`s for O(1) amortized
    /// eviction when RAM cap (`MAX_TERMINAL_ORDERS`) is exceeded.
    /// Lock ordering: only acquired inside `self.orders` write lock.
    terminal_queue: std::sync::Mutex<VecDeque<String>>,
    /// B6: count of terminal orders in `self.orders` so eviction only runs
    /// when `> MAX_TERMINAL_ORDERS`.
    terminal_count: std::sync::atomic::AtomicUsize,
    db: Option<Arc<DataEngine>>,
    bus: Option<EventBus>,
}

impl Default for OrderStore {
    fn default() -> Self {
        Self::new()
    }
}

impl OrderStore {
    pub fn new() -> Self {
        Self {
            orders: RwLock::new(HashMap::new()),
            fills: RwLock::new(HashMap::new()),
            unresolved_attempts: std::sync::Mutex::new(HashMap::new()),
            fill_watermarks: std::sync::Mutex::new(HashMap::new()),
            fill_watermark_seq: std::sync::atomic::AtomicU64::new(0),
            in_flight_writes: std::sync::Mutex::new(HashSet::new()),
            last_snapshot_at: std::sync::Mutex::new(HashMap::new()),
            order_notifiers: std::sync::Mutex::new(HashMap::new()),
            oid_to_cloid: RwLock::new(HashMap::new()),
            terminal_queue: std::sync::Mutex::new(VecDeque::new()),
            terminal_count: std::sync::atomic::AtomicUsize::new(0),
            db: None,
            bus: None,
        }
    }

    /// Runtime constructor: hydrates up to 500 recent terminal orders from
    /// SQLite `order_history` and enables persistence + `OrderUpdate` push.
    pub fn with_runtime(db: Arc<DataEngine>, bus: EventBus) -> Self {
        let mut initial = HashMap::new();
        let mut oid_idx = HashMap::new();
        let mut hydrated_terminal: Vec<(i64, String)> = Vec::new();
        for o in db.load_order_history(MAX_TERMINAL_ORDERS) {
            if o.status.is_terminal() {
                hydrated_terminal.push((o.updated_at, o.client_order_id.clone()));
            }
            if !o.order_id.is_empty() {
                oid_idx.insert(
                    (o.account_id.clone(), o.order_id.clone()),
                    o.client_order_id.clone(),
                );
            }
            initial.insert(o.client_order_id.clone(), o);
        }
        hydrated_terminal.sort_by_key(|(ts, _)| *ts);
        let term_count = hydrated_terminal.len();
        let terminal_queue: VecDeque<String> = hydrated_terminal
            .into_iter()
            .map(|(_, cloid)| cloid)
            .collect();
        let mut initial_fills: HashMap<String, Vec<TradeInfo>> = HashMap::new();
        for f in db.load_trade_fills(1000) {
            let key = if f.client_order_id.is_empty() {
                f.order_id.clone()
            } else {
                f.client_order_id.clone()
            };
            let entry = initial_fills.entry(key).or_default();
            if !entry.iter().any(|e| e.trade_id == f.trade_id) {
                entry.push(f);
            }
        }
        Self {
            orders: RwLock::new(initial),
            fills: RwLock::new(initial_fills),
            unresolved_attempts: std::sync::Mutex::new(HashMap::new()),
            fill_watermarks: std::sync::Mutex::new(HashMap::new()),
            fill_watermark_seq: std::sync::atomic::AtomicU64::new(0),
            in_flight_writes: std::sync::Mutex::new(HashSet::new()),
            last_snapshot_at: std::sync::Mutex::new(HashMap::new()),
            order_notifiers: std::sync::Mutex::new(HashMap::new()),
            oid_to_cloid: RwLock::new(oid_idx),
            terminal_queue: std::sync::Mutex::new(terminal_queue),
            terminal_count: std::sync::atomic::AtomicUsize::new(term_count),
            db: Some(db),
            bus: Some(bus),
        }
    }

    /// B1: return (or create) a `Notify` for `cloid`. Call BEFORE checking
    /// `get(cloid)` so no update between check and `.notified().await` is lost.
    pub fn notifier_for(&self, cloid: &str) -> Arc<tokio::sync::Notify> {
        let notify = {
            let mut m = crate::core::util::lock_recover(&self.order_notifiers);
            m.entry(cloid.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Notify::new()))
                .clone()
        };
        // Drop `order_notifiers` before reading `self.orders` (never nest locks).
        let already_terminal = crate::core::util::read_recover(&self.orders)
            .get(cloid)
            .map(|o| o.status.is_terminal())
            .unwrap_or(false);
        if already_terminal {
            if let Some(n) = crate::core::util::lock_recover(&self.order_notifiers).remove(cloid) {
                n.notify_waiters();
            }
            notify.notify_waiters();
        }
        notify
    }

    /// Emit `OrderUpdate` on the bus, wake any `notifier_for(cloid)` waiters,
    /// persist terminal orders to SQLite, and cap terminal orders in RAM.
    /// Must be called without holding `self.orders` lock.
    fn after_order_change(&self, order: &OrderInfo) {
        if !order.order_id.is_empty() {
            crate::core::util::write_recover(&self.oid_to_cloid).insert(
                (order.account_id.clone(), order.order_id.clone()),
                order.client_order_id.clone(),
            );
            self.migrate_fill_watermark(
                &order.account_id,
                &order.client_order_id,
                &order.order_id,
            );
        }
        {
            let mut m = crate::core::util::lock_recover(&self.order_notifiers);
            if order.status.is_terminal() {
                if let Some(n) = m.remove(&order.client_order_id) {
                    n.notify_waiters();
                }
            } else if let Some(n) = m.get(&order.client_order_id) {
                n.notify_waiters();
            }
        }
        if let Some(bus) = &self.bus {
            bus.publish(AppEvent::OrderUpdate(order.clone()));
        }
        if order.status.is_terminal() {
            if let Some(db) = &self.db {
                db.save_order_history(order);
            }
            if self.terminal_count.load(std::sync::atomic::Ordering::Acquire) > MAX_TERMINAL_ORDERS
            {
                self.evict_old_terminal_orders();
            }
        }
    }

    fn evict_old_terminal_orders(&self) {
        let evicted: Vec<(String, String, String)> = {
            let mut m = crate::core::util::write_recover(&self.orders);
            let mut q = crate::core::util::lock_recover(&self.terminal_queue);
            let total_terminal = q.len();
            if total_terminal <= MAX_TERMINAL_ORDERS {
                self.terminal_count
                    .store(total_terminal, std::sync::atomic::Ordering::Release);
                return;
            }
            let to_drop = total_terminal - MAX_TERMINAL_ORDERS;
            let mut dropped = Vec::with_capacity(to_drop);
            while q.len() > MAX_TERMINAL_ORDERS {
                let Some(key) = q.pop_front() else {
                    break;
                };
                if let Some(removed) = m.remove(&key) {
                    dropped.push((key, removed.order_id, removed.account_id));
                }
            }
            self.terminal_count
                .store(q.len(), std::sync::atomic::Ordering::Release);
            dropped
        };
        if !evicted.is_empty() {
            {
                let mut f = crate::core::util::write_recover(&self.fills);
                for (cloid, oid, acc) in &evicted {
                    f.remove(cloid);
                    if !oid.is_empty() {
                        if let Some(trades) = f.get_mut(oid) {
                            trades.retain(|t| t.account_id != *acc);
                            if trades.is_empty() {
                                f.remove(oid);
                            }
                        }
                    }
                }
            }
            {
                let mut idx = crate::core::util::write_recover(&self.oid_to_cloid);
                for (_, oid, acc) in &evicted {
                    if !oid.is_empty() {
                        idx.remove(&(acc.clone(), oid.clone()));
                    }
                }
            }
            {
                let mut notifiers = crate::core::util::lock_recover(&self.order_notifiers);
                for (cloid, _, _) in &evicted {
                    notifiers.remove(cloid);
                }
            }
            {
                let mut wm = crate::core::util::lock_recover(&self.fill_watermarks);
                for (cloid, oid, acc) in &evicted {
                    wm.remove(&(acc.clone(), cloid.clone()));
                    if !oid.is_empty() {
                        wm.remove(&(acc.clone(), oid.clone()));
                    }
                }
                Self::prune_fill_watermarks_locked(&mut wm, None);
            }
        }
    }

    fn prune_fill_watermarks_locked(
        map: &mut HashMap<(String, String), OrderFillWatermark>,
        keep_key: Option<&(String, String)>,
    ) {
        if map.len() <= MAX_FILL_WATERMARKS {
            return;
        }
        let target = MAX_FILL_WATERMARKS / 2;
        let drop_count = map.len().saturating_sub(target);
        let mut ordered: Vec<(u64, (String, String))> = map
            .iter()
            .map(|(k, v)| (v.last_seq, k.clone()))
            .collect();
        ordered.sort_by_key(|(seq, _)| *seq);
        for (_, k) in ordered.into_iter().take(drop_count) {
            if keep_key != Some(&k) {
                map.remove(&k);
            }
        }
    }

    /// Mark `cloid` as having an in-flight `place_order` network call.
    /// Automatically cleared when the returned [`InFlightGuard`] drops.
    pub fn mark_in_flight(&self, cloid: String) -> InFlightGuard<'_> {
        crate::core::util::lock_recover(&self.in_flight_writes).insert(cloid.clone());
        InFlightGuard { store: self, cloid }
    }

    /// True while `cloid` currently has an in-flight `place_order` network call.
    pub fn is_in_flight(&self, cloid: &str) -> bool {
        crate::core::util::lock_recover(&self.in_flight_writes).contains(cloid)
    }

    /// Track monotonic cumulative filled qty per `(account_id, order_key)` and
    /// return the newly filled increment `(cum_qty - prev).max(0.0)`.
    /// Preserved across `note_snapshot`; pruned boundedly (`MAX_FILL_WATERMARKS`)
    /// and when terminal orders are evicted.
    pub fn note_applied_cum_fill(&self, account_id: &str, order_key: &str, cum_qty: f64) -> f64 {
        if !cum_qty.is_finite() || cum_qty <= 0.0 || order_key.is_empty() {
            return 0.0;
        }
        let seq = self
            .fill_watermark_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let key = (account_id.to_string(), order_key.to_string());
        let mut m = crate::core::util::lock_recover(&self.fill_watermarks);
        let delta = {
            let entry = m.entry(key.clone()).or_default();
            entry.last_seq = seq;
            let d = cum_qty - entry.applied_cum_qty;
            if d > FILL_WATERMARK_EPS {
                entry.applied_cum_qty = cum_qty;
                d
            } else {
                0.0
            }
        };
        if m.len() > MAX_FILL_WATERMARKS {
            Self::prune_fill_watermarks_locked(&mut m, Some(&key));
        }
        delta
    }

    /// Record an individual trade execution (e.g. from private WS `userFills`)
    /// against the unified per-order watermark. Deduplicates by `trade_key` and
    /// reconciles against `applied_cum_qty` so multi-fill IOC sweeps and HTTP
    /// `place_order` / REST `query_order` totals never double-count.
    pub fn note_applied_trade_fill(
        &self,
        account_id: &str,
        order_key: &str,
        trade_key: &str,
        fill_qty: f64,
    ) -> f64 {
        if !fill_qty.is_finite() || fill_qty <= 0.0 || order_key.is_empty() {
            return 0.0;
        }
        let seq = self
            .fill_watermark_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let key = (account_id.to_string(), order_key.to_string());
        let mut m = crate::core::util::lock_recover(&self.fill_watermarks);
        let delta = {
            let entry = m.entry(key.clone()).or_default();
            entry.last_seq = seq;
            if !trade_key.is_empty() && !entry.seen_trade_ids.insert(trade_key.to_string()) {
                0.0
            } else {
                entry.ws_fill_sum += fill_qty;
                let d = entry.ws_fill_sum - entry.applied_cum_qty;
                if d > FILL_WATERMARK_EPS {
                    entry.applied_cum_qty = entry.ws_fill_sum;
                    d
                } else {
                    0.0
                }
            }
        };
        if m.len() > MAX_FILL_WATERMARKS {
            Self::prune_fill_watermarks_locked(&mut m, Some(&key));
        }
        delta
    }

    /// Migrate any fill watermark recorded under `cloid` to `order_id` once the
    /// exchange assigns an `order_id`, merging monotonic state cleanly.
    pub fn migrate_fill_watermark(&self, account_id: &str, cloid: &str, order_id: &str) {
        if cloid.is_empty() || order_id.is_empty() || cloid == order_id {
            return;
        }
        let mut m = crate::core::util::lock_recover(&self.fill_watermarks);
        if let Some(old) = m.remove(&(account_id.to_string(), cloid.to_string())) {
            let dst = m
                .entry((account_id.to_string(), order_id.to_string()))
                .or_default();
            dst.applied_cum_qty = dst.applied_cum_qty.max(old.applied_cum_qty);
            dst.ws_fill_sum = dst.ws_fill_sum.max(old.ws_fill_sum);
            for tid in old.seen_trade_ids {
                dst.seen_trade_ids.insert(tid);
            }
            dst.last_seq = dst.last_seq.max(old.last_seq);
        }
    }

    /// D10 §4: only apply fills received after the latest snapshot.
    /// A fill received before it is already inside it.
    pub fn fill_fresh(&self, account_id: &str, now: Instant) -> bool {
        let m = crate::core::util::lock_recover(&self.last_snapshot_at);
        m.get(account_id).is_none_or(|&t| now > t)
    }

    /// D10 §5: stamp the local receipt time of the latest snapshot while
    /// PRESERVING `fill_watermarks` so partial fills spanning a snapshot never
    /// double-count pre-snapshot volume.
    pub fn note_snapshot(&self, account_id: &str, now: Instant) {
        crate::core::util::lock_recover(&self.last_snapshot_at)
            .insert(account_id.to_string(), now);
    }

    pub fn insert(&self, mut info: OrderInfo) {
        let updated = {
            let mut m = crate::core::util::write_recover(&self.orders);
            let existing = m.get(&info.client_order_id);
            let was_terminal = existing
                .map(|e| e.status.is_terminal())
                .unwrap_or(false);
            if !was_terminal {
                if let Some(prev) = existing {
                    // P1 #6 / #11: enforce monotonic `filled_quantity` unconditionally
                    // (even on terminal transitions such as `Canceled` after a partial fill),
                    // while preserving the incoming terminal status and never regressing
                    // `PartiallyFilled` back to `Open`/`Submitted`/`Unresolved`.
                    if info.filled_quantity < prev.filled_quantity {
                        info.filled_quantity = prev.filled_quantity;
                        info.remaining_quantity = prev.remaining_quantity;
                        if !info.status.is_terminal() {
                            info.status = prev.status;
                        }
                        if prev.average_fill_price.is_some() {
                            info.average_fill_price = prev.average_fill_price;
                        }
                    } else if !info.status.is_terminal()
                        && prev.status == OrderStatus::PartiallyFilled
                        && matches!(
                            info.status,
                            OrderStatus::Pending
                                | OrderStatus::Submitted
                                | OrderStatus::Open
                                | OrderStatus::Unresolved
                        )
                    {
                        info.status = OrderStatus::PartiallyFilled;
                    } else if !info.status.is_terminal()
                        && prev.status == OrderStatus::Open
                        && matches!(
                            info.status,
                            OrderStatus::Pending | OrderStatus::Submitted | OrderStatus::Unresolved
                        )
                    {
                        info.status = OrderStatus::Open;
                    }
                    if info.order_id.is_empty() && !prev.order_id.is_empty() {
                        info.order_id = prev.order_id.clone();
                    }
                    if info.average_fill_price.is_none() {
                        if let Some(prev_avg) = prev.average_fill_price {
                            info.average_fill_price = Some(prev_avg);
                        }
                    }
                }
                if info.status.is_terminal() {
                    let mut q = crate::core::util::lock_recover(&self.terminal_queue);
                    q.push_back(info.client_order_id.clone());
                    self.terminal_count
                        .store(q.len(), std::sync::atomic::Ordering::Release);
                }
                m.insert(info.client_order_id.clone(), info.clone());
                true
            } else {
                false
            }
        };
        if updated {
            self.after_order_change(&info);
        }
    }

    #[cfg(test)]
    pub(crate) fn test_overwrite_order(&self, info: OrderInfo) {
        crate::core::util::write_recover(&self.orders)
            .insert(info.client_order_id.clone(), info);
    }

    pub fn get(&self, cloid: &str) -> Option<OrderInfo> {
        crate::core::util::read_recover(&self.orders).get(cloid).cloned()
    }

    /// Account-isolated O(1) lookup by `(account_id, order_id)` via
    /// `oid_to_cloid` index, preventing cross-venue/cross-account oid collisions.
    pub fn get_by_account_oid(&self, account_id: &str, oid: &str) -> Option<OrderInfo> {
        if oid.is_empty() {
            return None;
        }
        if let Some(cloid) = crate::core::util::read_recover(&self.oid_to_cloid)
            .get(&(account_id.to_string(), oid.to_string()))
            .cloned()
        {
            if let Some(order) = self.get(&cloid) {
                if order.account_id == account_id {
                    return Some(order);
                }
            }
        }
        crate::core::util::read_recover(&self.orders)
            .values()
            .find(|o| o.account_id == account_id && !o.order_id.is_empty() && o.order_id == oid)
            .cloned()
    }

    /// B6: O(N) read-only check without cloning or sorting all orders.
    /// Matches non-trigger in-flight orders (`Pending | Submitted | Open |
    /// PartiallyFilled`) for `origin`, excluding resting TP/SL protection
    /// orders (`trigger_px.is_some()`) and `Unresolved` (checked separately).
    pub fn has_active_for_origin(&self, origin: &str) -> bool {
        crate::core::util::read_recover(&self.orders)
            .values()
            .any(|o| {
                o.origin == origin
                    && o.trigger_px.is_none()
                    && matches!(
                        o.status,
                        OrderStatus::Pending
                            | OrderStatus::Submitted
                            | OrderStatus::Open
                            | OrderStatus::PartiallyFilled
                    )
            })
    }

    /// True when `account_id` has any non-terminal order in the store.
    pub fn has_active_for_account(&self, account_id: &str) -> bool {
        crate::core::util::read_recover(&self.orders)
            .values()
            .any(|o| o.account_id == account_id && !o.status.is_terminal())
    }

    /// Purge all in-memory state associated with `account_id` (orders,
    /// `oid_to_cloid`, fills, `last_snapshot_at`, `fill_watermarks`,
    /// `unresolved_attempts`, `terminal_queue`, and `order_notifiers`).
    pub fn remove_account(&self, account_id: &str) {
        let removed_keys: Vec<(String, String)> = {
            let mut m = crate::core::util::write_recover(&self.orders);
            let mut keys = Vec::new();
            let mut cloid_set = HashSet::new();
            for (cloid, o) in m.iter() {
                if o.account_id == account_id {
                    keys.push((cloid.clone(), o.order_id.clone()));
                    cloid_set.insert(cloid.clone());
                }
            }
            if !cloid_set.is_empty() {
                m.retain(|_, o| o.account_id != account_id);
                let mut q = crate::core::util::lock_recover(&self.terminal_queue);
                q.retain(|cloid| !cloid_set.contains(cloid));
                self.terminal_count
                    .store(q.len(), std::sync::atomic::Ordering::Release);
            }
            keys
        };
        {
            let mut idx = crate::core::util::write_recover(&self.oid_to_cloid);
            idx.retain(|(acc, _), _| acc != account_id);
        }
        {
            let mut f = crate::core::util::write_recover(&self.fills);
            for (cloid, oid) in &removed_keys {
                f.remove(cloid);
                if !oid.is_empty() {
                    if let Some(trades) = f.get_mut(oid) {
                        trades.retain(|t| t.account_id != account_id);
                        if trades.is_empty() {
                            f.remove(oid);
                        }
                    }
                }
            }
            f.retain(|_, trades| {
                trades.retain(|t| t.account_id != account_id);
                !trades.is_empty()
            });
        }
        {
            crate::core::util::lock_recover(&self.last_snapshot_at).remove(account_id);
        }
        {
            crate::core::util::lock_recover(&self.fill_watermarks)
                .retain(|(acc, _), _| acc != account_id);
        }
        {
            let mut ua = crate::core::util::lock_recover(&self.unresolved_attempts);
            for (cloid, _) in &removed_keys {
                ua.remove(cloid);
            }
        }
        {
            let mut notifiers = crate::core::util::lock_recover(&self.order_notifiers);
            for (cloid, _) in &removed_keys {
                if let Some(n) = notifiers.remove(cloid) {
                    n.notify_waiters();
                }
            }
        }
    }

    /// Zero-clone hot-path check for the first fresh `Unresolved` order of
    /// `origin` younger than `gate_ms` (v4.0: avoids cloning/sorting 500 orders).
    pub fn fresh_unresolved_for_origin(
        &self,
        origin: &str,
        now: i64,
        gate_ms: i64,
    ) -> Option<(String, u64)> {
        let guard = crate::core::util::read_recover(&self.orders);
        guard.values().find_map(|o| {
            let age = now - o.updated_at;
            (o.origin == origin && o.status == OrderStatus::Unresolved && age < gate_ms)
                .then(|| (o.client_order_id.clone(), (age.max(0) / 1000) as u64))
        })
    }

    /// All records, newest first.
    pub fn list(&self) -> Vec<OrderInfo> {
        let mut out: Vec<OrderInfo> = crate::core::util::read_recover(&self.orders)
            .values()
            .cloned()
            .collect();
        out.sort_by_key(|o| -o.created_at);
        out
    }

    /// Non-terminal records (Open / PartiallyFilled / Submitted /
    /// Unresolved), newest first (P7: filter under read lock before cloning).
    pub fn list_open(&self) -> Vec<OrderInfo> {
        let mut out: Vec<OrderInfo> = crate::core::util::read_recover(&self.orders)
            .values()
            .filter(|o| !o.status.is_terminal())
            .cloned()
            .collect();
        out.sort_by_key(|o| -o.created_at);
        out
    }

    /// P7: zero-clone O(O) count of stored orders per `origin` for `list_strategy_views`.
    pub fn counts_by_origin(&self) -> HashMap<String, usize> {
        let mut counts = HashMap::new();
        let m = crate::core::util::read_recover(&self.orders);
        for o in m.values() {
            *counts.entry(o.origin.clone()).or_insert(0) += 1;
        }
        counts
    }

    /// All recorded fills, newest first.
    pub fn list_fills(&self) -> Vec<TradeInfo> {
        let mut out: Vec<TradeInfo> = crate::core::util::read_recover(&self.fills)
            .values()
            .flatten()
            .cloned()
            .collect();
        out.sort_by_key(|f| -f.timestamp);
        out
    }

    fn backfill_vwap_and_notify(&self, cloid: &str, vwap: f64) {
        if !vwap.is_finite() || vwap <= 0.0 {
            return;
        }
        let updated = {
            let mut m = crate::core::util::write_recover(&self.orders);
            m.get_mut(cloid).and_then(|o| {
                let changed = o
                    .average_fill_price
                    .map(|prev| (prev - vwap).abs() > 1e-12)
                    .unwrap_or(true);
                if changed {
                    o.average_fill_price = Some(vwap);
                    Some(o.clone())
                } else {
                    None
                }
            })
        };
        if let Some(order) = updated {
            self.after_order_change(&order);
        }
    }

    pub fn record_fills(&self, cloid: &str, fills: Vec<TradeInfo>) {
        if fills.is_empty() {
            return;
        }
        let replace_local = fills.iter().any(|f| !f.trade_id.starts_with("local:"));
        if let Some(db) = &self.db {
            db.save_trade_fills(cloid, replace_local, &fills);
        }
        let real_vwap = {
            let mut m = crate::core::util::write_recover(&self.fills);
            let entry = m.entry(cloid.to_string()).or_default();
            if replace_local {
                entry.retain(|e| !e.trade_id.starts_with("local:"));
            }
            for f in fills {
                if !entry.iter().any(|e| e.trade_id == f.trade_id) {
                    entry.push(f);
                }
            }
            vwap_of_real_fills(entry)
        };
        if let Some(vwap) = real_vwap {
            self.backfill_vwap_and_notify(cloid, vwap);
        }
    }

    /// Record a synthetic fill from a synchronous `place_order` / `query_order`
    /// response (for venues without a private userFills WS stream, or before WS
    /// arrives). Prefixed with `local:`; automatically replaced if/when real
    /// exchange fills arrive via `append_fills` or `record_fills`.
    pub fn record_synthetic_fill(&self, cloid: &str, fill: TradeInfo) {
        if fill.quantity <= 0.0 {
            return;
        }
        let stored = {
            let mut m = crate::core::util::write_recover(&self.fills);
            let entry = m.entry(cloid.to_string()).or_default();
            if entry.iter().any(|e| !e.trade_id.starts_with("local:")) {
                return;
            }
            entry.clear();
            entry.push(fill.clone());
            true
        };
        if stored {
            if let Some(db) = &self.db {
                db.save_trade_fills(cloid, true, &[fill]);
            }
        }
    }

    /// Append fills for one order, keyed by trade id: the WS
    /// userFills channel sends a snapshot on subscribe and then
    /// live fills, so the same fill can arrive twice — a second
    /// copy must never duplicate the record.
    /// Volume-weighted average price of real (non-synthetic) fills for `cloid`.
    pub fn real_fill_vwap(&self, cloid: &str) -> Option<f64> {
        let m = crate::core::util::read_recover(&self.fills);
        let entry = m.get(cloid)?;
        vwap_of_real_fills(entry)
    }

    pub fn append_fills(&self, cloid: &str, fills: Vec<TradeInfo>) {
        if fills.is_empty() {
            return;
        }
        let has_real = fills.iter().any(|f| !f.trade_id.starts_with("local:"));
        let mut added = Vec::new();
        let mut real_vwap: Option<f64> = None;
        {
            let mut m = crate::core::util::write_recover(&self.fills);
            let entry = m.entry(cloid.to_string()).or_default();
            if has_real {
                entry.retain(|e| !e.trade_id.starts_with("local:"));
            }
            for f in fills {
                if !entry.iter().any(|e| e.trade_id == f.trade_id) {
                    added.push(f.clone());
                    entry.push(f);
                }
            }
            if has_real {
                real_vwap = vwap_of_real_fills(entry);
            }
        }
        if !added.is_empty() {
            if let Some(db) = &self.db {
                db.save_trade_fills(cloid, has_real, &added);
            }
        }
        if let Some(vwap) = real_vwap {
            self.backfill_vwap_and_notify(cloid, vwap);
        }
    }

    /// Merge the exchange's live open orders into the store (pure step,
    /// no network) and return the live list plus the local non-terminal
    /// records that are no longer on the exchange. Moved here from
    /// `execution`: the account WS applies its openOrders
    /// frames through the same merge, and the store owns the merge.
    ///
    /// - Each exchange row is authoritative for open state: a stored
    ///   record matching by oid is refreshed to Open; a row with no
    ///   stored record (an order placed on the website, or before a
    ///   restart) is inserted as an Open record, so it shows up and can
    ///   be cancelled. A website order without a cloid is keyed by its
    ///   oid string, exactly like the cancel flow's synthetic record.
    /// - Local records in Open / Submitted / PartiallyFilled with a real
    ///   oid that are missing from the live list are returned for the
    ///   caller to query — they may have been filled or canceled
    ///   elsewhere. Terminal records and records without an oid (never
    ///   sent) are never reported missing. Unresolved is deliberately
    ///   excluded: it already has its own reconcile flow and must never
    ///   be cleaned up by a list diff.
    pub fn merge_open_orders(
        &self,
        account_id: &str,
        exchange: &[Order],
    ) -> (Vec<OrderInfo>, Vec<OrderInfo>) {
        let mut live = Vec::new();
        let mut live_oids: HashSet<&str> = HashSet::new();
        for o in exchange {
            live_oids.insert(o.order_id.as_str());
            let mut unchanged = false;
            // M2: match by `order_id` OR `client_order_id` so a local `Submitted`/`Unresolved`
            // strategy order whose `order_id` was not yet assigned never has its
            // `"strategy:<id>"` origin overwritten by `"manual"`.
            let existing = self.get_by_account_oid(account_id, &o.order_id).or_else(|| {
                (!o.client_order_id.is_empty())
                    .then(|| self.get(&o.client_order_id))
                    .flatten()
                    .filter(|stored| stored.account_id == account_id)
            });
            let row = if let Some(mut stored) = existing {
                if stored.order_id.is_empty() && !o.order_id.is_empty() {
                    stored.order_id = o.order_id.clone();
                }
                if stored.status == OrderStatus::Open
                    && stored.order_id == o.order_id
                    && stored.price == o.price
                    && (stored.quantity - o.quantity).abs() < 1e-12
                {
                    unchanged = true;
                    stored
                } else {
                    // The exchange says it is open; our record may be stale
                    // (e.g. a cancel that raced). Trust the exchange without
                    // regressing a newer `PartiallyFilled` state back to `Open`.
                    if stored.status != OrderStatus::PartiallyFilled {
                        stored
                            .transition(OrderStatus::Open, crate::core::util::now_ms())
                            .ok();
                    }
                    if o.price.is_some() {
                        stored.price = o.price;
                    }
                    if o.quantity > 0.0 {
                        stored.quantity = o.quantity;
                    }
                    stored.remaining_quantity = (stored.quantity - stored.filled_quantity).max(0.0);
                    stored.updated_at = crate::core::util::now_ms();
                    stored
                }
            } else {
                OrderInfo {
                    order_id: o.order_id.clone(),
                    client_order_id: if o.client_order_id.is_empty() {
                        format!("{account_id}:oid:{}", o.order_id)
                    } else {
                        o.client_order_id.clone()
                    },
                    exchange_id: o.exchange_id.clone(),
                    account_id: o.account_id.clone(),
                    symbol: o.symbol.clone(),
                    side: o.side.clone(),
                    order_type: o.order_type.clone(),
                    status: OrderStatus::Open,
                    price: o.price,
                    quantity: o.quantity,
                    filled_quantity: 0.0,
                    remaining_quantity: o.quantity,
                    average_fill_price: None,
                    error: None,
                    trigger_px: o.trigger_px,
                    tpsl: o.tpsl.clone(),
                    reduce_only: o.reduce_only,
                    is_position_tpsl: o.is_position_tpsl,
                    // Imported from the exchange (e.g. placed on the
                    // website): a human order, never a strategy order.
                    origin: "manual".to_string(),
                    created_at: o.ts,
                    updated_at: o.ts,
                }
            };
            if !unchanged {
                self.insert(row.clone());
            }
            live.push(row);
        }
        let missing: Vec<OrderInfo> = self
            .list()
            .into_iter()
            .filter(|r| {
                r.account_id == account_id
                    && matches!(
                        r.status,
                        OrderStatus::Open | OrderStatus::Submitted | OrderStatus::PartiallyFilled
                    )
                    && !r.order_id.is_empty()
                    && !live_oids.contains(r.order_id.as_str())
            })
            .collect();
        (live, missing)
    }

    /// True when a non-terminal order with the same account + symbol + side +
    /// reduce_only + order_type + quantity + price + (tpsl, trigger_px) is
    /// `Pending`, `Submitted`, `Unresolved`, or currently `in_flight` —
    /// resubmitting it would be a duplicate while its outcome is pending/unknown.
    /// Resting `Open` / `PartiallyFilled` orders (once no longer in-flight) are allowed.
    #[allow(clippy::too_many_arguments)]
    pub fn has_unresolved_duplicate(
        &self,
        account_id: &str,
        symbol: &str,
        side: &str,
        reduce_only: bool,
        order_type: &str,
        qty: f64,
        price: f64,
        tpsl: Option<&str>,
        trigger_px: Option<f64>,
    ) -> Option<String> {
        let in_flight = {
            let g = crate::core::util::lock_recover(&self.in_flight_writes);
            if g.is_empty() {
                None
            } else {
                Some(g.clone())
            }
        };
        crate::core::util::read_recover(&self.orders)
            .values()
            .find(|o| {
                let status_blocks = !o.status.is_terminal()
                    && (matches!(
                        o.status,
                        OrderStatus::Pending | OrderStatus::Submitted | OrderStatus::Unresolved
                    ) || in_flight
                        .as_ref()
                        .is_some_and(|set| set.contains(&o.client_order_id)));
                let trig_match = match (o.trigger_px, trigger_px) {
                    (None, None) => true,
                    (Some(a), Some(b)) => (a - b).abs() <= 1e-9_f64.max(a.abs() * 1e-6),
                    _ => false,
                };
                let price_match = o
                    .price
                    .map(|p| (p - price).abs() < 1e-12)
                    .unwrap_or(true);
                status_blocks
                    && o.account_id == account_id
                    && o.symbol.eq_ignore_ascii_case(symbol)
                    && o.side == side
                    && o.reduce_only == reduce_only
                    && o.order_type == order_type
                    && (o.quantity - qty).abs() < 1e-12
                    && price_match
                    && o.tpsl.as_deref() == tpsl
                    && trig_match
            })
            .map(|o| o.client_order_id.clone())
    }

    /// Count one `unknownOid` for an Unresolved order (F4); returns
    /// the running total. Only an explicit `unknownOid` reaches
    /// here — transport / HTTP / parse failures never call it.
    pub fn unknown_oid_strike(&self, cloid: &str, now_ms: i64) -> u32 {
        let mut m = crate::core::util::lock_recover(&self.unresolved_attempts);
        let e = m.entry(cloid.to_string()).or_insert((0, 0));
        e.0 += 1;
        e.1 = now_ms;
        e.0
    }

    /// Forget the strike entry when an order leaves Unresolved (F4).
    pub fn clear_unknown_oid(&self, cloid: &str) {
        crate::core::util::lock_recover(&self.unresolved_attempts).remove(cloid);
    }

    /// Drop strike entries not updated for over 10 minutes (F4):
    /// the table must not grow with runtime.
    pub fn prune_unknown_oid_strikes(&self, now_ms: i64) {
        crate::core::util::lock_recover(&self.unresolved_attempts)
            .retain(|_, (_, ts)| now_ms - *ts <= 600_000);
    }

    /// Apply an authoritative query result to the stored record
    /// (status + fills + quantities). The queried record wins; when
    /// the store has no such order (placed outside this app) it is
    /// inserted as-is. Returns the merged record.
    pub fn apply_query(&self, queried: &OrderInfo) -> OrderInfo {
        let (result, changed) = {
            let mut m = crate::core::util::write_recover(&self.orders);
            if let Some(stored) = m.get_mut(&queried.client_order_id) {
                // C5: terminal state is immutable — never overwrite a terminal record.
                // Exception: backfill a previously missing average_fill_price when the
                // authoritative query reports a valid positive finite price.
                if stored.status.is_terminal() {
                    if stored.average_fill_price.is_none()
                        && queried
                            .average_fill_price
                            .is_some_and(|p| p.is_finite() && p > 0.0)
                    {
                        stored.average_fill_price = queried.average_fill_price;
                        (stored.clone(), true)
                    } else {
                        (stored.clone(), false)
                    }
                } else {
                    // Keep the original intent's ownership and order_id/price/qty when
                    // the query cannot see them (unknownOid never reaches here).
                    let mut merged = queried.clone();
                    // P1 #10: ownership is immutable once stored — one adapter/account
                    // query can never overwrite another's ownership by client_order_id.
                    merged.account_id = stored.account_id.clone();
                    merged.exchange_id = stored.exchange_id.clone();
                    merged.reduce_only |= stored.reduce_only;
                    merged.is_position_tpsl |= stored.is_position_tpsl;
                    if merged.order_id.is_empty() && !stored.order_id.is_empty() {
                        merged.order_id = stored.order_id.clone();
                    }
                    if merged.price.is_none() {
                        merged.price = stored.price;
                    }
                    if merged.quantity == 0.0 {
                        merged.quantity = stored.quantity;
                    }
                    // M3: enforce monotonic `filled_quantity` and never allow an
                    // out-of-order REST `Open(0)` to regress a newer `PartiallyFilled`.
                    if merged.filled_quantity < stored.filled_quantity {
                        merged.filled_quantity = stored.filled_quantity;
                        merged.remaining_quantity =
                            (merged.quantity - merged.filled_quantity).max(0.0);
                    }
                    // Unconditionally preserve known average_fill_price whenever the query omits it.
                    if merged.average_fill_price.is_none() {
                        merged.average_fill_price = stored.average_fill_price;
                    }
                    if stored.status == OrderStatus::PartiallyFilled
                        && matches!(
                            merged.status,
                            OrderStatus::Pending | OrderStatus::Submitted | OrderStatus::Open
                        )
                    {
                        merged.status = OrderStatus::PartiallyFilled;
                    } else if stored.status == OrderStatus::Open
                        && matches!(
                            merged.status,
                            OrderStatus::Pending | OrderStatus::Submitted | OrderStatus::Unresolved
                        )
                    {
                        merged.status = OrderStatus::Open;
                    }
                    // Origin is local bookkeeping, never exchange state:
                    // a query result must not overwrite it (a strategy
                    // order stays "strategy:<id>" after reconciliation).
                    merged.origin = stored.origin.clone();
                    // Same for the trigger fields: the exchange may not
                    // report tp/sl (plain openOrders gives "Trigger
                    // Market"), but the placement intent knew them.
                    if merged.trigger_px.is_none() {
                        merged.trigger_px = stored.trigger_px;
                    }
                    if merged.tpsl.is_none() {
                        merged.tpsl = stored.tpsl.clone();
                    }
                    // F4: leaving Unresolved for a terminal state clears
                    // the strike entry, whatever path applied the update.
                    if stored.status == OrderStatus::Unresolved && merged.status.is_terminal() {
                        self.clear_unknown_oid(&queried.client_order_id);
                    }
                    if merged.status.is_terminal() {
                        let mut q = crate::core::util::lock_recover(&self.terminal_queue);
                        q.push_back(queried.client_order_id.clone());
                        self.terminal_count
                            .store(q.len(), std::sync::atomic::Ordering::Release);
                    }
                    *stored = merged.clone();
                    (merged, true)
                }
            } else {
                if queried.status.is_terminal() {
                    let mut q = crate::core::util::lock_recover(&self.terminal_queue);
                    q.push_back(queried.client_order_id.clone());
                    self.terminal_count
                        .store(q.len(), std::sync::atomic::Ordering::Release);
                }
                m.insert(queried.client_order_id.clone(), queried.clone());
                (queried.clone(), true)
            }
        };
        if changed {
            self.after_order_change(&result);
        }
        result
    }
}

fn vwap_of_real_fills(fills: &[TradeInfo]) -> Option<f64> {
    let mut notional = 0.0;
    let mut qty = 0.0;
    for f in fills {
        if f.trade_id.starts_with("local:") {
            continue;
        }
        if f.price.is_finite() && f.price > 0.0 && f.quantity.is_finite() && f.quantity > 0.0 {
            notional += f.price * f.quantity;
            qty += f.quantity;
        }
    }
    if qty > 0.0 {
        Some(notional / qty)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::portable::PortablePaths;

    fn sample_order(cloid: &str, status: OrderStatus, updated_at: i64) -> OrderInfo {
        OrderInfo {
            order_id: format!("oid-{cloid}"),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(90_000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: updated_at,
            updated_at,
            reduce_only: false,
            is_position_tpsl: false,
        }
    }

    #[test]
    fn runtime_store_persists_terminal_emits_updates_and_caps_ram() {
        let root = std::env::temp_dir().join(format!("deun-orders-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let data_dir = root.join("data");
        let paths = PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let db = Arc::new(DataEngine::open(paths).expect("open db"));
        let bus = EventBus::new(64);
        let mut rx = bus.subscribe();
        let store = OrderStore::with_runtime(db.clone(), bus.clone());

        // Insert a terminal order: emits OrderUpdate and persists to SQLite.
        let o = sample_order("cloid-1", OrderStatus::Filled, 1_700_000_000_000);
        store.insert(o);
        match rx.try_recv() {
            Ok(AppEvent::OrderUpdate(ev)) => assert_eq!(ev.client_order_id, "cloid-1"),
            other => panic!("expected OrderUpdate, got {other:?}"),
        }

        // Reopen a fresh store: hydrates persisted terminal order from SQLite.
        let store2 = OrderStore::with_runtime(db.clone(), bus.clone());
        assert!(store2.get("cloid-1").is_some());

        // Insert 505 terminal orders into a plain store and verify RAM cap at 500.
        let capped = OrderStore::new();
        for i in 0..505 {
            capped.insert(sample_order(
                &format!("t-{i}"),
                OrderStatus::Canceled,
                1_000 + i as i64,
            ));
        }
        assert_eq!(capped.list().len(), MAX_TERMINAL_ORDERS);
        assert!(capped.get("t-0").is_none(), "oldest terminal order evicted");
        assert!(capped.get("t-504").is_some(), "newest terminal order kept");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn terminal_orders_are_immutable_and_fills_evict_with_orders() {
        let store = OrderStore::new();
        let filled = sample_order("ord-1", OrderStatus::Filled, 100);
        store.insert(filled);
        // Attempt to overwrite terminal Filled with Open via insert or apply_query -> ignored.
        let open_again = sample_order("ord-1", OrderStatus::Open, 200);
        store.insert(open_again.clone());
        assert_eq!(store.get("ord-1").unwrap().status, OrderStatus::Filled);
        let res = store.apply_query(&open_again);
        assert_eq!(res.status, OrderStatus::Filled);

        // Monotonic cumulative fill qty across snapshots.
        assert_eq!(store.note_applied_cum_fill("acc-1", "oid-x", 0.4), 0.4);
        assert_eq!(store.note_applied_cum_fill("acc-1", "oid-x", 0.4), 0.0);
        assert!((store.note_applied_cum_fill("acc-1", "oid-x", 1.0) - 0.6).abs() < 1e-12);
        store.note_snapshot("acc-1", Instant::now());
        // H2: `applied_cum_fills` watermark (1.0) survives `note_snapshot` so
        // pre-snapshot volume is never double-counted, while post-snapshot
        // fills only return their incremental delta.
        assert_eq!(store.note_applied_cum_fill("acc-1", "oid-x", 0.2), 0.0);
        assert!((store.note_applied_cum_fill("acc-1", "oid-x", 1.5) - 0.5).abs() < 1e-12);

        // Eviction also removes associated fills.
        let capped = OrderStore::new();
        for i in 0..505 {
            let cloid = format!("e-{i}");
            let _ = capped.notifier_for(&cloid);
            capped.note_applied_cum_fill("acc-1", &cloid, 0.1);
            capped.record_fills(
                &cloid,
                vec![TradeInfo {
                    trade_id: format!("tr-{i}"),
                    exchange_id: "hyperliquid".into(),
                    order_id: format!("oid-{i}"),
                    client_order_id: cloid.clone(),
                    account_id: "acc-1".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    price: 90_000.0,
                    quantity: 0.1,
                    fee: Some(0.0),
                    fee_currency: Some("USDC".into()),
                    timestamp: 1_000 + i as i64,
                }],
            );
            capped.insert(sample_order(&cloid, OrderStatus::Filled, 1_000 + i as i64));
        }
        assert_eq!(capped.list_fills().len(), MAX_TERMINAL_ORDERS);
        assert!(
            capped.order_notifiers.lock().unwrap().len() <= MAX_TERMINAL_ORDERS,
            "order_notifiers must be bounded by MAX_TERMINAL_ORDERS"
        );
        assert!(
            capped.fill_watermarks.lock().unwrap().len() <= MAX_TERMINAL_ORDERS,
            "fill_watermarks must be bounded by MAX_TERMINAL_ORDERS"
        );
    }

    #[test]
    fn synthetic_fill_records_and_upgrades_cleanly_on_real_ws_fill() {
        let store = OrderStore::new();
        let synth = TradeInfo {
            trade_id: "local:oid-1".to_string(),
            exchange_id: "arcus".to_string(),
            order_id: "oid-1".to_string(),
            client_order_id: "cloid-1".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "SNDK-USD".to_string(),
            side: "buy".to_string(),
            price: 92.19,
            quantity: 0.7259,
            fee: None,
            fee_currency: None,
            timestamp: 1000,
        };
        store.record_synthetic_fill("cloid-1", synth.clone());
        assert_eq!(store.list_fills().len(), 1);
        assert_eq!(store.list_fills()[0].trade_id, "local:oid-1");

        // Real exchange fill replaces the synthetic placeholder without duplicating.
        let real = TradeInfo {
            trade_id: "998877".to_string(),
            fee: Some(0.02),
            fee_currency: Some("USDC".to_string()),
            ..synth.clone()
        };
        store.append_fills("cloid-1", vec![real]);
        let fills = store.list_fills();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].trade_id, "998877");

        // Late synthetic fill cannot overwrite real exchange fills.
        store.record_synthetic_fill("cloid-1", synth);
        let fills = store.list_fills();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].trade_id, "998877");
    }

    #[test]
    fn terminal_eviction_queue_preserves_fifo_order_open_orders_and_immutability() {
        let store = OrderStore::new();
        // Keep several open orders in RAM alongside terminal churn.
        for i in 0..5 {
            store.insert(sample_order(&format!("open-{i}"), OrderStatus::Open, i as i64));
        }

        // Transition an open order via apply_query into terminal first so it is the
        // oldest terminal order in the FIFO queue.
        store.insert(sample_order("first-term", OrderStatus::Open, 10));
        let queried_fill = sample_order("first-term", OrderStatus::Filled, 20);
        store.apply_query(&queried_fill);

        // Repeated insert / apply_query on an already-terminal order must be ignored
        // and must not push duplicate entries into `terminal_queue`.
        store.insert(sample_order("first-term", OrderStatus::Canceled, 30));
        store.apply_query(&sample_order("first-term", OrderStatus::Open, 40));
        assert_eq!(
            store.get("first-term").expect("present").status,
            OrderStatus::Filled
        );
        assert_eq!(
            crate::core::util::lock_recover(&store.terminal_queue).len(),
            1
        );

        // Push MAX_TERMINAL_ORDERS more terminal orders (total 501) -> evicts `first-term`.
        for i in 0..MAX_TERMINAL_ORDERS {
            let cloid = format!("term-{i}");
            if i % 2 == 0 {
                store.insert(sample_order(&cloid, OrderStatus::Filled, 100 + i as i64));
            } else {
                store.apply_query(&sample_order(&cloid, OrderStatus::Canceled, 100 + i as i64));
            }
        }

        assert!(
            store.get("first-term").is_none(),
            "oldest terminal order must be evicted first"
        );
        assert!(
            store.get_by_account_oid("acc-1", "oid-first-term").is_none(),
            "evicted order oid index must be cleaned up"
        );
        assert!(
            store.get("term-0").is_some(),
            "second-oldest terminal order must still be retained"
        );
        assert!(
            store.get(&format!("term-{}", MAX_TERMINAL_ORDERS - 1)).is_some(),
            "newest terminal order must be retained"
        );
        for i in 0..5 {
            assert!(
                store.get(&format!("open-{i}")).is_some(),
                "non-terminal open order open-{i} must never be evicted"
            );
        }
        assert_eq!(
            crate::core::util::lock_recover(&store.terminal_queue).len(),
            MAX_TERMINAL_ORDERS
        );
        assert_eq!(
            store.terminal_count.load(std::sync::atomic::Ordering::Acquire),
            MAX_TERMINAL_ORDERS
        );
    }

    #[test]
    fn record_and_append_fills_backfill_vwap_and_emit_order_update() {
        let bus = EventBus::new(64);
        let mut rx = bus.subscribe();
        let store = OrderStore {
            bus: Some(bus.clone()),
            ..OrderStore::new()
        };

        // Insert Filled order with average_fill_price = None.
        let mut ord = sample_order("cloid-vwap", OrderStatus::Filled, 1_000);
        ord.filled_quantity = 1.0;
        ord.remaining_quantity = 0.0;
        ord.average_fill_price = None;
        store.insert(ord);
        let _ = rx.try_recv(); // drain initial insert event

        // record_fills with 2 real fills: 0.25 @ 100.0 + 0.75 @ 200.0 => VWAP = 175.0
        let mk_fill = |tid: &str, px: f64, qty: f64| TradeInfo {
            trade_id: tid.to_string(),
            exchange_id: "hyperliquid".into(),
            order_id: "oid-cloid-vwap".into(),
            client_order_id: "cloid-vwap".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            price: px,
            quantity: qty,
            fee: Some(0.01),
            fee_currency: Some("USDC".into()),
            timestamp: 1_001,
        };
        store.record_fills(
            "cloid-vwap",
            vec![
                mk_fill("t1", 100.0, 0.25),
                mk_fill("t2", 200.0, 0.75),
                mk_fill("t-bad", f64::NAN, 1.0),
                mk_fill("t-zero", 0.0, 1.0),
            ],
        );
        let got = store.get("cloid-vwap").expect("present");
        assert!((got.average_fill_price.expect("vwap") - 175.0).abs() < 1e-12);
        match rx.try_recv() {
            Ok(AppEvent::OrderUpdate(ev)) => {
                assert_eq!(ev.client_order_id, "cloid-vwap");
                assert!((ev.average_fill_price.expect("vwap") - 175.0).abs() < 1e-12);
            }
            other => panic!("expected OrderUpdate with backfilled VWAP, got {other:?}"),
        }

        // append_fills with another real fill: +1.0 @ 300.0 => (175 + 300) / 2 = 237.5
        store.append_fills("cloid-vwap", vec![mk_fill("t3", 300.0, 1.0)]);
        let got2 = store.get("cloid-vwap").expect("present");
        assert!((got2.average_fill_price.expect("vwap") - 237.5).abs() < 1e-12);
        match rx.try_recv() {
            Ok(AppEvent::OrderUpdate(ev)) => {
                assert!((ev.average_fill_price.expect("vwap") - 237.5).abs() < 1e-12);
            }
            other => panic!("expected OrderUpdate after append_fills, got {other:?}"),
        }
    }

    #[test]
    fn apply_query_preserves_average_fill_price_even_when_filled_advances() {
        let store = OrderStore::new();
        let mut stored = sample_order("cloid-keep-vwap", OrderStatus::PartiallyFilled, 1_000);
        stored.filled_quantity = 0.5;
        stored.remaining_quantity = 0.5;
        stored.average_fill_price = Some(91_234.5);
        store.insert(stored);

        // REST query reports Filled(1.0) with average_fill_price: None -> must preserve 91_234.5.
        let mut queried = sample_order("cloid-keep-vwap", OrderStatus::Filled, 1_100);
        queried.filled_quantity = 1.0;
        queried.remaining_quantity = 0.0;
        queried.average_fill_price = None;
        let merged = store.apply_query(&queried);
        assert_eq!(merged.status, OrderStatus::Filled);
        assert_eq!(merged.average_fill_price, Some(91_234.5));
    }

    #[test]
    fn unified_fill_dedup_ioc_sweep_hex_id_snapshot_and_migration() {
        let store = OrderStore::new();
        let cloid = "0x11223344556677889900aabbccddeeff";
        let hex_oid = "0xdeadbeef00001234";

        // 1) Initial cumulative fill recorded under cloid before order_id binds.
        assert!((store.note_applied_cum_fill("acc-1", cloid, 0.3) - 0.3).abs() < 1e-12);

        // 2) Order binds order_id via apply_query -> migrates watermark from cloid to hex_oid.
        let mut ord = sample_order(cloid, OrderStatus::PartiallyFilled, 1_000);
        ord.order_id = hex_oid.to_string();
        ord.filled_quantity = 0.3;
        store.apply_query(&ord);

        // 3) Interleaved snapshot must NOT clear fill_watermarks.
        store.note_snapshot("acc-1", Instant::now());

        // 4) WS delivers multi-fill IOC sweep: first 0.3 already accounted for, next 0.4 + 0.3 apply once.
        assert_eq!(store.note_applied_trade_fill("acc-1", hex_oid, "t1", 0.3), 0.0);
        assert!((store.note_applied_trade_fill("acc-1", hex_oid, "t2", 0.4) - 0.4).abs() < 1e-12);
        // Replay of t2 must yield 0.0.
        assert_eq!(store.note_applied_trade_fill("acc-1", hex_oid, "t2", 0.4), 0.0);
        assert!((store.note_applied_trade_fill("acc-1", hex_oid, "t3", 0.3) - 0.3).abs() < 1e-12);

        // 5) Final HTTP/REST cumulative 1.0 yields 0.0 (already fully applied).
        assert_eq!(store.note_applied_cum_fill("acc-1", hex_oid, 1.0), 0.0);
    }

    #[test]
    fn in_flight_guard_marks_and_clears_on_drop() {
        let store = OrderStore::new();
        assert!(!store.is_in_flight("cloid-fly"));
        {
            let _g = store.mark_in_flight("cloid-fly".to_string());
            assert!(store.is_in_flight("cloid-fly"));
        }
        assert!(!store.is_in_flight("cloid-fly"));
    }

    #[test]
    fn insert_preserves_ws_backfilled_vwap_when_filled_has_none() {
        let store = OrderStore::new();
        let submitted = sample_order("cloid-vwap-survive", OrderStatus::Submitted, 1_000);
        store.insert(submitted);

        store.append_fills(
            "cloid-vwap-survive",
            vec![
                TradeInfo {
                    trade_id: "ws-1".into(),
                    exchange_id: "hyperliquid".into(),
                    order_id: "oid-1".into(),
                    client_order_id: "cloid-vwap-survive".into(),
                    account_id: "acc-1".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    price: 91_000.0,
                    quantity: 0.25,
                    fee: None,
                    fee_currency: None,
                    timestamp: 1_001,
                },
                TradeInfo {
                    trade_id: "ws-2".into(),
                    exchange_id: "hyperliquid".into(),
                    order_id: "oid-1".into(),
                    client_order_id: "cloid-vwap-survive".into(),
                    account_id: "acc-1".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    price: 91_400.0,
                    quantity: 0.75,
                    fee: None,
                    fee_currency: None,
                    timestamp: 1_002,
                },
            ],
        );
        // Expected VWAP: 0.25 * 91000 + 0.75 * 91400 = 91300.0.
        assert!((store.real_fill_vwap("cloid-vwap-survive").expect("vwap") - 91_300.0).abs() < 1e-12);
        assert!(
            (store
                .get("cloid-vwap-survive")
                .expect("submitted")
                .average_fill_price
                .expect("backfilled")
                - 91_300.0)
                .abs()
                < 1e-12
        );

        let mut filled = sample_order("cloid-vwap-survive", OrderStatus::Filled, 1_005);
        filled.filled_quantity = 1.0;
        filled.remaining_quantity = 0.0;
        filled.average_fill_price = None;
        store.insert(filled);

        let stored = store.get("cloid-vwap-survive").expect("filled");
        assert_eq!(stored.status, OrderStatus::Filled);
        assert!((stored.average_fill_price.expect("preserved vwap") - 91_300.0).abs() < 1e-12);
    }

    #[test]
    fn insert_does_not_regress_partially_filled_or_filled_quantity() {
        let store = OrderStore::new();
        let mut partial = sample_order("cloid-pf", OrderStatus::PartiallyFilled, 1_000);
        partial.quantity = 1.0;
        partial.filled_quantity = 0.4;
        partial.remaining_quantity = 0.6;
        partial.average_fill_price = Some(90_500.0);
        store.insert(partial);

        // Stale Open / Submitted / Unresolved with lower filled_quantity must not regress.
        for stale_status in [
            OrderStatus::Open,
            OrderStatus::Submitted,
            OrderStatus::Unresolved,
        ] {
            let mut stale = sample_order("cloid-pf", stale_status, 1_010);
            stale.quantity = 1.0;
            stale.filled_quantity = 0.0;
            stale.remaining_quantity = 1.0;
            stale.average_fill_price = None;
            store.insert(stale);

            let cur = store.get("cloid-pf").expect("present");
            assert_eq!(cur.status, OrderStatus::PartiallyFilled);
            assert!((cur.filled_quantity - 0.4).abs() < 1e-12);
            assert!((cur.remaining_quantity - 0.6).abs() < 1e-12);
            assert_eq!(cur.average_fill_price, Some(90_500.0));
        }

        // Terminal Filled still advances cleanly.
        let mut filled = sample_order("cloid-pf", OrderStatus::Filled, 1_020);
        filled.quantity = 1.0;
        filled.filled_quantity = 1.0;
        filled.remaining_quantity = 0.0;
        filled.average_fill_price = Some(90_600.0);
        store.insert(filled);
        let done = store.get("cloid-pf").expect("filled");
        assert_eq!(done.status, OrderStatus::Filled);
        assert!((done.filled_quantity - 1.0).abs() < 1e-12);
        assert_eq!(done.average_fill_price, Some(90_600.0));
    }

    #[test]
    fn apply_query_preserves_order_id_and_price_when_omitted() {
        let store = OrderStore::new();
        let mut stored = sample_order("cloid-keep-id-px", OrderStatus::Open, 1_000);
        stored.order_id = "oid-original-42".to_string();
        stored.price = Some(91_500.0);
        store.insert(stored);

        let mut queried = sample_order("cloid-keep-id-px", OrderStatus::Filled, 1_100);
        queried.order_id = String::new();
        queried.price = None;
        queried.filled_quantity = 0.1;
        queried.remaining_quantity = 0.0;
        let merged = store.apply_query(&queried);

        assert_eq!(merged.status, OrderStatus::Filled);
        assert_eq!(merged.order_id, "oid-original-42");
        assert_eq!(merged.price, Some(91_500.0));
        let fetched = store.get("cloid-keep-id-px").expect("stored");
        assert_eq!(fetched.order_id, "oid-original-42");
        assert_eq!(fetched.price, Some(91_500.0));
    }

    #[test]
    fn has_active_for_account_and_remove_account_purge_all_state() {
        let store = OrderStore::new();

        // Seed acc-1 with an active order, a terminal order, fills, snapshot, watermark, and strikes.
        let active1 = sample_order("cloid-a1-open", OrderStatus::Open, 1_000);
        let term1 = sample_order("cloid-a1-term", OrderStatus::Filled, 1_001);
        store.insert(active1);
        store.insert(term1);
        store.record_fills(
            "cloid-a1-term",
            vec![TradeInfo {
                trade_id: "tr-a1".into(),
                exchange_id: "hyperliquid".into(),
                order_id: "oid-cloid-a1-term".into(),
                client_order_id: "cloid-a1-term".into(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 90_000.0,
                quantity: 0.1,
                fee: None,
                fee_currency: None,
                timestamp: 1_001,
            }],
        );
        store.note_snapshot("acc-1", Instant::now());
        store.note_applied_cum_fill("acc-1", "oid-cloid-a1-term", 0.1);
        store.unknown_oid_strike("cloid-a1-open", 1_002);

        // Seed acc-2 to verify strict account isolation.
        let mut active2 = sample_order("cloid-a2-open", OrderStatus::Open, 1_003);
        active2.account_id = "acc-2".to_string();
        let mut term2 = sample_order("cloid-a2-term", OrderStatus::Filled, 1_004);
        term2.account_id = "acc-2".to_string();
        store.insert(active2);
        store.insert(term2);
        store.note_snapshot("acc-2", Instant::now());
        store.note_applied_cum_fill("acc-2", "oid-cloid-a2-term", 0.2);

        assert!(store.has_active_for_account("acc-1"));
        assert!(store.has_active_for_account("acc-2"));
        assert!(!store.has_active_for_account("acc-missing"));

        store.remove_account("acc-1");

        assert!(!store.has_active_for_account("acc-1"));
        assert!(store.get("cloid-a1-open").is_none());
        assert!(store.get("cloid-a1-term").is_none());
        assert!(store.get_by_account_oid("acc-1", "oid-cloid-a1-open").is_none());
        assert!(store.list_fills().iter().all(|f| f.account_id != "acc-1"));
        assert!(crate::core::util::lock_recover(&store.last_snapshot_at)
            .get("acc-1")
            .is_none());
        assert!(crate::core::util::lock_recover(&store.fill_watermarks)
            .keys()
            .all(|(acc, _)| acc != "acc-1"));
        assert!(crate::core::util::lock_recover(&store.unresolved_attempts)
            .get("cloid-a1-open")
            .is_none());
        assert_eq!(
            crate::core::util::lock_recover(&store.terminal_queue).len(),
            1
        );
        assert_eq!(
            store.terminal_count.load(std::sync::atomic::Ordering::Acquire),
            1
        );

        // acc-2 remains completely intact.
        assert!(store.has_active_for_account("acc-2"));
        assert!(store.get("cloid-a2-open").is_some());
        assert!(store.get("cloid-a2-term").is_some());
    }

    #[test]
    fn terminal_insert_preserves_partially_filled_quantity_and_vwap() {
        let store = OrderStore::new();
        let mut partial = sample_order("cloid-term-pf", OrderStatus::PartiallyFilled, 1_000);
        partial.quantity = 1.0;
        partial.filled_quantity = 0.4;
        partial.remaining_quantity = 0.6;
        partial.average_fill_price = Some(90_500.0);
        store.insert(partial);

        // Terminal Canceled with stale filled_quantity = 0.0 must keep terminal status
        // while preserving the higher filled_quantity, remaining_quantity, and VWAP.
        let mut canceled = sample_order("cloid-term-pf", OrderStatus::Canceled, 1_010);
        canceled.quantity = 1.0;
        canceled.filled_quantity = 0.0;
        canceled.remaining_quantity = 1.0;
        canceled.average_fill_price = None;
        store.insert(canceled);

        let stored = store.get("cloid-term-pf").expect("stored");
        assert_eq!(stored.status, OrderStatus::Canceled);
        assert!((stored.filled_quantity - 0.4).abs() < 1e-12);
        assert!((stored.remaining_quantity - 0.6).abs() < 1e-12);
        assert_eq!(stored.average_fill_price, Some(90_500.0));
    }

    #[test]
    fn apply_query_preserves_stored_account_id_and_exchange_id() {
        let store = OrderStore::new();
        let mut stored = sample_order("cloid-owner-guard", OrderStatus::Open, 1_000);
        stored.account_id = "acc-owner".to_string();
        stored.exchange_id = "hyperliquid".to_string();
        store.insert(stored);

        let mut foreign_query = sample_order("cloid-owner-guard", OrderStatus::Filled, 1_050);
        foreign_query.account_id = "acc-foreign".to_string();
        foreign_query.exchange_id = "lighter".to_string();
        foreign_query.filled_quantity = 0.1;
        foreign_query.remaining_quantity = 0.0;

        let merged = store.apply_query(&foreign_query);
        assert_eq!(merged.status, OrderStatus::Filled);
        assert_eq!(merged.account_id, "acc-owner");
        assert_eq!(merged.exchange_id, "hyperliquid");

        let persisted = store.get("cloid-owner-guard").expect("persisted");
        assert_eq!(persisted.account_id, "acc-owner");
        assert_eq!(persisted.exchange_id, "hyperliquid");
    }

    #[test]
    fn has_unresolved_duplicate_blocks_pending_submitted_and_in_flight_allows_open() {
        let store = OrderStore::new();

        // Resting Open / PartiallyFilled orders must NOT block new submissions.
        let open_ord = sample_order("cloid-open", OrderStatus::Open, 1_000);
        store.insert(open_ord);
        let mut pf_ord = sample_order("cloid-pf-allow", OrderStatus::PartiallyFilled, 1_001);
        pf_ord.side = "sell".to_string();
        store.insert(pf_ord);

        assert!(store
            .has_unresolved_duplicate("acc-1", "BTC", "buy", false, "limit", 0.1, 90_000.0, None, None)
            .is_none());
        assert!(store
            .has_unresolved_duplicate("acc-1", "BTC", "sell", false, "limit", 0.1, 90_000.0, None, None)
            .is_none());

        // While marked in-flight, even an Open order blocks concurrent duplicate submission.
        {
            let _guard = store.mark_in_flight("cloid-open".to_string());
            assert_eq!(
                store
                    .has_unresolved_duplicate("acc-1", "BTC", "buy", false, "limit", 0.1, 90_000.0, None, None)
                    .as_deref(),
                Some("cloid-open")
            );
        }
        assert!(store
            .has_unresolved_duplicate("acc-1", "BTC", "buy", false, "limit", 0.1, 90_000.0, None, None)
            .is_none());

        // Pending blocks exact match but not different reduce_only or order_type.
        let pending = sample_order("cloid-pending", OrderStatus::Pending, 1_002);
        store.insert(pending);
        assert_eq!(
            store
                .has_unresolved_duplicate("acc-1", "BTC", "buy", false, "limit", 0.1, 90_000.0, None, None)
                .as_deref(),
            Some("cloid-pending")
        );
        assert!(store
            .has_unresolved_duplicate("acc-1", "BTC", "buy", true, "limit", 0.1, 90_000.0, None, None)
            .is_none());
        assert!(store
            .has_unresolved_duplicate("acc-1", "BTC", "buy", false, "ioc", 0.1, 90_000.0, None, None)
            .is_none());

        // Submitted also blocks matching intent.
        let mut submitted = sample_order("cloid-submitted", OrderStatus::Submitted, 1_003);
        submitted.reduce_only = true;
        submitted.order_type = "ioc".to_string();
        store.insert(submitted);
        assert_eq!(
            store
                .has_unresolved_duplicate("acc-1", "BTC", "buy", true, "ioc", 0.1, 90_000.0, None, None)
                .as_deref(),
            Some("cloid-submitted")
        );
    }

    #[test]
    fn insert_and_apply_query_do_not_regress_open_to_pending_or_submitted() {
        let store = OrderStore::new();
        let open_ord = sample_order("cloid-open-guard", OrderStatus::Open, 2_000);
        store.insert(open_ord);

        let pending = sample_order("cloid-open-guard", OrderStatus::Pending, 2_001);
        store.insert(pending);
        assert_eq!(store.get("cloid-open-guard").unwrap().status, OrderStatus::Open);

        let submitted = sample_order("cloid-open-guard", OrderStatus::Submitted, 2_002);
        store.insert(submitted);
        assert_eq!(store.get("cloid-open-guard").unwrap().status, OrderStatus::Open);

        let q_pending = sample_order("cloid-open-guard", OrderStatus::Pending, 2_003);
        assert_eq!(store.apply_query(&q_pending).status, OrderStatus::Open);
        assert_eq!(store.get("cloid-open-guard").unwrap().status, OrderStatus::Open);

        let q_submitted = sample_order("cloid-open-guard", OrderStatus::Submitted, 2_004);
        assert_eq!(store.apply_query(&q_submitted).status, OrderStatus::Open);
        assert_eq!(store.get("cloid-open-guard").unwrap().status, OrderStatus::Open);
    }

    #[test]
    fn merge_open_orders_namespaces_synthetic_keys_per_account() {
        let store = OrderStore::new();
        let mk_ext = |account_id: &str| crate::core::types::Order {
            order_id: "99999".to_string(),
            client_order_id: String::new(),
            exchange_id: "hyperliquid".to_string(),
            account_id: account_id.to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Open,
            price: Some(90_000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            ts: 3_000,
        };

        let (live_a, missing_a) = store.merge_open_orders("acc-a", &[mk_ext("acc-a")]);
        let (live_b, missing_b) = store.merge_open_orders("acc-b", &[mk_ext("acc-b")]);
        assert_eq!(live_a.len(), 1);
        assert_eq!(live_b.len(), 1);
        assert!(missing_a.is_empty() && missing_b.is_empty());
        assert_eq!(live_a[0].client_order_id, "acc-a:oid:99999");
        assert_eq!(live_b[0].client_order_id, "acc-b:oid:99999");
        assert_eq!(store.get("acc-a:oid:99999").unwrap().account_id, "acc-a");
        assert_eq!(store.get("acc-b:oid:99999").unwrap().account_id, "acc-b");
    }

    #[test]
    fn apply_query_backfills_terminal_avg_fill_price_and_preserves_flags() {
        let store = OrderStore::new();

        // Terminal order missing average_fill_price gets backfilled on valid positive finite price,
        // and is not overwritten once populated.
        let mut filled = sample_order("cloid-term-bf", OrderStatus::Filled, 4_000);
        filled.average_fill_price = None;
        store.insert(filled);

        let mut q_bad = sample_order("cloid-term-bf", OrderStatus::Filled, 4_001);
        q_bad.average_fill_price = Some(0.0);
        assert_eq!(store.apply_query(&q_bad).average_fill_price, None);

        let mut q_good = sample_order("cloid-term-bf", OrderStatus::Filled, 4_002);
        q_good.average_fill_price = Some(91_234.5);
        assert_eq!(store.apply_query(&q_good).average_fill_price, Some(91_234.5));
        assert_eq!(
            store.get("cloid-term-bf").unwrap().average_fill_price,
            Some(91_234.5)
        );

        let mut q_later = sample_order("cloid-term-bf", OrderStatus::Filled, 4_003);
        q_later.average_fill_price = Some(99_999.0);
        assert_eq!(store.apply_query(&q_later).average_fill_price, Some(91_234.5));

        // Non-terminal merge preserves reduce_only and is_position_tpsl via bitwise OR.
        let mut tpsl_ord = sample_order("cloid-flags", OrderStatus::Open, 4_010);
        tpsl_ord.reduce_only = true;
        tpsl_ord.is_position_tpsl = true;
        store.insert(tpsl_ord);

        let mut q_stripped = sample_order("cloid-flags", OrderStatus::Open, 4_011);
        q_stripped.reduce_only = false;
        q_stripped.is_position_tpsl = false;
        let merged = store.apply_query(&q_stripped);
        assert!(merged.reduce_only);
        assert!(merged.is_position_tpsl);
    }

    #[test]
    fn fill_cleanup_isolates_accounts_on_colliding_order_id() {
        let store = OrderStore::new();
        let shared_oid = "colliding-oid-77";

        let mk_fill = |tid: &str, acc: &str, cloid: &str| TradeInfo {
            trade_id: tid.to_string(),
            exchange_id: "hyperliquid".into(),
            order_id: shared_oid.to_string(),
            client_order_id: cloid.to_string(),
            account_id: acc.to_string(),
            symbol: "BTC".into(),
            side: "buy".into(),
            price: 90_000.0,
            quantity: 0.1,
            fee: None,
            fee_currency: None,
            timestamp: 1_000,
        };

        // 1) remove_account removes only acc-1 fills stored under bare shared_oid.
        let mut o1 = sample_order("cloid-acc1", OrderStatus::Filled, 1_000);
        o1.account_id = "acc-1".to_string();
        o1.order_id = shared_oid.to_string();
        store.insert(o1);
        store.record_fills(
            shared_oid,
            vec![
                mk_fill("tr-a1", "acc-1", "cloid-acc1"),
                mk_fill("tr-a2", "acc-2", "cloid-acc2"),
            ],
        );
        store.remove_account("acc-1");
        let remaining = store.list_fills();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].account_id, "acc-2");
        assert_eq!(remaining[0].trade_id, "tr-a2");

        // 2) evict_old_terminal_orders removes only the evicted account's fills under bare shared_oid.
        let capped = OrderStore::new();
        let mut oldest = sample_order("evict-0", OrderStatus::Filled, 100);
        oldest.account_id = "acc-1".to_string();
        oldest.order_id = shared_oid.to_string();
        capped.insert(oldest);
        capped.record_fills(
            shared_oid,
            vec![
                mk_fill("tr-ev-a1", "acc-1", "evict-0"),
                mk_fill("tr-ev-a2", "acc-2", "keep-a2"),
            ],
        );
        for i in 1..=MAX_TERMINAL_ORDERS {
            let mut term = sample_order(&format!("evict-{i}"), OrderStatus::Filled, 100 + i as i64);
            term.account_id = "acc-1".to_string();
            capped.insert(term);
        }
        assert!(capped.get("evict-0").is_none());
        let after_evict = capped.list_fills();
        assert_eq!(after_evict.len(), 1);
        assert_eq!(after_evict[0].account_id, "acc-2");
        assert_eq!(after_evict[0].trade_id, "tr-ev-a2");
    }

    #[test]
    fn insert_and_apply_query_do_not_regress_open_to_unresolved() {
        let store = OrderStore::new();
        store.insert(sample_order("cloid-open-unres", OrderStatus::Open, 5_000));

        store.insert(sample_order("cloid-open-unres", OrderStatus::Unresolved, 5_001));
        assert_eq!(store.get("cloid-open-unres").unwrap().status, OrderStatus::Open);

        let q_unres = sample_order("cloid-open-unres", OrderStatus::Unresolved, 5_002);
        assert_eq!(store.apply_query(&q_unres).status, OrderStatus::Open);
        assert_eq!(store.get("cloid-open-unres").unwrap().status, OrderStatus::Open);
    }

    #[test]
    fn merge_open_orders_updates_price_quantity_and_remaining() {
        let store = OrderStore::new();
        let mut stored = sample_order("cloid-mod", OrderStatus::PartiallyFilled, 6_000);
        stored.order_id = "oid-mod-1".to_string();
        stored.price = Some(90_000.0);
        stored.quantity = 1.0;
        stored.filled_quantity = 0.2;
        stored.remaining_quantity = 0.8;
        store.insert(stored);

        let ext = crate::core::types::Order {
            order_id: "oid-mod-1".to_string(),
            client_order_id: "cloid-mod".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Open,
            price: Some(91_500.0),
            quantity: 0.7,
            filled_quantity: 0.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            ts: 6_010,
        };
        let (live, _) = store.merge_open_orders("acc-1", &[ext]);
        assert_eq!(live.len(), 1);
        let cur = store.get("cloid-mod").expect("stored");
        assert_eq!(cur.status, OrderStatus::PartiallyFilled);
        assert_eq!(cur.price, Some(91_500.0));
        assert!((cur.quantity - 0.7).abs() < 1e-12);
        assert!((cur.remaining_quantity - 0.5).abs() < 1e-12);
    }

    #[test]
    fn has_unresolved_duplicate_matches_when_price_is_none() {
        let store = OrderStore::new();
        let mut mkt = sample_order("cloid-mkt-unres", OrderStatus::Unresolved, 7_000);
        mkt.order_type = "market".to_string();
        mkt.price = None;
        store.insert(mkt);

        assert_eq!(
            store
                .has_unresolved_duplicate("acc-1", "BTC", "buy", false, "market", 0.1, 90_000.0, None, None)
                .as_deref(),
            Some("cloid-mkt-unres")
        );
    }
}

#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use std::collections::HashSet;

    use crate::core::types::{OrderInfo, OrderStatus};

    use super::{OrderStore, MAX_FILL_WATERMARKS, MAX_TERMINAL_ORDERS};

    fn prop_order(cloid: &str, status: OrderStatus, ts: i64) -> OrderInfo {
        OrderInfo {
            order_id: format!("oid-{cloid}"),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(90_000.0),
            quantity: 0.1,
            filled_quantity: if status == OrderStatus::Filled { 0.1 } else { 0.0 },
            remaining_quantity: if status == OrderStatus::Filled { 0.0 } else { 0.1 },
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: ts,
            updated_at: ts,
            reduce_only: false,
            is_position_tpsl: false,
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]

        #[test]
        fn prop_fill_watermarks_never_exceeds_cap_without_snapshots(
            fills in prop::collection::vec((1u64..100_000, 1u32..1000, 0u32..10_000), 1..=3000),
        ) {
            let store = OrderStore::new();
            for (oid, sz_milli, tid) in fills {
                let sz = f64::from(sz_milli) * 0.001;
                let order_key = format!("0x{oid:016x}");
                let trade_key = format!("t-{tid}");
                let _ = store.note_applied_trade_fill("acc-1", &order_key, &trade_key, sz);
                let len = crate::core::util::lock_recover(&store.fill_watermarks).len();
                prop_assert!(
                    len <= MAX_FILL_WATERMARKS,
                    "fill_watermarks len {len} exceeded cap {MAX_FILL_WATERMARKS}"
                );
            }
        }

        #[test]
        fn prop_unified_fill_dedup_oracle_multi_fill_hex_and_snapshots(
            events in prop::collection::vec(
                (0u8..3, 0u8..4, 1u32..500, any::<bool>()),
                1..=80,
            ),
        ) {
            use std::collections::HashMap;
            let store = OrderStore::new();
            let order_key = "0xdeadbeefcafebabe0011223344556677";
            let mut seen_trades: HashMap<String, f64> = HashMap::new();
            let mut max_cum: f64 = 0.0;
            let mut applied_total: f64 = 0.0;
            let mut running_cum: f64 = 0.0;

            for (kind, tid_idx, qty_milli, snap_after) in events {
                let qty = f64::from(qty_milli) * 0.001;
                match kind {
                    0 => {
                        let trade_key = format!("tr-{tid_idx}");
                        let d = store.note_applied_trade_fill("acc-1", order_key, &trade_key, qty);
                        prop_assert!(d >= 0.0);
                        seen_trades.entry(trade_key).or_insert(qty);
                        applied_total += d;
                    }
                    1 => {
                        running_cum += qty;
                        let d = store.note_applied_cum_fill("acc-1", order_key, running_cum);
                        prop_assert!(d >= 0.0);
                        if running_cum > max_cum {
                            max_cum = running_cum;
                        }
                        applied_total += d;
                    }
                    _ => {
                        // Replay a lower or equal cumulative value — must produce 0 delta.
                        let d = store.note_applied_cum_fill("acc-1", order_key, max_cum * 0.5);
                        prop_assert_eq!(d, 0.0);
                    }
                }
                if snap_after {
                    store.note_snapshot("acc-1", std::time::Instant::now());
                }
                let unique_trade_sum: f64 = seen_trades.values().sum();
                let oracle_total = unique_trade_sum.max(max_cum);
                prop_assert!(
                    (applied_total - oracle_total).abs() <= 1e-6,
                    "applied_total={applied_total} != oracle_total={oracle_total}"
                );
            }
        }

        #[test]
        fn prop_terminal_eviction_queue_stays_bounded_and_preserves_open_orders(
            ops in prop::collection::vec((0u16..700, 0u8..5, any::<bool>()), 1..=900),
        ) {
            let store = OrderStore::new();
            let mut ever_terminal: HashSet<String> = HashSet::new();
            let mut active_non_terminal: HashSet<String> = HashSet::new();

            for (step, (id, status_idx, use_query)) in ops.into_iter().enumerate() {
                let cloid = format!("p-{id}");
                let status = match status_idx {
                    0 => OrderStatus::Open,
                    1 => OrderStatus::PartiallyFilled,
                    2 => OrderStatus::Filled,
                    3 => OrderStatus::Canceled,
                    _ => OrderStatus::Rejected,
                };
                let order = prop_order(&cloid, status, 1_000 + step as i64);
                if use_query {
                    let _ = store.apply_query(&order);
                } else {
                    store.insert(order);
                }

                if status.is_terminal() {
                    ever_terminal.insert(cloid.clone());
                    active_non_terminal.remove(&cloid);
                } else if !ever_terminal.contains(&cloid) {
                    active_non_terminal.insert(cloid.clone());
                }

                // Terminal immutability: if a previously-terminal order is still in RAM,
                // it must still have a terminal status.
                if let Some(cur) = store.get(&cloid) {
                    if ever_terminal.contains(&cloid) {
                        prop_assert!(
                            cur.status.is_terminal(),
                            "terminal order {cloid} regressed to {:?}",
                            cur.status
                        );
                    }
                }
            }

            let all = store.list();
            let actual_terminal = all.iter().filter(|o| o.status.is_terminal()).count();
            let queue_len = crate::core::util::lock_recover(&store.terminal_queue).len();
            let atomic_count = store
                .terminal_count
                .load(std::sync::atomic::Ordering::Acquire);

            prop_assert!(
                actual_terminal <= MAX_TERMINAL_ORDERS,
                "terminal count {actual_terminal} exceeded cap {MAX_TERMINAL_ORDERS}"
            );
            prop_assert_eq!(queue_len, actual_terminal);
            prop_assert_eq!(atomic_count, actual_terminal);
            for open_cloid in active_non_terminal {
                prop_assert!(
                    store.get(&open_cloid).is_some(),
                    "open order {open_cloid} was unexpectedly evicted"
                );
            }
        }
    }
}
