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

/// Maximum number of per-account applied fill keys retained in RAM between
/// snapshots so WS-only operation without snapshots stays bounded.
const MAX_APPLIED_FILLS_PER_ACCOUNT: usize = MAX_TERMINAL_ORDERS * 4;

/// D10: one applied fill — (exchange order id, filled-size bits,
/// exchange time). Size is stored as bits because f64 has no Eq.
type AppliedFillKey = (u64, u64, i64);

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
    /// D10: fills already applied to the local position, per account.
    /// Keyed (oid, size bits, exchange time); a place-order fill is
    /// recorded with time 0 (the response carries none), so the
    /// userFills copy of the same execution is recognised by
    /// (oid, size, 0). Cleared by the next snapshot (§5).
    applied_fills: std::sync::Mutex<HashMap<String, HashSet<AppliedFillKey>>>,
    /// C6 / H2: monotonic cumulative filled qty per (account_id, order_id)
    /// for non-numeric order IDs and partial fills. Preserved across `note_snapshot`
    /// so partial fills spanning a snapshot never double-count pre-snapshot volume.
    applied_cum_fills: std::sync::Mutex<HashMap<(String, String), f64>>,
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
            applied_fills: std::sync::Mutex::new(HashMap::new()),
            applied_cum_fills: std::sync::Mutex::new(HashMap::new()),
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
            applied_fills: std::sync::Mutex::new(HashMap::new()),
            applied_cum_fills: std::sync::Mutex::new(HashMap::new()),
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
                for (cloid, oid, _) in &evicted {
                    f.remove(cloid);
                    if !oid.is_empty() {
                        f.remove(oid);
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
                let mut cum = crate::core::util::lock_recover(&self.applied_cum_fills);
                for (cloid, oid, acc) in &evicted {
                    cum.remove(&(acc.clone(), cloid.clone()));
                    if !oid.is_empty() {
                        cum.remove(&(acc.clone(), oid.clone()));
                    }
                }
            }
        }
    }

    /// D10: record a fill as applied; true when it is new (the caller
    /// applies it), false on a replay or on the place-order copy of a
    /// fill the WS already delivered (the frame can beat the HTTP
    /// response, so a time-0 record also matches any earlier copy).
    pub fn note_applied_fill(&self, account_id: &str, oid: u64, sz: f64, time: i64) -> bool {
        let sz_bits = sz.to_bits();
        let key = (oid, sz_bits, time);
        let mut m = crate::core::util::lock_recover(&self.applied_fills);
        let set = m.entry(account_id.to_string()).or_default();
        if set.contains(&key) {
            return false;
        }
        // N13: consume the time-0 placeholder when the real WS timestamp arrives
        // so a second equal-size partial fill on the same order is not dropped.
        if time != 0 && set.remove(&(oid, sz_bits, 0)) {
            set.insert(key);
            return false;
        }
        if time == 0 && set.iter().any(|(o, s, _)| *o == oid && *s == sz_bits) {
            return false;
        }
        set.insert(key);
        if set.len() > MAX_APPLIED_FILLS_PER_ACCOUNT {
            let mut ordered: Vec<AppliedFillKey> = set.iter().copied().collect();
            ordered.sort_by_key(|&(o, _, t)| (t, o));
            let target = MAX_APPLIED_FILLS_PER_ACCOUNT / 2;
            let drop_count = ordered.len().saturating_sub(target);
            for old in ordered.into_iter().take(drop_count) {
                if old != key {
                    set.remove(&old);
                }
            }
        }
        true
    }

    /// C6: track monotonic cumulative filled qty per `(account_id, order_id)`
    /// and return the newly filled increment `(cum_qty - prev).max(0.0)`.
    /// Preserved across `note_snapshot` (cleaned when terminal orders are evicted).
    pub fn note_applied_cum_fill(&self, account_id: &str, order_id: &str, cum_qty: f64) -> f64 {
        if !cum_qty.is_finite() || cum_qty <= 0.0 {
            return 0.0;
        }
        let mut m = crate::core::util::lock_recover(&self.applied_cum_fills);
        let entry = m
            .entry((account_id.to_string(), order_id.to_string()))
            .or_insert(0.0);
        let delta = (cum_qty - *entry).max(0.0);
        if delta > 0.0 {
            *entry = cum_qty;
        }
        delta
    }

    /// D10 §4: only apply fills received after the latest snapshot.
    /// A fill received before it is already inside it.
    pub fn fill_fresh(&self, account_id: &str, now: Instant) -> bool {
        let m = crate::core::util::lock_recover(&self.last_snapshot_at);
        m.get(account_id).is_none_or(|&t| now > t)
    }

    /// D10 §5: a snapshot replaces the base — forget per-fill dedup IDs and
    /// stamp its local receipt time, while PRESERVING `applied_cum_fills`
    /// watermarks (H2: clearing `applied_cum_fills` causes pre-snapshot partial
    /// fills to be double-counted when a later partial fill reports cumulative qty).
    pub fn note_snapshot(&self, account_id: &str, now: Instant) {
        crate::core::util::lock_recover(&self.applied_fills).remove(account_id);
        crate::core::util::lock_recover(&self.last_snapshot_at)
            .insert(account_id.to_string(), now);
    }

    pub fn insert(&self, info: OrderInfo) {
        let updated = {
            let mut m = crate::core::util::write_recover(&self.orders);
            let was_terminal = m
                .get(&info.client_order_id)
                .map(|existing| existing.status.is_terminal())
                .unwrap_or(false);
            if !was_terminal {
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

    pub fn record_fills(&self, cloid: &str, fills: Vec<TradeInfo>) {
        if fills.is_empty() {
            return;
        }
        let replace_local = fills.iter().any(|f| !f.trade_id.starts_with("local:"));
        if let Some(db) = &self.db {
            db.save_trade_fills(cloid, replace_local, &fills);
        }
        crate::core::util::write_recover(&self.fills).insert(cloid.to_string(), fills);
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
            let updated = crate::core::util::write_recover(&self.orders)
                .get_mut(cloid)
                .map(|o| {
                    o.average_fill_price = Some(vwap);
                    o.clone()
                });
            if let Some(order) = updated {
                if let Some(db) = &self.db {
                    db.save_order_history(&order);
                }
            }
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
                    stored.updated_at = crate::core::util::now_ms();
                    stored
                }
            } else {
                OrderInfo {
                    order_id: o.order_id.clone(),
                    client_order_id: if o.client_order_id.is_empty() {
                        o.order_id.clone()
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

    /// True when an order with the same account + symbol + side +
    /// quantity + price + (tpsl, trigger_px) is Unresolved — resubmitting
    /// it would be a duplicate while its outcome is unknown.
    #[allow(clippy::too_many_arguments)]
    pub fn has_unresolved_duplicate(
        &self,
        account_id: &str,
        symbol: &str,
        side: &str,
        qty: f64,
        price: f64,
        tpsl: Option<&str>,
        trigger_px: Option<f64>,
    ) -> Option<String> {
        crate::core::util::read_recover(&self.orders)
            .values()
            .find(|o| {
                let trig_match = match (o.trigger_px, trigger_px) {
                    (None, None) => true,
                    (Some(a), Some(b)) => (a - b).abs() <= 1e-9_f64.max(a.abs() * 1e-6),
                    _ => false,
                };
                o.status == OrderStatus::Unresolved
                    && o.account_id == account_id
                    && o.symbol == symbol
                    && o.side == side
                    && (o.quantity - qty).abs() < 1e-12
                    && o.price.map(|p| (p - price).abs() < 1e-12).unwrap_or(false)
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
                if stored.status.is_terminal() {
                    (stored.clone(), false)
                } else {
                    // Keep the original intent's price/qty when the query
                    // cannot see them (unknownOid never reaches here).
                    let mut merged = queried.clone();
                    if merged.quantity == 0.0 {
                        merged.quantity = stored.quantity;
                    }
                    // M3: enforce monotonic `filled_quantity` and never allow an
                    // out-of-order REST `Open(0)` to regress a newer `PartiallyFilled`.
                    if merged.filled_quantity < stored.filled_quantity {
                        merged.filled_quantity = stored.filled_quantity;
                        merged.remaining_quantity =
                            (merged.quantity - merged.filled_quantity).max(0.0);
                        if merged.average_fill_price.is_none() {
                            merged.average_fill_price = stored.average_fill_price;
                        }
                    }
                    if stored.status == OrderStatus::PartiallyFilled
                        && matches!(merged.status, OrderStatus::Open | OrderStatus::Submitted)
                    {
                        merged.status = OrderStatus::PartiallyFilled;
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
            capped.applied_cum_fills.lock().unwrap().len() <= MAX_TERMINAL_ORDERS,
            "applied_cum_fills must be bounded by MAX_TERMINAL_ORDERS"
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
}

#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use std::collections::HashSet;

    use crate::core::types::{OrderInfo, OrderStatus};

    use super::{OrderStore, MAX_APPLIED_FILLS_PER_ACCOUNT, MAX_TERMINAL_ORDERS};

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
        fn prop_applied_fills_never_exceeds_cap_without_snapshots(
            fills in prop::collection::vec((1u64..100_000, 1u32..1000, 0i64..1_000_000), 1..=3000),
        ) {
            let store = OrderStore::new();
            for (oid, sz_milli, ts) in fills {
                let sz = f64::from(sz_milli) * 0.001;
                let _ = store.note_applied_fill("acc-1", oid, sz, ts);
                let len = crate::core::util::lock_recover(&store.applied_fills)
                    .get("acc-1")
                    .map(|s| s.len())
                    .unwrap_or(0);
                prop_assert!(
                    len <= MAX_APPLIED_FILLS_PER_ACCOUNT,
                    "applied_fills len {len} exceeded cap {MAX_APPLIED_FILLS_PER_ACCOUNT}"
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
