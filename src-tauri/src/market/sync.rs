//! Per-account real-exchange sync manager (phase 3).
//!
//! Owns the running adapters (one per connected account) and the latest
//! live snapshot map the frontend reads through `list_account_live`.
//! Adapters are built from the account row + vault credentials — signing
//! keys are passed only into the adapter's in-memory signer and never logged.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use serde_json::Value;

use crate::reconcile::ReconcileState;
use crate::bus::EventBus;
use crate::core::types::{AccountLive, LivePosition};
use crate::store::accounts::AccountRow;
use crate::venues::ExchangeAdapter;

pub struct SyncManager {
    live: Arc<RwLock<HashMap<String, AccountLive>>>,
    running: Mutex<HashMap<String, Arc<dyn ExchangeAdapter>>>,
    /// Join handles of the spawned run loops, one per connected account.
    /// Aborting the handle is what makes delete/disconnect cleanup
    /// synchronous: without it the run task would keep its adapter clone
    /// (and the credentials inside it) alive until the next poll tick.
    tasks: Mutex<HashMap<String, tauri::async_runtime::JoinHandle<()>>>,
    /// Post-fill reconciliation grace (spec §3): shared with every
    /// adapter so their poll loops skip writes inside the window.
    reconcile: Arc<ReconcileState>,
    /// Cached `(account_id, symbol) -> leverage` (v4.0): eliminates 100-400ms
    /// redundant `set_leverage` REST calls on every strategy signal. Cleared on
    /// account connect/disconnect or `set_leverage` failure.
    leverage_cache: RwLock<HashMap<(String, String), u32>>,
}

impl Default for SyncManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SyncManager {
    pub fn new() -> Self {
        Self {
            live: Arc::new(RwLock::new(HashMap::new())),
            running: Mutex::new(HashMap::new()),
            tasks: Mutex::new(HashMap::new()),
            reconcile: Arc::new(ReconcileState::new()),
            leverage_cache: RwLock::new(HashMap::new()),
        }
    }

    pub fn cached_leverage(&self, account_id: &str, symbol: &str) -> Option<u32> {
        self.leverage_cache
            .read()
            .ok()?
            .get(&(account_id.to_string(), symbol.to_string()))
            .copied()
    }

    pub fn set_cached_leverage(&self, account_id: &str, symbol: &str, leverage: u32) {
        if let Ok(mut m) = self.leverage_cache.write() {
            m.insert((account_id.to_string(), symbol.to_string()), leverage);
        }
    }

    pub fn invalidate_leverage_symbol(&self, account_id: &str, symbol: &str) {
        if let Ok(mut m) = self.leverage_cache.write() {
            m.remove(&(account_id.to_string(), symbol.to_string()));
        }
    }

    pub fn invalidate_leverage_account(&self, account_id: &str) {
        if let Ok(mut m) = self.leverage_cache.write() {
            m.retain(|(acc, _), _| acc != account_id);
        }
    }

    pub fn reconcile_state(&self) -> Arc<ReconcileState> {
        self.reconcile.clone()
    }

    pub fn adapter(&self, account_id: &str) -> Option<Arc<dyn ExchangeAdapter>> {
        self.running
            .lock()
            .ok()
            .and_then(|m| m.get(account_id).cloned())
    }

    /// Record a fill for an account: starts its 5s reconciliation
    /// grace window (spec §3).
    pub fn note_fill(&self, account_id: &str) {
        self.reconcile.note_fill(account_id);
    }

    /// Apply a fill to the live positions immediately (local estimate)
    /// and start the grace window. The exchange-confirmed state
    /// remains the source of truth: the next snapshot overwrites this
    /// estimate with confirmed positions. Equity / available are left
    /// to that snapshot — they need the exchange's margin math.
    ///
    /// D10 reverses the Phase 3.3 §6 rule: the estimate ALWAYS runs —
    /// the snapshot corrects within 5s, it does not gate. Double
    /// counting is prevented by the store's applied-fill ledger
    /// (`OrderStore::note_applied_fill`), not by skipping. Returns the
    /// updated entry so callers can publish it at once (sub-second UI).
    pub fn apply_fill(
        &self,
        account_id: &str,
        symbol: &str,
        side: &str,
        qty: f64,
        fill_price: f64,
    ) -> Option<AccountLive> {
        if !qty.is_finite() || qty < 1e-12 {
            return None;
        }
        // Signed net quantity: buys add, sells subtract.
        // C2: reject empty/unknown side instead of silently booking as sell.
        let signed = match side {
            "buy" => qty,
            "sell" => -qty,
            _ => return None,
        };
        let valid_px = fill_price.is_finite() && fill_price > 0.0;
        let Ok(mut live) = self.live.write() else {
            return None;
        };
        let entry = live.get_mut(account_id)?;
        // Only start the post-fill grace window after inputs and account are validated.
        self.reconcile.note_fill(account_id);
        let idx = entry.positions.iter().position(|p| p.symbol == symbol);
        match idx {
            Some(i) => {
                let p = entry.positions[i].clone();
                let cur_signed = if p.side == "long" { p.qty } else { -p.qty };
                let net = cur_signed + signed;
                if !net.is_finite() || net.abs() < 1e-12 {
                    entry.positions.remove(i);
                    return Some(entry.clone());
                }
                let new_side = if net > 0.0 { "long" } else { "short" };
                let (new_entry, new_mark, new_pnl) =
                    if new_side == p.side && net.abs() > cur_signed.abs() {
                        // Increased: volume-weighted average entry price (preserve prior if fill_price invalid).
                        let added = signed.abs();
                        let denom = net.abs();
                        let px = if valid_px {
                            let w = p.entry_price * (cur_signed.abs() / denom)
                                + fill_price * (added / denom);
                            if w.is_finite() { w } else { p.entry_price }
                        } else {
                            p.entry_price
                        };
                        (px, p.mark_price, p.unrealized_pnl)
                    } else if new_side != p.side {
                        // Flipped: the new side starts at the fill price (or prior mark/entry if fill_price invalid).
                        let px = if valid_px {
                            fill_price
                        } else if p.mark_price.is_finite() && p.mark_price > 0.0 {
                            p.mark_price
                        } else {
                            p.entry_price
                        };
                        (px, px, 0.0)
                    } else {
                        // Reduced: entry price unchanged.
                        (p.entry_price, p.mark_price, p.unrealized_pnl)
                    };
                let pos = &mut entry.positions[i];
                pos.side = new_side.to_string();
                pos.qty = net.abs();
                pos.entry_price = new_entry;
                pos.mark_price = new_mark;
                pos.unrealized_pnl = new_pnl;
            }
            None => {
                let px = if valid_px { fill_price } else { 0.0 };
                entry.positions.push(LivePosition {
                    symbol: symbol.to_string(),
                    side: if signed > 0.0 {
                        "long".to_string()
                    } else {
                        "short".to_string()
                    },
                    qty: signed.abs(),
                    entry_price: px,
                    mark_price: px,
                    unrealized_pnl: 0.0,
                    liquidation_px: None,
                    margin_used_usd: None,
                    is_isolated: None,
                });
            }
        }
        Some(entry.clone())
    }

    /// Force a position reconciliation for one account, after the
    /// post-fill grace expires. The poll itself runs in the adapter's
    /// own loop (woken via `wake_sync`), so the fetch path and the
    /// failure semantics are exactly the loop's: a failed query keeps
    /// the last known positions, never zeroes them.
    pub fn reconcile_account(self: &Arc<Self>, account_id: &str) {
        let account_id = account_id.to_string();
        let this = Arc::clone(self);
        // `reconcile_account` is a sync fn callable from any thread, so the
        // task must go through `tauri::async_runtime::spawn` — `tokio::spawn`
        // panics outside a Tokio context (real-machine crash 2026-11-26).
        tauri::async_runtime::spawn(async move {
            let wait = this.reconcile.grace_remaining_ms(&account_id);
            if wait > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(wait as u64)).await;
            }
            if let Some(adapter) = this.adapter(&account_id) {
                adapter.wake_sync();
            }
        });
    }

    /// Reconcile every connected account of one exchange (used when a
    /// WS stream for that exchange reconnects after a drop).
    pub fn reconcile_exchange(self: &Arc<Self>, exchange_id: &str) {
        for live in self.live_states() {
            if live.adapter_id == exchange_id {
                self.reconcile_account(&live.account_id);
            }
        }
    }

    pub fn live_map(&self) -> Arc<RwLock<HashMap<String, AccountLive>>> {
        self.live.clone()
    }

    pub fn live_states(&self) -> Vec<AccountLive> {
        self.live
            .read()
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }

    /// B6: O(1) lookup of one account's live snapshot without cloning all accounts.
    pub fn get_live(&self, account_id: &str) -> Option<AccountLive> {
        self.live
            .read()
            .ok()
            .and_then(|m| m.get(account_id).cloned())
    }

    pub fn is_running(&self, account_id: &str) -> bool {
        self.running
            .lock()
            .map(|m| m.contains_key(account_id))
            .unwrap_or(false)
    }

    /// (account_id, exchange_id) of every connected account, for the
    /// periodic open-orders sync (the background task in `lib.rs`
    /// filters it to the order-capable exchanges).
    pub fn connected_accounts(&self) -> Vec<(String, String)> {
        self.running
            .lock()
            .map(|m| {
                m.iter()
                    .map(|(id, a)| (id.clone(), a.id().to_string()))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn insert(&self, account_id: String, adapter: Arc<dyn ExchangeAdapter>) {
        self.invalidate_leverage_account(&account_id);
        if let Ok(mut m) = self.running.lock() {
            m.insert(account_id, adapter);
        }
    }

    pub fn remove(&self, account_id: &str) -> Option<Arc<dyn ExchangeAdapter>> {
        self.invalidate_leverage_account(account_id);
        self.running
            .lock()
            .ok()
            .and_then(|mut m| m.remove(account_id))
    }

    /// Register the spawned run loop for an account (called right after
    /// the spawn, so a delete landing at any later point can abort it).
    pub fn register_task(&self, account_id: String, handle: tauri::async_runtime::JoinHandle<()>) {
        if let Ok(mut m) = self.tasks.lock() {
            m.insert(account_id, handle);
        }
    }

    /// Abort the run loop for an account, if one is registered, and drop
    /// its handle: after this returns no task holds the adapter anymore.
    pub fn abort_task(&self, account_id: &str) {
        let handle = self
            .tasks
            .lock()
            .ok()
            .and_then(|mut m| m.remove(account_id));
        if let Some(h) = handle {
            h.abort();
        }
    }

    pub fn remove_live(&self, account_id: &str) {
        if let Ok(mut m) = self.live.write() {
            m.remove(account_id);
        }
    }
}

/// Read a 0x-prefixed 42-char wallet address from stored credentials.
pub(crate) fn valid_address(credentials: &Value, key: &str, label: &str) -> Result<String, String> {
    let address = credentials
        .get(key)
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("保存的凭证缺少{label}"))?
        .to_string();
    if !address.starts_with("0x") || address.len() != 42 {
        return Err(format!("{label}格式不正确（应为 0x 开头的 42 位地址）"));
    }
    Ok(address)
}

/// Build an exchange adapter for one stored account via the venue registry:
/// an unknown id returns "未知交易所", never a silent fallback.
#[allow(clippy::too_many_arguments)]
pub fn build_adapter(
    row: &AccountRow,
    credentials: &Value,
    bus: EventBus,
    live: Arc<RwLock<HashMap<String, AccountLive>>>,
    reconcile: Arc<ReconcileState>,
    orders: Arc<crate::store::orders::OrderStore>,
    sync: Arc<SyncManager>,
    catalog: Arc<crate::market::catalog::MarketCatalog>,
) -> Result<Arc<dyn ExchangeAdapter>, String> {
    let account_id = row.id.clone();
    let Some(v) = crate::venues::all()
        .iter()
        .find(|v| v.id() == row.exchange_id.as_str())
    else {
        return Err(format!("未知交易所：{}", row.exchange_id));
    };
    v.build(
        credentials,
        &crate::venues::VenueCtx {
            account_id: account_id.clone(),
            bus: bus.clone(),
            live: Arc::clone(&live),
            reconcile: Arc::clone(&reconcile),
            orders,
            sync,
            catalog,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::LivePosition;

    fn live_with_positions() -> AccountLive {
        AccountLive {
            account_id: "acc-1".to_string(),
            adapter_id: "hyperliquid".to_string(),
            wallet_key: None,
            status: "connected".to_string(),
            latency_ms: Some(120),
            equity_usd: 10000.0,
            available_usd: Some(8000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".to_string(),
            positions: vec![LivePosition {
                symbol: "BTC".to_string(),
                side: "long".to_string(),
                qty: 0.1,
                entry_price: 90000.0,
                mark_price: 91000.0,
                unrealized_pnl: 100.0,
                liquidation_px: None,
                margin_used_usd: None,
                is_isolated: None,
            }],
            source: "rest".to_string(),
            degraded: false,
            error: None,
            ts: 0,
        }
    }

    fn manager_with_live() -> SyncManager {
        let m = SyncManager::new();
        if let Ok(mut map) = m.live.write() {
            map.insert("acc-1".to_string(), live_with_positions());
        }
        m
    }

    #[test]
    fn fill_estimate_opens_increases_reduces_and_closes() {
        let m = manager_with_live();
        // Increase the long: 0.1 @ 90000 + 0.1 @ 92000 → avg entry 91000.
        m.apply_fill("acc-1", "BTC", "buy", 0.1, 92000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert_eq!(live.positions.len(), 1);
        assert_eq!(live.positions[0].side, "long");
        assert!((live.positions[0].qty - 0.2).abs() < 1e-12);
        assert!((live.positions[0].entry_price - 91000.0).abs() < 1e-9);
        // Reduce: sell 0.05 → 0.15 left, entry unchanged.
        m.apply_fill("acc-1", "BTC", "sell", 0.05, 93000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert!((live.positions[0].qty - 0.15).abs() < 1e-12);
        assert!((live.positions[0].entry_price - 91000.0).abs() < 1e-9);
        // Close the rest: the position disappears.
        m.apply_fill("acc-1", "BTC", "sell", 0.15, 93000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert!(live.positions.is_empty());
        // A fill on an unknown account is a no-op, never a panic.
        m.apply_fill("acc-9", "BTC", "buy", 0.1, 90000.0);
    }

    #[test]
    fn fill_estimate_flips_side_and_opens_new_symbol() {
        let m = manager_with_live();
        // Sell 0.3 against a 0.1 long → 0.2 short at the fill price.
        m.apply_fill("acc-1", "BTC", "sell", 0.3, 88000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert_eq!(live.positions[0].side, "short");
        assert!((live.positions[0].qty - 0.2).abs() < 1e-12);
        assert_eq!(live.positions[0].entry_price, 88000.0);
        // A new symbol opens a fresh position.
        m.apply_fill("acc-1", "ETH", "buy", 1.0, 3000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert_eq!(live.positions.len(), 2);
    }

    /// Minimal stub adapter whose WS health is configurable, for the
    /// Phase 3.3 §6 gate test. Everything else is unsupported — the
    /// gate only ever calls `ws_healthy`.
    struct WsStubAdapter {
        healthy: bool,
    }

    #[async_trait::async_trait]
    impl ExchangeAdapter for WsStubAdapter {
        fn id(&self) -> &str {
            "hyperliquid"
        }
        fn name(&self) -> &str {
            "Hyperliquid"
        }
        async fn connect(&self) -> crate::core::error::VenueResult<()> {
            Ok(())
        }
        async fn disconnect(&self) -> crate::core::error::VenueResult<()> {
            Ok(())
        }
        async fn get_open_orders(
            &self,
            _account_id: &str,
        ) -> crate::core::error::VenueResult<Vec<crate::core::types::Order>> {
            unimplemented!()
        }
        async fn place_order(
            &self,
            _req: crate::core::types::OrderRequest,
        ) -> crate::core::error::VenueResult<crate::core::types::Order> {
            unimplemented!()
        }
        async fn cancel_order(
            &self,
            _account_id: &str,
            _order_id: &str,
            _symbol: &str,
        ) -> crate::core::error::VenueResult<()> {
            unimplemented!()
        }
        fn ws_healthy(&self) -> bool {
            self.healthy
        }
    }

    /// D10 (reverses Phase 3.3 §6): the local fill estimate applies
    /// even while the account WS is healthy — the snapshot is only a
    /// 5s correction now, and the fill must show at once. The grace
    /// window still starts, so the next REST poll does not overwrite
    /// the fresh estimate.
    #[test]
    fn fill_estimate_applies_even_while_ws_healthy() {
        let m = manager_with_live();
        m.insert(
            "acc-1".to_string(),
            Arc::new(WsStubAdapter { healthy: true }),
        );
        m.apply_fill("acc-1", "BTC", "buy", 0.1, 92000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert!((live.positions[0].qty - 0.2).abs() < 1e-12);
        assert!(m.reconcile.in_grace("acc-1"), "grace still starts");
        let m2 = manager_with_live();
        m2.insert(
            "acc-1".to_string(),
            Arc::new(WsStubAdapter { healthy: false }),
        );
        m2.apply_fill("acc-1", "BTC", "buy", 0.1, 92000.0);
        let live = m2.live_states().into_iter().next().unwrap();
        assert!((live.positions[0].qty - 0.2).abs() < 1e-12);
    }

    #[test]
    fn fill_starts_the_reconciliation_grace() {
        let m = SyncManager::new();
        assert!(!m.reconcile.in_grace("acc-1"));
        m.note_fill("acc-1");
        assert!(m.reconcile.in_grace("acc-1"));
    }

    #[test]
    fn apply_fill_rejects_nan_negative_and_zero_price_corruption() {
        let mgr = SyncManager::new();
        mgr.live_map().write().unwrap().insert(
            "acc-1".to_string(),
            AccountLive {
                account_id: "acc-1".to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: None,
                status: "connected".to_string(),
                error: None,
                equity_usd: 1000.0,
                available_usd: Some(1000.0),
                pnl_usd: Some(0.0),
                currency: "USD".to_string(),
                source: "test".to_string(),
                positions: vec![LivePosition {
                    symbol: "BTC".to_string(),
                    side: "long".to_string(),
                    qty: 0.5,
                    entry_price: 90_000.0,
                    mark_price: 90_000.0,
                    unrealized_pnl: 0.0,
                    liquidation_px: None,
                    margin_used_usd: None,
                    is_isolated: None,
                }],
                latency_ms: Some(10),
                degraded: false,
                ts: 1,
            },
        );
        // NaN, Inf, negative, zero qty, unknown side are pure no-ops and never start grace.
        for &(side, qty) in &[
            ("buy", f64::NAN),
            ("sell", f64::INFINITY),
            ("sell", -0.2),
            ("buy", 0.0),
            ("weird", 0.1),
        ] {
            assert!(mgr.apply_fill("acc-1", "BTC", side, qty, 90_000.0).is_none());
            assert!(!mgr.reconcile_state().in_grace("acc-1"));
        }
        let pos = &mgr.get_live("acc-1").unwrap().positions[0];
        assert_eq!(pos.side, "long");
        assert!((pos.qty - 0.5).abs() < 1e-12);
        assert!((pos.entry_price - 90_000.0).abs() < 1e-12);

        // Zero fill_price preserves existing entry_price instead of diluting to 0.
        let updated = mgr
            .apply_fill("acc-1", "BTC", "buy", 0.5, 0.0)
            .expect("valid qty");
        let pos = &updated.positions[0];
        assert!((pos.qty - 1.0).abs() < 1e-12);
        assert!((pos.entry_price - 90_000.0).abs() < 1e-12);
    }

    proptest::proptest! {
        #[test]
        fn prop_apply_fill_preserves_finite_positive_positions(
            qty in proptest::num::f64::ANY,
            px in proptest::num::f64::ANY,
            is_buy in proptest::bool::ANY,
        ) {
            let mgr = SyncManager::new();
            mgr.live_map().write().unwrap().insert(
                "acc-1".to_string(),
                AccountLive {
                    account_id: "acc-1".to_string(),
                    adapter_id: "hyperliquid".to_string(),
                wallet_key: None,
                    status: "connected".to_string(),
                    error: None,
                    equity_usd: 1000.0,
                    available_usd: Some(1000.0),
                    pnl_usd: Some(0.0),
                    currency: "USD".to_string(),
                    source: "test".to_string(),
                    positions: vec![LivePosition {
                        symbol: "ETH".to_string(),
                        side: "long".to_string(),
                        qty: 1.0,
                        entry_price: 2000.0,
                        mark_price: 2000.0,
                        unrealized_pnl: 0.0,
                        liquidation_px: None,
                        margin_used_usd: None,
                        is_isolated: None,
                    }],
                    latency_ms: Some(10),
                    degraded: false,
                    ts: 1,
                },
            );
            let side = if is_buy { "buy" } else { "sell" };
            let res = mgr.apply_fill("acc-1", "ETH", side, qty, px);
            if !qty.is_finite() || qty < 1e-12 {
                proptest::prop_assert!(res.is_none());
            }
            for p in &mgr.get_live("acc-1").unwrap().positions {
                proptest::prop_assert!(p.qty.is_finite() && p.qty > 0.0);
                proptest::prop_assert!(p.entry_price.is_finite());
            }
        }
    }
}
