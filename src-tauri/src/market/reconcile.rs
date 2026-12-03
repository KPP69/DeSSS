//! Position reconciliation state (phase 5A §3, spec §3).
//!
//! Two rules live here:
//!
//! 1. **Post-fill grace (5s).** After a fill, the exchange needs a
//!    moment to settle. A REST poll landing inside the grace window
//!    would return a pre-fill snapshot and overwrite the fresh local
//!    estimate — so polls skip their write while the grace holds, and
//!    forced reconciles wait it out first.
//! 2. **A failed query is never a zero position.** Polls only ever
//!    overwrite the live snapshot on success; on error the last known
//!    positions stay exactly as they were (the adapters' `poll_account`
//!    already behaves this way — this module only adds the grace).
//!
//! The exchange-confirmed account state is always the source of truth
//! in the end: the local estimate (see `SyncManager::apply_fill`) is
//! only a real-time approximation until the next post-grace poll lands.

use crate::core::util::MutexExt;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Post-fill reconciliation grace, in milliseconds.
pub const RECONCILE_GRACE_MS: i64 = 5_000;

pub struct ReconcileState {
    last_fill_at: Mutex<HashMap<String, Instant>>,
}

impl ReconcileState {
    pub fn new() -> Self {
        Self {
            last_fill_at: Mutex::new(HashMap::new()),
        }
    }

    /// Record a fill for an account: starts its monotonic grace window (N26).
    pub fn note_fill(&self, account_id: &str) {
        self.note_fill_at(account_id, Instant::now());
    }

    pub fn note_fill_at(&self, account_id: &str, now: Instant) {
        let mut m = self.last_fill_at.lock_ok();
        m.insert(account_id.to_string(), now);
    }

    /// True while the account is inside its post-fill grace window.
    pub fn in_grace(&self, account_id: &str) -> bool {
        self.in_grace_at(account_id, Instant::now())
    }

    pub fn in_grace_at(&self, account_id: &str, now: Instant) -> bool {
        self.grace_remaining_ms_at(account_id, now) > 0
    }

    /// Milliseconds until the grace window ends (0 when not in grace).
    pub fn grace_remaining_ms(&self, account_id: &str) -> i64 {
        self.grace_remaining_ms_at(account_id, Instant::now())
    }

    pub fn grace_remaining_ms_at(&self, account_id: &str, now: Instant) -> i64 {
        let last = self
            .last_fill_at
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(account_id)
            .copied();
        let grace = Duration::from_millis(RECONCILE_GRACE_MS as u64);
        match last {
            Some(t) => {
                let elapsed = now.saturating_duration_since(t);
                grace.saturating_sub(elapsed).as_millis() as i64
            }
            None => 0,
        }
    }
}

impl Default for ReconcileState {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grace_window_opens_and_closes() {
        let s = ReconcileState::new();
        let t0 = Instant::now();
        let at = |ms: u64| t0 + Duration::from_millis(ms);
        assert!(!s.in_grace_at("a", at(1000)));
        assert_eq!(s.grace_remaining_ms_at("a", at(1000)), 0);
        s.note_fill_at("a", at(1000));
        assert!(s.in_grace_at("a", at(1000)));
        assert!(s.in_grace_at("a", at(5999)));
        assert_eq!(s.grace_remaining_ms_at("a", at(3000)), 3000);
        assert!(!s.in_grace_at("a", at(6000)));
        assert_eq!(s.grace_remaining_ms_at("a", at(6000)), 0);
        // Another fill re-opens the window.
        s.note_fill_at("a", at(7000));
        assert!(s.in_grace_at("a", at(11000)));
        // Other accounts are unaffected.
        assert!(!s.in_grace_at("b", at(8000)));
    }
}
