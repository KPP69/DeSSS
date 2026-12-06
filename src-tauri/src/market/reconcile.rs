//! Compatibility re-export of `crate::reconcile` (`ReconcileState` and
//! `RECONCILE_GRACE_MS`). All reconciliation logic lives in `src-tauri/src/reconcile/mod.rs`.

pub use crate::reconcile::{ReconcileState, RECONCILE_GRACE_MS};
