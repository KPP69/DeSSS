//! Market data: the instrument catalog, position reconciliation
//! and the per-account sync manager (ex-`adapters/`, PR-1.4 I13).

pub mod catalog;
pub mod market_ws;
pub mod reconcile;
pub mod sync;
