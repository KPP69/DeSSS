//! Strategy 2 (`spread_instant` — maker-then-hedge instant arbitrage):
//! completely self-contained module owning its signal evaluator, auto-mode
//! live scanner, readiness gate, execution engine, and rescue slippage policy.
//!
//! Strictly decoupled from Strategy 1 (`spread`) — zero imports from `spread/`.

pub mod auto_pool;
pub mod engine;
pub mod signal;
#[cfg(test)]
mod tests;

pub use signal::*;

use crate::strategy::rescue;
use crate::strategy::runtime::{self, RunnerDeps};
use crate::strategy::StrategyInstance;

/// Starting slippage (bps) for Strategy 2 exposure rescue & manual flatten.
pub fn hedge_slippage_bps(inst: &StrategyInstance) -> f64 {
    inst.instant_params
        .as_ref()
        .map(|p| p.hedge_slippage_bps)
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(20.0)
}

/// Strategy 2 rescue policy passed explicitly to parameter-blind `rescue` helpers.
pub fn rescue_policy(inst: &StrategyInstance) -> rescue::RescuePolicy {
    rescue::RescuePolicy {
        base_slippage_bps: hedge_slippage_bps(inst),
        leverage_a: inst.params.leverage_a,
        leverage_b: inst.params.leverage_b,
    }
}

/// Run one evaluation/execution tick for a Strategy 2 (`spread_instant`) instance.
pub async fn run_tick(
    deps: &RunnerDeps,
    base: &StrategyInstance,
    now: i64,
    acquire_lease: bool,
) {
    let Some(resolved) = auto_pool::resolve_auto(deps, base, now) else {
        return;
    };
    let effective = resolved.inst;
    let _auto_lease = if acquire_lease && effective.mode == "auto" && base.active_symbol.is_none() {
        match runtime::try_acquire_auto_lease(deps, &effective) {
            Some(g) => Some(g),
            None => return,
        }
    } else {
        None
    };
    if acquire_lease {
        runtime::prewarm_leverage(deps, &effective, now);
    }
    if rescue::check_holding_orphan(
        deps,
        &effective,
        &effective.leg_a,
        &effective.leg_b,
        rescue_policy(&effective),
    )
    .await
    {
        return;
    }
    engine::execute(deps, &effective, now, resolved.precomputed).await;
}
