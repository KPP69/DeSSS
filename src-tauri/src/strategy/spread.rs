//! Mean-reversion spread evaluation: a pure function of two books,
//! two market specs, the parameters and the armed state. No I/O, no
//! timers — every rule below is covered by unit tests here.
//!
//! The spread is quoted in leg-A units. Two premiums are tracked:
//!
//!   - sell-A premium: `bid_a / ask_b - 1` (A expensive vs B)
//!   - buy-A premium: `bid_b / ask_a - 1` (A cheap vs B)
//!
//! Each must clear its threshold — midline ± the leg's band, plus the
//! two legs' fees — and hold for `persist_sec` before firing.
//!
//! The returned intents are `[leg-A intent, leg-B intent]` in that
//! order; the runner attaches the account / exchange / symbol.

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::core::market::MarketInfo;
use crate::core::precision::{align_down, align_up, is_flat, to_decimal};
use crate::core::types::OrderBook;

use super::SpreadParams;

/// In-memory armed state for one instance (restart resets it).
#[derive(Clone, Debug, Default)]
pub struct SpreadState {
    pub armed_at_ms: Option<i64>,
    pub armed_side: Option<String>,
}

impl SpreadState {
    pub fn clear(&mut self) {
        self.armed_at_ms = None;
        self.armed_side = None;
    }
}

/// One side of the book the evaluator reads: levels best-first plus
/// the receipt time of the last frame.
#[derive(Clone, Debug)]
pub struct BookSnapshot {
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
    pub last_update_ms: i64,
}

impl BookSnapshot {
    pub fn from_order_book(book: &OrderBook) -> Self {
        Self {
            bids: book.bids.iter().map(|l| (l.0, l.1)).collect(),
            asks: book.asks.iter().map(|l| (l.0, l.1)).collect(),
            last_update_ms: book.ts,
        }
    }

    pub fn best_bid(&self) -> Option<f64> {
        self.bids.first().map(|l| l.0)
    }

    pub fn best_ask(&self) -> Option<f64> {
        self.asks.first().map(|l| l.0)
    }

    pub fn mid(&self) -> Option<f64> {
        match (self.best_bid(), self.best_ask()) {
            (Some(b), Some(a)) if b > 0.0 && a > 0.0 => Some(0.5 * (b + a)),
            (Some(b), None) if b > 0.0 => Some(b),
            (None, Some(a)) if a > 0.0 => Some(a),
            _ => None,
        }
    }
}

/// Static contract facts the evaluator needs, from the catalog row.
/// `None` when the row has no usable step — without a step the
/// quantity cannot be aligned, so the runner skips the round.
#[derive(Clone, Debug)]
pub struct MarketSpec {
    pub tick_size: f64,
    pub step_size: f64,
    pub min_notional: Option<f64>,
}

impl MarketSpec {
    pub fn from_row(row: &MarketInfo) -> Option<Self> {
        let step = row.step_size.filter(|s| *s > 0.0)?;
        Some(Self {
            tick_size: row.tick_size.unwrap_or(0.0),
            step_size: step,
            min_notional: row.min_notional,
        })
    }
}

/// One leg's order intent, in leg order `[A, B]`. The runner fills
/// in the account / exchange / symbol and the `strategy:<id>` origin.
#[derive(Clone, Debug, PartialEq)]
pub struct PlaceIntent {
    /// "buy" | "sell".
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: f64,
}

/// Full evaluation output including the volume-weighted post-fee executable
/// net edge in bps for the aligned order quantity `intents[0].quantity`.
#[derive(Clone, Debug, PartialEq)]
pub struct EvaluateDetail {
    pub intents: Vec<PlaceIntent>,
    pub exec_net_bps: f64,
    pub exec_notional_usd: f64,
}

/// A book older than this is stale: the evaluator returns None and
/// clears the armed state (spec 4a).
pub const STALE_MS: i64 = 10_000;



#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Dir {
    SellA,
    BuyA,
}


/// Both premiums in bps: (sell-A, buy-A). `None` on a side whose
/// top-of-book is missing.
pub fn premiums(a: &BookSnapshot, b: &BookSnapshot) -> (Option<f64>, Option<f64>) {
    let sell_a = match (a.best_bid(), b.best_ask()) {
        (Some(bid_a), Some(ask_b)) if ask_b > 0.0 => Some((bid_a / ask_b - 1.0) * 10_000.0),
        _ => None,
    };
    let buy_a = match (b.best_bid(), a.best_ask()) {
        (Some(bid_b), Some(ask_a)) if ask_a > 0.0 => Some((bid_b / ask_a - 1.0) * 10_000.0),
        _ => None,
    };
    (sell_a, buy_a)
}

/// Walk both books level by level, accumulating `min(remaining)` while
/// the post-fee prices still clear the required band. Returns
/// `(total_qty, Some((worst_px_a, worst_px_b)))` where `worst_px_*` are
/// the marginal prices of the deepest consumed level pair (used to price
/// multi-level IOC orders so deeper levels remain reachable).
fn walk_depth(
    a: &BookSnapshot,
    b: &BookSnapshot,
    fee_a: f64,
    fee_b: f64,
    theta: f64,
    sell_a: bool,
) -> (f64, Option<(f64, f64)>) {
    let (levels_a, levels_b) = if sell_a {
        (&a.bids, &b.asks)
    } else {
        (&a.asks, &b.bids)
    };
    let mut i = 0usize;
    let mut j = 0usize;
    let mut rem_a = 0.0f64;
    let mut rem_b = 0.0f64;
    let mut accum = 0.0f64;
    let mut worst: Option<(f64, f64)> = None;
    loop {
        if rem_a <= 0.0 {
            let Some(l) = levels_a.get(i) else { break };
            rem_a = l.1;
            i += 1;
        }
        if rem_b <= 0.0 {
            let Some(l) = levels_b.get(j) else { break };
            rem_b = l.1;
            j += 1;
        }
        let (px_a, px_b) = (levels_a[i - 1].0, levels_b[j - 1].0);
        let (net_a, gross_b) = if sell_a {
            (px_a * (1.0 - fee_a), px_b * (1.0 + fee_b) * (1.0 + theta))
        } else {
            (px_b * (1.0 - fee_b), px_a * (1.0 + fee_a) * (1.0 + theta))
        };
        if net_a < gross_b {
            break;
        }
        let take = rem_a.min(rem_b);
        if take > 0.0 {
            accum += take;
            worst = Some((px_a, px_b));
        }
        rem_a -= take;
        rem_b -= take;
    }
    (accum, worst)
}

fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

fn lcm_decimal(a: Decimal, b: Decimal) -> Option<Decimal> {
    let a = a.normalize();
    let b = b.normalize();
    if a <= Decimal::ZERO || b <= Decimal::ZERO {
        return None;
    }
    let scale = a.scale().max(b.scale());
    let scale_pow = |diff: u32| -> Option<u128> { 10u128.checked_pow(diff) };
    let ia = (a.mantissa().unsigned_abs()).checked_mul(scale_pow(scale - a.scale())?)?;
    let ib = (b.mantissa().unsigned_abs()).checked_mul(scale_pow(scale - b.scale())?)?;
    let g = gcd_u128(ia, ib);
    if g == 0 {
        return None;
    }
    let lcm_int = (ia / g).checked_mul(ib)?;
    let lcm_i128 = i128::try_from(lcm_int).ok()?;
    Some(Decimal::from_i128_with_scale(lcm_i128, scale).normalize())
}

/// Align `qty` down to an exact multiple of `lcm(step_a, step_b)` in
/// `Decimal` (zero binary float drift such as `0.3 / 0.1 = 2.9999...`).
pub(crate) fn align_qty(qty: f64, step_a: f64, step_b: f64) -> f64 {
    let q = to_decimal(qty);
    let sa = to_decimal(step_a);
    let sb = to_decimal(step_b);
    if q <= Decimal::ZERO || sa <= Decimal::ZERO || sb <= Decimal::ZERO {
        return 0.0;
    }
    let Some(lcm) = lcm_decimal(sa, sb) else {
        return 0.0;
    };
    align_down(q, lcm).to_f64().unwrap_or(0.0)
}

/// Volume-weighted average execution price when sweeping `qty` across `levels`.
fn vwap_for_qty(levels: &[(f64, f64)], qty: f64) -> Option<f64> {
    if !(qty > 0.0 && qty.is_finite()) {
        return None;
    }
    let mut rem = qty;
    let mut notional = 0.0;
    let mut filled = 0.0;
    for &(px, sz) in levels {
        if rem <= 0.0 {
            break;
        }
        let take = rem.min(sz.max(0.0));
        if take > 0.0 {
            notional += take * px;
            filled += take;
            rem -= take;
        }
    }
    if filled > 0.0 {
        Some(notional / filled)
    } else {
        None
    }
}

/// Time-decayed minimum round-trip net profit (bps, after all 4 legs' fees)
/// required for automatic closing when entry spread is known:
/// - `0..30m`: `+2.0 bps` (prevents midline-drift loss closes)
/// - `30..60m`: `0.0 bps` (relaxes to break-even)
/// - `>= 60m`: `None` (releases to standard reversion band so positions never jam)
pub(crate) fn min_close_round_profit_bps(held_secs: f64) -> Option<f64> {
    if !held_secs.is_finite() || held_secs < 1800.0 {
        Some(2.0)
    } else if held_secs < 3600.0 {
        Some(0.0)
    } else {
        None
    }
}

/// Evaluate one spread instance. Returns the two leg intents
/// `[A, B]` when a signal fires, else `None`.
///
/// - (a) Either book stale → None, armed cleared.
/// - (b) Premium vs threshold (midline ± band + both fees).
/// - (c) The direction must persist `persist_sec` (armed state).
/// - (d) Position state machine: flat → any open; short A → only
///   buy-A (close), plus sell-A (add) while pairs < cap; long A →
///   only sell-A (close), plus buy-A (add) while pairs < cap. Pairs
///   are counted in notional: |net| * mid / (margin * leverage).
/// - (e) Quantity from the executable depth, capped by
///   `take_fraction` and the per-order notional (margin * leverage,
///   per leg), step-aligned, and above both legs' minimum notional.
/// - (f) Limit = the opposite side's top price × (1 ∓ protection).
// Eight parameters is the spec-fixed signature (two books, two
// specs, params, armed state, net qty, now) — not a smell to
// refactor away.
#[allow(clippy::too_many_arguments)]
pub fn evaluate(
    a: &BookSnapshot,
    b: &BookSnapshot,
    spec_a: &MarketSpec,
    spec_b: &MarketSpec,
    p: &SpreadParams,
    st: &mut SpreadState,
    net_qty: f64,
    now_ms: i64,
) -> Option<Vec<PlaceIntent>> {
    evaluate_detailed(a, b, spec_a, spec_b, p, st, net_qty, now_ms).map(|d| d.intents)
}

#[allow(clippy::too_many_arguments)]
pub fn evaluate_detailed(
    a: &BookSnapshot,
    b: &BookSnapshot,
    spec_a: &MarketSpec,
    spec_b: &MarketSpec,
    p: &SpreadParams,
    st: &mut SpreadState,
    net_qty: f64,
    now_ms: i64,
) -> Option<EvaluateDetail> {
    if now_ms - a.last_update_ms > STALE_MS || now_ms - b.last_update_ms > STALE_MS {
        st.clear();
        return None;
    }
    let fees_bps = p.effective_fee_a() + p.effective_fee_b();
    let (prem_sell, prem_buy) = premiums(a, b);
    let mid_a = match (a.best_bid(), a.best_ask()) {
        (Some(bid), Some(ask)) => (bid + ask) / 2.0,
        (Some(bid), None) => bid,
        (None, Some(ask)) => ask,
        (None, None) => 0.0,
    };
    // N16a: cap per-pair notional by the tighter of both legs' leverages.
    let eff_lev = if p.leverage_b > 0.0 {
        p.leverage_a.min(p.leverage_b)
    } else {
        p.leverage_a
    };
    let per_pair = p.margin_per_leg_usd * eff_lev;
    let pairs_open = if per_pair > 0.0 && mid_a > 0.0 {
        net_qty.abs() * mid_a / per_pair
    } else {
        0.0
    };
    let max_pos_usd = per_pair * p.pairs;
    let util = if max_pos_usd > 0.0 && mid_a > 0.0 {
        (net_qty.abs() * mid_a / max_pos_usd).clamp(0.0, 1.0)
    } else {
        0.0
    };
    let inv_ramp = if util > p.inventory_floor_frac
        && p.inventory_floor_frac < 1.0
        && p.inventory_scale_bps > 0.0
    {
        p.inventory_scale_bps * (util - p.inventory_floor_frac) / (1.0 - p.inventory_floor_frac)
    } else {
        0.0
    };
    // Inventory skew applies ONLY to the opening/adding direction;
    // closing direction always receives 0.0 inventory penalty.
    // Sub-1-step dust (`|net_qty| < max(step_a, step_b)`) cannot be closed by
    // even a single step and counts as flat (prevents M7 full-size reduce_only).
    let is_flat_pos =
        is_flat(net_qty, spec_a.step_size) || net_qty.abs() < spec_a.step_size.max(spec_b.step_size);
    let sell_is_closing = !is_flat_pos && net_qty > 0.0;
    let buy_is_closing = !is_flat_pos && net_qty < 0.0;
    let open_floor = if p.min_open_net_bps.is_finite() {
        p.min_open_net_bps.max(0.0)
    } else {
        0.0
    };
    let eff_upper = if sell_is_closing {
        p.upper_bps
    } else {
        p.upper_bps.max(open_floor)
    };
    let eff_lower = if buy_is_closing {
        p.lower_bps
    } else {
        p.lower_bps.max(open_floor)
    };
    let skew_sell_a = if sell_is_closing { 0.0 } else { inv_ramp };
    let skew_buy_a = if buy_is_closing { 0.0 } else { inv_ramp };
    let dir = prem_sell
        .filter(|prem| *prem > p.midline_bps + eff_upper + fees_bps + skew_sell_a)
        .map(|_| Dir::SellA)
        .or_else(|| {
            prem_buy
                .filter(|prem| *prem > eff_lower - p.midline_bps + fees_bps + skew_buy_a)
                .map(|_| Dir::BuyA)
        });
    let Some(dir) = dir else {
        st.clear();
        return None;
    };
    // (d) position state machine: net_qty is the signed A position
    // (+ long, − short); a position smaller than half a step is flat.
    // A non-flat position may still add in its own direction while
    // the open pairs stay under `pairs`; closing is always allowed.
    let allowed = if is_flat_pos {
        true
    } else if net_qty < 0.0 {
        dir == Dir::BuyA || (dir == Dir::SellA && pairs_open + 1e-9 < p.pairs)
    } else {
        dir == Dir::SellA || (dir == Dir::BuyA && pairs_open + 1e-9 < p.pairs)
    };
    if !allowed {
        st.clear();
        return None;
    }
    // (c) persistence gate: a new direction re-arms from now.
    let side = match dir {
        Dir::SellA => "sell_a",
        Dir::BuyA => "buy_a",
    };
    if st.armed_side.as_deref() != Some(side) {
        st.armed_side = Some(side.to_string());
        st.armed_at_ms = Some(now_ms);
    }
    let armed_at = st.armed_at_ms.unwrap_or(now_ms);
    if now_ms - armed_at < (p.persist_sec * 1000.0) as i64 {
        return None;
    }
    // (e) quantity: executable depth must clear the full band + fees
    // (not just fees + protection), capped, step-aligned. Only clear
    // `st` once all sizing checks pass so temporary depth/min-notional
    // skips do not wipe the `persist_sec` arming timer.
    // N16b: include inventory skew in the multi-level depth threshold.
    let required_band = match dir {
        Dir::SellA => (p.midline_bps + eff_upper + skew_sell_a) / 10_000.0,
        Dir::BuyA => (eff_lower - p.midline_bps + skew_buy_a) / 10_000.0,
    };
    let fee_a = p.effective_fee_a() / 10_000.0;
    let fee_b = p.effective_fee_b() / 10_000.0;
    let (accum, worst) = walk_depth(a, b, fee_a, fee_b, required_band, dir == Dir::SellA);
    let (worst_px_a, worst_px_b) = worst?;
    if accum <= 0.0 {
        return None;
    }
    // I-6: Price notional caps and min-notional checks off the actual deepest
    // walked level (`worst_px_a` / `worst_px_b`) rather than L1 only, so
    // multi-level sweeps can never exceed `margin * leverage`.
    let is_closing = !is_flat_pos
        && ((net_qty > 0.0 && dir == Dir::SellA) || (net_qty < 0.0 && dir == Dir::BuyA));
    let raw_qty = if is_closing {
        // Closing orders are never truncated by `cap_a`/`cap_b` (whose base qty
        // shrinks when price ticks up, slicing off an uncloseable dust tail),
        // and always clamp unconditionally to `net_qty.abs()` (fixing M7).
        (accum * p.take_fraction).min(net_qty.abs())
    } else {
        let cap_a = p.per_order_notional(p.leverage_a) / worst_px_a;
        let cap_b = p.per_order_notional(p.leverage_b) / worst_px_b;
        let mut q = (accum * p.take_fraction).min(cap_a).min(cap_b);
        if max_pos_usd > 0.0 {
            // Never overshoot `margin * eff_lev * pairs` on opening/adding orders.
            let rem_a = (max_pos_usd - net_qty.abs() * worst_px_a).max(0.0) / worst_px_a;
            let rem_b = (max_pos_usd - net_qty.abs() * worst_px_b).max(0.0) / worst_px_b;
            q = q.min(rem_a).min(rem_b);
        }
        q
    };
    let mut qty = align_qty(raw_qty, spec_a.step_size, spec_b.step_size);
    if qty <= 0.0 {
        return None;
    }
    let full_close_qty = if is_closing {
        align_qty(net_qty.abs(), spec_a.step_size, spec_b.step_size)
    } else {
        0.0
    };
    let mut is_full_close =
        is_closing && full_close_qty > 0.0 && (full_close_qty - qty).abs() < 1e-12;
    if is_closing && !is_full_close && full_close_qty > qty {
        // Prevent a depth-limited partial close from leaving an uncloseable
        // dust tail below either leg's `min_notional`. Use `align_up` to
        // `lcm(step_a, step_b)` so the retained remainder is guaranteed >= min.
        let rem_qty = full_close_qty - qty;
        let rem_too_small_a = spec_a
            .min_notional
            .is_some_and(|min| rem_qty * worst_px_a < min);
        let rem_too_small_b = spec_b
            .min_notional
            .is_some_and(|min| rem_qty * worst_px_b < min);
        if rem_too_small_a || rem_too_small_b {
            let lcm = lcm_decimal(to_decimal(spec_a.step_size), to_decimal(spec_b.step_size))?;
            let min_rem_for = |min_opt: Option<f64>, px: f64| -> Decimal {
                match min_opt {
                    Some(min) if min > 0.0 && px > 0.0 => {
                        let need = to_decimal(min)
                            .checked_div(to_decimal(px))
                            .unwrap_or(Decimal::ZERO);
                        let mut aligned = align_up(need, lcm);
                        if aligned.to_f64().unwrap_or(0.0) * px < min {
                            aligned += lcm;
                        }
                        aligned
                    }
                    _ => Decimal::ZERO,
                }
            };
            let min_rem = min_rem_for(spec_a.min_notional, worst_px_a)
                .max(min_rem_for(spec_b.min_notional, worst_px_b));
            let full_dec = to_decimal(full_close_qty);
            let adj_dec = align_down((full_dec - min_rem).max(Decimal::ZERO), lcm);
            let adj_qty = adj_dec.to_f64().unwrap_or(0.0);
            if adj_qty <= 0.0 {
                return None;
            }
            qty = adj_qty;
            is_full_close = (full_close_qty - qty).abs() < 1e-12;
        }
    }
    if !is_full_close {
        if let Some(min) = spec_a.min_notional {
            if qty * worst_px_a < min {
                return None;
            }
        }
        if let Some(min) = spec_b.min_notional {
            if qty * worst_px_b < min {
                return None;
            }
        }
    }
    let (levels_a, levels_b) = match dir {
        Dir::SellA => (&a.bids, &b.asks),
        Dir::BuyA => (&a.asks, &b.bids),
    };
    let vwap_a = vwap_for_qty(levels_a, qty).unwrap_or(worst_px_a);
    let vwap_b = vwap_for_qty(levels_b, qty).unwrap_or(worst_px_b);
    let exec_net_bps = match dir {
        Dir::SellA if vwap_b > 0.0 => {
            ((vwap_a * (1.0 - fee_a)) / (vwap_b * (1.0 + fee_b)) - 1.0) * 10_000.0 - p.midline_bps
        }
        Dir::BuyA if vwap_a > 0.0 => {
            ((vwap_b * (1.0 - fee_b)) / (vwap_a * (1.0 + fee_a)) - 1.0) * 10_000.0 + p.midline_bps
        }
        _ => 0.0,
    };
    if !is_closing {
        if open_floor > 0.0 && exec_net_bps < open_floor {
            return None;
        }
    } else if let Some(entry_spread_bps) = p.open_entry_spread_bps {
        if entry_spread_bps.is_finite() {
            let close_raw_bps = match dir {
                Dir::SellA if vwap_b > 0.0 => (vwap_a / vwap_b - 1.0) * 10_000.0,
                Dir::BuyA if vwap_a > 0.0 => (vwap_b / vwap_a - 1.0) * 10_000.0,
                _ => 0.0,
            };
            let round_trip_net_bps = entry_spread_bps + close_raw_bps - 2.0 * fees_bps;
            if let Some(min_rt) = min_close_round_profit_bps(p.open_held_secs) {
                if round_trip_net_bps < min_rt {
                    return None;
                }
            }
        }
    }
    st.clear();
    // (f) limits: price off the deepest walked marginal level on each
    // leg (not L1 only). Closing retains full `leg_slippage_bps` (fallback 50 bps)
    // to prioritize fill; opening/adding caps each leg to
    // `min(base, max(tick_leg_bps, exec_net_bps * 0.35))` so combined worst-case
    // slippage stays within 70% of expected net edge.
    let base_slip_bps = if p.leg_slippage_bps > 0.0 {
        p.leg_slippage_bps
    } else {
        50.0
    };
    let (prot_a, prot_b) = if is_closing {
        let prot = base_slip_bps / 10_000.0;
        (prot, prot)
    } else {
        let tick_a_bps = if spec_a.tick_size > 0.0 && worst_px_a > 0.0 {
            spec_a.tick_size / worst_px_a * 10_000.0
        } else {
            0.0
        };
        let tick_b_bps = if spec_b.tick_size > 0.0 && worst_px_b > 0.0 {
            spec_b.tick_size / worst_px_b * 10_000.0
        } else {
            0.0
        };
        let cap_edge = exec_net_bps.max(0.0) * 0.35;
        let slip_a = base_slip_bps.min(tick_a_bps.max(cap_edge));
        let slip_b = base_slip_bps.min(tick_b_bps.max(cap_edge));
        (slip_a / 10_000.0, slip_b / 10_000.0)
    };
    let (intent_a, intent_b) = match dir {
        Dir::SellA => (
            PlaceIntent {
                side: "sell".to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: worst_px_a * (1.0 - prot_a),
            },
            PlaceIntent {
                side: "buy".to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: worst_px_b * (1.0 + prot_b),
            },
        ),
        Dir::BuyA => (
            PlaceIntent {
                side: "buy".to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: worst_px_a * (1.0 + prot_a),
            },
            PlaceIntent {
                side: "sell".to_string(),
                order_type: "ioc".to_string(),
                quantity: qty,
                price: worst_px_b * (1.0 - prot_b),
            },
        ),
    };
    Some(EvaluateDetail {
        intents: vec![intent_a, intent_b],
        exec_net_bps,
        exec_notional_usd: qty * vwap_a,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::strategy::testkit;

    fn book(bids: &[(f64, f64)], asks: &[(f64, f64)], ts: i64) -> BookSnapshot {
        BookSnapshot {
            bids: bids.to_vec(),
            asks: asks.to_vec(),
            last_update_ms: ts,
        }
    }

    fn spec(step: f64, min_notional: Option<f64>) -> MarketSpec {
        MarketSpec {
            tick_size: 0.5,
            step_size: step,
            min_notional,
        }
    }

    /// A wide spread: A bid 91000 / B ask 90000 → sell-A premium
    /// 111.1 bps, buy-A premium deeply negative.
    fn wide_books(ts: i64) -> (BookSnapshot, BookSnapshot) {
        (
            book(&[(91000.0, 1.0)], &[(91010.0, 1.0)], ts),
            book(&[(89990.0, 1.0)], &[(90000.0, 1.0)], ts),
        )
    }

    fn params() -> SpreadParams {
        testkit::params()
    }


    #[test]
    fn fires_above_threshold_flat_book() {
        let (a, b) = wide_books(1000);
        let mut st = SpreadState::default();
        let intents = evaluate(
            &a,
            &b,
            &spec(0.001, Some(10.0)),
            &spec(0.001, Some(10.0)),
            &params(),
            &mut st,
            0.0,
            1000,
        )
        .expect("signal fires");
        assert_eq!(intents.len(), 2);
        // A sells at its bid less 2 bps protection; B buys at its ask
        // plus 2 bps. Same quantity on both legs.
        assert_eq!(intents[0].side, "sell");
        assert_eq!(intents[1].side, "buy");
        assert!((intents[0].price - 91000.0 * 0.9998).abs() < 1e-9);
        assert!((intents[1].price - 90000.0 * 1.0002).abs() < 1e-9);
        assert_eq!(intents[0].quantity, intents[1].quantity);
        // Depth 1.0, take 1.0, per-order cap min(5000/91000,
        // 5000/90000) = 0.0549…, step-aligned to 0.054.
        assert!((intents[0].quantity - 0.054).abs() < 1e-12);
        // Firing clears the armed state.
        assert!(st.armed_side.is_none());
    }

    #[test]
    fn inside_threshold_does_not_fire() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        // Threshold 111.2 bps > the 111.1 bps premium.
        p.upper_bps = 111.2;
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            1000
        )
        .is_none());
        // Exactly at the threshold does not fire either.
        let prem = (91000.0f64 / 90000.0 - 1.0) * 10_000.0;
        p.upper_bps = prem;
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            1000
        )
        .is_none());
    }

    #[test]
    fn persistence_gate_holds_until_persist_sec() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        p.persist_sec = 5.0;
        let mut st = SpreadState::default();
        // First sight arms but does not fire.
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            1000
        )
        .is_none());
        assert_eq!(st.armed_side.as_deref(), Some("sell_a"));
        // 4.9s later: still held.
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            5900
        )
        .is_none());
        // 5s: fires.
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            6000
        )
        .is_some());
    }

    #[test]
    fn direction_change_rearms() {
        // Sell-A premium first, then the mirror: A cheap vs B.
        let (a, b) = wide_books(1000);
        let mut p = params();
        p.persist_sec = 5.0;
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            1000
        )
        .is_none());
        assert_eq!(st.armed_side.as_deref(), Some("sell_a"));
        // Mirror books: A ask 90000 / B bid 91000 → buy-A premium 111 bps.
        let a2 = book(&[(89990.0, 1.0)], &[(90000.0, 1.0)], 2000);
        let b2 = book(&[(91000.0, 1.0)], &[(91010.0, 1.0)], 2000);
        assert!(evaluate(
            &a2,
            &b2,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            2000
        )
        .is_none());
        assert_eq!(st.armed_side.as_deref(), Some("buy_a"));
        assert_eq!(st.armed_at_ms, Some(2000));
    }

    #[test]
    fn stale_book_returns_none_and_clears_armed() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        p.persist_sec = 5.0;
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            1000
        )
        .is_none());
        assert!(st.armed_side.is_some());
        // B's book is STALE_MS + 1ms old: stale.
        let b_old = book(&[(89990.0, 1.0)], &[(90000.0, 1.0)], 1000);
        assert!(evaluate(
            &a,
            &b_old,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            1000 + STALE_MS + 1
        )
        .is_none());
        assert!(st.armed_side.is_none());
    }

    #[test]
    fn depth_walk_takes_only_executable_levels() {
        // A bids: 91000 x 0.02 (clears), then 90500 x 1.0 (post-fee
        // 90500 < 90000*1.0002 = 90018? No: 90500 > 90018, clears
        // too — use 89900 for the second level so it fails).
        let a = book(&[(91000.0, 0.02), (89900.0, 1.0)], &[(91010.0, 1.0)], 1000);
        let b = book(&[(89990.0, 1.0)], &[(90000.0, 0.5)], 1000);
        let mut p = params();
        p.take_fraction = 1.0;
        p.margin_per_leg_usd = 100_000.0;
        let mut st = SpreadState::default();
        let intents = evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            1000,
        )
        .expect("signal fires");
        // Only the first level pair clears: min(0.02, 0.5) = 0.02.
        assert!((intents[0].quantity - 0.02).abs() < 1e-12);
    }

    #[test]
    fn aligned_to_zero_or_below_min_notional_returns_none() {
        let (a, b) = wide_books(1000);
        // Step 1.0: the 0.055 qty aligns to 0.
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a,
            &b,
            &spec(1.0, None),
            &spec(1.0, None),
            &params(),
            &mut st,
            0.0,
            1000
        )
        .is_none());
        // Notional 0.055 * 90000 ≈ 4950 < 5000 min on leg B.
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, Some(10.0)),
            &spec(0.001, Some(5000.0)),
            &params(),
            &mut st,
            0.0,
            1000
        )
        .is_none());
    }

    #[test]
    fn position_state_machine() {
        let (a, b) = wide_books(1000);
        let mut st = SpreadState::default();
        // Flat: sell-A signal fires.
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &params(),
            &mut st,
            0.0,
            1000
        )
        .is_some());
        // Short A (-0.1): only the buy-A direction may fire; the
        // sell-A signal is ignored.
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &params(),
            &mut st,
            -0.1,
            1000
        )
        .is_none());
        // Long A (+0.1): the sell-A signal fires (close direction).
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &params(),
            &mut st,
            0.1,
            1000
        )
        .is_some());
        // A dust position below one step counts as flat.
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &params(),
            &mut st,
            0.0005,
            1000
        )
        .is_some());
        // Mirror: short A + buy-A signal fires.
        let a2 = book(&[(89990.0, 1.0)], &[(90000.0, 1.0)], 1000);
        let b2 = book(&[(91000.0, 1.0)], &[(91010.0, 1.0)], 1000);
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a2,
            &b2,
            &spec(0.001, None),
            &spec(0.001, None),
            &params(),
            &mut st,
            -0.1,
            1000
        )
        .is_some());
        // Long A + buy-A signal is ignored (would add).
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a2,
            &b2,
            &spec(0.001, None),
            &spec(0.001, None),
            &params(),
            &mut st,
            0.1,
            1000
        )
        .is_none());
    }

    #[test]
    fn fees_raise_the_threshold() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        // 111.1 bps premium vs threshold 10 + 200 fees = 210: no fire.
        p.fee_bps_a = 100.0;
        p.fee_bps_b = 100.0;
        let mut st = SpreadState::default();
        assert!(evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            1000
        )
        .is_none());
    }

    #[test]
    fn align_qty_needs_a_multiple_of_both_steps() {
        assert!((align_qty(0.0555, 0.001, 0.001) - 0.055).abs() < 1e-12);
        // The fine step does not loosen the coarse one: 0.0555 is a
        // multiple of 0.0001 but not of 0.001, so the result is 0.055.
        assert!((align_qty(0.0555, 0.001, 0.0001) - 0.055).abs() < 1e-12);
        assert_eq!(align_qty(0.0005, 0.001, 0.001), 0.0);
        // 0.002 / 0.005 steps: 0.015 is not a multiple of 0.002,
        // the walk steps down to 0.01.
        assert!((align_qty(0.015, 0.002, 0.005) - 0.01).abs() < 1e-12);
        // Decimal exactness: 0.3 / 0.1 must stay 0.3 (not float-drifted 0.2).
        assert!((align_qty(0.3, 0.1, 0.1) - 0.3).abs() < 1e-12);
        // LCM(0.02, 0.03) = 0.06 -> 0.5 aligns down to 0.48.
        assert!((align_qty(0.5, 0.02, 0.03) - 0.48).abs() < 1e-12);
    }

    #[test]
    fn multi_level_depth_prices_off_deepest_walked_level() {
        let a = book(&[(91000.0, 0.01), (90950.0, 0.05)], &[(91010.0, 1.0)], 1000);
        let b = book(&[(89990.0, 1.0)], &[(90000.0, 0.1)], 1000);
        let mut p = params();
        p.margin_per_leg_usd = 100_000.0;
        let mut st = SpreadState::default();
        let intents = evaluate(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st,
            0.0,
            1000,
        )
        .expect("fires across both levels");
        assert!((intents[0].quantity - 0.06).abs() < 1e-12);
        // Sell limit must price off deepest walked level (90950), not L1 (91000).
        assert!(
            (intents[0].price - 90950.0 * 0.9998).abs() < 1e-9,
            "got {}",
            intents[0].price
        );
    }

    #[test]
    fn inventory_skew_ramps_adding_direction_only_never_closing() {
        // Sell-A premium is ~25 bps: A bid 10025 / B ask 10000 -> 25 bps.
        let a = book(&[(10025.0, 2.0)], &[(10030.0, 2.0)], 1000);
        let b = book(&[(9995.0, 2.0)], &[(10000.0, 2.0)], 1000);
        let mut p = params();
        p.margin_per_leg_usd = 5000.0;
        p.leverage_a = 1.0;
        p.pairs = 2.0; // max_pos = $10,000
        p.upper_bps = 20.0;
        p.inventory_scale_bps = 20.0;
        p.inventory_floor_frac = 0.5;
        // Already short A by 0.75 ($7,520 => u = 0.752 > 0.5 => ramp ~ 10.08 bps).
        // Adding short A needs > 20 + 10.08 = 30.08 bps -> 25 bps must NOT fire.
        let mut st = SpreadState::default();
        assert!(evaluate(&a, &b, &spec(0.001, None), &spec(0.001, None), &p, &mut st, -0.75, 1000).is_none());
        // Holding long A (+0.75): SellA is CLOSING -> 0 inventory skew -> 25 > 20 FIRES!
        let mut st2 = SpreadState::default();
        assert!(evaluate(&a, &b, &spec(0.001, None), &spec(0.001, None), &p, &mut st2, 0.75, 1000).is_some());
    }

    #[test]
    fn leg_slippage_bps_controls_ioc_protection_and_defaults_to_50() {
        let (a, b) = wide_books(1000);
        let mut p = params();
        p.leg_slippage_bps = 0.0; // falls back to 50 bps
        // Closing retains full 50 bps fallback.
        let mut st_close = SpreadState::default();
        let close_intents =
            evaluate(&a, &b, &spec(0.001, None), &spec(0.001, None), &p, &mut st_close, 1.0, 1000)
                .expect("closing fires");
        assert!((close_intents[0].price - 91000.0 * 0.995).abs() < 1e-9);
        assert!((close_intents[1].price - 90000.0 * 1.005).abs() < 1e-9);

        // Opening caps each leg to min(50, max(tick_bps, exec_net_bps * 0.35)).
        let mut st_open = SpreadState::default();
        let detail = evaluate_detailed(
            &a,
            &b,
            &spec(0.001, None),
            &spec(0.001, None),
            &p,
            &mut st_open,
            0.0,
            1000,
        )
        .expect("opening fires");
        let cap_prot = (detail.exec_net_bps * 0.35) / 10_000.0;
        assert!((detail.intents[0].price - 91000.0 * (1.0 - cap_prot)).abs() < 1e-6);
        assert!((detail.intents[1].price - 90000.0 * (1.0 + cap_prot)).abs() < 1e-6);
    }

    #[test]
    fn open_floor_blocks_weak_open_and_add_but_allows_close() {
        // SellA premium = (100.03 / 100.00 - 1)*10000 = 3.0 bps; fees = 0; min_open_net_bps = 5.0
        let a = book(&[(100.03, 5.0)], &[(100.05, 5.0)], 1000);
        let b = book(&[(99.98, 5.0)], &[(100.00, 5.0)], 1000);
        let mut p = params();
        p.upper_bps = 1.0;
        p.lower_bps = 1.0;
        p.fee_bps_a = 0.0;
        p.fee_bps_b = 0.0;
        p.min_open_net_bps = 5.0;
        p.margin_per_leg_usd = 500.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        p.pairs = 2.0;

        // Opening from flat: 3.0 < 5.0 -> blocked
        let mut st_open = SpreadState::default();
        assert!(evaluate(&a, &b, &spec(0.01, None), &spec(0.01, None), &p, &mut st_open, 0.0, 1000).is_none());
        // Adding short A (-1.0): 3.0 < 5.0 -> blocked
        let mut st_add = SpreadState::default();
        assert!(evaluate(&a, &b, &spec(0.01, None), &spec(0.01, None), &p, &mut st_add, -1.0, 1000).is_none());
        // Closing long A (+1.0): closing bypasses min_open_net_bps -> allowed!
        let mut st_close = SpreadState::default();
        assert!(evaluate(&a, &b, &spec(0.01, None), &spec(0.01, None), &p, &mut st_close, 1.0, 1000).is_some());
    }

    #[test]
    fn opening_slippage_cap_respects_70pct_budget_and_tick_floor() {
        // SellA net edge = 6.0 bps -> 35% per leg = 2.1 bps (< base 8.0 bps)
        let a = book(&[(100.06, 5.0)], &[(100.07, 5.0)], 1000);
        let b = book(&[(99.99, 5.0)], &[(100.00, 5.0)], 1000);
        let mut p = params();
        p.upper_bps = 1.0;
        p.fee_bps_a = 0.0;
        p.fee_bps_b = 0.0;
        p.leg_slippage_bps = 8.0;
        p.margin_per_leg_usd = 500.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;

        let sp_tight = MarketSpec { tick_size: 0.01, step_size: 0.01, min_notional: None }; // 1.0 bps tick
        let sp_coarse = MarketSpec { tick_size: 0.04, step_size: 0.01, min_notional: None }; // 4.0 bps tick
        let mut st = SpreadState::default();
        let d = evaluate_detailed(&a, &b, &sp_tight, &sp_coarse, &p, &mut st, 0.0, 1000)
            .expect("fires");
        let slip_a_bps = (1.0 - d.intents[0].price / 100.06) * 10_000.0;
        let slip_b_bps = (d.intents[1].price / 100.00 - 1.0) * 10_000.0;
        assert!((slip_a_bps - d.exec_net_bps * 0.35).abs() < 1e-4, "tight leg capped at 35%: {slip_a_bps}");
        assert!((slip_b_bps - 4.0).abs() < 1e-4, "coarse leg floored at 1 tick (4.0 bps): {slip_b_bps}");
    }

    #[test]
    fn closing_entry_spread_profit_guard_decays_over_time() {
        // Holding Long A / Short B (+1.0), closing via SellA.
        // Current close raw spread = (100.00 / 100.05 - 1)*10000 = -5.0 bps (midline drifted to -10 bps).
        // Entry spread = +4.0 bps, fees = 0 -> round_trip = -1.0 bps (loss!).
        let a = book(&[(100.00, 5.0)], &[(100.02, 5.0)], 1000);
        let b = book(&[(100.03, 5.0)], &[(100.05, 5.0)], 1000);
        let mut p = params();
        p.midline_bps = -10.0;
        p.upper_bps = 1.0;
        p.fee_bps_a = 0.0;
        p.fee_bps_b = 0.0;
        p.margin_per_leg_usd = 500.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        p.open_entry_spread_bps = Some(4.0);

        // 0..30m: requires >= +2.0 bps -> -1.0 bps blocked!
        p.open_held_secs = 600.0;
        let mut st1 = SpreadState::default();
        assert!(evaluate(&a, &b, &spec(0.01, None), &spec(0.01, None), &p, &mut st1, 1.0, 1000).is_none());

        // 30..60m: requires >= 0.0 bps -> -1.0 bps still blocked, +0.5 bps allowed!
        p.open_held_secs = 2400.0;
        let mut st2 = SpreadState::default();
        assert!(evaluate(&a, &b, &spec(0.01, None), &spec(0.01, None), &p, &mut st2, 1.0, 1000).is_none());
        p.open_entry_spread_bps = Some(5.5); // 5.5 + (-5.0) = +0.5 >= 0.0
        let mut st3 = SpreadState::default();
        assert!(evaluate(&a, &b, &spec(0.01, None), &spec(0.01, None), &p, &mut st3, 1.0, 1000).is_some());

        // >= 60m: guard released so position never jams even at -1.0 bps
        p.open_entry_spread_bps = Some(4.0);
        p.open_held_secs = 3700.0;
        let mut st4 = SpreadState::default();
        assert!(evaluate(&a, &b, &spec(0.01, None), &spec(0.01, None), &p, &mut st4, 1.0, 1000).is_some());
    }

    #[test]
    fn closing_order_quantity_is_capped_to_remaining_position() {
        // Short A (-0.3413), BuyA signal fires with per-order cap >> 0.3413:
        // closing order must be capped to 0.3413 instead of oversizing to 1.0+.
        let a = book(&[(96.40, 10.0)], &[(96.45, 10.0)], 1000);
        let b = book(&[(96.60, 10.0)], &[(96.65, 10.0)], 1000);
        let mut p = params();
        p.margin_per_leg_usd = 100.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        p.take_fraction = 1.0;
        let mut st = SpreadState::default();
        let intents = evaluate(
            &a,
            &b,
            &spec(0.0001, None),
            &spec(0.0001, None),
            &p,
            &mut st,
            -0.3413,
            1000,
        )
        .expect("closing buy-A fires");
        assert_eq!(intents[0].side, "buy");
        assert!((intents[0].quantity - 0.3413).abs() < 1e-9);
        assert!((intents[1].quantity - 0.3413).abs() < 1e-9);
    }

    #[test]
    fn evaluate_detailed_computes_vwap_net_bps_across_multiple_levels() {
        let mut p = testkit::params();
        p.midline_bps = 0.0;
        p.upper_bps = 5.0;
        p.lower_bps = 5.0;
        p.fee_bps_a = 1.0;
        p.fee_bps_b = 1.0;
        p.persist_sec = 0.0;
        p.take_fraction = 1.0;
        p.margin_per_leg_usd = 10_000.0;
        p.leverage_a = 1.0;
        p.leverage_b = 1.0;
        // Leg A has 1.0 @ 100.20 (20 bps) and 1.0 @ 100.10 (10 bps); VWAP = 100.15 (15 bps)
        // Minus 2 bps fees => ~13 bps net edge.
        let a = book(&[(100.20, 1.0), (100.10, 1.0)], &[(100.25, 2.0)], 1000);
        let b = book(&[(99.95, 2.0)], &[(100.00, 2.0)], 1000);
        let spec = MarketSpec {
            tick_size: 0.01,
            step_size: 0.1,
            min_notional: Some(10.0),
        };
        let mut st = SpreadState::default();
        let detail = evaluate_detailed(&a, &b, &spec, &spec, &p, &mut st, 0.0, 1000)
            .expect("should produce executable detail");
        assert!((detail.intents[0].quantity - 2.0).abs() < 1e-6);
        assert!(
            detail.exec_net_bps > 12.0 && detail.exec_net_bps < 14.0,
            "VWAP net bps should be ~13, got {}",
            detail.exec_net_bps
        );
    }
}
