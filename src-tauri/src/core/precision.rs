//! Strict order precision with `rust_decimal` (phase 5A §3).
//!
//! Prices and quantities are aligned in `Decimal`, never in `f64`:
//! float error must never fudge an order onto a wrong tick. The tick /
//! step need not be a power of ten — `0.5` and `5` work exactly the same
//! as `0.01`, because alignment is integer division on the step, not
//! decimal-place counting.
//!
//! Direction matters for limit orders: a buy aligned UP would pay more
//! than the user asked, a sell aligned DOWN would accept less. The order
//! path aligns buys down / sells up; the execution layer then verifies the
//! result is exactly aligned and rejects anything that is not.

use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;

/// `f64` → `Decimal` via its shortest string form. Order inputs arrive
/// as JSON numbers, so this is the honest conversion — no binary float
/// residue leaks into the alignment math.
pub fn to_decimal(v: f64) -> Decimal {
    Decimal::from_f64(v).unwrap_or(Decimal::ZERO)
}

/// True when `qty` is effectively flat (smaller than half a step or `1e-12`).
pub fn is_flat(qty: f64, step: f64) -> bool {
    qty.abs() < (step * 0.5).max(1e-12)
}

/// Round `value` DOWN to a whole multiple of `step`.
/// Uses checked arithmetic so extreme values never panic.
pub fn align_down(value: Decimal, step: Decimal) -> Decimal {
    if step <= Decimal::ZERO {
        return value;
    }
    match value.checked_div(step) {
        Some(q) => q.floor().checked_mul(step).unwrap_or(value),
        None => value,
    }
}

/// Round `value` UP to a whole multiple of `step`.
/// Uses checked arithmetic so extreme values never panic.
pub fn align_up(value: Decimal, step: Decimal) -> Decimal {
    if step <= Decimal::ZERO {
        return value;
    }
    match value.checked_div(step) {
        Some(q) => q.ceil().checked_mul(step).unwrap_or(value),
        None => value,
    }
}

/// True when `value` is exactly a whole multiple of `step`.
/// Uses checked remainder so extreme Decimal combinations never panic (N17).
pub fn is_aligned(value: Decimal, step: Decimal) -> bool {
    if step <= Decimal::ZERO {
        return true;
    }
    value.checked_rem(step) == Some(Decimal::ZERO)
}

/// Align a limit price for a side: buys round down (never pay more than
/// asked), sells round up (never accept less than asked).
pub fn align_price_for_side(price: Decimal, tick: Decimal, is_buy: bool) -> Decimal {
    if is_buy {
        align_down(price, tick)
    } else {
        align_up(price, tick)
    }
}

/// Align a taker (aggressive) price for a side: buys round UP (ensure fill),
/// sells round DOWN (ensure fill).
pub fn align_price_for_taker(price: Decimal, tick: Decimal, is_buy: bool) -> Decimal {
    if is_buy {
        align_up(price, tick)
    } else {
        align_down(price, tick)
    }
}

/// Align a price according to order type: `"ioc"` and `"market"` use taker
/// directional rounding; all other (passive/limit) types use `align_price_for_side`.
pub fn align_price_for_order_type(
    price: Decimal,
    tick: Decimal,
    is_buy: bool,
    order_type: &str,
) -> Decimal {
    match order_type {
        "ioc" | "market" => align_price_for_taker(price, tick, is_buy),
        _ => align_price_for_side(price, tick, is_buy),
    }
}

fn gcd_u128(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        let r = a % b;
        a = b;
        b = r;
    }
    a
}

pub fn lcm_decimal(a: Decimal, b: Decimal) -> Option<Decimal> {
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
    Decimal::try_from_i128_with_scale(lcm_i128, scale)
        .ok()
        .map(|d| d.normalize())
}

/// Align `qty` down to an exact multiple of `lcm(step_a, step_b)` in
/// `Decimal` (zero binary float drift such as `0.3 / 0.1 = 2.9999...`).
pub fn align_qty_pair(qty: f64, step_a: f64, step_b: f64) -> f64 {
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

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::dec;

    #[test]
    fn tick_half_rounds_both_ways() {
        let tick = dec!(0.5);
        assert_eq!(align_down(dec!(100.3), tick), dec!(100.0));
        assert_eq!(align_up(dec!(100.3), tick), dec!(100.5));
        assert!(is_aligned(dec!(100.5), tick));
        assert!(!is_aligned(dec!(100.3), tick));
    }

    #[test]
    fn tick_five_rounds_both_ways() {
        let tick = dec!(5);
        assert_eq!(align_down(dec!(103), tick), dec!(100));
        assert_eq!(align_up(dec!(103), tick), dec!(105));
        assert!(is_aligned(dec!(105), tick));
        assert!(!is_aligned(dec!(103), tick));
    }

    #[test]
    fn tick_cent_and_exact_values() {
        let tick = dec!(0.01);
        assert_eq!(align_down(dec!(90000.005), tick), dec!(90000.00));
        assert_eq!(align_up(dec!(90000.005), tick), dec!(90000.01));
        assert!(is_aligned(dec!(90000.00), tick));
        // An already-aligned value is unchanged by every direction.
        assert_eq!(align_down(dec!(100.5), dec!(0.5)), dec!(100.5));
        assert_eq!(align_up(dec!(100.5), dec!(0.5)), dec!(100.5));
    }

    #[test]
    fn side_aware_price_alignment() {
        let tick = dec!(0.5);
        // Buy 100.3 → 100.0 (never pay more than asked).
        assert_eq!(align_price_for_side(dec!(100.3), tick, true), dec!(100.0));
        // Sell 100.3 → 100.5 (never accept less than asked).
        assert_eq!(align_price_for_side(dec!(100.3), tick, false), dec!(100.5));
    }

    #[test]
    fn degenerate_step_is_a_noop() {
        assert_eq!(align_down(dec!(100.3), Decimal::ZERO), dec!(100.3));
        assert_eq!(align_up(dec!(100.3), Decimal::ZERO), dec!(100.3));
        assert!(is_aligned(dec!(100.3), Decimal::ZERO));
    }

    #[test]
    fn f64_conversion_is_exact_for_order_inputs() {
        // 0.1 as f64 is 0.1000000000000000055…; Decimal takes the
        // shortest repr, so alignment math sees exactly 0.1.
        assert_eq!(to_decimal(0.1), dec!(0.1));
        assert_eq!(to_decimal(90000.5), dec!(90000.5));
    }

    #[test]
    fn is_flat_uses_half_step_and_floor() {
        assert!(is_flat(0.0, 0.01));
        assert!(is_flat(0.0049, 0.01));
        assert!(!is_flat(0.005, 0.01));
        assert!(!is_flat(-0.01, 0.01));
        assert!(is_flat(1e-13, 0.0));
        assert!(!is_flat(1e-11, 0.0));
    }

    #[test]
    fn taker_and_order_type_alignment() {
        let tick = dec!(0.5);
        assert_eq!(align_price_for_taker(dec!(100.3), tick, true), dec!(100.5));
        assert_eq!(align_price_for_taker(dec!(100.3), tick, false), dec!(100.0));
        assert_eq!(
            align_price_for_order_type(dec!(100.3), tick, true, "ioc"),
            dec!(100.5)
        );
        assert_eq!(
            align_price_for_order_type(dec!(100.3), tick, false, "market"),
            dec!(100.0)
        );
        assert_eq!(
            align_price_for_order_type(dec!(100.3), tick, true, "limit"),
            dec!(100.0)
        );
        assert_eq!(
            align_price_for_order_type(dec!(100.3), tick, false, "post_only"),
            dec!(100.5)
        );
    }

    #[test]
    fn checked_div_overflow_returns_original_without_panic() {
        let tiny = dec!(0.0000000000000000000000000001);
        assert_eq!(align_down(Decimal::MAX, tiny), Decimal::MAX);
        assert_eq!(align_up(Decimal::MAX, tiny), Decimal::MAX);
    }
}
