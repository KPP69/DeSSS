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

/// Align a trigger price toward EARLIER trigger (宁早勿晚):
/// - Buy TP (short TP, fires on drop) or Sell SL (long SL, fires on drop): round UP.
/// - Buy SL (short SL, fires on rise) or Sell TP (long TP, fires on rise): round DOWN.
pub fn align_trigger_price(price: Decimal, tick: Decimal, is_buy: bool, tpsl: &str) -> Decimal {
    let earlier_up = (is_buy && tpsl == "tp") || (!is_buy && tpsl == "sl");
    if earlier_up {
        align_up(price, tick)
    } else {
        align_down(price, tick)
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


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;
    use rust_decimal::Decimal;

    use super::{
        align_down, align_price_for_order_type, align_up, is_aligned, is_flat, lcm_decimal,
        to_decimal,
    };

    proptest! {
        #[test]
        fn p7_precision_alignment_invariants(
            price_units in 1i64..10_000_000,
            tick_exp in 0u32..=4,
            tick_mantissa in prop::sample::select(vec![1i64, 2, 5]),
            is_buy in any::<bool>()
        ) {
            let price = Decimal::new(price_units, 4);
            let tick = Decimal::new(tick_mantissa, tick_exp);

            let taker = align_price_for_order_type(price, tick, is_buy, "ioc");
            let maker = align_price_for_order_type(price, tick, is_buy, "limit");

            prop_assert!(is_aligned(taker, tick));
            prop_assert!(is_aligned(maker, tick));
            prop_assert_eq!(align_price_for_order_type(taker, tick, is_buy, "ioc"), taker);
            prop_assert_eq!(align_price_for_order_type(maker, tick, is_buy, "limit"), maker);
            if is_buy {
                prop_assert!(taker >= price);
                prop_assert!(maker <= price);
            } else {
                prop_assert!(taker <= price);
                prop_assert!(maker >= price);
            }
            prop_assert!(align_down(price, tick) <= price);
            prop_assert!(align_up(price, tick) >= price);
            let s = taker.to_string();
            prop_assert!(!s.contains('e') && !s.contains('E'));
        }

        #[test]
        fn p7_is_flat_invariants(
            qty in -1000.0f64..1000.0,
            step in 0.0f64..10.0
        ) {
            let flat = is_flat(qty, step);
            let thresh = (step * 0.5).max(1e-12);
            prop_assert_eq!(flat, qty.abs() < thresh);
            prop_assert_eq!(is_flat(-qty, step), flat);
        }

        #[test]
        fn p_n17_is_aligned_extreme_decimals_never_panic(
            lo in any::<u32>(),
            mid in any::<u32>(),
            hi in any::<u32>(),
            neg in any::<bool>(),
            scale in 0u32..=28,
            step_mant in 1i128..1_000_000,
            step_scale in 0u32..=12,
        ) {
            let val = Decimal::from_parts(lo, mid, hi, neg, scale);
            let step = Decimal::from_i128_with_scale(step_mant, step_scale);
            let _ = is_aligned(val, step);
        }

        #[test]
        fn prop_lcm_decimal_never_panics(
            ma in 1i64..=1_000_000_000_000i64,
            sa in 0u32..=18u32,
            mb in 1i64..=1_000_000_000_000i64,
            sb in 0u32..=18u32,
        ) {
            let a = Decimal::new(ma, sa);
            let b = Decimal::new(mb, sb);
            if let Some(l) = lcm_decimal(a, b) {
                prop_assert!(l > Decimal::ZERO);
                prop_assert_eq!(l % a, Decimal::ZERO);
                prop_assert_eq!(l % b, Decimal::ZERO);
            }
        }

        #[test]
        fn prop_align_qty_decimal_aligned_both_legs(
            raw in 0.001f64..500.0,
            step_a in prop_oneof![Just(0.001), Just(0.01), Just(0.1), Just(1.0)],
            step_b in prop_oneof![Just(0.001), Just(0.01), Just(0.1), Just(1.0)],
        ) {
            let qty = crate::strategy::spread::align_qty(raw, step_a, step_b);
            prop_assert!(qty <= raw + 1e-12);
            if qty > 0.0 {
                let qd = to_decimal(qty);
                prop_assert!(is_aligned(qd, to_decimal(step_a)), "qty {qty} not aligned to step_a {step_a}");
                prop_assert!(is_aligned(qd, to_decimal(step_b)), "qty {qty} not aligned to step_b {step_b}");
            }
        }
    }
}
