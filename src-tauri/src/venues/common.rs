//! Shared venue formatting helpers.

use rust_decimal::Decimal;

/// Format a `Decimal` as a plain decimal string: strips trailing zeros,
/// normalizes `-0` to `"0"`, and never emits scientific notation.
pub fn format_decimal(d: Decimal) -> String {
    let n = d.normalize();
    if n.is_zero() {
        return "0".to_string();
    }
    n.to_string()
}

/// Format a finite `f64` via `Decimal::try_from`, rejecting `NaN` and
/// infinities.
pub fn format_f64_decimal(v: f64) -> Result<String, String> {
    if !v.is_finite() {
        return Err("数值必须为有限实数".to_string());
    }
    let d = Decimal::try_from(v).map_err(|e| format!("数值无法转换为十进制：{e}"))?;
    Ok(format_decimal(d))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::dec;

    #[test]
    fn format_decimal_strips_trailing_zeros_and_negative_zero() {
        assert_eq!(format_decimal(dec!(90000.000)), "90000");
        assert_eq!(format_decimal(dec!(0.0100)), "0.01");
        assert_eq!(format_decimal(dec!(-0.000)), "0");
        assert_eq!(format_decimal(dec!(0.00000001)), "0.00000001");
        assert_eq!(format_decimal(dec!(-12.3400)), "-12.34");
    }

    #[test]
    fn format_f64_decimal_handles_normal_and_non_finite() {
        assert_eq!(format_f64_decimal(90000.0).unwrap(), "90000");
        assert_eq!(format_f64_decimal(-0.0).unwrap(), "0");
        assert_eq!(format_f64_decimal(0.00001).unwrap(), "0.00001");
        assert!(format_f64_decimal(f64::NAN).is_err());
        assert!(format_f64_decimal(f64::INFINITY).is_err());
        assert!(format_f64_decimal(f64::NEG_INFINITY).is_err());
    }
}
