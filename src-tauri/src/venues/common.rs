//! Shared venue formatting, parsing, and cool-down helpers.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use rust_decimal::Decimal;
use serde_json::Value;

use crate::core::error::{VenueError, VenueResult};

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

/// An id field that may be a JSON number or string on the wire (`orderId`,
/// `order_index`, `tradeId`, `id`): render without quotes.
pub(crate) fn id_str(v: &Value) -> String {
    v.as_u64()
        .map(|n| n.to_string())
        .or_else(|| v.as_i64().map(|n| n.to_string()))
        .unwrap_or_else(|| v.as_str().unwrap_or("").to_string())
}

/// Normalize a Unix timestamp (seconds, milliseconds, or microseconds) to ms.
pub(crate) fn to_ms(ts: i64) -> i64 {
    if ts > 100_000_000_000_000 {
        ts / 1000
    } else if ts > 100_000_000_000 {
        ts
    } else {
        ts * 1000
    }
}

/// Shared 418/429/5xx cool-down gate across REST-polled venues.
#[derive(Default)]
pub(crate) struct CoolDown {
    state: Mutex<Option<(Instant, Option<i64>)>>,
}

impl CoolDown {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn note(&self, code: Option<i64>, secs: u64) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((Instant::now() + Duration::from_secs(secs), code));
    }

    pub(crate) fn check(&self, venue_name: &str) -> VenueResult<()> {
        let entry = *self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((until, code)) = entry {
            if Instant::now() < until {
                let msg = match code {
                    Some(418) => format!("{venue_name} 触发 IP 限流（418），冷却中，请 2 分钟后再试"),
                    Some(429) => format!("{venue_name} 触发限流，冷却中，请 2 分钟后再试"),
                    _ => format!("{venue_name} 服务异常，冷却中，请 2 分钟后再试"),
                };
                return Err(VenueError::Rejected { code, msg });
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn set_for_test(&self, until: Option<Instant>, code: Option<i64>) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = until.map(|u| (u, code));
    }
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
