//! Small shared helpers with no better home: a millisecond clock,
//! a lenient JSON-number reader, and the account live-status rule
//! (REST health only). Pure functions, no venue in particular.

/// Account live status from REST health only (there is no market WS on
/// an account anymore — account sync is REST polling, and public market
/// data comes from the on-demand catalog):
/// - REST ok → "connected" (latency from the last REST round-trip)
/// - REST down → "error" when the last failure is known, else "connecting"
pub fn live_status(rest_ok: bool, has_error: bool) -> &'static str {
    if rest_ok {
        "connected"
    } else if has_error {
        "error"
    } else {
        "connecting"
    }
}

/// Current time in milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// A JSON number-or-numeric-string as f64; anything else reads as 0.
pub(crate) fn f64_from(v: &serde_json::Value) -> f64 {
    match v {
        serde_json::Value::String(s) => s.parse().unwrap_or(0.0),
        serde_json::Value::Number(n) => n.as_f64().unwrap_or(0.0),
        _ => 0.0,
    }
}

/// Human-readable exchange display name for console logs and UI.
pub fn exchange_label(exchange_id: &str) -> &str {
    match exchange_id {
        "hyperliquid" => "Hyperliquid",
        "entropy" => "Entropy",
        "arcus" => "Arcus",
        "lighter" => "Lighter",
        "lighter_robinhood" => "RH Lighter",
        "asterdex" => "AsterDEX",
        other => other,
    }
}

/// Short readable identifier for console logs: keeps <=16-char IDs (such as
/// numeric oids or 16-char hex orderIds) intact, and trims 32–36 char UUIDs /
/// 0x cloids to `#0x12345678` or `#732e6442`.
pub fn short_id(id: &str) -> String {
    let s = id.trim();
    if s.is_empty() {
        return "-".to_string();
    }
    if s.len() <= 16 {
        return format!("#{s}");
    }
    if s.starts_with("0x") || s.starts_with("0X") {
        let end = s.len().min(10);
        format!("#{}", &s[..end])
    } else {
        let end = s.len().min(8);
        format!("#{}", &s[..end])
    }
}

/// Human-readable strategy tag for console logs: `策略名(#前8位)` or `#前8位`.
pub fn strategy_tag(id: &str, name: &str) -> String {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        short_id(id)
    } else {
        format!("{trimmed}({})", short_id(id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_status_from_rest_only() {
        assert_eq!(live_status(true, false), "connected");
        assert_eq!(live_status(true, true), "connected");
        assert_eq!(live_status(false, true), "error");
        assert_eq!(live_status(false, false), "connecting");
    }

    #[test]
    fn console_formatting_helpers_are_consistent() {
        assert_eq!(exchange_label("lighter_robinhood"), "RH Lighter");
        assert_eq!(exchange_label("arcus"), "Arcus");
        assert_eq!(exchange_label("entropy"), "Entropy");
        assert_eq!(short_id("562954146404342"), "#562954146404342");
        assert_eq!(short_id("e394ef1516284e61"), "#e394ef1516284e61");
        assert_eq!(short_id("732e6442-abaf-458b-b48e-3e7fcfcab00b"), "#732e6442");
        assert_eq!(short_id("0xe2c8d780363681e8191155688e8f8326"), "#0xe2c8d780");
        assert_eq!(short_id(""), "-");
        assert_eq!(strategy_tag("e4b1d5c1-9b1a-48e5-9cd4-c2a55874e928", "QNT套利"), "QNT套利(#e4b1d5c1)");
        assert_eq!(strategy_tag("e4b1d5c1-9b1a-48e5-9cd4-c2a55874e928", ""), "#e4b1d5c1");
    }
}
