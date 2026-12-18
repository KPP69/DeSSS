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

/// Acquire a `std::sync::Mutex`, recovering inner data if a prior holder panicked.
pub(crate) fn lock_recover<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| {
        tracing::warn!("mutex poisoned; recovering");
        e.into_inner()
    })
}

/// Acquire a `std::sync::RwLock` read guard, recovering inner data if poisoned.
pub(crate) fn read_recover<T>(rw: &std::sync::RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    rw.read().unwrap_or_else(|e| {
        tracing::warn!("rwlock read poisoned; recovering");
        e.into_inner()
    })
}

/// Acquire a `std::sync::RwLock` write guard, recovering inner data if poisoned.
pub(crate) fn write_recover<T>(rw: &std::sync::RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    rw.write().unwrap_or_else(|e| {
        tracing::warn!("rwlock write poisoned; recovering");
        e.into_inner()
    })
}

/// Current time in milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Parse a JSON number or numeric string as a finite `f64`.
/// Returns `None` for `null`, booleans, arrays/objects, non-finite values
/// (`NaN`, `Infinity`, `-Infinity`, `inf`), or malformed strings (e.g. `"1,000"`, `""`).
pub fn parse_finite_f64(v: &serde_json::Value) -> Option<f64> {
    let raw = match v {
        serde_json::Value::Number(n) => n.as_f64()?,
        serde_json::Value::String(s) => s.trim().parse::<f64>().ok()?,
        _ => return None,
    };
    raw.is_finite().then_some(raw)
}

/// A JSON number-or-numeric-string as f64; non-finite values ("NaN", "Infinity")
/// and anything else read as 0.0 (H15).
pub(crate) fn f64_from(v: &serde_json::Value) -> f64 {
    parse_finite_f64(v).unwrap_or(0.0)
}

/// Human-readable exchange display name for console logs and UI, driven by
/// the venue registry (`venues::all()`).
pub fn exchange_label(exchange_id: &str) -> &str {
    crate::venues::all()
        .iter()
        .find(|v| v.id() == exchange_id)
        .map(|v| v.display_name())
        .unwrap_or(exchange_id)
}

/// Format a floating-point price or quantity cleanly for logs without IEEE-754
/// tail noise like `91.36089999999999`.
pub fn fmt_num(v: f64) -> String {
    if !v.is_finite() {
        return v.to_string();
    }
    let s = format!("{v:.6}");
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    if trimmed == "-0" || trimmed.is_empty() {
        "0".to_string()
    } else {
        trimmed.to_string()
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


/// Strip any `http(s)://` or `ws(s)://` URLs from a string so raw library docs
/// or endpoint URLs never pollute the user-facing console.
pub fn strip_urls(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = find_next_url(rest) {
        out.push_str(&rest[..idx]);
        let after = &rest[idx..];
        let mut end = after.len();
        for (i, ch) in after.char_indices() {
            if ch.is_whitespace()
                || matches!(
                    ch,
                    ',' | ';' | ')' | ']' | '}' | '"' | '\'' | '，' | '。' | '；' | '、' | '）'
                )
            {
                end = i;
                break;
            }
        }
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}

fn find_next_url(s: &str) -> Option<usize> {
    ["https://", "http://", "wss://", "ws://"]
        .iter()
        .filter_map(|p| s.find(p))
        .min()
}

fn extract_status_code(s: &str) -> Option<&'static str> {
    for code in ["429", "401", "403", "500", "502", "503", "504", "400", "404"] {
        if let Some(pos) = s.find(code) {
            let prev_ok = pos == 0 || !s.as_bytes()[pos - 1].is_ascii_digit();
            let next_pos = pos + code.len();
            let next_ok = next_pos == s.len() || !s.as_bytes()[next_pos].is_ascii_digit();
            if prev_ok && next_ok {
                return Some(code);
            }
        }
    }
    None
}

fn extract_exchange_code(s: &str) -> Option<String> {
    let lower = s.to_ascii_lowercase();
    for needle in ["\"code\":", "code=", "code:"] {
        if let Some(pos) = lower.find(needle) {
            let tail = s[pos + needle.len()..].trim_start_matches([' ', '"', '\'']);
            let tok: String = tail
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
                .collect();
            if !tok.is_empty() && tok.len() <= 16 {
                return Some(tok);
            }
        }
    }
    None
}

fn collapse_and_trim_punctuation(s: &str) -> String {
    let mut cleaned = s
        .replace(['\r', '\n', '\t'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    loop {
        let next = cleaned
            .replace(": ,", "，")
            .replace("：，", "，")
            .replace(": ，", "，")
            .replace("：,", "，")
            .replace("()", "")
            .replace("（）", "")
            .replace("：：", "：")
            .replace("::", ":")
            .trim_matches(|c: char| c.is_whitespace() || matches!(c, ':' | '：' | ',' | '，' | ';'))
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if next == cleaned {
            break;
        }
        cleaned = next;
    }
    cleaned
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max_chars).collect();
    out.push('…');
    out
}

/// Normalize a raw transport/exchange error string into concise, readable
/// Chinese while preserving the key error code for troubleshooting and
/// stripping all URLs / noisy Rust IO prefixes.
pub fn sanitize_error(raw: &str) -> String {
    let no_url = strip_urls(raw);
    let status_code = extract_status_code(&no_url);
    let ex_code = extract_exchange_code(&no_url);
    let lower = no_url.to_ascii_lowercase();

    if lower.contains("close_notify")
        || lower.contains("unexpected eof")
        || lower.contains("unexpected-eof")
        || lower.contains("connection reset")
        || lower.contains("broken pipe")
        || lower.contains("connection aborted")
        || lower.contains("connection closed normally")
    {
        return "对端主动断开（EOF）".to_string();
    }
    if lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("deadline has elapsed")
    {
        return "请求超时".to_string();
    }
    if status_code == Some("429")
        || lower.contains("too many requests")
        || lower.contains("rate limit")
    {
        return "触发限频（429）".to_string();
    }
    if matches!(status_code, Some("401" | "403"))
        || lower.contains("unauthorized")
        || lower.contains("invalid signature")
        || lower.contains("forbidden")
    {
        let code = status_code.unwrap_or("401");
        return format!("鉴权失败（{code}）");
    }
    if matches!(status_code, Some("500" | "502" | "503" | "504"))
        || lower.contains("bad gateway")
        || lower.contains("service unavailable")
    {
        let code = status_code.unwrap_or("5xx");
        return format!("交易所服务异常（{code}）");
    }
    if lower.contains("failed to lookup")
        || lower.contains("dns error")
        || lower.contains("name or service not known")
        || lower.contains("nodename nor servname")
    {
        return "DNS 解析失败".to_string();
    }
    if lower.contains("connection refused") {
        return "连接被拒绝".to_string();
    }
    if lower.contains("badalopx")
        || lower.contains("would immediately match")
        || (lower.contains("post only") && lower.contains("reject"))
        || (lower.contains("post-only") && lower.contains("reject"))
    {
        return "挂单穿盘被拒".to_string();
    }
    if lower.contains("insufficient")
        && (lower.contains("margin") || lower.contains("balance") || lower.contains("fund"))
    {
        return "保证金不足".to_string();
    }
    if (lower.contains("reduce only") || lower.contains("reduceonly") || lower.contains("reduce_only"))
        && (lower.contains("reject") || lower.contains("invalid") || lower.contains("error"))
    {
        return "只减仓校验未通过".to_string();
    }

    let mut trimmed = no_url.as_str();
    loop {
        let before = trimmed;
        for prefix in [
            "读取失败：",
            "读取失败:",
            "IO error:",
            "io error:",
            "WebSocket protocol error:",
            "HTTP error:",
            "error sending request for url",
            "error sending request:",
            "transport error:",
        ] {
            if let Some(rest) = trimmed.trim_start().strip_prefix(prefix) {
                trimmed = rest;
            }
        }
        if trimmed == before {
            break;
        }
    }
    let cleaned = collapse_and_trim_punctuation(trimmed);
    if cleaned.is_empty() {
        return "未知网络异常".to_string();
    }
    let prefixed = if let Some(code) = ex_code {
        if !cleaned.contains(&code) {
            format!("[code={code}] {cleaned}")
        } else {
            cleaned
        }
    } else if let Some(code) = status_code {
        if !cleaned.contains(code) {
            format!("[HTTP {code}] {cleaned}")
        } else {
            cleaned
        }
    } else {
        cleaned
    };
    truncate_chars(&prefixed, 80)
}

/// Final safety net applied on `EventBus::log`: removes any leaked URLs and
/// replaces raw rustls/tungstenite EOF jargon in free-form log lines.
pub fn sanitize_console_message(msg: &str) -> String {
    let mut s = strip_urls(msg);
    if s.contains("peer closed connection without sending TLS close_notify") {
        s = s.replace(
            "peer closed connection without sending TLS close_notify",
            "对端主动断开（EOF）",
        );
    }
    s = s
        .replace("读取失败：IO error: 对端主动断开（EOF）", "对端主动断开（EOF）")
        .replace("IO error: 对端主动断开（EOF）", "对端主动断开（EOF）");
    collapse_and_trim_punctuation(&s)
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

    #[test]
    fn sanitize_error_strips_urls_and_translates_common_errors() {
        let raw = "读取失败：IO error: peer closed connection without sending TLS close_notify: https://docs.rs/rustls/latest/rustls/manual/_03_howto/index.html#unexpected-eof";
        assert_eq!(sanitize_error(raw), "对端主动断开（EOF）");
        assert_eq!(sanitize_error("HTTP 429 Too Many Requests for https://api.example.com/v1"), "触发限频（429）");
        assert_eq!(sanitize_error("request timed out after 5s"), "请求超时");
        assert_eq!(sanitize_error("HTTP 502 Bad Gateway"), "交易所服务异常（502）");
        assert_eq!(sanitize_error("badAloPxRejected: post only"), "挂单穿盘被拒");

        let msg = sanitize_console_message(
            "[公共 WS] RH Lighter 复用流断开：读取失败：IO error: peer closed connection without sending TLS close_notify: https://docs.rs/rustls/latest/rustls/manual/_03_howto/index.html#unexpected-eof，1s 后重连",
        );
        assert!(!msg.contains("http"), "URL must be stripped: {msg}");
        assert!(msg.contains("对端主动断开（EOF）"), "EOF should be human-readable: {msg}");
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{f64_from, parse_finite_f64, sanitize_console_message, sanitize_error};

    proptest! {
        #[test]
        fn prop_parse_finite_f64_accepts_finite_and_rejects_invalid(
            x in -1e12f64..1e12f64,
            bad in prop_oneof![
                Just(serde_json::json!("NaN")),
                Just(serde_json::json!("-NaN")),
                Just(serde_json::json!("Infinity")),
                Just(serde_json::json!("-Infinity")),
                Just(serde_json::json!("inf")),
                Just(serde_json::json!("-inf")),
                Just(serde_json::json!("1,000")),
                Just(serde_json::json!("")),
                Just(serde_json::json!("   ")),
                Just(serde_json::json!("abc")),
                Just(serde_json::Value::Null),
                Just(serde_json::json!(true)),
                Just(serde_json::json!([])),
                Just(serde_json::json!({})),
            ],
        ) {
            let from_num = parse_finite_f64(&serde_json::json!(x));
            prop_assert!(from_num.is_some());
            prop_assert!((from_num.unwrap() - x).abs() <= 1e-6 * x.abs().max(1.0));
            let from_str = parse_finite_f64(&serde_json::json!(x.to_string()));
            prop_assert!(from_str.is_some());
            prop_assert!((from_str.unwrap() - x).abs() <= 1e-6 * x.abs().max(1.0));
            prop_assert_eq!(parse_finite_f64(&bad), None);
        }

        #[test]
        fn p24_f64_from_always_finite(
            raw in prop_oneof![
                Just(serde_json::json!("NaN")),
                Just(serde_json::json!("-NaN")),
                Just(serde_json::json!("Infinity")),
                Just(serde_json::json!("-Infinity")),
                Just(serde_json::json!("inf")),
                Just(serde_json::json!("-inf")),
                Just(serde_json::Value::Null),
                (-1e12f64..1e12f64).prop_map(|v| serde_json::json!(v)),
                (-1e12f64..1e12f64).prop_map(|v| serde_json::json!(v.to_string())),
            ],
        ) {
            let out = f64_from(&raw);
            prop_assert!(out.is_finite(), "f64_from({raw:?}) returned non-finite {out}");
        }

        #[test]
        fn prop_console_sanitizer_never_leaks_urls(
            prefix in "[a-zA-Z0-9_ ]{0,20}",
            host in r"[a-z]{3,10}\.[a-z]{2,4}",
            path in "[a-z0-9/_-]{1,20}",
        ) {
            let raw = format!("{prefix} https://{host}/{path}，1s 后重连");
            let clean = sanitize_console_message(&raw);
            prop_assert!(!clean.contains("https://"));
            prop_assert!(!clean.contains("http://"));
        }

        #[test]
        fn prop_sanitize_error_idempotent_no_urls_and_utf8_safe(
            head in "[\\u{4e00}-\\u{9fa5}a-zA-Z0-9 _:-]{0,40}",
            scheme in prop_oneof![Just("https://"), Just("http://"), Just("wss://"), Just("ws://")],
            host in r"[a-z]{3,10}\.[a-z]{2,4}",
            path in "[a-z0-9/_#?-]{1,30}",
            tail in "[\\u{4e00}-\\u{9fa5}a-zA-Z0-9 _，。]{0,40}",
        ) {
            let raw = format!("{head} {scheme}{host}/{path} {tail}");
            let err_clean = sanitize_error(&raw);
            prop_assert!(!err_clean.contains("http://"));
            prop_assert!(!err_clean.contains("https://"));
            prop_assert!(!err_clean.contains("ws://"));
            prop_assert!(!err_clean.contains("wss://"));
            prop_assert!(err_clean.chars().count() <= 81);

            let msg1 = sanitize_console_message(&raw);
            let msg2 = sanitize_console_message(&msg1);
            prop_assert_eq!(msg1.clone(), msg2);
            prop_assert!(!msg1.contains("http://"));
            prop_assert!(!msg1.contains("https://"));
            prop_assert!(!msg1.contains("ws://"));
            prop_assert!(!msg1.contains("wss://"));
        }
    }
}
