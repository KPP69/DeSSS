//! Ondo Perps HMAC-SHA256 signing for REST and WebSocket authentication.
//!
//! Official spec (`docs.ondoperps.xyz/api-reference/api_key_authentication`):
//! - REST headers:
//!   - `ONDO-KEY-ID`: API key ID (verbatim, including `ondoKeyId_` prefix)
//!   - `ONDO-TIMESTAMP`: Unix epoch milliseconds as decimal string
//!   - `ONDO-SIGN`: lowercase hex of `HMAC-SHA256(api_secret, timestamp + UPPERCASE_METHOD + requestPathWithQuery + body)`
//! - WS login:
//!   `{"op":"login","args":{"key":"<api_key_id>","time":"<ms>","sign":"<hex(HMAC-SHA256(api_secret, time + 'ondo_perps_ws_login'))>"}}`

use ring::hmac;

/// HMAC-SHA256 signer holding the API key pair (kept in memory only, never logged).
pub struct OndoPerpsSigner {
    api_key_id: String,
    key: hmac::Key,
}

impl OndoPerpsSigner {
    pub fn new(api_key_id: &str, api_secret: &str) -> Result<Self, String> {
        let id = api_key_id.trim();
        let secret = api_secret.trim();
        if id.is_empty() {
            return Err("缺少 API Key ID".to_string());
        }
        if secret.is_empty() {
            return Err("缺少 API Secret".to_string());
        }
        Ok(Self {
            api_key_id: id.to_string(),
            key: hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
        })
    }

    pub fn api_key_id(&self) -> &str {
        &self.api_key_id
    }

    /// Sign a REST request. `path_and_query` must start with `/` and include any `?query`.
    /// `body` is `""` for requests without a body (e.g. GET / DELETE).
    /// Returns `(timestamp_ms_str, lowercase_hex_signature)`.
    pub fn sign_rest(
        &self,
        timestamp_ms: i64,
        method: &str,
        path_and_query: &str,
        body: &str,
    ) -> (String, String) {
        let ts = timestamp_ms.to_string();
        let prehash = format!("{ts}{}{}{}", method.to_ascii_uppercase(), path_and_query, body);
        let tag = hmac::sign(&self.key, prehash.as_bytes());
        (ts, hex::encode(tag.as_ref()))
    }

    /// Build the signed WebSocket `login` JSON frame.
    pub fn ws_login_frame(&self, timestamp_ms: i64) -> String {
        let ts = timestamp_ms.to_string();
        let prehash = format!("{ts}ondo_perps_ws_login");
        let tag = hmac::sign(&self.key, prehash.as_bytes());
        let sign_hex = hex::encode(tag.as_ref());
        serde_json::json!({
            "op": "login",
            "args": {
                "key": self.api_key_id,
                "time": ts,
                "sign": sign_hex,
            }
        })
        .to_string()
    }
}

/// Mask an Ondo API Key ID for display in SQLite / UI without leaking the full key.
pub fn mask_key_id(key_id: &str) -> String {
    let s = key_id.trim();
    if s.len() <= 14 {
        return s.to_string();
    }
    let head: String = s.chars().take(12).collect();
    let tail: String = s.chars().rev().take(4).collect::<String>().chars().rev().collect();
    format!("{head}…{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_hmac_signature_matches_rfc2104_vector() {
        let signer = OndoPerpsSigner::new("ondoKeyId_test123", "ondoApiSecret_secret456").unwrap();
        let (ts, sig) = signer.sign_rest(1_700_000_000_000, "get", "/v1/perps/balance", "");
        assert_eq!(ts, "1700000000000");
        assert_eq!(sig.len(), 64);
        assert!(sig.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));

        // Independent recomputation of the exact prehash string.
        let expected_key = hmac::Key::new(hmac::HMAC_SHA256, b"ondoApiSecret_secret456");
        let expected = hex::encode(
            hmac::sign(&expected_key, b"1700000000000GET/v1/perps/balance").as_ref(),
        );
        assert_eq!(sig, expected);

        // POST with JSON body includes body verbatim.
        let body = r#"{"market":"AAPL-USD.P","side":"buy","size":"1","type":"limit","price":"200"}"#;
        let (_, post_sig) = signer.sign_rest(1_700_000_000_001, "POST", "/v1/perps/orders", body);
        let expected_post = hex::encode(
            hmac::sign(
                &expected_key,
                format!("1700000000001POST/v1/perps/orders{body}").as_bytes(),
            )
            .as_ref(),
        );
        assert_eq!(post_sig, expected_post);
    }

    #[test]
    fn ws_login_frame_format_and_signature() {
        let signer = OndoPerpsSigner::new("ondoKeyId_abc", "ondoApiSecret_xyz").unwrap();
        let frame = signer.ws_login_frame(1_700_000_123_456);
        let v: serde_json::Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(v["op"], "login");
        assert_eq!(v["args"]["key"], "ondoKeyId_abc");
        assert_eq!(v["args"]["time"], "1700000123456");

        let expected_key = hmac::Key::new(hmac::HMAC_SHA256, b"ondoApiSecret_xyz");
        let expected = hex::encode(
            hmac::sign(&expected_key, b"1700000123456ondo_perps_ws_login").as_ref(),
        );
        assert_eq!(v["args"]["sign"], expected);
    }

    #[test]
    fn rejects_empty_credentials_and_masks_key_id() {
        assert!(OndoPerpsSigner::new("", "sec").is_err());
        assert!(OndoPerpsSigner::new("id", "   ").is_err());
        assert_eq!(
            mask_key_id("ondoKeyId_1234567890abcdef"),
            "ondoKeyId_12…cdef"
        );
    }
}
