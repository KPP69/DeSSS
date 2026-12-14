//! Lighter L2 transaction hashing (Goldilocks Poseidon2) and `tx_info` JSON
//! serialization, matching `elliottech/lighter-go` v1.0.12 byte-for-byte.
//!
//! Reference: `monad-xyz/monte` (`crates/venues/src/lighter/tx.rs`) and
//! `elliottech/lighter-go` v1.0.12 (`types/txtypes/{create_order,cancel_order,update_leverage}.go`).

use std::fmt::Write as _;

use base64::Engine as _;
use poseidon_hash::{hash_to_quintic_extension, Goldilocks};

use super::sign::ELEMENT_BYTES;

pub const TX_TYPE_CREATE_ORDER: u8 = 14;
pub const TX_TYPE_CANCEL_ORDER: u8 = 15;
pub const TX_TYPE_UPDATE_LEVERAGE: u8 = 20;

/// Default transaction expiry: 10 minutes minus 1 second (`lighter-go` `DefaultExpireTime`).
pub const DEFAULT_TX_EXPIRE_MS: i64 = 10 * 60 * 1000 - 1_000;

/// Default 28-day order expiry offset (`lighter-go` `Default28DayOrderExpiry`).
pub const DEFAULT_28_DAY_ORDER_EXPIRY_MS: i64 = 28 * 24 * 3600 * 1000 - 60_000;

/// Default auth token validity window: 7 hours (matches `account_ws.rs` 6h proactive rotation).
pub const DEFAULT_AUTH_TOKEN_TTL_SECS: i64 = 7 * 3600;

/// Signing context: chain ID (304 mainnet / 466324 RH Lighter), account index, and API key index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxContext {
    pub chain_id: u32,
    pub account_index: i64,
    pub api_key_index: u8,
}

/// Lighter L2 transactions signed by DeSSS.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Tx {
    CreateOrder {
        market_index: i64,
        client_order_index: i64,
        base_amount: i64,
        price: u32,
        is_ask: bool,
        order_type: u8,
        time_in_force: u8,
        reduce_only: bool,
        trigger_price: u32,
        /// Already resolved: Unix ms for GTT/PostOnly/Trigger, 0 for IOC/Market.
        order_expiry: i64,
    },
    CancelOrder {
        market_index: i64,
        /// Client Order Index or Exchange Order Index.
        index: i64,
    },
    UpdateLeverage {
        market_index: i64,
        /// `round(10_000 / leverage)`, in `1..=10_000`.
        initial_margin_fraction: u16,
        /// `0` = cross, `1` = isolated.
        margin_mode: u8,
    },
}

/// Expand sentinel `-1` (`ORDER_EXPIRY_GTT` / `DEFAULT_28_DAY_ORDER_EXPIRY`) to
/// `now_ms + 28d - 60s`. `0` (IOC / Market) stays `0`; explicit positive timestamps
/// pass through unchanged; other negative values are rejected.
pub fn resolve_order_expiry(order_expiry: i64, now_ms: i64) -> Result<i64, String> {
    if order_expiry == -1 {
        now_ms
            .checked_add(DEFAULT_28_DAY_ORDER_EXPIRY_MS)
            .ok_or_else(|| "计算订单过期时间溢出".to_string())
    } else if order_expiry < 0 {
        Err(format!("订单过期时间无效：{order_expiry}"))
    } else {
        Ok(order_expiry)
    }
}

impl Tx {
    pub fn tx_type(&self) -> u8 {
        match self {
            Self::CreateOrder { .. } => TX_TYPE_CREATE_ORDER,
            Self::CancelOrder { .. } => TX_TYPE_CANCEL_ORDER,
            Self::UpdateLeverage { .. } => TX_TYPE_UPDATE_LEVERAGE,
        }
    }

    /// Poseidon2 hash over the Goldilocks field elements matching `lighter-go` v1.0.12.
    pub fn message_hash(
        &self,
        context: &TxContext,
        nonce: i64,
        expired_at_ms: i64,
    ) -> [u8; ELEMENT_BYTES] {
        let mut elements = [Goldilocks::zero(); 16];
        elements[0] = Goldilocks::from_noncanonical_u64(u64::from(context.chain_id));
        elements[1] = Goldilocks::from_noncanonical_u64(u64::from(self.tx_type()));
        elements[2] = Goldilocks::from_noncanonical_u64(nonce as u64);
        elements[3] = Goldilocks::from_noncanonical_u64(expired_at_ms as u64);
        elements[4] = Goldilocks::from_noncanonical_u64(context.account_index as u64);
        elements[5] = Goldilocks::from_noncanonical_u64(u64::from(context.api_key_index));
        let len = match *self {
            Self::CreateOrder {
                market_index,
                client_order_index,
                base_amount,
                price,
                is_ask,
                order_type,
                time_in_force,
                reduce_only,
                trigger_price,
                order_expiry,
            } => {
                elements[6] = Goldilocks::from_noncanonical_u64(market_index as u64);
                elements[7] = Goldilocks::from_noncanonical_u64(client_order_index as u64);
                elements[8] = Goldilocks::from_noncanonical_u64(base_amount as u64);
                elements[9] = Goldilocks::from_noncanonical_u64(u64::from(price));
                elements[10] = Goldilocks::from_noncanonical_u64(u64::from(is_ask));
                elements[11] = Goldilocks::from_noncanonical_u64(u64::from(order_type));
                elements[12] = Goldilocks::from_noncanonical_u64(u64::from(time_in_force));
                elements[13] = Goldilocks::from_noncanonical_u64(u64::from(reduce_only));
                elements[14] = Goldilocks::from_noncanonical_u64(u64::from(trigger_price));
                elements[15] = Goldilocks::from_noncanonical_u64(order_expiry as u64);
                16
            }
            Self::CancelOrder {
                market_index,
                index,
            } => {
                elements[6] = Goldilocks::from_noncanonical_u64(market_index as u64);
                elements[7] = Goldilocks::from_noncanonical_u64(index as u64);
                8
            }
            Self::UpdateLeverage {
                market_index,
                initial_margin_fraction,
                margin_mode,
            } => {
                elements[6] = Goldilocks::from_noncanonical_u64(market_index as u64);
                elements[7] = Goldilocks::from_noncanonical_u64(u64::from(initial_margin_fraction));
                elements[8] = Goldilocks::from_noncanonical_u64(u64::from(margin_mode));
                9
            }
        };
        hash_to_quintic_extension(&elements[..len]).to_bytes_le()
    }

    /// Serialize `tx_info` JSON matching `lighter-go` v1.0.12 field names and order.
    pub fn tx_info(
        &self,
        context: &TxContext,
        nonce: i64,
        expired_at_ms: i64,
        signature: &[u8],
    ) -> String {
        let mut out = String::with_capacity(384);
        let _ = write!(
            out,
            "{{\"AccountIndex\":{},\"ApiKeyIndex\":{}",
            context.account_index, context.api_key_index
        );
        match *self {
            Self::CreateOrder {
                market_index,
                client_order_index,
                base_amount,
                price,
                is_ask,
                order_type,
                time_in_force,
                reduce_only,
                trigger_price,
                order_expiry,
            } => {
                let _ = write!(
                    out,
                    ",\"MarketIndex\":{market_index},\"ClientOrderIndex\":{client_order_index},\
                     \"BaseAmount\":{base_amount},\"Price\":{price},\"IsAsk\":{},\"Type\":{order_type},\
                     \"TimeInForce\":{time_in_force},\"ReduceOnly\":{},\"TriggerPrice\":{trigger_price},\
                     \"OrderExpiry\":{order_expiry}",
                    u8::from(is_ask),
                    u8::from(reduce_only),
                );
            }
            Self::CancelOrder {
                market_index,
                index,
            } => {
                let _ = write!(out, ",\"MarketIndex\":{market_index},\"Index\":{index}");
            }
            Self::UpdateLeverage {
                market_index,
                initial_margin_fraction,
                margin_mode,
            } => {
                let _ = write!(
                    out,
                    ",\"MarketIndex\":{market_index},\"InitialMarginFraction\":{initial_margin_fraction},\
                     \"MarginMode\":{margin_mode}"
                );
            }
        }
        let _ = write!(out, ",\"ExpiredAt\":{expired_at_ms},\"Nonce\":{nonce},\"Sig\":\"");
        base64::engine::general_purpose::STANDARD.encode_string(signature, &mut out);
        out.push_str("\",\"L2TxAttributes\":null}");
        out
    }
}

/// Poseidon2 hash of `"{deadline}:{account_index}:{api_key_index}"` split into
/// 8-byte little-endian Goldilocks chunks (zero-padded on the last chunk),
/// matching `lighter-go` `ConstructAuthToken`.
pub fn auth_message_hash(message: &str) -> [u8; ELEMENT_BYTES] {
    let elements: Vec<Goldilocks> = message
        .as_bytes()
        .chunks(8)
        .map(|chunk| {
            let mut bytes = [0u8; 8];
            bytes[..chunk.len()].copy_from_slice(chunk);
            Goldilocks::from_canonical_u64(u64::from_le_bytes(bytes))
        })
        .collect();
    hash_to_quintic_extension(&elements).to_bytes_le()
}
