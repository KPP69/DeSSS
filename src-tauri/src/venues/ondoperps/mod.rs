//! Ondo Perps mainnet venue adapter (`https://api.ondoperps.xyz`, `wss://api.ondoperps.xyz/ws`).
//!
//! - Auth: HMAC-SHA256 API Key (`ONDO-KEY-ID`, `ONDO-TIMESTAMP`, `ONDO-SIGN`) for REST,
//!   and signed `{"op":"login",...}` for private WebSocket channels.
//! - Public market data: `GET /v1/markets` + `GET /v1/perps/contracts`, plus `depthBooksPerps` WS.
//! - Private account state: `balancePerps`, `positionsPerps`, `ordersPerps`, `fillsPerps` WS
//!   with REST fallback polling (`GET /v1/perps/balance`, `/v1/perps/positions`, `/v1/perps/orders`).
//! - Trading: `POST /v1/perps/orders`, `POST /v1/perps/stop_order`, `DELETE /v1/perps/orders/{id}`,
//!   `GET /v1/perps/orders/{id}`, `GET /v1/perps/orders/{id}/fills`, `POST /v1/perps/leverage`.

pub mod account_ws;
pub mod catalog;
pub mod order;
pub mod rest;
pub mod sign;
pub mod stream;

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::bus::EventBus;
use crate::core::market::MarketInfo;
use crate::core::types::{AccountLive, LivePosition};
use crate::reconcile::ReconcileState;
use crate::store::orders::OrderStore;
use crate::venues::{
    CredentialField, CredentialKind, ExchangeAdapter, Venue, VenueCapabilities,
    VenueCtx,
};

use self::sign::OndoPerpsSigner;

/// Ondo Perps mainnet REST base URL.
pub const ONDOPERPS_REST_URL: &str = "https://api.ondoperps.xyz";

/// Last known account snapshot published as `AccountLive`.
#[derive(Clone, Default)]
pub(crate) struct Snapshot {
    pub(crate) equity_usd: f64,
    pub(crate) available_usd: f64,
    pub(crate) pnl_usd: f64,
    pub(crate) positions: Vec<LivePosition>,
}

/// Cached per-market precision increments (`quoteIncrement`, `baseIncrement`).
#[derive(Clone, Copy, Debug)]
pub(crate) struct MarketPrecision {
    pub(crate) tick_size: f64,
    pub(crate) step_size: f64,
}

pub struct OndoPerpsAdapter {
    pub(crate) id: String,
    pub(crate) account_id: String,
    pub(crate) signer: Arc<OndoPerpsSigner>,
    pub(crate) bus: EventBus,
    pub(crate) live: Arc<RwLock<HashMap<String, AccountLive>>>,
    pub(crate) running: Arc<AtomicBool>,
    pub(crate) snapshot: Mutex<Snapshot>,
    pub(crate) rest_ok: AtomicBool,
    pub(crate) last_error: Mutex<Option<String>>,
    pub(crate) last_rest_rtt: Mutex<Option<Duration>>,
    pub(crate) cool_down: crate::venues::common::CoolDown,
    pub(crate) orders: Arc<OrderStore>,
    pub(crate) sync: Option<Arc<crate::market::sync::SyncManager>>,
    pub(crate) catalog: Option<Arc<crate::market::catalog::MarketCatalog>>,
    pub(crate) precision_cache: Mutex<HashMap<String, (MarketPrecision, Instant)>>,
    pub(crate) reconcile: Arc<ReconcileState>,
    pub(crate) wake: Arc<tokio::sync::Notify>,
    pub(crate) ws_state: Mutex<crate::venues::common::AccountWsState>,
    pub(crate) last_poll: Mutex<Option<Instant>>,
    pub(crate) stop: Arc<tokio::sync::Notify>,
}

impl OndoPerpsAdapter {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: &str,
        account_id: String,
        signer: Arc<OndoPerpsSigner>,
        bus: EventBus,
        live: Arc<RwLock<HashMap<String, AccountLive>>>,
        orders: Arc<OrderStore>,
        reconcile: Arc<ReconcileState>,
    ) -> Self {
        Self {
            id: id.to_string(),
            account_id,
            signer,
            bus,
            live,
            running: Arc::new(AtomicBool::new(false)),
            snapshot: Mutex::new(Snapshot::default()),
            rest_ok: AtomicBool::new(false),
            last_error: Mutex::new(None),
            last_rest_rtt: Mutex::new(None),
            cool_down: crate::venues::common::CoolDown::new(),
            orders,
            sync: None,
            catalog: None,
            precision_cache: Mutex::new(HashMap::new()),
            reconcile,
            wake: Arc::new(tokio::sync::Notify::new()),
            ws_state: Mutex::new(crate::venues::common::AccountWsState::new(
                crate::net::ws::WS_DEGRADED_AFTER,
                crate::net::ws::WS_SILENCE_DISCONNECT,
            )),
            last_poll: Mutex::new(None),
            stop: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub(crate) fn http(&self) -> reqwest::Client {
        crate::net::shared_http_client()
    }

    pub fn with_sync(mut self, sync: Arc<crate::market::sync::SyncManager>) -> Self {
        self.sync = Some(sync);
        self
    }

    pub fn with_catalog(mut self, catalog: Arc<crate::market::catalog::MarketCatalog>) -> Self {
        self.catalog = Some(catalog);
        self
    }
}

pub struct OndoPerpsVenue;

pub static ONDOPERPS: OndoPerpsVenue = OndoPerpsVenue;

const ONDOPERPS_FIELDS: &[CredentialField] = &[
    CredentialField {
        key: "api_key_id",
        label: "API Key ID",
        secret: false,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: Some("含 ondoKeyId_ 前缀的 API Key ID"),
    },
    CredentialField {
        key: "api_secret",
        label: "API Secret",
        secret: true,
        required: true,
        kind: CredentialKind::Text,
        min: None,
        max: None,
        forbidden: &[],
        hint: Some("创建 API Key 时显示一次的密钥（含 ondoApiSecret_ 前缀）"),
    },
];

#[async_trait]
impl Venue for OndoPerpsVenue {
    fn id(&self) -> &'static str {
        "ondoperps"
    }

    fn display_name(&self) -> &'static str {
        "Ondo Perps"
    }

    fn credentials(&self) -> &'static [CredentialField] {
        ONDOPERPS_FIELDS
    }

    fn capabilities(&self) -> VenueCapabilities {
        VenueCapabilities {
            trading: true,
            trigger_orders: true,
            trigger_limit_orders: false,
            account_ws: true,
            set_leverage: true,
            ws_trading: false,
            isolated_margin_only: false,
            post_only_orders: true,
            atomic_tpsl_pair: false,
            native_liquidation_price: true,
            server_time_endpoint: false,
            market_trigger_slippage_bps: 500,
            max_position_tpsl_groups: 0,
        }
    }

    fn mux_endpoint(&self) -> Option<(crate::core::stream_kind::StreamKind, &'static str)> {
        Some((
            crate::core::stream_kind::StreamKind::OndoPerps,
            "wss://api.ondoperps.xyz/ws",
        ))
    }

    fn validate_credentials(
        &self,
        creds: &serde_json::Map<String, serde_json::Value>,
    ) -> Result<String, String> {
        let key_id = crate::accounts::require_str(creds, "api_key_id", "API Key ID")?;
        let secret = crate::accounts::require_str(creds, "api_secret", "API Secret")?;
        OndoPerpsSigner::new(&key_id, &secret)?;
        Ok(sign::mask_key_id(&key_id))
    }

    fn build(
        &self,
        creds: &serde_json::Value,
        ctx: &VenueCtx,
    ) -> Result<Arc<dyn ExchangeAdapter>, String> {
        let key_id = creds
            .get("api_key_id")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "保存的凭证缺少 API Key ID".to_string())?;
        let secret = creds
            .get("api_secret")
            .and_then(|v| v.as_str())
            .ok_or_else(|| "保存的凭证缺少 API Secret".to_string())?;
        let signer = Arc::new(OndoPerpsSigner::new(key_id, secret)?);
        Ok(Arc::new(
            OndoPerpsAdapter::new(
                self.id(),
                ctx.account_id.clone(),
                signer,
                ctx.bus.clone(),
                ctx.live.clone(),
                ctx.orders.clone(),
                ctx.reconcile.clone(),
            )
            .with_sync(ctx.sync.clone())
            .with_catalog(ctx.catalog.clone()),
        ))
    }

    async fn fetch_server_time_ms(&self, http: &reqwest::Client) -> Result<i64, String> {
        crate::venues::common::fetch_http_date_ms(
            http,
            &format!("{ONDOPERPS_REST_URL}/v1/perps/contracts"),
        )
        .await
    }

    async fn catalog(&self, http: &reqwest::Client) -> Result<Vec<MarketInfo>, String> {
        catalog::fetch_ondoperps(http).await
    }

    async fn fetch_quotes(
        &self,
        http: &reqwest::Client,
    ) -> Result<Vec<crate::core::market::QuoteUpdate>, String> {
        catalog::fetch_ondoperps_quotes(http).await
    }

    async fn enrich(&self, http: &reqwest::Client, row: &mut MarketInfo) -> Result<(), String> {
        if row.bid_px.is_some() && row.ask_px.is_some() {
            return Ok(());
        }
        let (bid, ask) = catalog::fetch_ondoperps_bbo(http, &row.symbol).await?;
        if bid.is_some() {
            row.bid_px = bid;
        }
        if ask.is_some() {
            row.ask_px = ask;
        }
        if let (Some(b), Some(a)) = (row.bid_px, row.ask_px) {
            row.mid_px = Some((b + a) / 2.0);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn creds(v: serde_json::Value) -> serde_json::Map<String, serde_json::Value> {
        v.as_object().expect("object").clone()
    }

    #[test]
    fn validate_credentials_requires_key_id_and_secret() {
        let ok = creds(serde_json::json!({
            "api_key_id": "ondoKeyId_1234567890abcd",
            "api_secret": "ondoApiSecret_supersecret"
        }));
        let masked = ONDOPERPS.validate_credentials(&ok).unwrap();
        assert_eq!(masked, "ondoKeyId_12…abcd");

        let missing_secret = creds(serde_json::json!({
            "api_key_id": "ondoKeyId_1234567890abcd"
        }));
        assert!(ONDOPERPS.validate_credentials(&missing_secret).is_err());

        let empty = creds(serde_json::json!({}));
        assert!(ONDOPERPS.validate_credentials(&empty).is_err());
    }
}
