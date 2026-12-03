//! Public WS 2 — Exchange-level Market Data WebSocket Hub (Phase 3).
//!
//! Maintains 1 shared public market-data WebSocket per exchange (independent of
//! how many accounts are connected) feeding `MarketCatalog::apply_quotes`:
//! - **Hyperliquid / Entropy**: `wss://api.hyperliquid.xyz/ws` → `allDexsAssetCtxs`
//! - **Lighter / Lighter RH**: `wss://{host}/stream` → `market_stats/all` (`partial: true`)
//! - **Arcus**: `wss://api.arcus.xyz/v1/ws` → `markets`
//! - **AsterDEX**: `wss://fstream.asterdex.com/stream?streams=!markPrice@arr/!miniTicker@arr`
//!
//! When an exchange's Public WS 2 has delivered a frame within `WS_FRESH_TTL` (30s),
//! the 10s REST batch-quote poller in `lib.rs` skips that exchange completely,
//! dropping steady-state REST quote traffic to zero while keeping automatic REST
//! fallback whenever a socket disconnects.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio_tungstenite::tungstenite::Message;

use super::catalog::MarketCatalog;
use crate::core::market::QuoteUpdate;
use crate::bus::EventBus;
use crate::core::util::{f64_from, now_ms};
use crate::net::ws::connect_ws;

/// A venue's Public WS 2 counts as healthy while its last quote frame is newer than this.
pub const WS_FRESH_TTL: Duration = Duration::from_secs(30);
const PING_INTERVAL: Duration = Duration::from_secs(25);
const READ_SILENCE_TIMEOUT: Duration = Duration::from_secs(60);
const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Tracks live Public WS 2 freshness per exchange id.
#[derive(Clone, Default)]
pub struct MarketWsHub {
    last_frame: Arc<RwLock<HashMap<String, Instant>>>,
}

impl MarketWsHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn note_frame(&self, exchange_id: &str) {
        self.last_frame
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(exchange_id.to_string(), Instant::now());
    }

    /// True when `exchange_id` has an active Public WS 2 delivering fresh quotes.
    pub fn is_fresh(&self, exchange_id: &str) -> bool {
        self.last_frame
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(exchange_id)
            .map(|t| t.elapsed() < WS_FRESH_TTL)
            .unwrap_or(false)
    }

    /// Spawn all exchange-level Public WS 2 tasks (one per exchange family).
    pub fn spawn_all(&self, catalog: Arc<MarketCatalog>, bus: EventBus) {
        // 1. Hyperliquid + Entropy (shared single socket via `allDexsAssetCtxs`)
        {
            let hub = self.clone();
            let cat = catalog.clone();
            let bus = bus.clone();
            tokio::spawn(async move {
                run_hyperliquid_market_ws(hub, cat, bus).await;
            });
        }
        // 2. Lighter Mainnet
        {
            let hub = self.clone();
            let cat = catalog.clone();
            let bus = bus.clone();
            tokio::spawn(async move {
                run_lighter_market_ws(
                    hub,
                    cat,
                    bus,
                    "lighter",
                    "wss://mainnet.zklighter.elliot.ai/stream?readonly=true",
                )
                .await;
            });
        }
        // 3. Lighter Robinhood
        {
            let hub = self.clone();
            let cat = catalog.clone();
            let bus = bus.clone();
            tokio::spawn(async move {
                run_lighter_market_ws(
                    hub,
                    cat,
                    bus,
                    "lighter_robinhood",
                    "wss://api.rh.lighter.xyz/stream?readonly=true",
                )
                .await;
            });
        }
        // 4. Arcus
        {
            let hub = self.clone();
            let cat = catalog.clone();
            let bus = bus.clone();
            tokio::spawn(async move {
                run_arcus_market_ws(hub, cat, bus).await;
            });
        }
        // 5. AsterDEX
        {
            let hub = self.clone();
            let cat = catalog.clone();
            let bus = bus.clone();
            tokio::spawn(async move {
                run_asterdex_market_ws(hub, cat, bus).await;
            });
        }
    }
}

async fn run_hyperliquid_market_ws(hub: MarketWsHub, catalog: Arc<MarketCatalog>, bus: EventBus) {
    let url = "wss://api.hyperliquid.xyz/ws";
    let mut backoff = BACKOFF_START;
    loop {
        let started = Instant::now();
        if let Ok((mut ws, _)) = connect_ws(url, Duration::from_secs(10), &bus).await {
            let sub = json!({
                "method": "subscribe",
                "subscription": { "type": "allDexsAssetCtxs" }
            });
            if ws.send(Message::Text(sub.to_string().into())).await.is_ok() {
                let mut ping_tick = tokio::time::interval(PING_INTERVAL);
                ping_tick.tick().await;
                let mut last_rx = Instant::now();
                loop {
                    tokio::select! {
                        msg = ws.next() => {
                            match msg {
                                Some(Ok(Message::Text(text))) => {
                                    last_rx = Instant::now();
                                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                                        if v["channel"].as_str() == Some("allDexsAssetCtxs") {
                                            apply_hl_all_dexs_ctxs(&hub, &catalog, &v["data"]);
                                        }
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    last_rx = Instant::now();
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    last_rx = Instant::now();
                                }
                                Some(Ok(_)) => {}
                                _ => break,
                            }
                        }
                        _ = ping_tick.tick() => {
                            if last_rx.elapsed() >= READ_SILENCE_TIMEOUT {
                                let _ = ws.close(None).await;
                                break;
                            }
                            if ws.send(Message::Text(r#"{"method":"ping"}"#.to_string().into())).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        }
        if started.elapsed() >= Duration::from_secs(60) {
            backoff = BACKOFF_START;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

pub(crate) fn apply_hl_all_dexs_ctxs(hub: &MarketWsHub, catalog: &MarketCatalog, data: &Value) {
    let Some(ctxs_arr) = data["ctxs"].as_array() else {
        return;
    };
    let now = now_ms();
    for entry in ctxs_arr {
        let Some(pair) = entry.as_array() else {
            continue;
        };
        if pair.len() < 2 {
            continue;
        }
        let dex = pair[0].as_str().unwrap_or("");
        let exchange_id = match dex {
            "" => "hyperliquid",
            "io" => "entropy",
            _ => continue,
        };
        let Some(items) = pair[1].as_array() else {
            continue;
        };
        // Match by `coin` when present; otherwise by exact raw `meta.universe` index
        // stored in `market_id` (100% immune to skipped `isDelisted` slots!).
        let id_to_sym = catalog.market_id_map(exchange_id);
        let ordered_symbols = if id_to_sym.is_empty() {
            catalog.ordered_symbols_for(exchange_id)
        } else {
            Vec::new()
        };
        if id_to_sym.is_empty() && ordered_symbols.is_empty() {
            continue;
        }
        let mut updates = Vec::with_capacity(items.len());
        for (idx, ctx) in items.iter().enumerate() {
            let symbol = ctx["coin"]
                .as_str()
                .map(|s| s.to_string())
                .or_else(|| id_to_sym.get(&(idx as u64)).cloned())
                .or_else(|| ordered_symbols.get(idx).cloned());
            let Some(symbol) = symbol else {
                continue;
            };
            let mark = f64_from(&ctx["markPx"]);
            let oracle = f64_from(&ctx["oraclePx"]);
            let funding = f64_from(&ctx["funding"]);
            let vol = f64_from(&ctx["dayNtlVlm"]);
            let oi_base = f64_from(&ctx["openInterest"]);
            let prev_day = f64_from(&ctx["prevDayPx"]);
            let change_24h = if prev_day > 0.0 && mark > 0.0 {
                Some(mark / prev_day - 1.0)
            } else {
                None
            };
            updates.push(QuoteUpdate {
                symbol,
                mark_px: (mark > 0.0).then_some(mark),
                index_px: (oracle > 0.0).then_some(oracle),
                funding_rate_raw: Some(funding),
                funding_1h: Some(funding),
                funding_apr: Some(funding * 24.0 * 365.0 * 100.0),
                next_funding_time: None,
                volume_24h_usd: (vol >= 0.0).then_some(vol),
                open_interest_usd: (oi_base >= 0.0 && mark > 0.0).then_some(oi_base * mark),
                change_24h,
            });
        }
        if !updates.is_empty() {
            catalog.apply_quotes_pub(exchange_id, updates, now);
            hub.note_frame(exchange_id);
        }
    }
}

async fn run_lighter_market_ws(
    hub: MarketWsHub,
    catalog: Arc<MarketCatalog>,
    bus: EventBus,
    exchange_id: &'static str,
    url: &'static str,
) {
    let mut backoff = BACKOFF_START;
    loop {
        let started = Instant::now();
        if let Ok((mut ws, _)) = connect_ws(url, Duration::from_secs(10), &bus).await {
            let sub = json!({
                "type": "subscribe",
                "channel": "market_stats/all",
                "partial": true
            });
            if ws.send(Message::Text(sub.to_string().into())).await.is_ok() {
                let mut ping_tick = tokio::time::interval(PING_INTERVAL);
                ping_tick.tick().await;
                let mut last_rx = Instant::now();
                loop {
                    tokio::select! {
                        msg = ws.next() => {
                            match msg {
                                Some(Ok(Message::Text(text))) => {
                                    last_rx = Instant::now();
                                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                                        if v["type"].as_str() == Some("ping") {
                                            let _ = ws.send(Message::Text(r#"{"type":"pong"}"#.to_string().into())).await;
                                        } else if v.get("market_stats").is_some() {
                                            apply_lighter_market_stats(&hub, &catalog, exchange_id, &v["market_stats"]);
                                        }
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    last_rx = Instant::now();
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    last_rx = Instant::now();
                                }
                                Some(Ok(_)) => {}
                                _ => break,
                            }
                        }
                        _ = ping_tick.tick() => {
                            if last_rx.elapsed() >= READ_SILENCE_TIMEOUT {
                                let _ = ws.close(None).await;
                                break;
                            }
                            if ws.send(Message::Ping(Vec::new().into())).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        }
        if started.elapsed() >= Duration::from_secs(60) {
            backoff = BACKOFF_START;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

pub(crate) fn apply_lighter_market_stats(
    hub: &MarketWsHub,
    catalog: &MarketCatalog,
    exchange_id: &str,
    stats: &Value,
) {
    let id_to_sym = catalog.market_id_map(exchange_id);
    let now = now_ms();
    let entries: Vec<(Option<u64>, &Value)> = if stats.get("market_id").is_some() {
        vec![(stats["market_id"].as_u64(), stats)]
    } else if let Some(map) = stats.as_object() {
        map.iter()
            .map(|(k, v)| (v["market_id"].as_u64().or_else(|| k.parse::<u64>().ok()), v))
            .collect()
    } else {
        return;
    };
    let mut updates = Vec::new();
    for (mid_opt, item) in entries {
        let mid = mid_opt.unwrap_or(u64::MAX);
        let Some(symbol) = id_to_sym.get(&mid).cloned() else {
            continue;
        };
        let mark = f64_from(&item["mark_price"]);
        let index = f64_from(&item["index_price"]);
        let vol = f64_from(&item["daily_quote_token_volume"]);
        // Live Lighter WS `market_stats/all` carries `open_interest_usd` directly
        // (and `open_interest` is single-sided USD, NOT base units — never multiply by mark).
        let oi_usd = item
            .get("open_interest_usd")
            .map(f64_from)
            .filter(|x| *x > 0.0);
        // Live Lighter WS `current_funding_rate` / `funding_rate` is a 1h percentage
        // (e.g. "0.0012" == 0.0012%/h == 0.000012 decimal/h, matching REST rate/8).
        let funding_1h = item
            .get("current_funding_rate")
            .or_else(|| item.get("funding_rate"))
            .map(|v| f64_from(v) / 100.0);
        // `daily_price_change` is a percentage (e.g. -5.88 -> -0.0588 fraction).
        let chg = item.get("daily_price_change").map(|v| f64_from(v) / 100.0);
        updates.push(QuoteUpdate {
            symbol,
            mark_px: (mark > 0.0).then_some(mark),
            index_px: (index > 0.0).then_some(index),
            funding_rate_raw: funding_1h.map(|r1h| r1h * 8.0),
            funding_1h,
            funding_apr: funding_1h.map(|r1h| r1h * 24.0 * 365.0 * 100.0),
            next_funding_time: None,
            volume_24h_usd: (vol > 0.0).then_some(vol),
            open_interest_usd: oi_usd,
            change_24h: chg,
        });
    }
    if !updates.is_empty() {
        catalog.apply_quotes_pub(exchange_id, updates, now);
        hub.note_frame(exchange_id);
    }
}

async fn run_arcus_market_ws(hub: MarketWsHub, catalog: Arc<MarketCatalog>, bus: EventBus) {
    let url = "wss://api.arcus.xyz/v1/ws";
    let mut backoff = BACKOFF_START;
    loop {
        let started = Instant::now();
        if let Ok((mut ws, _)) = connect_ws(url, Duration::from_secs(10), &bus).await {
            let sub = json!({
                "type": "subscribe",
                "channel": "markets"
            });
            if ws.send(Message::Text(sub.to_string().into())).await.is_ok() {
                let mut ping_tick = tokio::time::interval(PING_INTERVAL);
                ping_tick.tick().await;
                let mut last_rx = Instant::now();
                loop {
                    tokio::select! {
                        msg = ws.next() => {
                            match msg {
                                Some(Ok(Message::Text(text))) => {
                                    last_rx = Instant::now();
                                    if let Ok(v) = serde_json::from_str::<Value>(&text) {
                                        if v["channel"].as_str() == Some("markets") {
                                            let payload = v.get("contents").or_else(|| v.get("data")).unwrap_or(&v);
                                            apply_arcus_markets(&hub, &catalog, payload);
                                        }
                                    }
                                }
                                Some(Ok(Message::Ping(p))) => {
                                    last_rx = Instant::now();
                                    let _ = ws.send(Message::Pong(p)).await;
                                }
                                Some(Ok(Message::Pong(_))) => {
                                    last_rx = Instant::now();
                                }
                                Some(Ok(_)) => {}
                                _ => break,
                            }
                        }
                        _ = ping_tick.tick() => {
                            if last_rx.elapsed() >= READ_SILENCE_TIMEOUT {
                                let _ = ws.close(None).await;
                                break;
                            }
                            if ws.send(Message::Ping(Vec::new().into())).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        }
        if started.elapsed() >= Duration::from_secs(60) {
            backoff = BACKOFF_START;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

pub(crate) fn apply_arcus_markets(hub: &MarketWsHub, catalog: &MarketCatalog, data: &Value) {
    let items: Vec<&Value> = if let Some(arr) = data.as_array() {
        arr.iter().collect()
    } else if let Some(arr) = data["markets"].as_array() {
        arr.iter().collect()
    } else if let Some(obj) = data.as_object() {
        obj.values().collect()
    } else {
        return;
    };
    let now = now_ms();
    let mut updates = Vec::new();
    for m in items {
        // Official Arcus `markets` schema uses `marketDisplayName` (e.g. "BTC-USD"),
        // `oraclePrice`, `volume24hNotional` (USD) vs `volume24h` (base units), and
        // `nextFundingAt` (Unix seconds).
        let symbol = m["marketDisplayName"]
            .as_str()
            .or_else(|| m["symbol"].as_str())
            .or_else(|| m["market"].as_str())
            .or_else(|| m["name"].as_str())
            .unwrap_or("")
            .to_string();
        if symbol.is_empty() {
            continue;
        }
        let mark = f64_from(m.get("markPrice").unwrap_or(&m["price"]));
        let index = f64_from(m.get("oraclePrice").unwrap_or(&m["indexPrice"]));
        let vol_usd = m
            .get("volume24hNotional")
            .map(f64_from)
            .filter(|v| *v > 0.0)
            .or_else(|| {
                let base_vol = f64_from(m.get("volume24h").unwrap_or(&m["dailyVolume"]));
                (base_vol > 0.0 && mark > 0.0).then_some(base_vol * mark)
            });
        let oi = f64_from(&m["openInterest"]);
        let funding = m.get("fundingRate").map(f64_from);
        let next_funding = m
            .get("nextFundingAt")
            .and_then(|n| n.as_i64())
            .filter(|s| *s > 0)
            .map(|s| if s < 10_000_000_000 { s * 1000 } else { s });
        updates.push(QuoteUpdate {
            symbol,
            mark_px: (mark > 0.0).then_some(mark),
            index_px: (index > 0.0).then_some(index),
            funding_rate_raw: funding,
            funding_1h: funding,
            funding_apr: funding.map(|r| r * 24.0 * 365.0 * 100.0),
            next_funding_time: next_funding,
            volume_24h_usd: vol_usd,
            open_interest_usd: (oi > 0.0 && mark > 0.0).then_some(oi * mark),
            change_24h: m.get("priceChange24h").map(f64_from),
        });
    }
    if !updates.is_empty() {
        catalog.apply_quotes_pub("arcus", updates, now);
        hub.note_frame("arcus");
    }
}

async fn run_asterdex_market_ws(hub: MarketWsHub, catalog: Arc<MarketCatalog>, bus: EventBus) {
    let url = "wss://fstream.asterdex.com/stream?streams=!markPrice@arr/!miniTicker@arr";
    let mut backoff = BACKOFF_START;
    loop {
        let started = Instant::now();
        if let Ok((mut ws, _)) = connect_ws(url, Duration::from_secs(10), &bus).await {
            let mut ping_tick = tokio::time::interval(PING_INTERVAL);
            ping_tick.tick().await;
            let mut last_rx = Instant::now();
            loop {
                tokio::select! {
                    msg = ws.next() => {
                        match msg {
                            Some(Ok(Message::Text(text))) => {
                                last_rx = Instant::now();
                                if let Ok(v) = serde_json::from_str::<Value>(&text) {
                                    let stream = v["stream"].as_str().unwrap_or("");
                                    let data = v.get("data").unwrap_or(&v);
                                    if stream.contains("markPrice") {
                                        apply_asterdex_mark_prices(&hub, &catalog, data);
                                    } else if stream.contains("miniTicker") {
                                        apply_asterdex_mini_tickers(&hub, &catalog, data);
                                    }
                                }
                            }
                            Some(Ok(Message::Ping(p))) => {
                                last_rx = Instant::now();
                                let _ = ws.send(Message::Pong(p)).await;
                            }
                            Some(Ok(Message::Pong(_))) => {
                                last_rx = Instant::now();
                            }
                            Some(Ok(_)) => {}
                            _ => break,
                        }
                    }
                    _ = ping_tick.tick() => {
                        if last_rx.elapsed() >= READ_SILENCE_TIMEOUT {
                            let _ = ws.close(None).await;
                            break;
                        }
                        if ws.send(Message::Ping(Vec::new().into())).await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
        if started.elapsed() >= Duration::from_secs(60) {
            backoff = BACKOFF_START;
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(BACKOFF_MAX);
    }
}

pub(crate) fn apply_asterdex_mark_prices(hub: &MarketWsHub, catalog: &MarketCatalog, data: &Value) {
    let Some(arr) = data.as_array() else {
        return;
    };
    // AsterDEX funding intervals are per-symbol (1h / 2h / 4h / 8h from fundingInfo).
    // Never default unknown intervals to 8h.
    let intervals = catalog.funding_interval_map("asterdex");
    let now = now_ms();
    let mut updates = Vec::with_capacity(arr.len());
    for item in arr {
        let symbol = item["s"].as_str().unwrap_or("").to_string();
        if symbol.is_empty() {
            continue;
        }
        let mark = f64_from(&item["p"]);
        let index = f64_from(&item["i"]);
        let funding = item.get("r").map(f64_from);
        let funding_1h = match (funding, intervals.get(&symbol).copied()) {
            (Some(r), Some(h)) if h > 0.0 => Some(r / h),
            _ => None,
        };
        let next_t = item["T"].as_i64();
        updates.push(QuoteUpdate {
            symbol,
            mark_px: (mark > 0.0).then_some(mark),
            index_px: (index > 0.0).then_some(index),
            funding_rate_raw: funding,
            funding_1h,
            funding_apr: funding_1h.map(|r1h| r1h * 24.0 * 365.0 * 100.0),
            next_funding_time: next_t,
            volume_24h_usd: None,
            open_interest_usd: None,
            change_24h: None,
        });
    }
    if !updates.is_empty() {
        catalog.apply_quotes_pub("asterdex", updates, now);
        hub.note_frame("asterdex");
    }
}

pub(crate) fn apply_asterdex_mini_tickers(hub: &MarketWsHub, catalog: &MarketCatalog, data: &Value) {
    let Some(arr) = data.as_array() else {
        return;
    };
    let now = now_ms();
    let mut updates = Vec::with_capacity(arr.len());
    for item in arr {
        let symbol = item["s"].as_str().unwrap_or("").to_string();
        if symbol.is_empty() {
            continue;
        }
        let close = f64_from(&item["c"]);
        let open = f64_from(&item["o"]);
        let quote_vol = f64_from(&item["q"]);
        let chg = if open > 0.0 && close > 0.0 {
            Some(close / open - 1.0)
        } else {
            None
        };
        updates.push(QuoteUpdate {
            symbol,
            mark_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_time: None,
            volume_24h_usd: (quote_vol >= 0.0).then_some(quote_vol),
            open_interest_usd: None,
            change_24h: chg,
        });
    }
    if !updates.is_empty() {
        catalog.apply_quotes_pub("asterdex", updates, now);
        hub.note_frame("asterdex");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn market_ws_hub_tracks_freshness_per_exchange() {
        let hub = MarketWsHub::new();
        assert!(!hub.is_fresh("hyperliquid"));
        hub.note_frame("hyperliquid");
        assert!(hub.is_fresh("hyperliquid"));
        assert!(!hub.is_fresh("arcus"));
    }

    #[test]
    fn lighter_market_stats_parses_both_single_object_and_map_with_pct_apr() {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(16));
        let mut row = crate::core::market::MarketInfo {
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
            base_symbol: "BTC".into(),
            settlement_currency: "USDC".into(),
            market_id: Some(1),
            ..Default::default()
        };
        row.mark_px = Some(90000.0);
        catalog.store("lighter", vec![row]);

        // Live Lighter WS wire values: current_funding_rate "0.0012" == 0.0012%/h == 0.000012/h == 10.512% APR
        let single = json!({
            "market_id": 1,
            "mark_price": "91234.5",
            "index_price": "91200.0",
            "current_funding_rate": "0.0012",
            "open_interest": "95074540.67",
            "open_interest_usd": "190149081.34",
            "daily_quote_token_volume": 5000000.0,
            "daily_price_change": -5.88
        });
        apply_lighter_market_stats(&hub, &catalog, "lighter", &single);
        assert!(hub.is_fresh("lighter"));
        let got = catalog.search("BTC", &["lighter".into()]).into_iter().next().unwrap();
        assert!((got.mark_px.unwrap() - 91234.5).abs() < 1e-6);
        assert!((got.funding_1h.unwrap() - 0.000012).abs() < 1e-12);
        assert!((got.funding_apr.unwrap() - 10.512).abs() < 1e-6);
        assert!((got.open_interest_usd.unwrap() - 190149081.34).abs() < 1e-2);
        assert!((got.change_24h.unwrap() - (-0.0588)).abs() < 1e-6);

        let map = json!({
            "1": { "market_id": 1, "mark_price": "92000.0" }
        });
        apply_lighter_market_stats(&hub, &catalog, "lighter", &map);
        let got2 = catalog.search("BTC", &["lighter".into()]).into_iter().next().unwrap();
        assert!((got2.mark_px.unwrap() - 92000.0).abs() < 1e-6);
    }

    #[test]
    fn hl_all_dexs_asset_ctxs_preserves_exact_universe_order() {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(16));
        let mk = |sym: &str| crate::core::market::MarketInfo {
            exchange_id: "hyperliquid".into(),
            symbol: sym.into(),
            base_symbol: sym.into(),
            settlement_currency: "USDC".into(),
            ..Default::default()
        };
        catalog.store("hyperliquid", vec![mk("BTC"), mk("ETH"), mk("SOL")]);
        let data = json!({
            "ctxs": [
                ["", [
                    {"markPx": "100000.0", "oraclePx": "99990.0", "funding": "0.0001", "dayNtlVlm": "1000000", "openInterest": "10"},
                    {"markPx": "3000.0", "oraclePx": "2999.0", "funding": "0.0001", "dayNtlVlm": "500000", "openInterest": "100"},
                    {"markPx": "200.0", "oraclePx": "199.5", "funding": "0.0001", "dayNtlVlm": "200000", "openInterest": "1000"}
                ]]
            ]
        });
        apply_hl_all_dexs_ctxs(&hub, &catalog, &data);
        assert!((catalog.search("BTC", &["hyperliquid".into()]).into_iter().next().unwrap().mark_px.unwrap() - 100000.0).abs() < 1e-6);
        assert!((catalog.search("ETH", &["hyperliquid".into()]).into_iter().next().unwrap().mark_px.unwrap() - 3000.0).abs() < 1e-6);
        assert!((catalog.search("SOL", &["hyperliquid".into()]).into_iter().next().unwrap().mark_px.unwrap() - 200.0).abs() < 1e-6);
    }

    #[test]
    fn hl_all_dexs_asset_ctxs_survives_delisted_gaps_via_market_id() {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(16));
        // Simulate meta.universe = [BTC (idx 0), DEAD (idx 1, delisted), ETH (idx 2), DEAD2 (idx 3, delisted), SOL (idx 4)]
        let mk = |sym: &str, raw_idx: u64| crate::core::market::MarketInfo {
            exchange_id: "hyperliquid".into(),
            symbol: sym.into(),
            base_symbol: sym.into(),
            settlement_currency: "USDC".into(),
            market_id: Some(raw_idx),
            ..Default::default()
        };
        catalog.store("hyperliquid", vec![mk("BTC", 0), mk("ETH", 2), mk("SOL", 4)]);
        let data = json!({
            "ctxs": [
                ["", [
                    {"markPx": "100000.0", "oraclePx": "99990.0", "funding": "0.0001", "dayNtlVlm": "1000000", "openInterest": "10", "prevDayPx": "95000.0"},
                    {"markPx": "0.0001", "oraclePx": "0.0001", "funding": "0.0", "dayNtlVlm": "0", "openInterest": "0"},
                    {"markPx": "3000.0", "oraclePx": "2999.0", "funding": "0.0001", "dayNtlVlm": "500000", "openInterest": "100", "prevDayPx": "3000.0"},
                    {"markPx": "0.0002", "oraclePx": "0.0002", "funding": "0.0", "dayNtlVlm": "0", "openInterest": "0"},
                    {"markPx": "200.0", "oraclePx": "199.5", "funding": "0.0001", "dayNtlVlm": "200000", "openInterest": "1000", "prevDayPx": "250.0"}
                ]]
            ]
        });
        apply_hl_all_dexs_ctxs(&hub, &catalog, &data);
        let btc = catalog.search("BTC", &["hyperliquid".into()]).into_iter().next().unwrap();
        let eth = catalog.search("ETH", &["hyperliquid".into()]).into_iter().next().unwrap();
        let sol = catalog.search("SOL", &["hyperliquid".into()]).into_iter().next().unwrap();
        assert!((btc.mark_px.unwrap() - 100000.0).abs() < 1e-6);
        assert!((eth.mark_px.unwrap() - 3000.0).abs() < 1e-6);
        assert!((sol.mark_px.unwrap() - 200.0).abs() < 1e-6);
        // change_24h must be fraction (200/250 - 1 = -0.20, NOT -20.0)
        assert!((sol.change_24h.unwrap() - (-0.2)).abs() < 1e-6);
    }


    #[test]
    fn arcus_markets_ws_parses_official_schema_fields() {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(16));
        catalog.store("arcus", vec![crate::core::market::MarketInfo {
            exchange_id: "arcus".into(),
            symbol: "BTC-USD".into(),
            base_symbol: "BTC".into(),
            settlement_currency: "USDG".into(),
            ..Default::default()
        }]);
        let payload = json!({
            "1": {
                "marketDisplayName": "BTC-USD",
                "markPrice": "51836.8",
                "oraclePrice": "51828.4",
                "fundingRate": "0.0000125",
                "nextFundingAt": 1796324400,
                "volume24h": "2107.02",
                "volume24hNotional": "114194105.05",
                "openInterest": "127.635",
                "priceChange24h": "-0.1264"
            }
        });
        apply_arcus_markets(&hub, &catalog, &payload);
        assert!(hub.is_fresh("arcus"));
        let got = catalog.search("BTC", &["arcus".into()]).into_iter().next().unwrap();
        assert!((got.mark_px.unwrap() - 51836.8).abs() < 1e-6);
        assert!((got.index_px.unwrap() - 51828.4).abs() < 1e-6);
        assert!((got.volume_24h_usd.unwrap() - 114194105.05).abs() < 1e-2);
        assert_eq!(got.next_funding_time, Some(1796324400000));
        assert!((got.change_24h.unwrap() - (-0.1264)).abs() < 1e-6);
    }

    #[test]
    fn asterdex_mark_price_uses_per_symbol_funding_interval() {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(16));
        let mk = |sym: &str, h: Option<f64>| crate::core::market::MarketInfo {
            exchange_id: "asterdex".into(),
            symbol: sym.into(),
            base_symbol: sym.trim_end_matches("USDT").into(),
            settlement_currency: "USDT".into(),
            funding_interval_hours: h,
            ..Default::default()
        };
        catalog.store("asterdex", vec![
            mk("BTCUSDT", Some(8.0)),
            mk("ETHUSDT", Some(4.0)),
            mk("NEWUSDT", None),
        ]);
        let data = json!([
            {"s": "BTCUSDT", "p": "50000.0", "i": "50010.0", "r": "0.0008", "T": 1796324400000i64},
            {"s": "ETHUSDT", "p": "2000.0", "i": "2001.0", "r": "0.0004", "T": 1796324400000i64},
            {"s": "NEWUSDT", "p": "1.0", "i": "1.0", "r": "0.0004", "T": 1796324400000i64}
        ]);
        apply_asterdex_mark_prices(&hub, &catalog, &data);
        let btc = catalog.search("BTCUSDT", &["asterdex".into()]).into_iter().next().unwrap();
        let eth = catalog.search("ETHUSDT", &["asterdex".into()]).into_iter().next().unwrap();
        let unk = catalog.search("NEWUSDT", &["asterdex".into()]).into_iter().next().unwrap();
        assert!((btc.funding_1h.unwrap() - 0.0001).abs() < 1e-12);
        assert!((eth.funding_1h.unwrap() - 0.0001).abs() < 1e-12);
        assert!(unk.funding_1h.is_none());
        assert!(unk.funding_apr.is_none());
    }


    #[test]
    fn stress_10000_public_ws_parsers_all_venues() {
        let hub = MarketWsHub::new();
        let catalog = MarketCatalog::new(EventBus::new(64));
        // Seed all 6 venues with realistic metadata (including HL delisted gaps & AsterDEX mixed intervals)
        let mk = |ex: &str, sym: &str, base: &str, mid: Option<u64>, h: Option<f64>| crate::core::market::MarketInfo {
            exchange_id: ex.into(),
            symbol: sym.into(),
            base_symbol: base.into(),
            settlement_currency: "USDC".into(),
            market_id: mid,
            funding_interval_hours: h,
            ..Default::default()
        };
        catalog.store("hyperliquid", vec![mk("hyperliquid", "BTC", "BTC", Some(0), Some(1.0)), mk("hyperliquid", "ETH", "ETH", Some(2), Some(1.0))]);
        catalog.store("entropy", vec![mk("entropy", "io:NVDA", "NVDA", Some(1), Some(1.0))]);
        catalog.store("lighter", vec![mk("lighter", "ETH", "ETH", Some(0), Some(1.0)), mk("lighter", "BTC", "BTC", Some(1), Some(1.0))]);
        catalog.store("lighter_robinhood", vec![mk("lighter_robinhood", "NVDA", "NVDA", Some(7), Some(1.0))]);
        catalog.store("arcus", vec![mk("arcus", "BTC-USD", "BTC", None, Some(1.0))]);
        catalog.store("asterdex", vec![
            mk("asterdex", "BTCUSDT", "BTC", None, Some(8.0)),
            mk("asterdex", "ETHUSDT", "ETH", None, Some(4.0)),
            mk("asterdex", "UNKUSDT", "UNK", None, None),
        ]);

        // Deterministic xorshift64 PRNG for 10,000 reproducible adversarial iterations
        let mut rng: u64 = 0xDEAD_BEEF_CAFE_BABE;
        let mut next_u64 = || -> u64 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };

        for i in 0..10_000usize {
            let r = next_u64();
            let px = 1.0 + ((r % 100_000) as f64) * 0.5;
            let prev = 1.0 + (((r >> 17) % 100_000) as f64) * 0.5;
            let fr_bps = (((r >> 33) % 200) as i64 - 100) as f64; // -100..+99

            match i % 5 {
                0 => {
                    // Hyperliquid + Entropy with delisted gaps (idx 1 on HL, idx 0 on io)
                    let data = json!({
                        "ctxs": [
                            ["", [
                                {"markPx": format!("{px}"), "oraclePx": format!("{px}"), "funding": format!("{}", fr_bps * 1e-6), "dayNtlVlm": "1000000", "openInterest": "10", "prevDayPx": format!("{prev}")},
                                {"markPx": "0.0001", "oraclePx": "0.0001", "funding": "999", "dayNtlVlm": "0", "openInterest": "0"},
                                {"markPx": format!("{}", px * 0.1), "oraclePx": format!("{}", px * 0.1), "funding": "0.0001", "dayNtlVlm": "500000", "openInterest": "50", "prevDayPx": format!("{}", prev * 0.1)}
                            ]],
                            ["io", [
                                {"markPx": "0.0001"},
                                {"markPx": format!("{px}"), "oraclePx": format!("{px}"), "funding": "0.00005", "dayNtlVlm": "200000", "openInterest": "5", "prevDayPx": format!("{prev}")}
                            ]],
                            ["unknown_dex", [{"markPx": "123"}]]
                        ]
                    });
                    apply_hl_all_dexs_ctxs(&hub, &catalog, &data);
                    let btc = catalog.search("BTC", &["hyperliquid".into()]).into_iter().next().unwrap();
                    assert!((btc.mark_px.unwrap() - px).abs() < 1e-6);
                    assert!((btc.change_24h.unwrap() - (px / prev - 1.0)).abs() < 1e-9);
                }
                1 => {
                    // Lighter mainnet (single object or map) + Lighter RH
                    let oi_usd = 10_000_000.0 + (r % 5_000_000) as f64;
                    let pct_chg = ((r % 4000) as f64 - 2000.0) / 100.0; // -20%..+20%
                    let fr_pct = fr_bps * 0.0001; // e.g. 0.0012%
                    let stats = if i % 2 == 0 {
                        json!({
                            "market_id": 1,
                            "mark_price": format!("{px}"),
                            "index_price": format!("{px}"),
                            "current_funding_rate": format!("{fr_pct}"),
                            "open_interest": format!("{}", oi_usd / 2.0),
                            "open_interest_usd": format!("{oi_usd}"),
                            "daily_quote_token_volume": 5_000_000.0,
                            "daily_price_change": pct_chg
                        })
                    } else {
                        json!({
                            "1": {
                                "market_id": 1,
                                "mark_price": format!("{px}"),
                                "index_price": format!("{px}"),
                                "current_funding_rate": format!("{fr_pct}"),
                                "open_interest_usd": format!("{oi_usd}"),
                                "daily_quote_token_volume": 5_000_000.0,
                                "daily_price_change": pct_chg
                            }
                        })
                    };
                    apply_lighter_market_stats(&hub, &catalog, "lighter", &stats);
                    let btc = catalog.search("BTC", &["lighter".into()]).into_iter().next().unwrap();
                    assert!((btc.funding_1h.unwrap() - fr_pct / 100.0).abs() < 1e-12);
                    assert!((btc.open_interest_usd.unwrap() - oi_usd).abs() < 1.0);
                    assert!((btc.change_24h.unwrap() - pct_chg / 100.0).abs() < 1e-9);

                    let rh = json!({"7": {"market_id": 7, "mark_price": format!("{px}"), "open_interest_usd": "500000"}});
                    apply_lighter_market_stats(&hub, &catalog, "lighter_robinhood", &rh);
                    assert!(hub.is_fresh("lighter_robinhood"));
                }
                2 => {
                    // Arcus markets: alternate volume24hNotional present vs base volume24h fallback
                    let base_vol = 100.0 + (r % 5000) as f64;
                    let notional = base_vol * px;
                    let item = if i % 2 == 0 {
                        json!({
                            "marketDisplayName": "BTC-USD",
                            "markPrice": format!("{px}"),
                            "oraclePrice": format!("{px}"),
                            "fundingRate": "0.0000125",
                            "nextFundingAt": 1796324400,
                            "volume24h": format!("{base_vol}"),
                            "volume24hNotional": format!("{notional}"),
                            "openInterest": "100.0",
                            "priceChange24h": "-0.05"
                        })
                    } else {
                        json!({
                            "marketDisplayName": "BTC-USD",
                            "markPrice": format!("{px}"),
                            "oraclePrice": format!("{px}"),
                            "fundingRate": "0.0000125",
                            "nextFundingAt": 1796324400000i64,
                            "volume24h": format!("{base_vol}"),
                            "openInterest": "100.0",
                            "priceChange24h": "-0.05"
                        })
                    };
                    apply_arcus_markets(&hub, &catalog, &json!({"1": item}));
                    let btc = catalog.search("BTC", &["arcus".into()]).into_iter().next().unwrap();
                    assert!((btc.volume_24h_usd.unwrap() - notional).abs() < 1e-2);
                    assert_eq!(btc.next_funding_time, Some(1796324400000));
                }
                3 => {
                    // AsterDEX markPrice + miniTicker: per-symbol interval & unknown interval guard
                    let r_val = fr_bps * 1e-5;
                    let mp = json!([
                        {"s": "BTCUSDT", "p": format!("{px}"), "i": format!("{px}"), "r": format!("{r_val}"), "T": 1796324400000i64},
                        {"s": "ETHUSDT", "p": format!("{px}"), "i": format!("{px}"), "r": format!("{r_val}"), "T": 1796324400000i64},
                        {"s": "UNKUSDT", "p": format!("{px}"), "i": format!("{px}"), "r": format!("{r_val}"), "T": 1796324400000i64}
                    ]);
                    apply_asterdex_mark_prices(&hub, &catalog, &mp);
                    let btc = catalog.search("BTCUSDT", &["asterdex".into()]).into_iter().next().unwrap();
                    let eth = catalog.search("ETHUSDT", &["asterdex".into()]).into_iter().next().unwrap();
                    let unk = catalog.search("UNKUSDT", &["asterdex".into()]).into_iter().next().unwrap();
                    assert!((btc.funding_1h.unwrap() - r_val / 8.0).abs() < 1e-12);
                    assert!((eth.funding_1h.unwrap() - r_val / 4.0).abs() < 1e-12);
                    assert!(unk.funding_1h.is_none());
                    assert!(unk.funding_apr.is_none());

                    let mt = json!([{"s": "BTCUSDT", "c": format!("{px}"), "o": format!("{prev}"), "q": "999999"}]);
                    apply_asterdex_mini_tickers(&hub, &catalog, &mt);
                    let btc2 = catalog.search("BTCUSDT", &["asterdex".into()]).into_iter().next().unwrap();
                    assert!((btc2.change_24h.unwrap() - (px / prev - 1.0)).abs() < 1e-9);
                }
                _ => {
                    // Adversarial malformed / empty / garbage frames must never panic
                    let garbage = json!({"ctxs": [["", [{"markPx": "NaN", "prevDayPx": "0", "funding": "inf"}]]]});
                    apply_hl_all_dexs_ctxs(&hub, &catalog, &garbage);
                    apply_lighter_market_stats(&hub, &catalog, "lighter", &json!(null));
                    apply_arcus_markets(&hub, &catalog, &json!([{"marketDisplayName": "", "markPrice": "bad"}]));
                    apply_asterdex_mark_prices(&hub, &catalog, &json!({"not": "an_array"}));
                    apply_asterdex_mini_tickers(&hub, &catalog, &json!([{"s": "BTCUSDT", "c": "0", "o": "0"}]));
                }
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(10_000))]

        #[test]
        fn prop_rank_common_symbols_never_admits_price_mismatch_or_low_liquidity(
            pa in 0.01f64..100_000.0,
            pb in 0.01f64..100_000.0,
            va in 0.0f64..1_000_000.0,
            vb in 0.0f64..1_000_000.0,
            max_bps in 10.0f64..2000.0,
            min_vol in 0.0f64..500_000.0,
            liq_on in proptest::prelude::any::<bool>(),
        ) {
            let catalog = MarketCatalog::new(EventBus::new(16));
            let row_a = crate::core::market::MarketInfo {
                exchange_id: "arcus".into(),
                symbol: "TEST-USD".into(),
                base_symbol: "TEST".into(),
                settlement_currency: "USDG".into(),
                mark_px: Some(pa),
                volume_24h_usd: Some(va),
                ..Default::default()
            };
            let row_b = crate::core::market::MarketInfo {
                exchange_id: "lighter".into(),
                symbol: "TEST".into(),
                base_symbol: "TEST".into(),
                settlement_currency: "USDC".into(),
                mark_px: Some(pb),
                volume_24h_usd: Some(vb),
                ..Default::default()
            };
            catalog.store("arcus", vec![row_a]);
            catalog.store("lighter", vec![row_b]);
            let min_v = if liq_on && min_vol > 0.0 { Some(min_vol) } else { None };
            let ranked = catalog.rank_common_symbols_filtered("arcus", "lighter", "spread", max_bps, min_v);
            let dev = MarketCatalog::price_deviation_bps(pa, pb).unwrap_or(f64::INFINITY);
            let passes_price = dev <= max_bps;
            let passes_liq = match min_v {
                Some(mv) => va.min(vb) >= mv,
                None => true,
            };
            proptest::prop_assert_eq!(!ranked.is_empty(), passes_price && passes_liq);
        }
    }
}
