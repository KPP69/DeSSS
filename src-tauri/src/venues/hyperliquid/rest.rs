//! Hyperliquid / Entropy account reads: the REST poll loop and the
//! unified-account aggregation (mainnet perp + Entropy + spot).

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::Value;

/// Shared 3s wallet-level account snapshot cache across Hyperliquid & Entropy
/// adapters sharing the same master wallet address (eliminates duplicate
/// 3-call `/info` bursts during routine polls). Always bypassed when `force == true`
/// (WS reconnect baseline and post-trade `fetch_positions_rest`).
const WALLET_SNAP_CACHE_TTL: Duration = Duration::from_secs(3);

#[derive(Clone)]
struct CachedWalletState {
    fetched_at: Instant,
    main: Snapshot,
    io: Option<Snapshot>,
    spot: Option<Vec<SpotBalance>>,
    merged: Snapshot,
}

static WALLET_SNAP_CACHE: OnceLock<Mutex<HashMap<String, CachedWalletState>>> = OnceLock::new();
static WALLET_FETCH_LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    OnceLock::new();

fn wallet_snap_cache() -> &'static Mutex<HashMap<String, CachedWalletState>> {
    WALLET_SNAP_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn wallet_fetch_lock(addr_lower: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut map = WALLET_FETCH_LOCKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    Arc::clone(
        map.entry(addr_lower.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
    )
}

use super::{HyperliquidAdapter, Snapshot, HL_INFO_URL, POLL_INTERVAL};
use crate::bus::AppEvent;
use crate::core::error::VenueError;
use crate::core::types::{AccountLive, LivePosition};
use crate::core::util::{f64_from, live_status, now_ms, parse_finite_f64};
use crate::venues::ExchangeAdapter;

/// One spot balance row from `spotClearinghouseState`.
#[derive(Clone, Debug)]
pub(crate) struct SpotBalance {
    pub(crate) coin: String,
    pub(crate) total: f64,
    pub(crate) hold: f64,
    pub(crate) entry_ntl: f64,
}

fn parse_spot_balances(v: &Value) -> Vec<SpotBalance> {
    v["balances"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|b| {
                    let coin = b["coin"].as_str()?.to_string();
                    Some(SpotBalance {
                        coin,
                        total: f64_from(&b["total"]),
                        hold: f64_from(&b["hold"]),
                        entry_ntl: f64_from(&b["entryNtl"]),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Merge spot balances into a perp snapshot (mainnet only). Under a unified
/// account the perp `clearinghouseState` alone shows $0: the USDC pool and
/// spot holdings live in `spotClearinghouseState`, which the docs call the
/// source of truth for the trading-account balance under unified/portfolio
/// margin. Total equity = perp account value + spot USDC + spot holdings
/// valued at the live book mid (or entry notional when no book is known);
/// available = perp withdrawable + free spot USDC.
pub(crate) fn merge_spot(
    perp: Snapshot,
    spot: &[SpotBalance],
    mark: &dyn Fn(&str) -> Option<f64>,
) -> Snapshot {
    let mut snap = perp;
    // Under Hyperliquid Unified Account, isolated perp / HIP-3 (`io`) margin is
    // reflected in BOTH `clearinghouseState.accountValue` and
    // `spotClearinghouseState.USDC.hold` (included in `b.total`). Subtract the
    // overlap `b.hold.min(perp_equity)` once so unified equity is never
    // double-counted, while pure-spot accounts (`perp_equity == 0`) keep their
    // full spot USDC including open spot order holds.
    let perp_margin = snap.margin_used_usd.max(0.0);
    let mut spot_pnl = 0.0;
    for b in spot {
        if b.coin == "USDC" {
            snap.equity_usd += (b.total - b.hold.min(perp_margin)).max(0.0);
            snap.available_usd += (b.total - b.hold).max(0.0);
            continue;
        }
        if b.total == 0.0 {
            continue;
        }
        let entry = b.entry_ntl / b.total;
        let mid = mark(&b.coin).unwrap_or(entry);
        let value = mid * b.total;
        let upnl = value - b.entry_ntl;
        spot_pnl += upnl;
        snap.equity_usd += value;
        snap.positions.push(LivePosition {
            symbol: format!("{} (spot)", b.coin),
            side: "long".to_string(),
            qty: b.total,
            entry_price: entry,
            mark_price: mid,
            unrealized_pnl: upnl,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
        });
    }
    snap.pnl_usd += spot_pnl;
    snap
}

/// Add one perp snapshot into another (same master wallet, different
/// dex): equity, available margin and PnL sum, positions concatenate.
pub(crate) fn merge_perp(mut dst: Snapshot, src: Snapshot) -> Snapshot {
    dst.equity_usd += src.equity_usd;
    dst.available_usd += src.available_usd;
    dst.margin_used_usd += src.margin_used_usd;
    dst.pnl_usd += src.pnl_usd;
    dst.positions.extend(src.positions);
    dst
}

/// Check `extraAgents` response for the configured agent address's `validUntil`.
/// Returns a user-visible warning if the agent is already expired or expires within 24h.
pub(crate) fn check_extra_agents_expiry(
    v: &Value,
    agent_addr: &str,
    now_ms: i64,
) -> Option<String> {
    let arr = v.as_array()?;
    let target = agent_addr.to_lowercase();
    let entry = arr.iter().find(|a| {
        a["address"]
            .as_str()
            .is_some_and(|s| s.to_lowercase() == target)
    })?;
    let valid_until = entry["validUntil"].as_i64()?;
    if valid_until <= now_ms {
        Some(format!(
            "Hyperliquid Agent 钱包（{agent_addr}）授权已过期，请在官网重新授权"
        ))
    } else if valid_until - now_ms <= 24 * 3600 * 1000 {
        let hours = ((valid_until - now_ms) / (3600 * 1000)).max(1);
        Some(format!(
            "Hyperliquid Agent 钱包（{agent_addr}）授权将在约 {hours} 小时内过期，请及时续期"
        ))
    } else {
        None
    }
}

/// Flash-0 position stickiness: require 2 consecutive empty `assetPositions`
/// snapshots before clearing a previously non-zero position list — UNLESS
/// `live_is_empty` is already true (C5: local `apply_fill` or private WS
/// already cleared positions on an intentional close, so REST `[]` confirms
/// flat immediately instead of resurrecting the closed position).
pub(crate) fn apply_flash0_stickiness(
    prev_positions: &[LivePosition],
    live_is_empty: bool,
    new_snap: &mut Snapshot,
    empty_streak: &mut u8,
) {
    if !new_snap.positions.is_empty() || live_is_empty {
        *empty_streak = 0;
    } else if !prev_positions.is_empty() {
        *empty_streak = empty_streak.saturating_add(1);
        if *empty_streak < 2 {
            new_snap.positions = prev_positions.to_vec();
        }
    } else {
        *empty_streak = 0;
    }
}

/// Strictly parse one `clearinghouseState` object for REST polling:
/// returns `Err` when any position's `szi` is non-finite or unparseable so
/// corrupt payloads never silently drop live positions.
pub(crate) fn try_parse_clearinghouse_state(v: &Value) -> Result<Snapshot, String> {
    let margin = &v["marginSummary"];
    let equity = f64_from(&margin["accountValue"]);
    let margin_used = f64_from(&margin["totalMarginUsed"]);
    let withdrawable = f64_from(&v["withdrawable"]);
    let mut positions = Vec::new();
    let mut pnl = 0.0;
    if let Some(list) = v["assetPositions"].as_array() {
        for item in list {
            let p = &item["position"];
            if p.is_null() {
                continue;
            }
            let Some(szi) = parse_finite_f64(&p["szi"]) else {
                return Err(format!(
                    "Hyperliquid 持仓数量格式异常：coin={} szi={}",
                    p["coin"], p["szi"]
                ));
            };
            if szi == 0.0 {
                continue;
            }
            let upnl = f64_from(&p["unrealizedPnl"]);
            pnl += upnl;
            let liq_px = crate::core::market::opt_f64(&p["liquidationPx"]).filter(|v| *v > 0.0);
            let margin_used = crate::core::market::opt_f64(&p["marginUsed"]).filter(|v| *v >= 0.0);
            let is_isolated = p["leverage"]["type"]
                .as_str()
                .map(|t| t.eq_ignore_ascii_case("isolated"));
            let leverage = crate::core::market::opt_f64(&p["leverage"]["value"]).filter(|v| *v > 0.0);
            positions.push(LivePosition {
                symbol: p["coin"].as_str().unwrap_or("").to_string(),
                side: if szi >= 0.0 {
                    "long".to_string()
                } else {
                    "short".to_string()
                },
                qty: szi.abs(),
                entry_price: f64_from(&p["entryPx"]),
                mark_price: f64_from(&p["positionValue"]) / szi.abs().max(1e-12),
                unrealized_pnl: upnl,
                liquidation_price: liq_px,
                margin_used,
                is_isolated,
                leverage,
            });
        }
    }
    Ok(Snapshot {
        equity_usd: equity,
        available_usd: withdrawable,
        margin_used_usd: margin_used,
        pnl_usd: pnl,
        positions,
    })
}

/// Parse one `clearinghouseState` object (REST response or WS
/// `clearinghouseState` frame — the shapes are identical) into a
/// snapshot. Pure, so the account WS reuses it.
pub(crate) fn parse_clearinghouse_state(v: &Value) -> Snapshot {
    let margin = &v["marginSummary"];
    let equity = f64_from(&margin["accountValue"]);
    let margin_used = f64_from(&margin["totalMarginUsed"]);
    let withdrawable = f64_from(&v["withdrawable"]);
    let mut positions = Vec::new();
    let mut pnl = 0.0;
    if let Some(list) = v["assetPositions"].as_array() {
        for item in list {
            let p = &item["position"];
            if p.is_null() {
                continue;
            }
            let Some(szi) = parse_finite_f64(&p["szi"]) else {
                continue;
            };
            if szi == 0.0 {
                continue;
            }
            let upnl = f64_from(&p["unrealizedPnl"]);
            pnl += upnl;
            let liq_px = crate::core::market::opt_f64(&p["liquidationPx"]).filter(|v| *v > 0.0);
            let margin_used = crate::core::market::opt_f64(&p["marginUsed"]).filter(|v| *v >= 0.0);
            let is_isolated = p["leverage"]["type"]
                .as_str()
                .map(|t| t.eq_ignore_ascii_case("isolated"));
            let leverage = crate::core::market::opt_f64(&p["leverage"]["value"]).filter(|v| *v > 0.0);
            positions.push(LivePosition {
                symbol: p["coin"].as_str().unwrap_or("").to_string(),
                side: if szi >= 0.0 {
                    "long".to_string()
                } else {
                    "short".to_string()
                },
                qty: szi.abs(),
                entry_price: f64_from(&p["entryPx"]),
                mark_price: f64_from(&p["positionValue"]) / szi.abs().max(1e-12),
                unrealized_pnl: upnl,
                liquidation_price: liq_px,
                margin_used,
                is_isolated,
                leverage,
            });
        }
    }
    Snapshot {
        equity_usd: equity,
        available_usd: withdrawable,
        margin_used_usd: margin_used,
        pnl_usd: pnl,
        positions,
    }
}

impl HyperliquidAdapter {
    /// Latency is always one measured round-trip: the last REST request
    /// time. Frame staleness and wall-clock subtraction are never used —
    /// a stale frame timestamp is what made latency run away to 1.5M ms.
    fn latency_ms(&self) -> Option<u64> {
        crate::venues::common::latency_ms_from(&self.last_rest_rtt)
    }

    /// One console log line for the in-app drawer.
    pub(crate) fn account_tag(&self) -> String {
        self.bus.account_tag_with_exchange(&self.account_id, &self.id)
    }

    pub(crate) fn log(&self, level: &str, message: String) {
        self.bus.log(level, "账户", message);
    }

    /// D10 §6: one quantity step for a symbol, from the cached `meta`
    /// universe (`szDecimals`); None before the first order resolved
    /// an asset — no local fill can exist yet then, so nothing to
    /// compare.
    fn step_for(&self, symbol: &str) -> Option<f64> {
        for slot in [&self.asset_meta, &self.main_asset_meta] {
            let m = slot.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(m) = m.as_ref() {
                if let Some(i) = m.universe.iter().position(|n| n == symbol) {
                    return Some(10f64.powi(-(m.sz_decimals.get(i).copied().unwrap_or(0) as i32)));
                }
            }
        }
        None
    }

    pub(crate) fn publish_live(&self, source: &'static str) {
        let snap = self
            .snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let ws_healthy = self
            .ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_healthy();
        let error = self
            .last_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let ok = self.rest_ok.load(Ordering::SeqCst) || ws_healthy;
        let status = live_status(ok, error.is_some()).to_string();
        // D10 §6: flag drift bigger than one step (snapshot wins; log
        // only, never block or retry). Compared against the live map's
        // current estimate, before this replace overwrites it.
        if !self.reconcile.in_grace(&self.account_id) {
            let map = crate::core::util::read_recover(&self.live);
            if let Some(old) = map.get(&self.account_id) {
                let mut syms: Vec<&str> =
                    snap.positions.iter().map(|p| p.symbol.as_str()).collect();
                for q in &old.positions {
                    if !syms.contains(&q.symbol.as_str()) {
                        syms.push(&q.symbol);
                    }
                }
                for s in syms {
                    let signed = |ps: &[LivePosition]| {
                        ps.iter()
                            .find(|p| p.symbol == s)
                            .map(|p| if p.side == "long" { p.qty } else { -p.qty })
                            .unwrap_or(0.0)
                    };
                    let (o, n) = (signed(&old.positions), signed(&snap.positions));
                    if (o - n).abs() > self.step_for(s).unwrap_or(0.0).max(1e-9) {
                        self.log(
                            "warn",
                            format!("[REST] {} 持仓对账偏差：{s} 本地 {o:+} → 快照 {n:+}", self.account_tag()),
                        );
                    }
                }
            }
        }
        let live = AccountLive {
            account_id: self.account_id.clone(),
            adapter_id: self.id.clone(),
            wallet_key: Some(self.address.to_lowercase()),
            status,
            latency_ms: self.latency_ms(),
            equity_usd: snap.equity_usd,
            available_usd: Some(snap.available_usd),
            pnl_usd: Some(snap.pnl_usd),
            currency: "USDC".to_string(),
            positions: snap.positions,
            source: source.to_string(),
            degraded: self
                .ws_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .degraded,
            error,
            ts: now_ms(),
        };
        crate::core::util::write_recover(&self.live).insert(self.account_id.clone(), live.clone());
        self.bus.publish(AppEvent::AccountLive(live));
    }

    /// REST state changed: record it and republish.
    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        crate::venues::common::record_rest_state(&self.rest_ok, &self.last_rest_rtt, ok, rtt);
        self.publish_live("rest");
    }

    /// One REST read of clearinghouseState for one dex (`None` = mainnet
    /// perp, `Some("io")` = Entropy).
    async fn fetch_clearinghouse(&self, dex: Option<&str>) -> Result<Snapshot, String> {
        let mut body = serde_json::json!({
            "type": "clearinghouseState",
            "user": self.address,
        });
        if let Some(dex) = dex {
            body["dex"] = Value::String(dex.to_string());
        }
        let resp = crate::net::send_read(|| self.http().post(HL_INFO_URL).json(&body))
            .await
            .map_err(|e| format!("Hyperliquid 账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            return Err(format!("Hyperliquid 账户接口返回 HTTP {}", resp.status()));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("账户响应解析失败：{e}"))?;
        try_parse_clearinghouse_state(&v)
    }

    /// One REST read of spotClearinghouseState (mainnet only; the dex
    /// variant has no spot side). Returns the raw balance rows.
    async fn fetch_spot_state(&self) -> Result<Vec<SpotBalance>, String> {
        let body = serde_json::json!({ "type": "spotClearinghouseState", "user": self.address });
        let resp = crate::net::send_read(|| self.http().post(HL_INFO_URL).json(&body))
            .await
            .map_err(|e| format!("Hyperliquid 现货账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "hyperliquid spot info returned HTTP {}",
                resp.status()
            ));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("现货账户响应解析失败：{e}"))?;
        Ok(parse_spot_balances(&v))
    }

    /// Full account read: mainnet perp + Entropy (dex "io") + spot, all
    /// aggregated into one unified snapshot for this master wallet. The
    /// mainnet leg is required; the io and spot legs only warn on failure
    /// (an unused io sub-account or a missing spot pool must not hide the
    /// main account). Because both the Hyperliquid and the Entropy
    /// adapters run this same aggregation, the two sides always show the
    /// same available balance and positions.
    pub(crate) async fn fetch_account_state_with_force(
        &self,
        force: bool,
    ) -> Result<Snapshot, String> {
        let addr_key = self.address.to_lowercase();
        if !force {
            if let Some(hit) = wallet_snap_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&addr_key)
                .filter(|c| c.fetched_at.elapsed() < WALLET_SNAP_CACHE_TTL)
                .cloned()
            {
                let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
                legs.main = Some(hit.main);
                if let Some(io_snap) = hit.io {
                    legs.io = Some(io_snap);
                }
                if let Some(rows) = hit.spot {
                    legs.spot = Some(rows);
                }
                return Ok(hit.merged);
            }
        }
        let lock = wallet_fetch_lock(&addr_key);
        let _guard = lock.lock().await;
        if !force {
            if let Some(hit) = wallet_snap_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&addr_key)
                .filter(|c| c.fetched_at.elapsed() < WALLET_SNAP_CACHE_TTL)
                .cloned()
            {
                let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
                legs.main = Some(hit.main);
                if let Some(io_snap) = hit.io {
                    legs.io = Some(io_snap);
                }
                if let Some(rows) = hit.spot {
                    legs.spot = Some(rows);
                }
                return Ok(hit.merged);
            }
        }
        let (main, io, spot) = tokio::join!(
            self.fetch_clearinghouse(None),
            self.fetch_clearinghouse(Some("io")),
            self.fetch_spot_state(),
        );
        let main_snap = main?;
        let mut snap = main_snap.clone();
        // Keep the per-leg snapshots for the WS merge —
        // a WS frame replaces one dex leg, the other legs stay as the
        // last REST poll left them. A failed leg keeps its old value,
        // never a zeroed one.
        let io_ok = io.as_ref().ok().cloned();
        let spot_ok = spot.as_ref().ok().cloned();
        {
            let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
            legs.main = Some(main_snap.clone());
            if let Some(io_snap) = &io_ok {
                legs.io = Some(io_snap.clone());
            }
            if let Some(rows) = &spot_ok {
                legs.spot = Some(rows.clone());
            }
        }
        match io {
            Ok(io_snap) => snap = merge_perp(snap, io_snap),
            Err(e) => {
                // Ensure an initial `io` REST failure does not block `main` WS publishing.
                let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
                legs.io.get_or_insert_with(Snapshot::default);
                drop(legs);
                self.log("warn", format!("[REST] {} Entropy 账户读取失败，暂用主盘：{e}", self.account_tag()));
            }
        }
        match spot {
            Ok(spot) => {
                // No book is subscribed any more, so spot holdings are
                // valued at their entry notional (unrealised PnL 0) until
                // a live mark exists.
                snap = merge_spot(snap, &spot, &|_| None);
            }
            Err(e) => {
                self.log("warn", format!("[REST] {} 现货账户读取失败，暂用永续仓位：{e}", self.account_tag()));
            }
        }
        // Never poison the shared wallet cache with a partial snapshot when the
        // `io` (Entropy) leg failed to load.
        if io_ok.is_some() {
            wallet_snap_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(
                    addr_key,
                    CachedWalletState {
                        fetched_at: Instant::now(),
                        main: main_snap,
                        io: io_ok,
                        spot: spot_ok,
                        merged: snap.clone(),
                    },
                );
        }
        Ok(snap)
    }

    pub(crate) async fn poll_account_force(&self) {
        self.poll_account_inner(true).await;
    }

    async fn poll_account_inner(&self, force: bool) {
        // Post-fill grace (spec §3): a regular poll landing inside the window
        // would return a pre-fill snapshot and overwrite the fresh local
        // estimate — skip unless `force == true` (WS reconnect baseline, C6).
        if !force && self.reconcile.in_grace(&self.account_id) {
            return;
        }
        *self.last_poll.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        let started = Instant::now();
        match self.fetch_account_state_with_force(force).await {
            Ok(mut snap) => {
                // Post-await grace recheck: if a fill landed while this REST
                // request was in flight, never overwrite the fresh post-fill live state.
                if !force && self.reconcile.in_grace(&self.account_id) {
                    return;
                }
                let live_is_empty = crate::core::util::read_recover(&self.live)
                    .get(&self.account_id)
                    .map(|l| l.positions.is_empty())
                    .unwrap_or(false);
                let mut guard = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                let mut streak = self
                    .empty_pos_streak
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                apply_flash0_stickiness(&guard.positions, live_is_empty, &mut snap, &mut streak);
                *guard = snap;
                drop(streak);
                drop(guard);
                // D10 §5: stamp snapshot receipt with request start time so fills
                // executed while the REST poll was in flight are never dropped.
                self.orders.note_snapshot(&self.account_id, started);
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
                self.set_rest(true, Some(started.elapsed()));
            }
            Err(e) => {
                self.log("error", format!("[REST] {} 账户轮询失败：{e}", self.account_tag()));
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(e);
                self.set_rest(false, None);
            }
        }
    }

    /// Unified REST reconciliation loop (`reconcile/`):
    /// - Healthy WS → every 20s reconcile balances + positions + open orders + unresolved orders.
    /// - Degraded WS → 1s takeover for balances/positions + open orders every 5 ticks (~5s).
    pub(crate) async fn rest_loop(&self) {
        crate::reconcile::run_account_reconcile_loop(
            &self.account_id,
            POLL_INTERVAL,
            &self.running,
            &self.wake,
            &self.stop,
            &self.last_poll,
            &self.reconcile,
            || self.ws_healthy(),
            |force| self.poll_account_inner(force),
            || async {
                let _ = crate::reconcile::sync_open_orders_for_adapter(
                    self,
                    &self.orders,
                    Some(self.sync.as_ref()),
                    &self.bus,
                    &self.account_id,
                )
                .await;
            },
        )
        .await;
    }

    /// Non-blocking `extraAgents` expiry preflight on `connect()`.
    pub(crate) fn spawn_agent_expiry_preflight(&self) {
        let Some(agent_addr) = self.agent_address.clone() else {
            return;
        };
        let http = self.http();
        let bus = self.bus.clone();
        let address = self.address.clone();
        let adapter_name = self.name().to_string();
        tokio::spawn(async move {
            let body = serde_json::json!({
                "type": "extraAgents",
                "user": address,
            });
            if let Ok(resp) = crate::net::send_read(|| http.post(HL_INFO_URL).json(&body)).await {
                if resp.status().is_success() {
                    if let Ok(v) = resp.json::<Value>().await {
                        if let Some(warn_msg) =
                            check_extra_agents_expiry(&v, &agent_addr, now_ms())
                        {
                            bus.log("warn", "账户", format!("[REST] {adapter_name} {warn_msg}"));
                        }
                    }
                }
            }
        });
    }

    /// One `/info` read (read-only: retry-once via `send_read`).
    pub(crate) async fn post_info(&self, body: Value) -> Result<Value, VenueError> {
        let resp = crate::net::send_read(|| self.http().post(HL_INFO_URL).json(&body))
            .await
            .map_err(|e| VenueError::transport(format!("Hyperliquid 查询失败：{e}")))?;
        if !resp.status().is_success() {
            return Err(VenueError::transport(format!(
                "Hyperliquid 查询返回 HTTP {}",
                resp.status()
            )));
        }
        resp.json()
            .await
            .map_err(|e| VenueError::transport(format!("Hyperliquid 响应解析失败：{e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::reconcile::ReconcileState;
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    #[test]
    fn merge_perp_adds_two_dex_snapshots() {
        let main = Snapshot {
            equity_usd: 1000.0,
            available_usd: 800.0,
            margin_used_usd: 200.0,
            pnl_usd: 10.0,
            positions: vec![LivePosition {
                symbol: "BTC".to_string(),
                side: "long".to_string(),
                qty: 0.1,
                entry_price: 58000.0,
                mark_price: 58100.0,
                unrealized_pnl: 10.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
            }],
        };
        let io = Snapshot {
            equity_usd: 200.0,
            available_usd: 150.0,
            margin_used_usd: 50.0,
            pnl_usd: -5.0,
            positions: vec![LivePosition {
                symbol: "io:NVDA".to_string(),
                side: "short".to_string(),
                qty: 2.0,
                entry_price: 143.0,
                mark_price: 140.0,
                unrealized_pnl: 6.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
            }],
        };
        let merged = merge_perp(main, io);
        assert!((merged.equity_usd - 1200.0).abs() < 1e-9);
        assert!((merged.available_usd - 950.0).abs() < 1e-9);
        assert!((merged.pnl_usd - 5.0).abs() < 1e-9);
        assert_eq!(merged.positions.len(), 2);
    }

    #[test]
    fn spot_merge_adds_usdc_and_valued_holdings_to_unified_equity() {
        let perp = Snapshot {
            equity_usd: 0.0,
            available_usd: 0.0,
            margin_used_usd: 0.0,
            pnl_usd: 0.0,
            positions: vec![],
        };
        let spot = vec![
            SpotBalance {
                coin: "USDC".to_string(),
                total: 100.0,
                hold: 5.0,
                entry_ntl: 0.0,
            },
            SpotBalance {
                coin: "BTC".to_string(),
                total: 0.1,
                hold: 0.0,
                entry_ntl: 6000.0,
            },
        ];
        let mark = |coin: &str| if coin == "BTC" { Some(65000.0) } else { None };
        let merged = merge_spot(perp, &spot, &mark);
        assert!((merged.equity_usd - 6600.0).abs() < 1e-6);
        assert!((merged.available_usd - 95.0).abs() < 1e-6);
        assert!((merged.pnl_usd - 500.0).abs() < 1e-6);
        assert_eq!(merged.positions.len(), 1);
        assert_eq!(merged.positions[0].symbol, "BTC (spot)");
        assert!((merged.positions[0].entry_price - 60000.0).abs() < 1e-6);
        assert!((merged.positions[0].mark_price - 65000.0).abs() < 1e-6);
    }

    #[test]
    fn spot_merge_does_not_double_count_unified_perp_margin() {
        // Real unified-account case: io isolated margin ($18.10) with -$0.03 uPnL
        // (accountValue = $18.07, totalMarginUsed = $18.10) + free spot $1.48.
        let perp = Snapshot {
            equity_usd: 18.07,
            available_usd: 0.0,
            margin_used_usd: 18.10,
            pnl_usd: -0.03,
            positions: vec![],
        };
        let spot = vec![SpotBalance {
            coin: "USDC".to_string(),
            total: 19.58,
            hold: 18.10,
            entry_ntl: 0.0,
        }];
        let merged = merge_spot(perp, &spot, &|_| None);
        assert!((merged.equity_usd - 19.55).abs() < 1e-6);
        assert!((merged.available_usd - 1.48).abs() < 1e-6);

        // I3 counterexample: $50 spot limit-order hold + $18 io margin with +$100 uPnL
        // (perp equity = 118, margin_used = 18, spot total = 100, spot hold = 68).
        // Exact equity = 118 + (100 - 18) = 200; free = 32.
        let perp2 = Snapshot {
            equity_usd: 118.0,
            available_usd: 0.0,
            margin_used_usd: 18.0,
            pnl_usd: 100.0,
            positions: vec![],
        };
        let spot2 = vec![SpotBalance {
            coin: "USDC".to_string(),
            total: 100.0,
            hold: 68.0,
            entry_ntl: 0.0,
        }];
        let merged2 = merge_spot(perp2, &spot2, &|_| None);
        assert!((merged2.equity_usd - 200.0).abs() < 1e-6);
        assert!((merged2.available_usd - 32.0).abs() < 1e-6);
    }

    #[test]
    fn spot_merge_without_mark_falls_back_to_entry_notional() {
        let perp = Snapshot::default();
        let spot = vec![SpotBalance {
            coin: "SOL".to_string(),
            total: 2.0,
            hold: 0.0,
            entry_ntl: 300.0,
        }];
        let merged = merge_spot(perp, &spot, &|_| None);
        assert!((merged.equity_usd - 300.0).abs() < 1e-6);
        assert!((merged.pnl_usd - 0.0).abs() < 1e-6);
    }

    /// D8: the wallet key is the lowercased address, so the same
    /// wallet saved with different cases dedupes to one entry.
    #[test]
    fn publish_live_lowercases_the_wallet_key() {
        let live = Arc::new(RwLock::new(HashMap::new()));
        let adapter = HyperliquidAdapter::new(
            "hyperliquid",
            None,
            "0xAbC123".to_string(),
            "acc-1".to_string(),
            EventBus::new(16),
            live.clone(),
            Arc::new(ReconcileState::new()),
            None,
            Arc::new(crate::store::orders::OrderStore::new()),
            Arc::new(crate::market::sync::SyncManager::new()),
        );
        adapter.publish_live("rest");
        assert_eq!(
            live.read()
                .unwrap()
                .get("acc-1")
                .unwrap()
                .wallet_key
                .as_deref(),
            Some("0xabc123")
        );
    }

    #[test]
    fn flash0_stickiness_requires_two_consecutive_empty_snapshots() {
        let prev = vec![LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty: 0.1,
            entry_price: 90000.0,
            mark_price: 90000.0,
            unrealized_pnl: 0.0,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
        }];
        let mut streak = 0u8;
        let mut snap1 = Snapshot::default();
        apply_flash0_stickiness(&prev, false, &mut snap1, &mut streak);
        assert_eq!(streak, 1);
        assert_eq!(snap1.positions.len(), 1, "first empty poll must keep previous positions");

        let mut snap2 = Snapshot::default();
        apply_flash0_stickiness(&snap1.positions, false, &mut snap2, &mut streak);
        assert_eq!(streak, 2);
        assert!(snap2.positions.is_empty(), "second consecutive empty poll clears positions");

        // C5: when local `AccountLive` is already flat (intentional close),
        // single empty REST snapshot confirms flat immediately without resurrecting.
        let mut streak3 = 0u8;
        let mut snap3 = Snapshot::default();
        apply_flash0_stickiness(&prev, true, &mut snap3, &mut streak3);
        assert_eq!(streak3, 0);
        assert!(snap3.positions.is_empty(), "intentional close must not be resurrected by flash-0");
    }

    #[test]
    fn extra_agents_expiry_warns_on_expired_or_expiring_soon() {
        let now = 1_700_000_000_000i64;
        let agents = serde_json::json!([
            {"address": "0xAAA", "validUntil": now - 1000},
            {"address": "0xBBB", "validUntil": now + 6 * 3600 * 1000},
            {"address": "0xCCC", "validUntil": now + 7 * 24 * 3600 * 1000}
        ]);
        let expired = check_extra_agents_expiry(&agents, "0xaaa", now).unwrap();
        assert!(expired.contains("已过期"));
        let soon = check_extra_agents_expiry(&agents, "0xbbb", now).unwrap();
        assert!(soon.contains("过期"));
        assert!(check_extra_agents_expiry(&agents, "0xccc", now).is_none());
    }

    #[test]
    fn try_parse_clearinghouse_rejects_non_finite_or_malformed_szi() {
        for bad_szi in [
            serde_json::json!("NaN"),
            serde_json::json!("Infinity"),
            serde_json::json!("1,000"),
            serde_json::Value::Null,
        ] {
            let v = serde_json::json!({
                "marginSummary": {"accountValue": "1000", "totalMarginUsed": "100"},
                "withdrawable": "900",
                "assetPositions": [
                    {"position": {"coin": "BTC", "szi": bad_szi, "entryPx": "90000", "positionValue": "9000", "unrealizedPnl": "0"}}
                ]
            });
            assert!(
                try_parse_clearinghouse_state(&v).is_err(),
                "bad szi must return Err instead of silently dropping live position"
            );
        }
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{apply_flash0_stickiness, merge_perp, merge_spot, SpotBalance};
    use crate::core::types::LivePosition;
    use crate::venues::hyperliquid::Snapshot;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn p_i3_hl_unified_equity_conservation(
            margin_1 in 0.0f64..5_000.0,
            margin_2 in 0.0f64..5_000.0,
            upnl_1 in -4_000.0f64..4_000.0,
            upnl_2 in -4_000.0f64..4_000.0,
            free_spot in 0.0f64..20_000.0,
        ) {
            let total_margin = margin_1 + margin_2;
            let spot_total = total_margin + free_spot;

            let p1 = Snapshot {
                equity_usd: margin_1 + upnl_1,
                available_usd: 0.0,
                margin_used_usd: margin_1,
                pnl_usd: upnl_1,
                positions: vec![],
            };
            let p2 = Snapshot {
                equity_usd: margin_2 + upnl_2,
                available_usd: 0.0,
                margin_used_usd: margin_2,
                pnl_usd: upnl_2,
                positions: vec![],
            };
            let spot = vec![SpotBalance {
                coin: "USDC".to_string(),
                total: spot_total,
                hold: total_margin,
                entry_ntl: 0.0,
            }];
            let merged = merge_spot(merge_perp(p1, p2), &spot, &|_| None);

            let expected_eq = spot_total + upnl_1 + upnl_2;
            prop_assert!(
                (merged.equity_usd - expected_eq).abs() < 1e-6,
                "got {}, expected {}",
                merged.equity_usd,
                expected_eq
            );
            prop_assert!((merged.available_usd - free_spot).abs() < 1e-6);

            let pure_spot = merge_spot(Snapshot::default(), &spot, &|_| None);
            prop_assert!((pure_spot.equity_usd - spot_total).abs() < 1e-6);
        }

        #[test]
        fn prop_flash0_never_resurrects_intentional_close(
            qty in 0.01f64..100.0,
            px in 1.0f64..100_000.0,
            live_is_empty in any::<bool>(),
        ) {
            let prev = vec![LivePosition {
                symbol: "BTC".to_string(),
                side: "long".to_string(),
                qty,
                entry_price: px,
                mark_price: px,
                unrealized_pnl: 0.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
            }];
            let mut streak = 0u8;
            let mut snap = Snapshot::default();
            apply_flash0_stickiness(&prev, live_is_empty, &mut snap, &mut streak);
            if live_is_empty {
                prop_assert!(snap.positions.is_empty(), "C5: intentional close must stay flat");
                prop_assert_eq!(streak, 0);
            } else {
                prop_assert_eq!(snap.positions.len(), 1, "single REST glitch must keep open position");
                prop_assert_eq!(streak, 1);
            }
        }
    }
}
