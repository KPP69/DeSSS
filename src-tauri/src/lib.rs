pub mod accounts;
pub mod bus;
pub mod commands;
pub mod core;
pub mod data_engine;
pub mod execution;
pub mod logging;
pub mod market;
pub mod net;
pub mod portable;
pub mod store;
pub mod strategy;
pub mod vault;
pub mod venues;

#[cfg(test)]
mod core_props;
#[cfg(test)]
mod v4_props;
#[cfg(test)]
mod v5_props;
#[cfg(test)]
mod v6_props;

use std::sync::Arc;
use std::time::Duration;

use bus::EventBus;
use market::catalog::MarketCatalog;
use market::sync::SyncManager;
use portable::PortablePaths;
use store::orders::OrderStore;

pub struct AppState {
    pub paths: PortablePaths,
    pub bus: EventBus,
    pub db: Arc<data_engine::DataEngine>,
    pub vault: Arc<vault::VaultHandle>,
    pub sync: Arc<SyncManager>,
    pub catalog: Arc<MarketCatalog>,
    pub streams: Arc<data_engine::realtime::RealtimeEngine>,
    /// Order records + fills (memory cache + SQLite `order_history`
    /// for terminal orders; the exchange is the source of truth).
    pub orders: Arc<OrderStore>,
    /// Per-instance strategy runtime stats (memory only; the runner
    /// writes them, `list_strategies` reads them).
    pub strategy_stats: crate::strategy::StrategyStatsMap,
    /// Graceful shutdown barrier for the strategy runner (C17).
    pub runner_shutdown: Arc<crate::core::types::ShutdownBarrier>,
    /// Shared active trade rounds so manual `close_strategy_positions` clears
    /// the strategy's open-round state atomically (I2).
    pub open_rounds:
        Arc<std::sync::Mutex<std::collections::HashMap<String, crate::strategy::runner::OpenRound>>>,
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    // First thing: route every panic to ./data/logs/crash.log (portable dir),
    // so failures during init or in setup() are never silent.
    portable::install_panic_hook();
    // Install `ring` as the process-wide rustls CryptoProvider before any
    // HTTP (reqwest) or WS (tokio-rustls) client is built.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let paths = PortablePaths::resolve();
    paths.ensure_dirs().expect("create ./data");
    // File logging first (PR-0.3): ./data/logs/app.log, 5 MB x 2
    // rolling. Best-effort — a failure only drops log lines.
    logging::init(&paths.log_dir);
    let db = Arc::new(data_engine::DataEngine::open(paths.clone()).expect("open desss.db"));
    // The vault never aborts startup: if vault.enc is corrupted or vault.key
    // is missing, the handle keeps the error and account commands surface it,
    // while the original files stay untouched.
    let vault = Arc::new(vault::VaultHandle::open(&paths));
    if let Some(err) = vault.init_error() {
        eprintln!("[vault] running with vault unavailable: {err}");
    }
    // 4096: the bus carries high-frequency book frames; a burst must lag
    // the forwarder, never kill it (see spawn_bus_forwarder).
    let bus = EventBus::new(4096);
    let sync = Arc::new(SyncManager::new());
    let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
    let streams = Arc::new(data_engine::realtime::RealtimeEngine::new(
        bus.clone(),
        catalog.clone(),
        Some(sync.clone()),
    ));
    let orders = Arc::new(OrderStore::with_runtime(db.clone(), bus.clone()));
    let strategy_stats = crate::strategy::StrategyStatsMap::default();
    let runner_shutdown = crate::core::types::ShutdownBarrier::new();
    let open_rounds = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    let state = Arc::new(AppState {
        paths,
        bus,
        db,
        vault,
        sync,
        catalog,
        streams,
        orders,
        strategy_stats,
        runner_shutdown,
        open_rounds,
    });
    let s2 = state.clone();
    let sync_state = state.clone();
    let catalog_state = state.clone();
    let strategy_state = state.clone();
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .manage(state)
        .setup(move |app| {
            // Defer 90-day SQLite retention pruning off the main thread so
            // window creation is never blocked on startup.
            {
                let prune_db = s2.db.clone();
                tauri::async_runtime::spawn(async move {
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = crate::strategy::premium::prune_old(&prune_db);
                        prune_db.prune_order_history(90);
                        let _ = prune_db.prune_strategy_records(90);
                    })
                    .await;
                });
            }
            // Open-orders sync: reconcile each connected trading venue's
            // open orders with the exchange (see `execution::sync_open_orders`).
            // Cadence: degraded → every 10s (REST fallback); healthy → every 60s.
            {
                let state = sync_state.clone();
                tauri::async_runtime::spawn(async move {
                    let mut tick = tokio::time::interval(Duration::from_secs(10));
                    let mut last_sync: std::collections::HashMap<String, std::time::Instant> =
                        std::collections::HashMap::new();
                    loop {
                        tick.tick().await;
                        let deps = crate::execution::ExecDeps {
                            orders: state.orders.clone(),
                            sync: state.sync.clone(),
                            streams: state.streams.clone(),
                            catalog: state.catalog.clone(),
                            bus: state.bus.clone(),
                        };
                        for (account_id, exchange_id) in state.sync.connected_accounts() {
                            let caps = crate::venues::all()
                                .iter()
                                .find(|v| v.id() == exchange_id.as_str())
                                .map(|v| v.capabilities());
                            let Some(caps) = caps else {
                                continue;
                            };
                            if !caps.trading {
                                continue;
                            }
                            let degraded = state
                                .sync
                                .adapter(&account_id)
                                .map(|a| a.ws_degraded())
                                .unwrap_or(false);
                            let needs_fast_poll = !caps.account_ws || degraded;
                            let due = last_sync
                                .get(&account_id)
                                .map(|t| t.elapsed() >= Duration::from_secs(60))
                                .unwrap_or(true);
                            if !needs_fast_poll && !due {
                                continue;
                            }
                            let _ = crate::execution::sync_open_orders(&deps, &account_id).await;
                            last_sync.insert(account_id, std::time::Instant::now());
                        }
                    }
                });
            }
            // Portable WebView2 cache: the main window is created here (not
            // from the static `windows` array in tauri.conf.json) so its
            // user-data directory can be forced to exe-adjacent
            // ./data/webview, leaving no browser cache on C:.
            tauri::WebviewWindowBuilder::new(
                app,
                "main",
                tauri::WebviewUrl::App("index.html".into()),
            )
            .title("DeSSS")
            .inner_size(1280.0, 800.0)
            .min_inner_size(960.0, 640.0)
            .data_directory(portable::data_dir().join("webview"))
            .build()?;
            let handle = app.handle().clone();
            commands::spawn_bus_forwarder(handle, s2.clone());
            // Market catalog background refresh (PR-0.3): one async
            // refresh at startup, then every 12h. Search never waits
            // for it — the catalog is SQLite-backed, and the page
            // re-searches once per `CatalogUpdated` event. Same spawn
            // rule as the sampler above.
            {
                let state = catalog_state.clone();
                tauri::async_runtime::spawn(async move {
                    let ids: Vec<String> = crate::venues::all()
                        .iter()
                        .map(|v| v.id().to_string())
                        .collect();
                    state.catalog.refresh_exchanges(&ids, false).await;
                    // Phase 3: spawn 1 shared Public WS 2 (Market Data WS) per exchange
                    // feeding MarketCatalog directly; 10s REST batch quotes act purely
                    // as automatic fallback for any exchange whose WS 2 is disconnected.
                    let market_ws = crate::market::market_ws::MarketWsHub::new();
                    market_ws.spawn_all(state.catalog.clone(), state.bus.clone());
                    let quote_catalog = state.catalog.clone();
                    let quote_ids = ids.clone();
                    tauri::async_runtime::spawn(async move {
                        let mut tick = tokio::time::interval(Duration::from_secs(10));
                        tick.tick().await;
                        loop {
                            tick.tick().await;
                            let fallback_ids: Vec<String> = quote_ids
                                .iter()
                                .filter(|id| !market_ws.is_fresh(id))
                                .cloned()
                                .collect();
                            if !fallback_ids.is_empty() {
                                quote_catalog.refresh_quotes(&fallback_ids, false).await;
                            }
                        }
                    });
                    loop {
                        tokio::time::sleep(Duration::from_secs(12 * 3600)).await;
                        state.catalog.refresh_exchanges(&ids, false).await;
                    }
                });
            }
            // Strategy runner (Phase 3.1): one task, 200ms rounds
            // over the enabled spread instances. Same spawn rule as
            // the sampler above.
            {
                let state = strategy_state.clone();
                tauri::async_runtime::spawn(async move {
                    let mut deps = crate::strategy::runner::RunnerDeps::new(
                        crate::execution::ExecDeps {
                            orders: state.orders.clone(),
                            sync: state.sync.clone(),
                            streams: state.streams.clone(),
                            catalog: state.catalog.clone(),
                            bus: state.bus.clone(),
                        },
                        state.db.clone(),
                        state.strategy_stats.clone(),
                    );
                    deps.shutdown = state.runner_shutdown.clone();
                    deps.open_rounds = state.open_rounds.clone();
                    crate::strategy::runner::run(deps).await;
                });
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::system::get_app_info,
            commands::accounts::list_accounts,
            commands::accounts::create_account,
            commands::accounts::update_account,
            commands::accounts::delete_account,
            commands::accounts::get_vault_status,
            commands::accounts::connect_account,
            commands::accounts::disconnect_account,
            commands::accounts::list_account_live,
            commands::system::get_runtime_snapshot,
            commands::system::get_proxy,
            commands::system::set_proxy,
            commands::market::search_market_info,
            commands::market::refresh_market_catalog,
            commands::market::refresh_quotes,
            commands::market::get_catalog_status,
            commands::market::get_venue_schemas,
            commands::market::set_stream_symbols,
            commands::market::rank_common_symbols,
            commands::orders::place_order,
            commands::orders::cancel_order,
            commands::orders::list_open_orders,
            commands::orders::list_order_records,
            commands::orders::list_order_fills,
            commands::strategy::list_strategies,
            commands::strategy::save_strategy,
            commands::strategy::set_strategy_enabled,
            commands::strategy::delete_strategy,
            commands::strategy::analyze_premium,
            commands::strategy::disable_all_strategies,
            commands::strategy::list_strategy_records,
            commands::strategy::close_strategy_positions
        ])
        .build(tauri::generate_context!())
        .expect("error while building DeSSS")
        .run(|app_handle, event| {
            if let tauri::RunEvent::Exit = event {
                use tauri::Manager;
                if let Some(state) = app_handle.try_state::<Arc<AppState>>() {
                    // C17: stop strategy runner and drain in-flight rounds
                    // before aborting/disconnecting venue sync adapters.
                    state.runner_shutdown.request_stop();
                    tauri::async_runtime::block_on(
                        state.runner_shutdown.wait_drained(Duration::from_secs(7)),
                    );
                    for (account_id, _) in state.sync.connected_accounts() {
                        state.sync.abort_task(&account_id);
                        if let Some(adapter) = state.sync.remove(&account_id) {
                            tauri::async_runtime::block_on(async {
                                let _ = tokio::time::timeout(
                                    Duration::from_secs(2),
                                    adapter.disconnect(),
                                )
                                .await;
                            });
                        }
                        state.sync.remove_live(&account_id);
                    }
                }
            }
        });
}
