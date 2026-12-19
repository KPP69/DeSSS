use crate::AppState;
use std::sync::Arc;
use tauri::{AppHandle, Emitter, State};

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AppInfo {
    pub name: String,
    pub version: String,
    pub data_dir: String,
    pub db_path: String,
    pub portable: bool,
}
#[tauri::command]
pub fn get_app_info(state: State<'_, Arc<AppState>>) -> AppInfo {
    AppInfo {
        name: "DeUn".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        data_dir: state.paths.data_dir.display().to_string(),
        db_path: state.paths.db_path.display().to_string(),
        portable: true,
    }
}
pub fn spawn_bus_forwarder(handle: AppHandle, state: Arc<AppState>) {
    tauri::async_runtime::spawn(async move {
        let mut rx = state.bus.subscribe();
        let mut book_rx = state.bus.subscribe_books();
        // Announce the console pipeline itself, after subscribing: if
        // this line shows up in the drawer, the whole log path works.
        // (A log published before subscribe would be lost.)
        state.bus.log(
            "debug",
            "系统",
            format!(
                "[系统就绪] 控制台已连接 · 代理：{}",
                crate::net::proxy::resolve_proxy().unwrap_or_else(|| "直连".to_string())
            ),
        );
        // B8 + P4: Coalesce high-frequency orderbook frames into a single
        // batched `market://books` emit every 33ms (30fps) to the WebView,
        // while keeping AccountLive / OrderUpdate / Log / CatalogUpdated immediate.
        let mut dirty_books: std::collections::HashMap<
            (String, String),
            Arc<crate::core::types::OrderBook>,
        > = std::collections::HashMap::new();
        let mut flush_tick = tokio::time::interval(std::time::Duration::from_millis(33));
        flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = flush_tick.tick(), if !dirty_books.is_empty() => {
                    let drained: Vec<Arc<crate::core::types::OrderBook>> =
                        dirty_books.drain().map(|(_, book)| book).collect();
                    if !drained.is_empty() {
                        let batch: Vec<&crate::core::types::OrderBook> =
                            drained.iter().map(|b| &**b).collect();
                        let _ = handle.emit("market://books", &batch);
                    }
                }
                book = book_rx.recv() => {
                    match book {
                        Ok(b) => {
                            dirty_books.insert((b.adapter_id.clone(), b.symbol.clone()), b);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!(
                                "[bus] book forwarder lagged, skipped {n} book updates; re-hydrating snapshot"
                            );
                            for b in state.bus.snapshot_books_arc() {
                                dirty_books.insert((b.adapter_id.clone(), b.symbol.clone()), b);
                            }
                            continue;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
                recv = rx.recv() => match recv {
                    Ok(ev) => match ev {
                        crate::bus::AppEvent::Book(b) => {
                            dirty_books.insert((b.adapter_id.clone(), b.symbol.clone()), Arc::new(b));
                        }
                        crate::bus::AppEvent::AccountLive(a) => {
                            let _ = handle.emit("account://live", a);
                        }
                        crate::bus::AppEvent::OrderUpdate(o) => {
                            let _ = handle.emit("order://update", o);
                        }
                        crate::bus::AppEvent::Log(line) => {
                            let _ = handle.emit("app://log", line);
                        }
                        crate::bus::AppEvent::CatalogUpdated => {
                            let _ = handle.emit("catalog://updated", ());
                        }
                    },
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!("[bus] forwarder lagged, skipped {n} events");
                        continue;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    });
}

// ---- Runtime snapshot + proxy settings ----

/// Latest in-memory books + account states + recent logs, for the
/// frontend to show numbers immediately after a refresh instead of
/// waiting for the next REST poll.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeSnapshot {
    pub books: Vec<crate::core::types::OrderBook>,
    pub live: Vec<crate::core::types::AccountLive>,
    pub logs: Vec<crate::bus::LogEntry>,
}

#[tauri::command]
pub fn get_runtime_snapshot(state: State<'_, Arc<AppState>>) -> RuntimeSnapshot {
    RuntimeSnapshot {
        books: state.bus.snapshot_books(),
        live: state.sync.live_states(),
        logs: state.bus.snapshot_logs(),
    }
}

/// Effective proxy: the user-configured one plus what is actually in
/// effect (custom file > env vars > Windows system proxy).
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyState {
    pub custom: Option<String>,
    pub effective: Option<String>,
}

#[tauri::command]
pub fn get_proxy() -> ProxyState {
    let custom = crate::net::proxy::read_proxy_file_pub();
    ProxyState {
        custom,
        effective: crate::net::proxy::resolve_proxy(),
    }
}

/// Set (or clear with an empty string) the custom local proxy, e.g.
/// `http://127.0.0.1:7897` for Clash Verge. Resets the shared HTTP client,
/// reconnects public & private WS streams, and clears catalog error backoffs
/// so all connected adapters pick up the new proxy immediately.
#[tauri::command]
pub fn set_proxy(state: State<'_, Arc<AppState>>, url: String) -> Result<ProxyState, String> {
    let trimmed = url.trim();
    crate::net::proxy::write_proxy_file(if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    })?;
    crate::net::reset_http_client();
    state.streams.reconnect_all();
    state.sync.reconnect_all_ws();
    state.catalog.clear_error_backoffs();
    Ok(ProxyState {
        custom: crate::net::proxy::read_proxy_file_pub(),
        effective: crate::net::proxy::resolve_proxy(),
    })
}
