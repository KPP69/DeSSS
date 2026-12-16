use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::sync::Mutex;

pub mod realtime;

use crate::portable::PortablePaths;

/// Persisted closed-round PnL & execution summary for a strategy instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StrategyRecord {
    pub id: String,
    pub strategy_id: String,
    pub strategy_kind: String,
    pub symbol: String,
    pub exchange_a: String,
    pub exchange_b: String,
    pub opened_at: i64,
    pub closed_at: i64,
    pub notional_usd: f64,
    pub fee_usd: f64,
    pub net_pnl_usd: f64,
    pub return_pct: f64,
    pub close_reason: String,
}

enum OrderWriteCmd {
    Save(Box<crate::core::types::OrderInfo>),
    SaveFills {
        cloid: String,
        replace_local: bool,
        fills: Vec<crate::core::types::TradeInfo>,
    },
    Flush(std::sync::mpsc::SyncSender<()>),
}

pub struct DataEngine {
    pub conn: Mutex<Connection>,
    pub paths: PortablePaths,
    /// Dedicated background writer for `order_history` so terminal-order
    /// persistence never stalls order execution hot paths.
    order_writer: Mutex<std::sync::mpsc::Sender<OrderWriteCmd>>,
    pub(crate) account_fees_cache: Mutex<Option<std::collections::HashMap<String, (f64, f64)>>>,
}

fn spawn_order_history_writer(
    db_path: std::path::PathBuf,
) -> std::sync::mpsc::Sender<OrderWriteCmd> {
    let (tx, rx) = std::sync::mpsc::channel::<OrderWriteCmd>();
    let _ = std::thread::Builder::new()
        .name("deun-order-history".into())
        .spawn(move || {
            let Ok(mut conn) = Connection::open(&db_path) else {
                tracing::error!("[order_history] failed to open SQLite writer connection");
                return;
            };
            let _ = conn.execute_batch(
                "PRAGMA journal_mode=WAL;
                 PRAGMA busy_timeout=5000;
                 PRAGMA synchronous=NORMAL;",
            );
            let mut batch: Vec<OrderWriteCmd> = Vec::with_capacity(32);
            while let Ok(first) = rx.recv() {
                batch.clear();
                batch.push(first);
                while batch.len() < 128 {
                    match rx.try_recv() {
                        Ok(next) => batch.push(next),
                        Err(_) => break,
                    }
                }
                let has_writes = batch
                    .iter()
                    .any(|c| matches!(c, OrderWriteCmd::Save(_) | OrderWriteCmd::SaveFills { .. }));
                if has_writes {
                    match conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate) {
                        Ok(tx) => {
                            if let Ok(mut stmt) = tx.prepare_cached(
                                "INSERT INTO order_history(id, account_id, exchange_id, symbol, updated_at, payload_json)
                                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                                 ON CONFLICT(id) DO UPDATE SET
                                   account_id = excluded.account_id,
                                   exchange_id = excluded.exchange_id,
                                   symbol = excluded.symbol,
                                   updated_at = excluded.updated_at,
                                   payload_json = excluded.payload_json",
                            ) {
                                for cmd in &batch {
                                    if let OrderWriteCmd::Save(o) = cmd {
                                        if let Ok(payload) = serde_json::to_string(o.as_ref()) {
                                            if let Err(e) = stmt.execute(params![
                                                o.client_order_id,
                                                o.account_id,
                                                o.exchange_id,
                                                o.symbol,
                                                o.updated_at,
                                                payload
                                            ]) {
                                                tracing::warn!(
                                                    "[order_history] async save failed for {}: {e}",
                                                    o.client_order_id
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                            let mut del_local = tx
                                .prepare_cached(
                                    "DELETE FROM trade_fills WHERE client_order_id = ?1 AND trade_id LIKE 'local:%'",
                                )
                                .ok();
                            let mut ins_fill = tx
                                .prepare_cached(
                                    "INSERT INTO trade_fills(trade_id, client_order_id, exchange_id, timestamp, payload_json)
                                     VALUES (?1, ?2, ?3, ?4, ?5)
                                     ON CONFLICT(trade_id) DO UPDATE SET
                                       client_order_id = excluded.client_order_id,
                                       exchange_id = excluded.exchange_id,
                                       timestamp = excluded.timestamp,
                                       payload_json = excluded.payload_json",
                                )
                                .ok();
                            for cmd in &batch {
                                if let OrderWriteCmd::SaveFills {
                                    cloid,
                                    replace_local,
                                    fills,
                                } = cmd
                                {
                                    if *replace_local {
                                        if let Some(stmt) = del_local.as_mut() {
                                            if let Err(e) = stmt.execute(params![cloid]) {
                                                tracing::warn!(
                                                    "[trade_fills] delete local failed for {cloid}: {e}"
                                                );
                                            }
                                        }
                                    }
                                    if let Some(stmt) = ins_fill.as_mut() {
                                        for f in fills {
                                            if let Ok(payload) = serde_json::to_string(f) {
                                                if let Err(e) = stmt.execute(params![
                                                    f.trade_id,
                                                    cloid,
                                                    f.exchange_id,
                                                    f.timestamp,
                                                    payload
                                                ]) {
                                                    tracing::warn!(
                                                        "[trade_fills] insert failed for {}: {e}",
                                                        f.trade_id
                                                    );
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            drop(del_local);
                            drop(ins_fill);
                            if let Err(e) = tx.commit() {
                                tracing::warn!("[order_history] transaction commit failed: {e}");
                            }
                        }
                        Err(e) => {
                            tracing::warn!("[order_history] BEGIN IMMEDIATE failed: {e}");
                        }
                    }
                }
                for cmd in batch.drain(..) {
                    if let OrderWriteCmd::Flush(ack) = cmd {
                        let _ = ack.send(());
                    }
                }
            }
        });
    tx
}

impl DataEngine {
    pub fn open(paths: PortablePaths) -> Result<Self, Box<dyn std::error::Error>> {
        paths.ensure_dirs()?;
        let conn = Connection::open(&paths.db_path)?;
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA busy_timeout=5000;
             PRAGMA synchronous=NORMAL;
             PRAGMA foreign_keys=ON;",
        )?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
             CREATE TABLE IF NOT EXISTS order_history(
               id TEXT PRIMARY KEY,
               account_id TEXT NOT NULL,
               exchange_id TEXT NOT NULL,
               symbol TEXT NOT NULL,
               updated_at INTEGER NOT NULL,
               payload_json TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_order_history_updated ON order_history(updated_at DESC);
             CREATE TABLE IF NOT EXISTS instruments(
               exchange_id TEXT NOT NULL,
               symbol TEXT NOT NULL,
               tick_size REAL,
               step_size REAL,
               min_notional REAL,
               max_leverage REAL,
               maintenance_margin_fraction REAL,
               funding_interval_h REAL,
               settlement_currency TEXT NOT NULL DEFAULT '',
               market_id INTEGER,
               status TEXT NOT NULL DEFAULT 'trading',
               updated_at INTEGER NOT NULL,
               PRIMARY KEY (exchange_id, symbol)
             );
             CREATE TABLE IF NOT EXISTS accounts(
               id TEXT PRIMARY KEY,
               label TEXT NOT NULL,
               exchange_id TEXT NOT NULL,
               masked_identifier TEXT NOT NULL DEFAULT '',
               created_at INTEGER NOT NULL,
               updated_at INTEGER NOT NULL,
               status TEXT NOT NULL DEFAULT 'configured',
               credential_configured INTEGER NOT NULL DEFAULT 0,
               maker_fee_pct REAL NOT NULL DEFAULT 0.0,
               taker_fee_pct REAL NOT NULL DEFAULT 0.0
             );
             CREATE TABLE IF NOT EXISTS premium_minutes(
               pair_key TEXT NOT NULL,
               minute_ts INTEGER NOT NULL,
               bid_a REAL NOT NULL, ask_a REAL NOT NULL,
               bid_b REAL NOT NULL, ask_b REAL NOT NULL,
               premium_open REAL NOT NULL, premium_high REAL NOT NULL,
               premium_low REAL NOT NULL, premium_close REAL NOT NULL,
               premium_mean REAL NOT NULL, premium_std_bps REAL NOT NULL,
               sell_edge_max_bps REAL NOT NULL, buy_edge_max_bps REAL NOT NULL,
               samples INTEGER NOT NULL,
               PRIMARY KEY (pair_key, minute_ts)
             );
             CREATE TABLE IF NOT EXISTS strategy_records(
               id TEXT PRIMARY KEY,
               strategy_id TEXT NOT NULL,
               strategy_kind TEXT NOT NULL,
               symbol TEXT NOT NULL,
               exchange_a TEXT NOT NULL,
               exchange_b TEXT NOT NULL,
               opened_at INTEGER NOT NULL,
               closed_at INTEGER NOT NULL,
               notional_usd REAL NOT NULL,
               fee_usd REAL NOT NULL,
               net_pnl_usd REAL NOT NULL,
               return_pct REAL NOT NULL,
               close_reason TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_strategy_records_closed ON strategy_records(closed_at DESC);
             CREATE TABLE IF NOT EXISTS trade_fills(
               trade_id TEXT PRIMARY KEY,
               client_order_id TEXT NOT NULL,
               exchange_id TEXT NOT NULL,
               timestamp INTEGER NOT NULL,
               payload_json TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_trade_fills_ts ON trade_fills(timestamp DESC);",
        )?;
        // Idempotent migration for existing databases created before
        // `maintenance_margin_fraction` was added to `instruments`.
        let _ = conn.execute(
            "ALTER TABLE instruments ADD COLUMN maintenance_margin_fraction REAL",
            [],
        );
        let order_writer = Mutex::new(spawn_order_history_writer(paths.db_path.clone()));
        Ok(Self {
            conn: Mutex::new(conn),
            paths,
            order_writer,
            account_fees_cache: Mutex::new(None),
        })
    }

    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Run `f` inside one SQLite transaction on the engine's
    /// connection. Store modules use this instead of touching the
    /// connection directly, so the transaction boundary stays here.
    pub fn transaction<T>(
        &self,
        f: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut conn = self.lock();
        let tx = conn.transaction().map_err(|e| format!("事务失败：{e}"))?;
        let out = f(&tx)?;
        tx.commit().map_err(|e| format!("提交事务失败：{e}"))?;
        Ok(out)
    }

    /// One key/value from the `settings` table (risk config, UI prefs…).
    /// Missing keys return None — callers apply their own default.
    pub fn get_setting(&self, key: &str) -> Result<Option<String>, String> {
        let conn = self.lock();
        let mut stmt = conn
            .prepare("SELECT value FROM settings WHERE key = ?1")
            .map_err(|e| format!("准备设置查询失败：{e}"))?;
        let mut rows = stmt
            .query(params![key])
            .map_err(|e| format!("查询设置失败：{e}"))?;
        match rows.next() {
            Ok(Some(row)) => Ok(Some(
                row.get::<_, String>(0)
                    .map_err(|e| format!("读取设置失败：{e}"))?,
            )),
            Ok(None) => Ok(None),
            Err(e) => Err(format!("查询设置失败：{e}")),
        }
    }

    /// Upsert one key/value into the `settings` table.
    pub fn set_setting(&self, key: &str, value: &str) -> Result<(), String> {
        let conn = self.lock();
        conn.execute(
            "INSERT INTO settings(key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )
        .map_err(|e| format!("保存设置失败：{e}"))?;
        Ok(())
    }

    /// Delete one key from the `settings` table (no-op if absent).
    pub fn delete_setting(&self, key: &str) -> Result<(), String> {
        let conn = self.lock();
        conn.execute("DELETE FROM settings WHERE key = ?1", params![key])
            .map_err(|e| format!("删除设置失败：{e}"))?;
        Ok(())
    }

    /// Persist (upsert) one order record into `order_history` via the
    /// non-blocking background writer thread (never stalls order hot paths).
    pub fn save_order_history(&self, o: &crate::core::types::OrderInfo) {
        if let Ok(tx) = self.order_writer.lock() {
            let _ = tx.send(OrderWriteCmd::Save(Box::new(o.clone())));
        }
    }

    /// Persist trade fills asynchronously via the shared background writer.
    pub fn save_trade_fills(
        &self,
        cloid: &str,
        replace_local: bool,
        fills: &[crate::core::types::TradeInfo],
    ) {
        if fills.is_empty() {
            return;
        }
        if let Ok(tx) = self.order_writer.lock() {
            let _ = tx.send(OrderWriteCmd::SaveFills {
                cloid: cloid.to_string(),
                replace_local,
                fills: fills.to_vec(),
            });
        }
    }

    /// Hydrate recent trade fills from SQLite (newest first).
    pub fn load_trade_fills(&self, limit: usize) -> Vec<crate::core::types::TradeInfo> {
        self.flush_order_history();
        let conn = self.lock();
        let Ok(mut stmt) = conn.prepare(
            "SELECT payload_json FROM trade_fills ORDER BY timestamp DESC LIMIT ?1",
        ) else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map(params![limit as i64], |r| r.get::<_, String>(0)) else {
            return Vec::new();
        };
        rows.filter_map(|r| r.ok())
            .filter_map(|s| serde_json::from_str(&s).ok())
            .collect()
    }

    /// Wait until all queued `save_order_history` / `save_trade_fills` writes
    /// have landed in SQLite (H3: also invoked on graceful `RunEvent::Exit`).
    pub fn flush_order_history(&self) {
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        let sent = self
            .order_writer
            .lock()
            .map(|tx| tx.send(OrderWriteCmd::Flush(ack_tx)).is_ok())
            .unwrap_or(false);
        if sent {
            let _ = ack_rx.recv_timeout(std::time::Duration::from_secs(7));
        }
    }

    /// Load up to `limit` most recently updated order records from SQLite.
    /// Flushes any pending async writes first so reads are deterministic.
    pub fn load_order_history(&self, limit: usize) -> Vec<crate::core::types::OrderInfo> {
        self.flush_order_history();
        let conn = self.lock();
        let Ok(mut stmt) = conn.prepare(
            "SELECT payload_json FROM order_history ORDER BY updated_at DESC LIMIT ?1",
        ) else {
            return Vec::new();
        };
        let Ok(rows) = stmt.query_map(params![limit as i64], |r| r.get::<_, String>(0)) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for row in rows.flatten() {
            if let Ok(info) = serde_json::from_str::<crate::core::types::OrderInfo>(&row) {
                out.push(info);
            }
        }
        out
    }

    /// Delete `order_history` rows older than `keep_days`.
    pub fn prune_order_history(&self, keep_days: i64) {
        let cutoff = chrono::Utc::now().timestamp_millis() - keep_days.max(0) * 86_400_000;
        let conn = self.lock();
        let _ = conn.execute(
            "DELETE FROM trade_fills WHERE timestamp < ?1",
            params![cutoff],
        );
        if let Err(e) = conn.execute(
            "DELETE FROM order_history WHERE updated_at < ?1",
            params![cutoff],
        ) {
            tracing::warn!("[order_history] prune failed: {e}");
        }
    }

    /// Persist (upsert) one closed strategy round into `strategy_records`.
    pub fn save_strategy_record(&self, rec: &StrategyRecord) -> Result<(), String> {
        let conn = self.lock();
        conn.execute(
            "INSERT OR REPLACE INTO strategy_records(
               id, strategy_id, strategy_kind, symbol, exchange_a, exchange_b,
               opened_at, closed_at, notional_usd, fee_usd, net_pnl_usd,
               return_pct, close_reason
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                rec.id,
                rec.strategy_id,
                rec.strategy_kind,
                rec.symbol,
                rec.exchange_a,
                rec.exchange_b,
                rec.opened_at,
                rec.closed_at,
                rec.notional_usd,
                rec.fee_usd,
                rec.net_pnl_usd,
                rec.return_pct,
                rec.close_reason,
            ],
        )
        .map_err(|e| format!("保存策略盈亏记录失败：{e}"))?;
        Ok(())
    }

    /// Load up to `limit` most recently closed strategy records (newest first).
    pub fn list_strategy_records(&self, limit: usize) -> Result<Vec<StrategyRecord>, String> {
        let conn = self.lock();
        let mut stmt = conn
            .prepare(
                "SELECT id, strategy_id, strategy_kind, symbol, exchange_a, exchange_b,
                        opened_at, closed_at, notional_usd, fee_usd, net_pnl_usd,
                        return_pct, close_reason
                 FROM strategy_records
                 ORDER BY closed_at DESC
                 LIMIT ?1",
            )
            .map_err(|e| format!("查询策略盈亏记录失败：{e}"))?;
        let rows = stmt
            .query_map(params![limit as i64], |r| {
                Ok(StrategyRecord {
                    id: r.get(0)?,
                    strategy_id: r.get(1)?,
                    strategy_kind: r.get(2)?,
                    symbol: r.get(3)?,
                    exchange_a: r.get(4)?,
                    exchange_b: r.get(5)?,
                    opened_at: r.get(6)?,
                    closed_at: r.get(7)?,
                    notional_usd: r.get(8)?,
                    fee_usd: r.get(9)?,
                    net_pnl_usd: r.get(10)?,
                    return_pct: r.get(11)?,
                    close_reason: r.get(12)?,
                })
            })
            .map_err(|e| format!("读取策略盈亏记录失败：{e}"))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("解析策略盈亏记录失败：{e}"))?);
        }
        Ok(out)
    }

    /// Delete `strategy_records` rows older than `keep_days`; returns rows removed.
    pub fn prune_strategy_records(&self, keep_days: i64) -> Result<usize, String> {
        let cutoff = chrono::Utc::now().timestamp_millis() - keep_days.max(0) * 86_400_000;
        let conn = self.lock();
        conn.execute(
            "DELETE FROM strategy_records WHERE closed_at < ?1",
            params![cutoff],
        )
        .map_err(|e| format!("清理策略盈亏记录失败：{e}"))
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::DataEngine;
    use crate::portable::PortablePaths;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]

        #[test]
        fn p3_p4_sqlite_wal_pragmas_and_logging_dir(tag in "[a-z0-9]{4,10}") {
            let root = std::env::temp_dir().join(format!(
                "deun-db-prop-{}-p4-{tag}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&root);
            let data_dir = root.join("data");
            let paths = PortablePaths {
                db_path: data_dir.join("deun.db"),
                log_dir: data_dir.join("logs"),
                vault_key_path: data_dir.join("vault.key"),
                vault_enc_path: data_dir.join("vault.enc"),
                root,
                data_dir,
            };
            paths.ensure_dirs().expect("ensure_dirs");
            crate::logging::init(&paths.log_dir);

            let db = DataEngine::open(paths.clone()).expect("open db");
            {
                let conn = db.lock();
                let mode: String = conn
                    .query_row("PRAGMA journal_mode;", [], |r| r.get(0))
                    .expect("journal_mode");
                let busy: i64 = conn
                    .query_row("PRAGMA busy_timeout;", [], |r| r.get(0))
                    .expect("busy_timeout");
                let fk: i64 = conn
                    .query_row("PRAGMA foreign_keys;", [], |r| r.get(0))
                    .expect("foreign_keys");
                prop_assert_eq!(mode.to_ascii_lowercase(), "wal");
                prop_assert!(busy >= 5000);
                prop_assert_eq!(fk, 1);
            }
            drop(db);
            let _ = std::fs::remove_dir_all(&paths.root);
        }
    }


    #[test]
    fn instruments_mmf_migration_and_round_trip() {
        let root_dir = std::env::temp_dir().join(format!("deun-mmf-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root_dir).unwrap();
        let db_path = root_dir.join("app.db");
        {
            let conn = rusqlite::Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE instruments(
                    exchange_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    tick_size REAL,
                    step_size REAL,
                    min_notional REAL,
                    max_leverage REAL,
                    funding_interval_h REAL,
                    settlement_currency TEXT NOT NULL DEFAULT '',
                    market_id INTEGER,
                    status TEXT NOT NULL DEFAULT 'trading',
                    updated_at INTEGER NOT NULL,
                    PRIMARY KEY (exchange_id, symbol)
                );",
            )
            .unwrap();
        }
        let data_dir = root_dir.clone();
        let paths = PortablePaths {
            db_path,
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root_dir.clone(),
            data_dir,
        };
        paths.ensure_dirs().unwrap();
        let db = DataEngine::open(paths.clone()).expect("open & migrate");
        let ins = crate::core::market::Instrument {
            exchange_id: "arcus".into(),
            symbol: "BTC-USD".into(),
            tick_size: Some(0.1),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            max_leverage: Some(50.0),
            maintenance_margin_fraction: Some(0.015),
            funding_interval_h: Some(1.0),
            settlement_currency: "USDG".into(),
            market_id: Some(1),
            status: "trading".into(),
            updated_at: 1_700_000_000_000,
        };
        db.replace_instruments("arcus", std::slice::from_ref(&ins)).unwrap();
        let loaded = db.load_instruments().unwrap();
        assert_eq!(loaded, vec![ins]);
        drop(db);
        let db2 = DataEngine::open(paths.clone()).expect("reopen idempotent");
        assert_eq!(db2.load_instruments().unwrap().len(), 1);
        drop(db2);
        let _ = std::fs::remove_dir_all(&root_dir);
    }
}
