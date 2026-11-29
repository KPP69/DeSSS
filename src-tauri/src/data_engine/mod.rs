use rusqlite::{params, Connection};
use std::sync::Mutex;

pub mod realtime;

use crate::portable::PortablePaths;

pub struct DataEngine {
    pub conn: Mutex<Connection>,
    pub paths: PortablePaths,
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
               credential_configured INTEGER NOT NULL DEFAULT 0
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
             );",
        )?;
        Ok(Self {
            conn: Mutex::new(conn),
            paths,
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

    /// Persist (upsert) one order record into `order_history`. Best-effort:
    /// logs a warning on failure rather than disrupting order execution.
    pub fn save_order_history(&self, o: &crate::core::types::OrderInfo) {
        let Ok(payload) = serde_json::to_string(o) else {
            return;
        };
        let conn = self.lock();
        if let Err(e) = conn.execute(
            "INSERT INTO order_history(id, account_id, exchange_id, symbol, updated_at, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(id) DO UPDATE SET
               account_id = excluded.account_id,
               exchange_id = excluded.exchange_id,
               symbol = excluded.symbol,
               updated_at = excluded.updated_at,
               payload_json = excluded.payload_json",
            params![
                o.client_order_id,
                o.account_id,
                o.exchange_id,
                o.symbol,
                o.updated_at,
                payload
            ],
        ) {
            tracing::warn!("[order_history] save failed for {}: {e}", o.client_order_id);
        }
    }

    /// Load up to `limit` most recently updated order records from SQLite.
    pub fn load_order_history(&self, limit: usize) -> Vec<crate::core::types::OrderInfo> {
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
        if let Err(e) = conn.execute(
            "DELETE FROM order_history WHERE updated_at < ?1",
            params![cutoff],
        ) {
            tracing::warn!("[order_history] prune failed: {e}");
        }
    }
}
