//! The `accounts` table: metadata rows only — credentials live
//! in the encrypted vault, keyed by `id`, never in SQLite.

use std::collections::HashMap;

use rusqlite::params;

use crate::data_engine::DataEngine;

/// One row of the `accounts` table. Metadata only — credentials live in the
/// encrypted vault, keyed by `id`, never in SQLite.
#[derive(Clone, Debug)]
pub struct AccountRow {
    pub id: String,
    pub label: String,
    pub exchange_id: String,
    pub masked_identifier: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub status: String,
    pub credential_configured: bool,
    pub maker_fee_pct: f64,
    pub taker_fee_pct: f64,
}

impl DataEngine {
    pub(crate) fn invalidate_account_fees_cache(&self) {
        if let Ok(mut guard) = self.account_fees_cache.lock() {
            *guard = None;
        }
    }

    /// Cached `(maker_fee_pct, taker_fee_pct)` lookup for hot-path strategy
    /// evaluation (avoids hitting SQLite on every orderbook tick).
    pub fn cached_account_fees(&self, account_id: &str) -> Option<(f64, f64)> {
        if let Ok(guard) = self.account_fees_cache.lock() {
            if let Some(map) = guard.as_ref() {
                return map.get(account_id).copied();
            }
        }
        let rows = self.list_accounts().ok()?;
        let map: HashMap<String, (f64, f64)> = rows
            .into_iter()
            .map(|r| (r.id, (r.maker_fee_pct, r.taker_fee_pct)))
            .collect();
        let res = map.get(account_id).copied();
        if let Ok(mut guard) = self.account_fees_cache.lock() {
            *guard = Some(map);
        }
        res
    }

    pub fn insert_account(&self, row: &AccountRow) -> Result<(), String> {
        let conn = self.lock();
        conn.execute(
            "INSERT INTO accounts(id, label, exchange_id, masked_identifier, created_at, updated_at, status, credential_configured, maker_fee_pct, taker_fee_pct)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                row.id,
                row.label,
                row.exchange_id,
                row.masked_identifier,
                row.created_at,
                row.updated_at,
                row.status,
                row.credential_configured as i64,
                row.maker_fee_pct,
                row.taker_fee_pct
            ],
        )
        .map_err(|e| format!("写入账户失败：{e}"))?;
        drop(conn);
        self.invalidate_account_fees_cache();
        Ok(())
    }

    pub fn get_account(&self, id: &str) -> Result<Option<AccountRow>, String> {
        let conn = self.lock();
        let mut stmt = conn
            .prepare(
                "SELECT id, label, exchange_id, masked_identifier, created_at, updated_at, status, credential_configured, maker_fee_pct, taker_fee_pct
                 FROM accounts WHERE id = ?1",
            )
            .map_err(|e| format!("准备账户查询失败：{e}"))?;
        let mut rows = stmt
            .query_map(params![id], map_account_row)
            .map_err(|e| format!("查询账户失败：{e}"))?;
        match rows.next() {
            Some(row) => Ok(Some(row.map_err(|e| format!("读取账户失败：{e}"))?)),
            None => Ok(None),
        }
    }

    pub fn list_accounts(&self) -> Result<Vec<AccountRow>, String> {
        let conn = self.lock();
        let mut stmt = conn
            .prepare(
                "SELECT id, label, exchange_id, masked_identifier, created_at, updated_at, status, credential_configured, maker_fee_pct, taker_fee_pct
                 FROM accounts ORDER BY created_at ASC, label ASC",
            )
            .map_err(|e| format!("准备账户列表查询失败：{e}"))?;
        let rows = stmt
            .query_map([], map_account_row)
            .map_err(|e| format!("列出账户失败：{e}"))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| format!("读取账户失败：{e}"))?);
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_account_meta(
        &self,
        id: &str,
        label: &str,
        masked_identifier: &str,
        credential_configured: bool,
        maker_fee_pct: f64,
        taker_fee_pct: f64,
        updated_at: i64,
    ) -> Result<(), String> {
        let conn = self.lock();
        let changed = conn
            .execute(
                "UPDATE accounts SET label = ?2, masked_identifier = ?3, credential_configured = ?4, maker_fee_pct = ?5, taker_fee_pct = ?6, updated_at = ?7 WHERE id = ?1",
                params![
                    id,
                    label,
                    masked_identifier,
                    credential_configured as i64,
                    maker_fee_pct,
                    taker_fee_pct,
                    updated_at
                ],
            )
            .map_err(|e| format!("更新账户失败：{e}"))?;
        drop(conn);
        if changed == 0 {
            return Err("找不到该账户".to_string());
        }
        self.invalidate_account_fees_cache();
        Ok(())
    }

    pub fn delete_account(&self, id: &str) -> Result<(), String> {
        let conn = self.lock();
        let changed = conn
            .execute("DELETE FROM accounts WHERE id = ?1", params![id])
            .map_err(|e| format!("删除账户失败：{e}"))?;
        drop(conn);
        if changed == 0 {
            return Err("找不到该账户".to_string());
        }
        self.invalidate_account_fees_cache();
        Ok(())
    }
}

fn map_account_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AccountRow> {
    Ok(AccountRow {
        id: row.get(0)?,
        label: row.get(1)?,
        exchange_id: row.get(2)?,
        masked_identifier: row.get(3)?,
        created_at: row.get(4)?,
        updated_at: row.get(5)?,
        status: row.get(6)?,
        credential_configured: row.get::<_, i64>(7)? != 0,
        maker_fee_pct: row.get(8)?,
        taker_fee_pct: row.get(9)?,
    })
}
