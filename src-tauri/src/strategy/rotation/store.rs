//! SQLite persistence for `rotation_state` (crash-safe restart recovery) and
//! `rotation_cycles` (historical cycle ledger).

use rusqlite::params;
use serde::{Deserialize, Serialize};

use crate::data_engine::DataEngine;
use crate::strategy::rotation::state_machine::{RotationPhase, RotationState};

/// One completed rotation cycle row stored in `rotation_cycles`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RotationCycleRecord {
    pub id: i64,
    pub strategy_id: String,
    pub symbol: String,
    pub plan: String,
    pub reason: Option<String>,
    pub urgent: bool,
    pub dry_run: bool,
    pub detail_json: Option<String>,
    pub created_at_ms: i64,
}

use crate::strategy::funding::DirectionChoice;

fn parse_direction_label(label: Option<&str>) -> Option<DirectionChoice> {
    match label.map(str::trim) {
        Some("多A空B") => Some(DirectionChoice::LongAShortB),
        Some("空A多B") => Some(DirectionChoice::ShortALongB),
        _ => None,
    }
}

/// Load persisted `RotationState` for `strategy_id`, or return `Default::default()` if absent.
/// On JSON deserialization error, reconstruct available fields from fallback SQL columns and
/// enter `Reconciling` if `active_symbol` is present, or fail closed to `Paused` otherwise.
/// On SQLite read error, fail closed to `Paused`.
pub fn load_rotation_state(engine: &DataEngine, strategy_id: &str) -> RotationState {
    engine
        .transaction(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT midline_snapshot_json, locked_symbol, direction, target_qty,
                            entry_px_a, opened_at_ms, cooldown_until_ms, entry_wait_since_ms
                     FROM rotation_state WHERE strategy_id = ?1 LIMIT 1",
                )
                .map_err(|e| e.to_string())?;
            let mut rows = stmt
                .query(params![strategy_id])
                .map_err(|e| e.to_string())?;
            if let Some(row) = rows.next().map_err(|e| e.to_string())? {
                let raw: Option<String> = row.get(0).map_err(|e| e.to_string())?;
                if let Some(json) = raw {
                    match serde_json::from_str::<RotationState>(&json) {
                        Ok(parsed) => return Ok(parsed),
                        Err(err) => {
                            let locked_symbol: Option<String> =
                                row.get(1).ok().flatten();
                            let active_symbol = locked_symbol
                                .map(|s| s.trim().to_string())
                                .filter(|s| !s.is_empty());
                            let direction_raw: Option<String> = row.get(2).ok().flatten();
                            let direction = parse_direction_label(direction_raw.as_deref());
                            let target_qty: Option<f64> = row.get(3).ok().flatten();
                            let anchor_px: Option<f64> = row.get(4).ok().flatten();
                            let opened_at_ms: Option<i64> = row.get(5).ok().flatten();
                            let resume_at_ms: Option<i64> = row.get(6).ok().flatten();
                            let wait_started_ms: Option<i64> = row.get(7).ok().flatten();

                            if active_symbol.is_some() {
                                tracing::error!(
                                    "[rotation] 策略 {strategy_id} 状态 JSON 反序列化失败，从备选列恢复标的 {:?} 并进入单腿修复态: {err}",
                                    active_symbol
                                );
                                // Note: `rotation_state` has no dedicated `leg_a_symbol`/`leg_b_symbol` SQL columns;
                                // `exec.rs` backfills venue-native symbols from `MarketCatalog` (or fails closed to `Paused`).
                                return Ok(RotationState {
                                    phase: RotationPhase::Reconciling,
                                    active_symbol,
                                    direction,
                                    target_qty,
                                    anchor_px,
                                    opened_at_ms,
                                    resume_at_ms,
                                    wait_started_ms,
                                    last_reason: Some(format!(
                                        "状态反序列化失败，从备选列恢复并进入修复核验: {err}"
                                    )),
                                    ..Default::default()
                                });
                            }
                            tracing::error!(
                                "[rotation] 策略 {strategy_id} 状态 JSON 反序列化失败且备选列无有效持仓标的，fail-closed 暂停保护: {err}"
                            );
                            return Ok(RotationState {
                                phase: RotationPhase::Paused,
                                active_symbol: None,
                                direction,
                                target_qty,
                                anchor_px,
                                opened_at_ms,
                                resume_at_ms: None,
                                wait_started_ms,
                                last_reason: Some(format!(
                                    "状态反序列化失败且无有效持仓标的，已暂停保护，请人工核对持仓后恢复: {err}"
                                )),
                                ..Default::default()
                            });
                        }
                    }
                }
            }
            Ok(RotationState::default())
        })
        .unwrap_or_else(|err| {
            tracing::error!(
                "[rotation] 策略 {strategy_id} 读取 rotation_state 失败，fail-closed 暂停保护: {err}"
            );
            RotationState {
                phase: RotationPhase::Paused,
                last_reason: Some(format!(
                    "读取轮转状态失败，已暂停保护，请人工核对持仓后恢复: {err}"
                )),
                ..Default::default()
            }
        })
}

/// Atomically upsert `RotationState` into `rotation_state`.
pub fn save_rotation_state(
    engine: &DataEngine,
    strategy_id: &str,
    state: &RotationState,
    is_dry_run: bool,
    now_ms: i64,
) -> Result<(), String> {
    let json = serde_json::to_string(state).map_err(|e| format!("序列化轮换状态失败: {e}")).map_err(|e| e.to_string())?;
    let phase = format!("{:?}", state.phase).to_lowercase();
    let dir = state.direction.map(|d| d.label_cn().to_string());
    engine
        .transaction(|conn| {
            conn.execute(
                "INSERT INTO rotation_state (
                    strategy_id, phase, is_dry_run, locked_symbol, direction,
                    target_qty, entry_px_a, opened_at_ms, cooldown_until_ms,
                    entry_wait_since_ms, midline_snapshot_json, updated_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
                 ON CONFLICT(strategy_id) DO UPDATE SET
                    phase = excluded.phase,
                    is_dry_run = excluded.is_dry_run,
                    locked_symbol = excluded.locked_symbol,
                    direction = excluded.direction,
                    target_qty = excluded.target_qty,
                    entry_px_a = excluded.entry_px_a,
                    opened_at_ms = excluded.opened_at_ms,
                    cooldown_until_ms = excluded.cooldown_until_ms,
                    entry_wait_since_ms = excluded.entry_wait_since_ms,
                    midline_snapshot_json = excluded.midline_snapshot_json,
                    updated_at_ms = excluded.updated_at_ms",
                params![
                    strategy_id,
                    phase,
                    if is_dry_run { 1 } else { 0 },
                    state.active_symbol,
                    dir,
                    state.target_qty,
                    state.anchor_px,
                    state.opened_at_ms,
                    state.resume_at_ms,
                    state.wait_started_ms,
                    json,
                    now_ms
                ],
            ).map_err(|e| e.to_string())?;
            Ok(())
        })
        .map_err(|e| format!("保存轮换状态失败: {e}"))
}

/// Remove persisted state when a rotation strategy is deleted.
pub fn delete_rotation_state(engine: &DataEngine, strategy_id: &str) -> Result<(), String> {
    engine
        .transaction(|conn| {
            conn.execute(
                "DELETE FROM rotation_state WHERE strategy_id = ?1",
                params![strategy_id],
            ).map_err(|e| e.to_string())?;
            Ok(())
        })
        .map_err(|e| format!("删除轮换状态失败: {e}"))
}

/// Append one completed cycle to `rotation_cycles`.
#[allow(clippy::too_many_arguments)]
pub fn record_rotation_cycle(
    engine: &DataEngine,
    strategy_id: &str,
    symbol: &str,
    plan: &str,
    reason: &str,
    urgent: bool,
    dry_run: bool,
    detail_json: Option<&str>,
    now_ms: i64,
) -> Result<(), String> {
    engine
        .transaction(|conn| {
            conn.execute(
                "INSERT INTO rotation_cycles (
                    strategy_id, symbol, plan, reason, urgent, dry_run, detail_json, created_at_ms
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    strategy_id,
                    symbol,
                    plan,
                    reason,
                    if urgent { 1 } else { 0 },
                    if dry_run { 1 } else { 0 },
                    detail_json,
                    now_ms
                ],
            ).map_err(|e| e.to_string())?;
            Ok(())
        })
        .map_err(|e| format!("写入轮换周期记录失败: {e}"))
}

/// List recent completed cycles for `strategy_id`, newest first.
pub fn list_rotation_cycles(
    engine: &DataEngine,
    strategy_id: &str,
    limit: usize,
) -> Vec<RotationCycleRecord> {
    engine
        .transaction(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, strategy_id, symbol, plan, reason, urgent, dry_run, detail_json, created_at_ms
                 FROM rotation_cycles
                 WHERE strategy_id = ?1
                 ORDER BY created_at_ms DESC, id DESC
                 LIMIT ?2",
            ).map_err(|e| e.to_string())?;
            let rows = stmt.query_map(params![strategy_id, limit as i64], |r| {
                let urgent_i: i64 = r.get(5)?;
                let dry_i: i64 = r.get(6)?;
                Ok(RotationCycleRecord {
                    id: r.get(0)?,
                    strategy_id: r.get(1)?,
                    symbol: r.get(2)?,
                    plan: r.get(3)?,
                    reason: r.get(4)?,
                    urgent: urgent_i != 0,
                    dry_run: dry_i != 0,
                    detail_json: r.get(7)?,
                    created_at_ms: r.get(8)?,
                })
            }).map_err(|e| e.to_string())?;
            let mut out = Vec::new();
            for rec in rows.flatten() {
                out.push(rec);
            }
            Ok(out)
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::portable::PortablePaths;
    use crate::strategy::funding::DirectionChoice;
    use crate::strategy::rotation::state_machine::RotationPhase;

    #[test]
    fn rotation_state_and_cycles_survive_sqlite_roundtrip() {
        let root = std::env::temp_dir().join(format!("deun_rot_store_test_{}", uuid::Uuid::new_v4()));
        let data_dir = root.join("data");
        let paths = PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let engine = DataEngine::open(paths).unwrap();

        let state = RotationState {
            phase: RotationPhase::Holding,
            active_symbol: Some("SOL".into()),
            direction: Some(DirectionChoice::ShortALongB),
            anchor_px: Some(150.25),
            safe_leverage: Some(8.0),
            target_qty: Some(50.0),
            opened_at_ms: Some(1_700_000_000_000),
            wait_started_ms: None,
            resume_at_ms: None,
            last_reason: Some("双腿建仓完成".into()),
            cycle_count: 3,
            accrued_funding_usd: 0.0,
            last_funding_bucket: None,
            last_funding_ts_ms: None,
            leg_a_symbol: None,
            leg_b_symbol: None,
            close_urgent: false,
            ..Default::default()
        };
        save_rotation_state(&engine, "rot-1", &state, false, 1_700_000_001_000).unwrap();
        let loaded = load_rotation_state(&engine, "rot-1");
        assert_eq!(loaded, state);

        record_rotation_cycle(
            &engine,
            "rot-1",
            "SOL",
            "空A多B",
            "达到轮换周期上限",
            false,
            false,
            Some("{\"netPnlUsd\":12.34}"),
            1_700_003_600_000,
        )
        .unwrap();
        let cycles = list_rotation_cycles(&engine, "rot-1", 10);
        assert_eq!(cycles.len(), 1);
        assert_eq!(cycles[0].symbol, "SOL");
        assert_eq!(cycles[0].plan, "空A多B");

        delete_rotation_state(&engine, "rot-1").unwrap();
        assert_eq!(load_rotation_state(&engine, "rot-1").phase, RotationPhase::Idle);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn corrupt_json_with_locked_symbol_recovers_to_reconciling() {
        let root = std::env::temp_dir().join(format!(
            "deun_rot_store_corrupt_btc_{}",
            uuid::Uuid::new_v4()
        ));
        let data_dir = root.join("data");
        let paths = PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let engine = DataEngine::open(paths).unwrap();
        engine
            .transaction(|conn| {
                conn.execute(
                    "INSERT INTO rotation_state (
                        strategy_id, phase, is_dry_run, locked_symbol, direction,
                        target_qty, entry_px_a, opened_at_ms, cooldown_until_ms,
                        entry_wait_since_ms, midline_snapshot_json, updated_at_ms
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                    params![
                        "rot-corrupt-btc",
                        "holding",
                        0,
                        "BTC",
                        "多A空B",
                        0.25f64,
                        95_000.0f64,
                        1_700_000_000_000i64,
                        1_700_000_600_000i64,
                        1_699_999_900_000i64,
                        "{not valid json",
                        1_700_000_000_000i64
                    ],
                )
                .map_err(|e| e.to_string())?;
                Ok(())
            })
            .unwrap();
        let loaded = load_rotation_state(&engine, "rot-corrupt-btc");
        assert_eq!(loaded.phase, RotationPhase::Reconciling);
        assert_eq!(loaded.active_symbol.as_deref(), Some("BTC"));
        assert_eq!(loaded.direction, Some(DirectionChoice::LongAShortB));
        assert_eq!(loaded.target_qty, Some(0.25));
        assert_eq!(loaded.anchor_px, Some(95_000.0));
        assert_eq!(loaded.opened_at_ms, Some(1_700_000_000_000));
        assert_eq!(loaded.resume_at_ms, Some(1_700_000_600_000));
        assert_eq!(loaded.wait_started_ms, Some(1_699_999_900_000));
        assert!(loaded.last_reason.is_some());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn corrupt_json_without_locked_symbol_fails_closed_to_paused() {
        let root = std::env::temp_dir().join(format!(
            "deun_rot_store_corrupt_empty_{}",
            uuid::Uuid::new_v4()
        ));
        let data_dir = root.join("data");
        let paths = PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let engine = DataEngine::open(paths).unwrap();
        engine
            .transaction(|conn| {
                conn.execute(
                    "INSERT INTO rotation_state (
                        strategy_id, phase, is_dry_run, locked_symbol, cooldown_until_ms, midline_snapshot_json, updated_at_ms
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        "rot-corrupt-empty",
                        "holding",
                        0,
                        "",
                        1_700_000_060_000i64,
                        "{not valid json",
                        1_700_000_000_000i64
                    ],
                )
                .map_err(|e| e.to_string())?;
                Ok(())
            })
            .unwrap();
        let loaded = load_rotation_state(&engine, "rot-corrupt-empty");
        assert_eq!(loaded.phase, RotationPhase::Paused);
        assert!(loaded.active_symbol.is_none());
        assert!(loaded.resume_at_ms.is_none());
        assert!(loaded.last_reason.is_some());
        let (after_tick, _) = super::super::state_machine::step(
            &loaded,
            super::super::state_machine::RotationEvent::TimerTick {
                now_ms: 1_700_000_999_000,
            },
            &super::super::params::RotationParams::default(),
        );
        assert_eq!(after_tick.phase, RotationPhase::Paused);
        let _ = std::fs::remove_dir_all(&root);
    }
}
