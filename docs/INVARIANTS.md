# DeSSS 系统不变量总账

> 本表每条不变量均锚定真实实现位置与 GitHub Actions CI 自动执行的守门测试。

| 不变量 ID 与精确行为 | 实现代码位置 | CI 强制守门测试 |
|---|---|---|
| **I1 · Auto 锁币一致性**：`mode=="auto"` 且交易所/账户未变时保留 `(active_symbol, leg_a.symbol, leg_b.symbol)`；切换交易所/账户或切 `manual` 时立即清空 | `src-tauri/src/strategy/mod.rs::reconcile_saved_leg_symbols` | `v7_props::p7_01_auto_edit_preserves_or_clears_active_symbol_consistently` |
| **I2 · 策略配置零 Lost Update**：全部策略配置读写在进程级 `STRATEGY_CFG_LOCK` 下串行原子落盘 | `src-tauri/src/strategy/mod.rs::strategy_cfg_lock` | `v7_props::p7_02_concurrent_strategy_writes_no_lost_update` |
| **I3 · 跨账户 `oid` 隔离**：`OrderStore::oid_to_cloid` 按 `(account_id, order_id)` 复合键索引，永不跨账户串单 | `src-tauri/src/store/orders.rs::oid_to_cloid` | `v7_props::p7_03_order_store_oid_isolated_by_account` |
| **I4 · 策略 2 单腿裸奔零等待救援**：`Hedge`/`ReduceOnly` 失败路径调用 `check_holding_orphan_immediate` 跳过 5s 宽限期即时补平 | `src-tauri/src/strategy/rescue/mod.rs::check_holding_orphan_immediate` | `v7_props::p7_04_instant_hedge_fail_bypasses_grace_for_rescue` |
| **I5 · 非终态撤单绝不静默结清**：Maker 部分成交且撤单返回非终态时，必先对冲已成量、升级原单为 `Unresolved` 并返回 `Failed(Stage::Cancel)` | `src-tauri/src/execution/maker.rs::place_maker_then_hedge` | `v7_props::p7_05_maker_partial_fill_non_terminal_cancel_never_silently_succeeds` |
| **I6 · 前后端边界双校验**：拒绝手动空标的、`auto_pool_size > 200`、`size_base > max_position_base` 与双腿同账户 | `src-tauri/src/strategy/mod.rs`、`src/components/strategy/{spread,instant}/validate.ts` | `v7_props::p7_06_*`、`v7_ui.prop.test.ts::f7_01..f7_05` |
| **I7 · WS 发送/关闭/建连有界超时**：全链路 `ws_send_timeout(3s)`、`ws_close_timeout(500ms)` 与共享单一建连截止时间，永不无限挂起 | `src-tauri/src/net/ws.rs` | `v7_props::p7_07_ws_send_and_close_timeout_never_hang` |
| **I8 · 溢价批写与异步预热**：单事务 `insert_minutes_batch` + `spawn_blocking` 异步写盘与冷启动 `prewarm_auto_rings_async` | `src-tauri/src/strategy/spread/{premium,auto_pool}.rs` | `v7_props::p7_08_premium_batch_write_and_batch_hydration` |
| **I9 · 未平仓回合持久化与实盘记账**：`open_rounds` 持久化于 SQLite，手动平仓使用真实 `opened_at` 与成交均价计算 PnL，仅全成功时移除 | `src-tauri/src/strategy/round_tracker.rs`、`runtime/mod.rs::close_strategy_positions_with_rounds` | `v7_props::p7_09_*`、`v7_props::p7_14_*` |
| **I10 · 双策略对冲残仓告警**：`residual_position_warn` 覆盖 `spread` 与 `spread_instant`，按双腿各自独立判定，对冲持平仍告警 | `src-tauri/src/strategy/mod.rs::residual_position_warn` | `v7_props::p7_10_residual_position_warn_covers_both_kinds_and_hedged_legs` |
| **I11 · 策略引用账户禁删与密钥零化**：被任意策略引用的账户禁止删除；断连/换密/删户均 volatile 零化并驱逐 Lighter 私钥缓存 | `src-tauri/src/commands/accounts.rs`、`venues/lighter/sign.rs::evict_client` | `v7_props::p7_11_delete_account_blocked_while_referenced_by_any_strategy` |
| **I12 · 裸粉尘凑单失败显性暂停**：第 5 步 `bump_and_flatten_leg` 失败立即置 `status_phase = "paused"` 并写入 `last_error` | `src-tauri/src/strategy/rescue/mod.rs` | `v7_props::p7_12_naked_dust_bump_failure_sets_paused_and_last_error` |
| **I13 · Auto 既有仓位按真实步长过滤粉尘**：`|qty| < 0.5 × step_size` 不触发恢复锁定，真实持仓必定锁定 | `src-tauri/src/strategy/{spread,instant}/auto_pool.rs` | `v7_props::p7_13_auto_existing_position_filters_dust_but_locks_real_pos` |
| **I14 · 终态不可逆与 Notifier 有界回收**：5 个终态零出边、`Unresolved` 不回退；`order_notifiers` 终态即清、`book_notifiers` 按 `strong_count==1` 回收 | `src-tauri/src/core/types.rs`、`store/orders.rs`、`bus/mod.rs` | `v7_props::p7_15_exhaustive_invariants_order_status_and_notifiers` |
| **I15 · 前端单调时间戳与页面流隔离**：`mergeLiveUpdate`/`mergeBookUpdate` 丢弃旧时间戳；`remove` 清 `useLiveStore`；页面流按 `owner` 隔离 | `src/store/{useLiveStore,useAccountStore}.ts`、`src-tauri/src/data_engine/realtime.rs` | `v7_ui.prop.test.ts::f7_04,f7_06,f7_07`、`v7_props::p7_16_realtime_engine_page_owner_isolation` |
