# DeUn 技术债台账（`docs/TECH_DEBT.md`）

记录暂不阻塞发布的工程技术债及其退出标准（随治理推进持续精简）。

| 项目 | 位置 | 退出标准 |
| --- | --- | --- |
| `clippy::too_many_arguments` 豁免 | `src-tauri/src/` 跨层与适配器接口 | 收敛为轻量上下文结构体，豁免清零 |
| `react-hooks/exhaustive-deps` 豁免 | `src/hooks/`、`src/pages/` 与业务弹窗 | 改用稳定回调或 `useRef`，`eslint-disable` 清零 |
| 4 所 `VenueBase` 底座收敛 | `src-tauri/src/venues/common.rs` | 抽出组合式 `VenueBase` 消除样板 |
| `mimalloc` 基准实证 | `src-tauri/src/main.rs`、`src-tauri/Cargo.toml` | 用 `hot_paths` 实测；净收益 < 5% 则移除 |
| 非删除路径轮次锁超时语义 | `src-tauri/src/strategy/runtime/mod.rs` | 结合 `ShutdownBarrier` 明确取消/拒绝并补测 |
| `place_order` 全局保证金上限 | `src-tauri/src/execution/mod.rs` | 为非 `reduce_only` 单补前置上限硬熔断 |
