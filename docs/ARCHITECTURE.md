# DeUn 系统架构与代码地图

面向新接手的开发者与 AI Agent：1 分钟掌握目录边界、三大核心数据流、存储约定与扩展入口。

## 一、目录与模块职责

### 前端（`src/`，React 18 + TypeScript + Tailwind + Zustand）

| 目录 | 职责 |
| --- | --- |
| `src/pages/` | 5 个固定业务页（`Account` / `Strategy` / `Trading` / `Data` / `System`），经 `src/App.tsx` 的 `React.lazy` 按路由懒加载（主 JS gzip `77.19 kB`） |
| `src/components/ui/` | 基础组件库（UI 纪律与原生控件边界由前端静态门禁守门） |
| `src/components/` | 侧边栏、控制台及各业务页子组件（`strategy/`、`trading/`） |
| `src/hooks/` | 数据订阅与业务 Hook（`useLiveStream` 订阅 33ms 批量 `market://books`、`useStrategies` 等） |
| `src/store/` | Zustand 全局状态与切页表单草稿持久化 |
| `src/lib/` | Tauri IPC 封装（`tauri.ts`）、类型定义、统一格式化（`format.ts`） |
| `src/__tests__/` | 全仓前端静态门禁（`gates.test.ts`）；单模块测试位于各模块 `__tests__/` |

### 后端（`src-tauri/`，Rust + Tauri v2 + SQLite WAL）

| 目录 | 职责 |
| --- | --- |
| `src-tauri/src/core/` | 交易所无关基础层：类型、Decimal 精度、盘口状态机、`error.rs`（`OrderErrorKind` 统一错误分类）、签名与清洗器 |
| `src-tauri/src/net/` | HTTP 读写分离（`send_read` / `send_write`）、全局热代理与 WS（`ws.rs` `WsRpcHub` 统一锁） |
| `src-tauri/src/bus/` | 内存事件总线（盘口快照 + `book_notify`/`exchange_book_notify` + 33ms 批量 `market://books` IPC 推送，取代逐标的 `market://book`） |
| `src-tauri/src/vault/` | `./data/vault.key` + `vault.enc`（AES-256-GCM 便携凭证加密库） |
| `src-tauri/src/accounts/` | 账户元数据 CRUD 与凭证字段边界校验 |
| `src-tauri/src/venues/` | 6 家永续 DEX 适配器 + `common.rs` 公共私有 WS 循环、有限数解析与格式化 |
| `src-tauri/src/market/` | 标的目录缓存（`catalog.rs`，`list_exchange`）与账户实时状态聚合（`sync.rs`） |
| `src-tauri/src/data_engine/` | SQLite WAL 持久化（`mod.rs`）与公共行情 WS 聚合（`realtime.rs`） |
| `src-tauri/src/store/` | 内存订单/成交存储（`orders.rs`，500 条封顶、`VecDeque` O(1) 终态淘汰队列，release 提速 26.7×：`21.2µs → 0.795µs` + 异步写 SQLite） |
| `src-tauri/src/reconcile/` | 统一对账中心（健康 20s 校对 / 断线 1s 接管 / 宽限期防覆盖 / `reconcile::SyncWatermark` 按账户单调快照守卫） |
| `src-tauri/src/execution/` | 唯一写路径：前置安全检查、`src-tauri/src/execution/hedge.rs` TP/SL 与对冲护栏校验、下单/撤单/设杠杆与终态确认 |
| `src-tauri/src/strategy/` | 策略调度底座（`runtime/`）、救援闭环（`rescue/`）、`spread/` 与 `rotation/` 引擎 |
| `src-tauri/src/commands/` | Tauri IPC 薄封装，跨边界 DTO 统一 `#[serde(rename_all = "camelCase")]` |
| `src-tauri/tests/` | Cargo 原生顶层测试：`gates.rs`（含 `p0_regression_static_gates_hold` 静态红线门禁）、`integration.rs` 与 `formal_invariants.rs`（有界穷举模型检验 + `#[cfg(kani)]` 符号验证钩子） |

## 二、三条核心数据流

### 1. 行情读链路（公共 WS → 33ms 批量 `market://books`）

```text
公共 WS -> data_engine/realtime.rs -> EventBus (盘口 + 33ms 批量合帧)
                                      |--> strategy/ (实时评估与录制)
                                      +--> useLiveStream (market://books)
```

### 2. 交易写链路（单一写路径，绝不自动重试）

```text
前端 / strategy/ -> execution/mod.rs + execution/hedge.rs (安全与护栏)
                    -> venues/<dex>/ (net::send_write 单次发送)
                    -> store/orders.rs (状态机 + VecDeque 淘汰 + SQLite)
                    -> 超时/UnknownOutcome -> reconcile/ 对账收敛
```

### 3. 账户与持仓对账链路（唯一持仓写者 + 单调水位守卫）

```text
私有 WS (30s 无帧降级 / 50s 断线) --+
                                    +--> market/sync.rs (唯一写者)
reconcile/ (SyncWatermark + 20s/1s)-+       |
                                            +--> EventBus -> 前端 / 策略
```

## 三、持久化与状态边界

- **SQLite WAL（`./data/deun.db`，基础 7 表 + v1 迁移 2 表）**：
  - 长期保存：`settings`（策略配置与未平仓回合 `open_rounds`）、`accounts`、`instruments`、`rotation_state`（脏标记 + `spawn_blocking` 异步落盘）、`rotation_cycles`。
  - 自动滚动保留 90 天：`order_history`（独立后台线程非阻塞落盘，退出时 `flush_order_history`）、`trade_fills`、`strategy_records`、`premium_minutes`（热路径走 24h 内存环）。
- **加密凭证**：`./data/vault.key` + `vault.enc`（AES-256-GCM），损毁时绝不覆写原文件。
- **纯内存态（重启清零）**：实时盘口、连接状态、策略运行时统计（`status_phase` / `last_error`）与 60s 下单预算冷却。

## 四、常见扩展与自动化门禁

- **新增交易所**：实现 `src-tauri/src/venues/<dex>/` 并在 `src-tauri/src/venues/mod.rs` 的 `all()` 注册 1 行（详见 `docs/VENUES.md`）。
- **新增策略**：在 `src-tauri/src/strategy/<name>/` 独立实现并在 `strategy/runtime/` 注册分支；前端在 `src/components/strategy/` 新增编辑器并在 `src/pages/StrategyPage.tsx` 的 `STRATEGY_CARDS` 注册 1 项。
- **新增 IPC 命令**：在 `src-tauri/src/commands/` 定义命令、在 `src-tauri/src/lib.rs` 注册 `invoke_handler`，并在前端 `src/lib/tauri.ts` 补对应封装。
- **自动化门禁与形式化验证**：所有结构、写路径、日志来源、TLS、P0 回归（`p0_regression_static_gates_hold`）、文档路径与 UI 纪律均由 `src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts` 自动守门；状态机、盘口与并发不变量由 `src-tauri/tests/formal_invariants.rs` 提供有界穷举模型检验与 `#[cfg(kani)]` 符号证明钩子。

### 费率对冲轮换与 SQLite Schema 迁移
- 支持两类量化策略：`spread`（价差均值回归）与 `rotation`（费率对冲轮换），统一通过 `src-tauri/src/strategy/runtime/mod.rs` 定时驱动，共暴露 **35** 个 Tauri IPC 命令（新增 `save_rotation_strategy` 与 `analyze_rotation_signals`）。
- `src-tauri/src/data_engine/mod.rs` 引入基于 `PRAGMA user_version` 的幂等 WAL 迁移（v1 新增 `instruments.maintenance_margin_fraction`、`rotation_state` 与 `rotation_cycles`）。
