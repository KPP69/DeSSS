# DeUn 系统架构与代码地图

面向新接手的开发者与 AI Agent：1 分钟掌握目录边界、三大核心数据流、存储约定与扩展入口。

## 一、目录与模块职责

### 前端（`src/`，React 18 + TypeScript + Tailwind + Zustand）

| 目录 | 职责 |
| --- | --- |
| `src/pages/` | 5 个业务页：`Account` / `Strategy` / `Trading` / `Data` / `System` |
| `src/components/ui/` | 基础组件库（全仓唯一允许原生 `<button>` / `<input>` 的目录） |
| `src/components/strategy/` | 通用编辑壳 `shared/StrategyEditorShell.tsx`、`spread/`、`rotation/`、`AnalyzePanel.tsx` |
| `src/components/` | 侧边栏、控制台及交易页子组件（`trading/`） |
| `src/hooks/` | 数据订阅与业务 Hook（`useLiveStream`、`useStrategies` 等） |
| `src/store/` | Zustand 全局状态与切页表单草稿持久化（`spread` 与 `rotation` 独立草稿） |
| `src/lib/` | Tauri IPC 封装（`tauri.ts`）、类型定义、统一格式化（`format.ts`） |
| `src/__tests__/` | 全仓前端静态门禁（`gates.test.ts`）；单模块测试位于各模块 `__tests__/` |

### 后端（`src-tauri/`，Rust + Tauri v2 + SQLite WAL）

| 目录 | 职责 |
| --- | --- |
| `src-tauri/src/core/` | 交易所无关基础层：类型、Decimal 精度、盘口状态机、`error.rs`（`OrderErrorKind` 统一错误分类）、签名与清洗器 |
| `src-tauri/src/net/` | HTTP 读写分离（`send_read` / `send_write`）、全局热代理与 WS |
| `src-tauri/src/bus/` | 内存事件总线（盘口快照 + `book_notify`/`exchange_book_notify` + 33ms 推送） |
| `src-tauri/src/vault/` | `./data/vault.key` + `vault.enc`（AES-256-GCM 便携凭证加密库） |
| `src-tauri/src/accounts/` | 账户元数据 CRUD 与凭证字段边界校验 |
| `src-tauri/src/venues/` | 6 家永续 DEX 适配器 + `common.rs` 公共私有 WS 循环与格式化 |
| `src-tauri/src/market/` | 标的目录缓存（`catalog.rs`）与账户实时状态聚合（`sync.rs`） |
| `src-tauri/src/data_engine/` | SQLite WAL 持久化（`mod.rs`）与公共行情 WS 聚合（`realtime.rs`） |
| `src-tauri/src/store/` | 内存订单/成交存储（`orders.rs`，500 条封顶 + 异步写 SQLite） |
| `src-tauri/src/reconcile/` | 统一对账中心（健康 20s 校对 / 断线 1s 接管 / 宽限期防覆盖） |
| `src-tauri/src/execution/` | **唯一写路径**：前置安全检查、下单/成对保护单批单（`place_tpsl_pair`）/撤单/设杠杆与终态确认 |
| `src-tauri/src/strategy/` | 统一调度底座（`runtime/`）、救援闭环（`rescue/`）、价差引擎（`spread/`）与费率轮换引擎（`rotation/`） |
| `src-tauri/src/commands/` | Tauri IPC 薄封装（含 `analyze_rotation_pool` 等），跨边界 DTO 统一 `camelCase` |
| `src-tauri/tests/` | Cargo 原生顶层测试：`gates.rs`（静态红线门禁）与 `integration.rs` |

## 二、三条核心数据流

### 1. 行情读链路（公共 WS → 33ms 合并推送）

```text
公共 WS -> data_engine/realtime.rs -> EventBus (最新盘口 + 33ms 合并)
                                        |--> strategy/ (spread & rotation)
                                        +--> 前端 useLiveStream (只读展示)
```

### 2. 交易写链路（单一写路径，绝不自动重试）

```text
前端 / strategy/ -> execution/mod.rs (place_order / place_tpsl_pair / cancel)
                      -> venues/<dex>/ (net::send_write 单次发送)
                      -> store/orders.rs (状态机 + 推送 + SQLite 异步写)
                      -> 超时/UnknownOutcome -> reconcile/ 对账收敛
```

### 3. 账户与持仓对账链路（唯一持仓写者）

```text
私有 WS (30s 无帧降级 / 50s 断线) --+
                                    +--> market/sync.rs (唯一写者)
reconcile/ (健康 20s / 断线 1s) ----+       |
                                            +--> EventBus -> 前端 / 策略
```

## 三、持久化与状态边界

- **SQLite WAL（`./data/deun.db`，7 张表）**：
  - 长期保存：`settings`（策略配置、未平仓回合 `open_rounds` 与费率轮换状态 `rotation_state:<id>`）、`accounts`、`instruments`（含 `maintenance_margin_fraction`）。
  - 自动滚动保留 90 天：`order_history`（独立后台线程非阻塞落盘，退出时 `flush_order_history`）、`trade_fills`、`strategy_records`、`premium_minutes`（热路径走 24h 内存环）。
- **加密凭证**：`./data/vault.key` + `vault.enc`（AES-256-GCM），损毁时绝不覆写原文件。
- **纯内存态（重启清零）**：实时盘口、连接状态、策略运行时统计（`status_phase` / `last_error`）与 60s 下单预算冷却。

## 四、常见扩展、属性测试与 CI 门禁入口

- **新增交易所**：实现 `src-tauri/src/venues/<dex>/` 并在 `src-tauri/src/venues/mod.rs` 的 `all()` 注册 1 行（详见 `docs/VENUES.md`）。
- **新增策略**：在 `src-tauri/src/strategy/<name>/` 独立实现纯逻辑核心 + 运行时引擎（全写路径走 `execution/`），并在 `strategy/runtime/` 注册分支；前端复用 `src/components/strategy/shared/StrategyEditorShell.tsx` 并在 `src/pages/StrategyPage.tsx` 注册卡片。
- **新增 IPC 命令**：在 `src-tauri/src/commands/` 定义命令、在 `src-tauri/src/lib.rs` 注册 `generate_handler!`，并在前端 `src/lib/tauri.ts` 补对应封装（如 `analyze_rotation_pool`）。
- **隐式不变量与属性测试**：核心数学/状态机/风控逻辑（步长对齐、强平估算、排名前后一致性、对冲守恒、成对保护价序、表单边界）统一以 Rust `proptest` 与前端 `fast-check` 固化，防止隐式边界回归。
- **CI 静态门禁**：后端 `src-tauri/tests/gates.rs`（文档路径/免滚动/无 BOM、禁裸 `.send()`、策略单一写路径、`rotation` 零 panic、IPC 注册校验、零硬编码交易所、TLS 约束）；前端 `src/__tests__/gates.test.ts`（UI 纪律、通用编辑壳与无微调箭头红线、WCAG 对比度、全中文枚举）。
