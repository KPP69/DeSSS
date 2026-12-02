# DeSSS 技术架构文档

> 便携式桌面多交易所量化交易终端 · **Tauri v2 (Rust) + React 18 + TypeScript + Zustand + SQLite**
> 本文档严格对应仓库当前源码实现（所有路径、类型、IPC 命令与推送事件均与代码 1:1 对齐）。

---

## 1. 四层单向架构

系统采用严格单向依赖的分层架构：前端零直连交易所（受 Tauri CSP 约束），所有行情、账户、下单、策略逻辑均由 Rust 后端驱动，并通过事件总线单向推送到 UI。

```mermaid
flowchart TD
    UI["1. 前端展示层\nReact 18 / TypeScript / Zustand\nData · Account · Trading · Strategy · System"]

    IPC["Tauri v2 IPC 边界\n32 个 invoke 命令（commands/*）\n5 个实时推送事件（spawn_bus_forwarder）"]

    STRAT["2. 策略插件层\nstrategy/{mod, runner, spread, instant, premium, guard, rescue}.rs\nStrategySchema · 手动/自动模式 · 200ms 调度 · 内置孤腿平仓"]

    EXEC["3. 执行路由层\nexecution/{mod, maker}.rs\n硬安全不变量校验 · Decimal 精度对齐 · Maker-Then-Hedge · 挂单对账"]

    VENUE["4. 交易所插件层\nvenues/{mod, common, hyperliquid, lighter, asterdex, arcus}\nVenue + ExchangeAdapter + VenueCapabilities 注册表"]

    INFRA["基础设施与存储层\ncore/ · net/ · bus/ · data_engine/ · market/ · store/ · vault/ · accounts/ · portable.rs · logging.rs"]

    UI <--> IPC
    IPC --> STRAT
    IPC --> EXEC
    IPC --> INFRA
    STRAT --> EXEC
    EXEC --> VENUE
    STRAT --> INFRA
    EXEC --> INFRA
    VENUE --> INFRA
```

### 各层职责边界

| 层级 | 源码路径 | 核心职责 |
| --- | --- | --- |
| **前端展示层** | `src/pages/{DataPage, AccountPage, TradingPage, StrategyPage, SystemPage}.tsx`、`src/store/*`、`src/lib/tauri.ts` | 5 个业务页面（另含 `UiShowcasePage.tsx` 开发预览）、Zustand 状态管理、订阅 5 个后端事件与调用 32 个 IPC 命令；从不直连外部交易所。 |
| **策略插件层** | `src-tauri/src/strategy/{mod, guard, rescue, runner, spread, instant, premium}.rs` | 定义 `StrategySchema` / `StrategyFieldSchema` 驱动表单渲染；`guard.rs` 负责盘前就绪闸门（`check_ready`）；`runner.rs` 按 200ms 轮询已启用策略，支持 `spread`（价差均值回归）与 `spread_instant`（即时价差套利）、手动/自动选币、24h 滚动窗口录制、内置孤腿平仓（`rescue.rs`）与单策略连续失败自动停用（`record_strategy_outcome`）。 |
| **执行路由层** | `src-tauri/src/execution/{mod, maker}.rs` | 统一收口手动与策略下单：`place_order` / `cancel_order` / `sync_open_orders` / `ensure_leverage` 及 `maker::place_maker_then_hedge`；内联执行非可配置硬安全不变量（连接态、盘口新鲜度、Decimal tick/step 与最小名义额、防重复 `Unresolved`）并维护 `OrderStore`。 |
| **交易所插件层** | `src-tauri/src/venues/{mod, common, hyperliquid, lighter, asterdex, arcus}` | 统一 `Venue` 与 `ExchangeAdapter` trait 注册表（`venues::all()`），封装 6 所的凭证校验、签名、目录拉取、盘口流解析、账户同步与下单/撤单/查单/调杠杆协议。 |
| **基础设施与存储层** | `core/`、`net/`、`bus/`、`data_engine/`、`market/`、`store/`、`vault/`、`accounts/`、`portable.rs`、`logging.rs` | 统一领域类型与盘口数学（`core/`）、可热重置代理的共享 HTTP/WS 传输（`net/`）、广播事件总线（`bus/`）、按需引用计数 WS 引擎与 SQLite WAL 引擎（`data_engine/`）、目录缓存与账户同步对账（`market/`）、订单/账户/合约存储（`store/`）、AES-256-GCM 凭证库（`vault/`）、账户服务（`accounts/`）、便携目录与 panic/滚动日志（`portable.rs`、`logging.rs`）。 |

---

## 2. 端到端数据流

### 2.1 行情数据流（`<8ms` 搜索 + 按需实时盘口）

```mermaid
flowchart LR
    V_REST["6 所批量 REST\n启动 + 10s 报价预热 + 12h 目录"] --> CAT["MarketCatalog\nmarket/catalog.rs"]
    CAT -->|"静态 Instrument"| DB[("SQLite instruments")]
    CAT -->|"CatalogUpdated"| BUS["EventBus (4096)\nbus/mod.rs"]
    CAT -->|"内存零网络检索 (<8ms)"| UI_DATA["DataPage 搜索 / rank_common_symbols"]

    V_WS["交易所盘口 WS\n(按需每品种 1 Task)"] --> RT["RealtimeEngine\ndata_engine/realtime.rs\nui ∪ refcount(pinned)"]
    RT -->|"AppEvent::Book"| BUS
    BUS -->|"market://book"| UI_DATA
```

- **10 秒后台批量报价预热**：`src-tauri/src/lib.rs` 启动时完成首轮 `catalog.refresh_exchanges` 后，立即派生 10s 定时循环调用 `catalog.refresh_quotes(&all_ids, false)`（每所独立异步互斥锁 + 30s 失败退避，不写 SQLite），确保 6 所标记价、资金费率、24h 成交量常驻热内存。`search_market_info` 直接读内存返回（`<8ms`）；Top-5 行若缺少 BBO 且 WS 陈旧，立即后台触发 `merge_enriched`（无人工 5s 延迟）。
- **按需引用计数 WS 流**：`RealtimeEngine`（`data_engine/realtime.rs`）将订阅集合拆分为 `ui: HashSet<StreamKey>`（Data 页视图）与 `pinned: HashMap<StreamKey, usize>`（策略腿/下单前固定，引用计数防止多策略共享同一品种时提前断流）。断线按 2s→30s 指数退避重连，重连后自动触发 `sync.reconcile_exchange`；无帧超过 `STREAM_STALE_MS`（5s）视为陈旧。

### 2.2 账户数据流

1. **连接与防并发竞态**：`commands/accounts.rs::connect_account` 通过 RAII `ConnectGuard` 防止同一账户并发重复连接；读取 SQLite `accounts` 元数据与 `VaultStore` 凭证，经 `market::sync::build_adapter` 构造适配器，执行 `adapter.connect().await` 后在 `SyncManager` 中注册并启动 `adapter.run()`。
2. **WS / REST 同步**：
   - **Hyperliquid / Entropy**：`venues/hyperliquid/account_ws.rs` 维护 6 频道账户 WS（实时推送成交通知、挂单与仓位快照），降级时由 REST 轮询兜底。
   - **Lighter / Lighter RH / AsterDEX / Arcus**：`venues/*/rest.rs` 按 10s 周期（支持 `wake_sync()` 立即唤醒）轮询账户权益与持仓。
3. **5 秒成交宽限期与权益去重**：成交后 `SyncManager::apply_fill` 立即做本地持仓估算并启动 5s `ReconcileState`（`market/reconcile.rs`）宽限期，避免尚未结算的 REST 轮询覆盖最新成交；`SyncManager::total_equity` 通过 `wallet_key` 去重（Hyperliquid 主网与 Entropy 共用同一主钱包资金池，不重复计入）。每次状态更新通过 `AppEvent::AccountLive` → **`account://live`** 推送至前端。

### 2.3 订单与成交流

1. **统一入口**：手动下单（`commands/orders.rs::place_order`）或策略调度（`execution::place_order` / `execution::maker::place_maker_then_hedge`）均进入执行层。
2. **硬安全不变量与单次发送**：`execution/mod.rs::place_order` 依次检查账户连接态、盘口就绪（冷启动最多等 3s 首帧）与新鲜度（`!reduce_only` 时拒绝陈旧盘口）、Decimal tick/step 对齐与最小名义额、`has_unresolved_duplicate` 防重；下单/撤单严格经 `net::send_write`（30s 超时、**永不重试**，避免重复成交）。
3. **双层存储与实时推送**：`OrderStore::with_runtime`（`store/orders.rs`）在内存保存活跃订单与最多 **500** 条终态订单（超出按 `updated_at` 淘汰最旧记录），并将终态订单异步/同步持久化到 SQLite `order_history`（启动时保留最近 90 天并回填最多 500 条）。任何 `insert` / `apply_query` / `merge_open_orders` 变更均立即通过 `AppEvent::OrderUpdate` → **`order://update`** 推送到前端。
4. **后台挂单对账**：`lib.rs` 的挂单对账任务遍历所有已连接且 `v.capabilities().trading == true` 的账户（WS 降级每 10s、健康每 60s），调用 `execution::sync_open_orders` 拉取交易所真实挂单并合并至 `OrderStore`，对消失或 `Unresolved` 订单执行状态回查。

---

## 3. 双插件契约

### 3.1 交易所插件（`Venue` + `ExchangeAdapter` + `VenueCapabilities`）

注册表位于 `src-tauri/src/venues/mod.rs`（`venues::all()`），新增交易所只需新增子目录并注册一行。`VenueCapabilities` 声明 4 项能力标志：

```rust
pub struct VenueCapabilities {
    pub trading: bool,        // 支持下单/撤单/挂单对账
    pub trigger_orders: bool, // 支持交易所原生止盈止损触发单
    pub account_ws: bool,     // 支持账户级实时 WebSocket
    pub set_leverage: bool,   // 支持通过 API 动态设置杠杆
}
```

| 交易所 (`id`) | `trading` | `trigger_orders` | `account_ws` | `set_leverage` | 签名与备注 |
| --- | :---: | :---: | :---: | :---: | --- |
| `hyperliquid` | ✅ | ✅ | ✅ | ✅ | Agent EIP-712（主网全仓 `isCross: true`）+ 连接前 `extraAgents` 到期预检 |
| `entropy` | ✅ | ✅ | ✅ | ✅ | HIP-3 `io` DEX，复用 HL Agent EIP-712（逐仓 `isCross: false`） |
| `lighter` | ✅ | ✅ | 否 | ✅ | 需同级 Windows Go 签名 DLL（`SignCreateOrder` SL/TP + `SignUpdateLeverage`） |
| `lighter_robinhood` | ✅ | ✅ | 否 | ✅ | Robinhood Chain（禁用保留 `api_key_index = 157`），同上 |
| `asterdex` | ✅ | ✅ | 否 | ✅ | V3 Agent 钱包 EIP-712（`STOP`/`TAKE_PROFIT` 触发单 + `/fapi/v3/leverage`） |
| `arcus` | ✅ | ✅ | 否 | ✅ | Ed25519（Scheme 1 `op=4` `positionTpsl` 触发单 + Scheme 2 `/v1/setLeverage` + `/v1/time` 时钟偏差预检） |

### 3.2 策略插件（`StrategySchema` + 手动/自动模式 + 孤腿平仓）

- **Schema 驱动表单**：`strategy/mod.rs` 定义 `StrategySchema`（`kind`, `name`, `description`, `supports_calibration`, `fields: Vec<StrategyFieldSchema>`）并由 `get_strategy_schemas` 暴露给前端动态渲染，当前内置两种策略：
  - `spread`（价差均值回归，`strategy/spread.rs` + `strategy/premium.rs`）
  - `spread_instant`（即时价差套利，`strategy/instant.rs`）
- **手动 / 自动模式**：
  - `mode = "manual"`：交易用户指定的 `leg_a` / `leg_b` 合约。
  - `mode = "auto"`：调用 `MarketCatalog::rank_common_symbols(exchange_a, exchange_b, kind)` 按 `normalize_base_symbol` 匹配双所共有品种、计算跨所价差 `spread_bps` 与有效最大杠杆 `min(max_leverage_a, max_leverage_b)`（杠杆填 `0`/`None` 时自动采用有效最大杠杆）。
  - **持仓锁币**：一旦在某品种开仓，`active_symbol` 锁定该品种直至双腿平仓归零，防止持仓期间切币。
  - **24h 滚动窗口录制**：`spread` 自动模式自动固定 Top-5 候选品种的 WS 并写入 `premium_minutes`；仅当 `rolling_midline(..., 24, 30)` 满 **≥ 30 分钟** 有效样本后才允许开仓（不足时状态显示录制进度）。
- **内置安全与孤腿平仓**：
  - **单策略连续失败停用（`strategy/runner.rs::record_strategy_outcome`）**：每策略独立配置 `max_consecutive_failures`（默认 3，0 为关闭），达阈值仅自动停用该策略，不影响其他策略。
  - **内置孤腿平仓（`strategy/rescue.rs`）**：开/平仓双腿若出现单边成交（`rescue_orphan`）或持仓巡检发现单腿残留（`check_holding_orphan`），自动按 IOC 减仓平掉孤腿，杜绝裸露单边风险。
  - **一键急停**：`disable_all_strategies` 停用所有策略实例、释放全部策略 WS 固定计数并撤掉全部 `strategy:*` 挂单（不强制平掉现有持仓）。

---

## 4. 持久化、便携目录与安全机制

所有持久化数据严格存放在**可执行文件同级 `./data/`**（`portable.rs`），不写入 `%APPDATA%` 或 `~/.config`；WebView2 缓存目录在 `lib.rs` 通过 `WebviewWindowBuilder::data_directory(data_dir().join("webview"))` 强制重定向至 `./data/webview/`。

### 4.1 SQLite Schema 与 PRAGMA（`./data/desss.db`，`data_engine/mod.rs`）

打开连接时立即启用 4 项 PRAGMA：
```sql
PRAGMA journal_mode=WAL;
PRAGMA busy_timeout=5000;
PRAGMA synchronous=NORMAL;
PRAGMA foreign_keys=ON;
```

| 表名 | 主键 / 索引 | 用途与生命周期 |
| --- | --- | --- |
| `settings` | `key PK` | 键值配置（策略实例 JSON、UI/系统配置等），永久保存。 |
| `accounts` | `id PK` | 账户元数据（名称、交易所、脱敏标识、状态），**绝不存私钥/Secret**。 |
| `instruments` | `(exchange_id, symbol) PK` | 6 所静态合约规格（tick/step/min_notional/max_leverage/market_id），支持离线冷启动搜索。 |
| `premium_minutes` | `(pair_key, minute_ts) PK` | 跨所价差分钟级 OHLC 与边缘统计，启动时自动清理 90 天前数据（`premium::prune_old`）。 |
| `order_history` | `id PK`、`idx_order_history_updated(updated_at DESC)` | 终态订单 JSON 历史，启动时后台异步清理 90 天前数据（`db.prune_order_history(90)`）并回填最近 500 条至 `OrderStore`。 |
| `strategy_records` | `id PK`、`idx_strategy_records_closed(closed_at DESC)` | 策略平仓归零后的回合盈亏明细（名义额、手续费、净盈亏、收益率、平仓原因），供交易页「策略记录」Tab 展示，保留 90 天。 |

> **重启后丢失的内存态**：实时盘口（`latest_books`）、实时报价（`Quote`）、控制台最近 300 条日志（`recent_logs`）、策略运行计数（`strategy_stats`）与账户连接态（重启后默认未连接，重连后自动从交易所同步持仓与挂单）。

### 4.2 凭证库、网络安全与优雅退出

- **本地加密凭证库（`vault/mod.rs`）**：`./data/vault.key`（32 字节 `OsRng` 随机密钥，Unix 原子 `0o600` 创建）+ `./data/vault.enc`（`12 字节随机 Nonce || AES-256-GCM 密文`），所有写入走临时文件 `sync_all()` + 原子 `rename()`。若 `vault.enc` 存在而 `vault.key` 缺失或解密失败，拒绝覆盖原文件并将错误透传至 `get_vault_status`。
- **日志与崩溃兜底（`logging.rs`、`portable.rs`）**：`./data/logs/app.log` 采用 5 MB × 2 滚动写入（轮转前先关闭句柄避免 Windows 文件锁冲突）；`install_panic_hook` 将任意 panic 及回溯追加至 `./data/logs/crash.log`；`EventBus::log` 与 `net::http_error` 统一经 `net::redact_url_query` 剥离 URL 查询参数，防止签名泄露进日志。
- **代理与热重置（`net/mod.rs`、`net/proxy.rs`、`net/ws.rs`）**：代理按 `./data/proxy.json` > 环境变量 > Windows 注册表（优先 `http=`/`https=`）解析；`set_proxy` 调用 `net::reset_http_client()` 立即重建共享 REST 客户端，WS 连接经 `connect_ws`（HTTP `CONNECT` + `rustls` + ALPN `http/1.1`）并在代理失败时自动回退直连。
- **严格 CSP（`tauri.conf.json`）**：`default-src 'self' customprotocol: asset:; img-src 'self' asset: http://asset.localhost; style-src 'self' 'unsafe-inline'; connect-src 'self' ipc: http://ipc.localhost`；Capabilities 仅授予 `main` 窗口 `core:default` 与 `opener:default`。
- **优雅退出（`lib.rs`）**：`.build(...).run(|app_handle, event| ...)` 监听 `tauri::RunEvent::Exit`，中止所有已连接账户的同步任务并在 2s 超时保护下依次调用 `adapter.disconnect()`。

---

## 5. 完整 IPC 契约表

### 5.1 Tauri `invoke` 命令（共 32 个，注册于 `src-tauri/src/lib.rs:208-241`）

| 模块 | 命令名 | 类型 | 参数（前端 camelCase） | 返回类型 | 说明 |
| --- | --- | :---: | --- | --- | --- |
| **system** (4) | `get_app_info` | sync | — | `AppInfo` | 应用名称、版本、便携目录与 DB 路径 |
| | `get_runtime_snapshot` | sync | — | `RuntimeSnapshot` | 当前内存盘口、活跃账户快照与最近 300 条日志 |
| | `get_proxy` | sync | — | `ProxyState` | 自定义代理与当前生效代理 |
| | `set_proxy` | sync | `url` | `Result<ProxyState, String>` | 写入/清空 `proxy.json` 并热重置共享 HTTP 客户端 |
| **accounts** (8) | `list_accounts` | sync | — | `Result<Vec<AccountView>, String>` | 列出所有账户元数据（不含密钥） |
| | `create_account` | sync | `label`, `exchangeId`, `credentials` | `Result<AccountView, String>` | 校验凭证 → 写 Vault → 写 SQLite（失败自动回滚） |
| | `update_account` | sync | `id`, `label`, `exchangeId`, `credentials?` | `Result<AccountView, String>` | 更新名称或替换凭证（后端锁定 `exchangeId` 不可变） |
| | `delete_account` | async | `id` | `Result<(), String>` | 先断开同步任务，再删 Vault 与 SQLite |
| | `get_vault_status` | sync | — | `Result<Option<String>, String>` | 返回 Vault 初始化错误（`None` 表示正常） |
| | `connect_account` | async | `id` | `Result<AccountLive, String>` | 建立账户连接并启动同步循环（带防重复连接锁） |
| | `disconnect_account` | async | `id` | `Result<(), String>` | 中止同步任务并断开适配器 |
| | `list_account_live` | sync | — | `Vec<AccountLive>` | 读取所有已连接账户的最新内存快照 |
| **market** (7) | `search_market_info` | async | `query`, `exchangeIds` | `Result<Vec<MarketInfo>, String>` | 零网络内存搜索；缺失 BBO 的 Top-5 立即后台补拉 |
| | `refresh_market_catalog` | async | `exchangeIds` | `Result<CatalogRefresh, String>` | 后台强制刷新指定交易所静态目录与报价 |
| | `refresh_quotes` | async | `exchangeIds`, `force` | `Result<Vec<QuoteVenueResult>, String>` | 并发批量刷新指定交易所实时报价（不写 SQLite） |
| | `get_catalog_status` | sync | — | `CatalogStatus` | 各交易所目录条数、更新时间、最近错误与日志路径 |
| | `get_venue_schemas` | sync | — | `Vec<VenueSchema>` | 6 所凭证表单定义与能力标志 |
| | `set_stream_symbols` | sync | `keys: Vec<StreamKeyInput>` | `()` | 更新 Data 页按需 WS 订阅集合（不影响策略 `pinned`） |
| | `rank_common_symbols` | sync | `exchangeA`, `exchangeB`, `kind` | `Result<Vec<CommonSymbolRank>, String>` | 跨所共有品种价差与杠杆排行（Auto 模式选币） |
| **orders** (5) | `place_order` | async | `input: PlaceOrderInput` | `Result<OrderInfo, String>` | 经执行层硬校验与单次发送下单（含 `triggerIsMarket`） |
| | `cancel_order` | async | `accountId`, `orderId`, `symbol` | `Result<OrderInfo, String>` | 撤单并更新 `OrderStore` |
| | `list_open_orders` | async | `accountId` | `Result<Vec<OrderInfo>, String>` | 读取 `OrderStore` 中该账户的非终态订单 |
| | `list_order_records` | sync | — | `Vec<OrderInfo>` | 返回全部订单记录（含历史回填，最新在前） |
| | `list_order_fills` | sync | — | `Vec<TradeInfo>` | 返回内存成交明细（最新在前） |
| **strategy** (8) | `list_strategies` | sync | — | `Result<Vec<StrategyView>, String>` | 列出持久化策略实例及实时运行统计 |
| | `save_strategy` | sync | `input: SaveStrategyInput` | `Result<SaveStrategyResult, String>` | 创建或更新策略实例（返回中线告警等提示） |
| | `set_strategy_enabled` | sync | `id`, `enabled` | `Result<StrategyInstance, String>` | 启停单个策略（停用时检查残余仓位并释放 `pinned` 流） |
| | `delete_strategy` | sync | `id` | `Result<StrategyInstance, String>` | 删除策略实例并释放其固定订阅 |
| | `analyze_premium` | sync | `pairKey`, `hours`, `feesBps` | `Result<PremiumAnalysis, String>` | 基于 `premium_minutes` 计算均值回归中线与上下轨 |
| | `disable_all_strategies` | async | — | `Result<usize, String>` | 一键停用全部策略、释放订阅并撤掉全部 `strategy:*` 挂单 |
| | `list_strategy_records` | sync | `limit?` | `Result<Vec<StrategyRecord>, String>` | 查询 `strategy_records` 策略平仓盈亏记录（交易页「策略记录」Tab） |
| | `close_strategy_positions` | async | `strategyId` | `Result<String, String>` | 一键市价双腿平仓指定策略持仓并记录平仓结果 |

### 5.2 后端实时推送事件（共 5 个，转发于 `src-tauri/src/commands/system.rs::spawn_bus_forwarder`）

| 事件名 | `AppEvent` 变体 | Payload 类型 | 触发来源与用途 |
| --- | --- | --- | --- |
| `market://book` | `AppEvent::Book(OrderBook)` | `OrderBook` | `RealtimeEngine::publish`，推送实时盘口买/卖档位 |
| `account://live` | `AppEvent::AccountLive(AccountLive)` | `AccountLive` | 交易所 WS/REST 轮询与成交本地估算，推送权益、持仓与延迟 |
| `order://update` | `AppEvent::OrderUpdate(OrderInfo)` | `OrderInfo` | `OrderStore` 任意订单状态变更（下单/成交/撤单/对账）即时推送 |
| `app://log` | `AppEvent::Log(LogEntry)` | `LogEntry` | `EventBus::log`（已脱敏 URL 查询参数），驱动底部控制台抽屉 |
| `catalog://updated` | `AppEvent::CatalogUpdated` | `()` | `MarketCatalog` 刷新或 BBO 补拉完成，通知 Data 页重新检索 |
