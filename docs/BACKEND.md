# DeSSS Rust 后端工程文档

> 对应当前源码实现（Tauri v2 + Rust 2021 + Tokio + bundled SQLite `rusqlite` + `mimalloc` + `ring` TLS）。

---

## 一、核心设计原则与不变量

1. **写路径单发铁律（At-Most-Once）**：
   - 所有资金写操作（下单、撤单、调杠杆）唯一通过 `net::send_write` 发送（30s 超时，**绝不自动重试**）；超时/5xx/断连统一映射为 `VenueError::UnknownOutcome`，交 `OrderStore` `Unresolved` 对账裁决。
   - 只读请求走 `net::send_read`；共享 HTTP 客户端启用 `tcp_nodelay(true)`、`tcp_keepalive(60s)`、`http2_keep_alive_interval(10s)`、`pool_idle_timeout(75s)`，且支持代理变更时热重置（`reset_http_client()`）。
   - TLS 统一采用 `ring` + `webpki-roots`（`reqwest` 与 `tokio-tungstenite` 共享，无重复 `aws-lc-rs` 栈），WS 建连复用 `OnceLock<Arc<rustls::ClientConfig>>`。
2. **全链路 `Decimal` 精确计算**：
   - 价格/数量步长对齐统一在 `core/precision.rs` 使用 `rust_decimal::Decimal` + `checked_div` 完成：
     - `is_flat(qty, step) = qty.abs() < (step * 0.5).max(1e-12)` 为全仓唯一空仓判定真源；
     - `align_price_for_order_type` 严格区分方向：Taker（`ioc` / `market`）买向上 `ceil`、卖向下 `floor`（绝不抹掉保护滑点）；Maker（`limit` / `post_only`）买向下、卖向上。
   - `venues::common::format_f64_decimal` 杜绝科学计数法（`1e-7`）与浮点尾差。
3. **单一写管道与下单/撤单终态核实（第 2 层）**：
   - 全部下单/撤单/补平经 `execution::*` 进入 `OrderStore`，绝不绕过；无全局 `risk/` 模块，不可配置的硬安全不变量（`reduce_only` 豁免陈旧盘口、对齐后 `min_notional`、60s `Unresolved` 重复单门控）内联在 `execution/mod.rs`。
   - **下单立即短轮询确认**：`execution::place_order` 遇到 `Submitted` / `Unresolved` 时，交由 `reconcile::confirm_order_after_submit` 内置 WS 事件唤醒 + REST 短轮询（`0.3s → 0.5s → 0.8s → 1.2s`）确认真实状态（IOC/市价单等到终态，`post_only`/限价单拿到 `Open` 或终态立刻返回），并由账户统一对账循环兜底（5 次明确查无此单标 `Failed`，网络错误按 `NaN` 继续重试）。
   - **撤单强制 REST 终态核实**：调用 `cancel_order` 后一律走 REST 核实最终为 `Canceled` 或撤单瞬间已 `Filled`，并补齐成交记录。
4. **零死锁与低延迟内存架构**：
   - 全局分配器使用 `mimalloc`；`[profile.release]` 启用 `opt-level = 3`、`lto = "thin"`、`codegen-units = 1`、`strip = "symbols"`（保留 `panic = "unwind"` 以写出 `crash.log`）。
   - 锁序严格无环：`RealtimeEngine` 将 `ui`/`pinned`/`mux` 合并为单锁 `Mutex<StreamRegistry>`（加只读 `last_update` / `exchange_alive`）、`OrderStore`（`orders < unresolved_attempts`）。

---

## 二、核心模块与数据结构

| 模块 | 路径 | 职责与关键优化 |
|---|---|---|
| **网络层** | `src-tauri/src/net/` | `mod.rs`（HTTP/2 长连接池 + `send_write`/`send_read`）、`ws.rs`（`OnceLock` TLS 缓存、共享单一建连截止时间、`WS_SEND_TIMEOUT=3s` / `WS_CLOSE_TIMEOUT=500ms` 强制超时且异常先解绑 `ws_rpc` 后关连、`WS_DEGRADED_AFTER=30s` / `WS_SILENCE_DISCONNECT=50s`、`0.5s→1s→2s→4s→10s` 退避重连）、`proxy.rs`（Windows 注册表 `ProxyServer` 解析 + 热切换）。 |
| **实时盘口** | `src-tauri/src/data_engine/realtime.rs` & `core/book.rs` | `pinned` 为 Owner 集合 `HashMap<StreamKey, HashSet<String>>`（幂等 pin/unpin，零泄漏）；单一 20s 心跳（HL JSON `ping`、Lighter/Arcus/AsterDEX 协议 `Ping`，零 Lighter 主动 JSON ping）+ 45s 读静默断线；AsterDEX 30 流打包订阅与 HL/Lighter/Arcus 15 标的/批平滑订阅；首帧 `wait_for_first_frame` 走 `Notify`（<1ms）；`BookState` 过滤 `NaN`/非正价量、`f64::total_cmp` 全序、`Side::replace` 预排序快路径与 `Side::apply` `binary_search_by` 增量更新。 |
| **事件总线** | `src-tauri/src/bus/mod.rs` & `commands/system.rs` | `latest_books` 采用两级 `RwLock<HashMap<String, HashMap<String, Arc<OrderBook>>>>`（含 `book_notifiers` <1ms 策略唤醒），`get_book()` O(1) 零全表克隆；`spawn_bus_forwarder` 对 `market://book` 做 **33ms（30fps）Latest-Wins 合并**推前端，`order://update` / `account://live` / `app://log` / `catalog://updated` 即时推送。 |
| **订单存储** | `src-tauri/src/store/orders.rs` | 写锁内强制 `OrderInfo::transition()` 保证终态不可逆；`oid_to_cloid` 按 `(account_id, order_id)` 复合键隔离跨账户 O(1) 索引、`has_active_for_origin` O(1) 在途检查（排除触发保护单与 `Unresolved`）、`order_notifiers` 按 `cloid` `Notify` 唤醒（使 Maker→Hedge 延迟 <0.1ms）；终态上限 500 条并同步驱逐 `fills` / `oid_to_cloid` / `order_notifiers` / `applied_cum_fills` 实现 100% 有界内存；D10 成交去重支持字符串 `(order_id, trade_id)` 与单调累计量 `note_applied_cum_fill`。 |
| **统一对账中心** | `src-tauri/src/reconcile/mod.rs` | 全仓唯一对账中心（已删除 `lib.rs` 独立 60s/10s 后台任务与旧 `market/reconcile.rs` 兼容层）：① `run_account_reconcile_loop`（健康 20s 全量对账账户+挂单，降级 1s/Lighter 1.05s 账户轮询 + 每 5 轮约 5s 同步挂单，合并 5s 宽限期唤醒）；② `confirm_order_after_submit`（下单后短轮询）；③ `reconcile_order` / `sync_open_orders_for_adapter`（单笔与活跃挂单对账）；④ `fetch_pair_positions_authoritative`（`0ms+400ms` 双边权威查仓，超时/异常按 `NaN` 中止）。 |
| **市场与同步** | `src-tauri/src/market/` | `catalog.rs`（`get_exact` O(1) 查找、`symbol_for_market_id` 查表、`rank_common_symbols`、10s 刷新超时 + 启动失败即时重试 1 次）、`sync.rs`（`get_live` O(1) 单账户读取、TOCTOU 互斥连接）。 |
| **策略隔离架构** | `src-tauri/src/strategy/` | `runtime/`（`mod.rs` + `tests.rs`）为策略无关 Actor 调度底座（配置变更 `STRATEGY_CFG_NOTIFY` 亚毫秒唤醒、盘口 `Notified::enable()` 前置防丢帧、每策略 `STRATEGY_ROUND_LOCKS` 排他锁、`open_rounds` 持久化至 `settings`）；`spread/`（`premium` 单事务批写 + 批量水合走 `spawn_blocking`）与 `instant/`（`LighterSigner` FFI 迁入 `spawn_blocking`）完全物理隔离零互引；`rescue/` 经显式 `RescuePolicy` 执行 5 步粉尘闭环，并支持 `check_holding_orphan_immediate` 在失败路径跳过 5s 宽限期即时救援。 |
| **优雅退出** | `src-tauri/src/core/types.rs` & `lib.rs` | `ShutdownBarrier` + RAII `InflightGuard`：`RunEvent::Exit` 先停新策略轮次、等待在途双腿/抢救协程排空（上限 7s）后再断开适配器与落盘。 |
| **持久化与保险库** | `src-tauri/src/data_engine/mod.rs` & `vault/mod.rs` | SQLite WAL + `busy_timeout=5000` + `synchronous=NORMAL` + `foreign_keys=ON`；独立后台线程 `desss-order-history` 非阻塞落盘订单历史（`load_order_history` 带 `Flush` 屏障）；启动期 90 天清理异步执行。`VaultStore` 用 AES-256-GCM + 独立 `.tmp` 原子写入 + `Drop` 内存零化 + 损坏绝不覆盖原文件。 |

---

## 三、SQLite 表结构（`./data/desss.db`）

| 表名 | 用途 | 保留策略 |
|---|---|---|
| `settings` | 策略配置 JSON、主题、杂项设置 | 永久 |
| `accounts` | 账户元信息与费率 `maker_fee_pct`/`taker_fee_pct`（凭证密文在 `vault.enc`） | 永久 |
| `instruments` | 6 家交易所合约目录缓存 | 刷新覆写 |
| `order_history` | 历史订单记录 | 90 天自动清理 |
| `trade_fills` | 成交明细历史（停机前 `flush_order_history` 落盘） | 90 天自动清理 |
| `premium_minutes` | 价差分钟级快照（`INSERT OR REPLACE` 防时钟回拨冲突） | 90 天自动清理 |
| `strategy_records` | 每轮策略完整平仓回合汇总（净收益/收益率/手续费/耗时/结束方式） | 90 天自动清理 |

---

## 四、测试与 CI 门禁

GitHub Actions `.github/workflows/build.yml` 每次推送自动执行：
1. `cargo check --all-targets`（编译全部库与测试）；
2. `cargo clippy --locked --lib -- -D warnings`（零警告静态门禁）；
3. `cargo test`（470+ 单元测试 + `v6_props.rs` / `v7_props.rs` 硬化与状态机属性测试 + 纯 Rust L2 撮合状态机 `strategy/sim_props.rs`，不变量总账见 `docs/INVARIANTS.md`）；
4. `build-windows`（打包无安装器便携目录 `DeSSS-windows-portable`，并自动校验 `lighter-signer-windows-amd64.dll` `v1.0.12`）。

---

## 五、统一控制台日志规范与错误清洗（方案 A）

所有控制台日志经 `EventBus::log` 统一过 `core::util::sanitize_console_message` / `sanitize_error`：

1. **全局错误清洗铁律（零网址、人话化、保错误码）**：
   - 清洗顺序：先剥离全部 `http(s)://` / `ws(s)://` 网址 → 提取 HTTP 状态码或交易所 `code` → 映射高频错误为简明中文 + 短错误码 → 未知错误去冗余 IO 前缀后截断至 ≤ 80 字符。
   - 高频映射：`close_notify` / `unexpected-eof` / `Connection reset` → `对端主动断开（EOF）`；`timed out` → `请求超时`；`429` → `触发限频（429）`；`401/403` → `鉴权失败（401/403）`；`5xx` → `交易所服务异常（5xx）`；`badAloPx` / `post only` → `挂单穿盘被拒`；`insufficient margin` → `保证金不足`。
2. **三层统一格式**：
   - **第 1 层（连接与同步）**：`[公共 WS|私有 WS|REST] 对象 [已连接|断线|已恢复|降级|限频|熔断] 简明说明`（正常 20s 心跳与 20s 周期对账不刷屏）。
   - **第 2 层（订单全链路零静默断点）**：`[私有 WS|REST] 账户 标的 [委托|已受理|已挂单|已成交|部分成交|部分成交已撤余量|未成交已撤|待对账|被拒|失败|结果未知|对账失败] 方向 数量 @ 价格（#短单号，属性）`（异步 `[已受理]` 经 WS 或短轮询/后台扫尾确认后统一补打闭环终态，数量与价格经 `Decimal` 去尾零）。
   - **第 3 层（策略独立运行与敞口补平）**：`[录制中|监控中|交易中|持仓中|已平仓|未成交|暂停|冷却|对账中|敞口补平|对账完成|手动平仓] 策略名（标的） 核心数据`（`录制中`/`监控中`/`持仓中` 60s 心跳节流，异常敞口补平必带双腿真实持仓 `A/B` 与净敞口 `net`）。
