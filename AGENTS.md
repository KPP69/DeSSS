# DeSSS 工程指南（AGENTS.md）

本文件是面向所有 AI Agent 与开发者的**唯一工程总入口**。任何代码改动均须遵守下方文档同步契约与工程铁律。

## 强制文档同步契约（变更代码未同步文档视为未完成）

| 代码变更范围 | 必须同步更新的文档 |
| --- | --- |
| 策略逻辑、标定/漂移算法、信号/深度计算、参数或风控/兜底闭环 | `docs/STRATEGIES.md` |
| 增删交易所、修改签名/认证、费率、下单预算、限频或能力矩阵 | `docs/VENUES.md` + `README.md` 交易所总表 |
| 增删顶层模块目录、修改构建/测试命令或变更工程铁律 | `AGENTS.md` |

文档中所有反引号引用的仓库相对路径及废弃标识符均受 `src-tauri/src/v7_props.rs::docs_referenced_repo_paths_exist` 单元测试在 CI 中强制校验，禁止出现死链或已删除历史路径。

## 顶层模块地图

- `.github/workflows/build.yml`：CI 流水线（`check-linux` 全量门禁 + `build-windows` 便携包构建）。
- `scripts/gen_icon.py`：本地首次构建前生成 `src-tauri/icons/icon.{png,ico}`。
- `src/`（React 18 + TypeScript + Tailwind + Zustand 前端）：
  - `src/pages/`：5 个业务页面（账户 / 策略 / 交易 / 数据 / 系统）。
  - `src/components/ui/`：唯一允许原生 `<button>` / `<input>` 的基础组件库（含 `<SplitPair>`、`DataTable`、SVG `Icon`、Portal 定位与骨架屏）。
  - `src/components/strategy/`：策略列表、`StrategyEditor.tsx`、24h 标定分析面板 `AnalyzePanel.tsx` 及 `src/components/strategy/spread/`、`src/components/strategy/shared/`。
  - `src/components/trading/`：交易页持仓/挂单/记录子表与平仓确认弹窗。
  - `src/hooks/` & `src/store/` & `src/lib/`：IPC 调用封装、Zustand 实时/草稿状态与统一格式化（`src/lib/format.ts`、`src/lib/types.ts`）。
- `src-tauri/src/`（Rust / Tauri v2 后端）：
  - `src-tauri/src/core/`：交易所无关基础层（类型状态机、`Decimal` 精度对齐、订单簿、错误分类、通用签名/工具与日志清洗）。
  - `src-tauri/src/net/`：HTTP 客户端（`send_read` / `send_write` / `read_json`，`ring` TLS）、代理与有界超时 WS。
  - `src-tauri/src/bus/`：内存事件总线（盘口缓存、notifier 回收与 33ms 合并推送）。
  - `src-tauri/src/accounts/` & `src-tauri/src/vault/`：账户元数据 CRUD、凭证校验与 `./data/vault.{key,enc}` AES-256-GCM 加密库。
  - `src-tauri/src/venues/`：6 家交易所适配层（`hyperliquid/` 含 Entropy、`lighter/` 含 RH Lighter、`arcus/`、`ondoperps/`）与注册表 `src-tauri/src/venues/mod.rs`。
  - `src-tauri/src/market/` & `src-tauri/src/reconcile/`：标的目录、账户同步与统一对账循环（20s 健康校对 / 1s 断线接管 / 权威查仓）。
  - `src-tauri/src/data_engine/` & `src-tauri/src/store/`：SQLite WAL（7 表）与后台写盘、公共 WS 聚合、账户/标的/订单内存存储。
  - `src-tauri/src/execution/`：全局唯一写路径（`src-tauri/src/execution/mod.rs`）。
  - `src-tauri/src/strategy/`：策略调度底座 `runtime/`、5 步粉尘救援 `rescue/`、回合记账 `round_tracker.rs`、公共守卫 `guard.rs` / `pool.rs` 及唯一策略实现 `src-tauri/src/strategy/spread/`。
  - `src-tauri/src/commands/`：Tauri IPC 薄封装层。

## 构建与测试命令

```bash
python scripts/gen_icon.py                                                   # 首次本地构建生成图标
npm run build                                                                # 前端 tsc + vite 生产构建
npm test                                                                     # 前端 Vitest + fast-check 属性测试
cargo clippy --locked --manifest-path src-tauri/Cargo.toml --lib -- -D warnings
cargo test --locked --manifest-path src-tauri/Cargo.toml
```

## 不可妥协的工程铁律

### 后端与安全
1. **读写 HTTP 严格分离（`src-tauri/src/net/mod.rs`）**：下单、撤单、改杠杆等写请求**必须**走 `net::send_write`（单次发送、30s 超时、**绝不自动重试**），超时/传输异常一律映射为 `UnknownOutcome`/`Transport` 进入对账；幂等读请求走 `net::send_read` / `net::read_json`。
2. **单一写路径（`src-tauri/src/execution/mod.rs`）**：全部下单、撤单、调杠杆与敞口补平必须经 `execution::place_order` / `cancel_order` / `ensure_leverage`，严禁绕过 `OrderStore` 直调适配器。
3. **精度与能力驱动**：价格/数量对齐与线缆格式化统一经 `rust_decimal::Decimal`（`src-tauri/src/core/precision.rs` 与 `src-tauri/src/venues/common.rs`），禁止 `f64::to_string()`；能力判断一律走 `VenueCapabilities` / `VenueSchema`，严禁在业务层硬编码 `exchange_id == "..."`。
4. **Vault 与密钥安全**：凭证仅加密存放于 `./data/vault.enc`（主密钥 `./data/vault.key` 0600 权限，损坏绝不覆盖）；私钥永不入日志；`LighterSigner::drop` 通过 `zeroize` 清零内存；被任意策略引用的账户禁止删除；换密严格按「校验落盘 → 断链停同步释放旧签名器 → 刷新事件总线标签」执行。
5. **策略互斥、原子落盘与编辑清理**：严格执行 **1-account-1-strategy** 跨模式/启停状态互斥；策略配置读写在 `STRATEGY_CFG_LOCK` 下串行落盘防 Lost Update；`save_strategy` 变更 `mode`/账户/标的时必须释放旧流订阅并清理 `dust_exempt`/`dust_bump_tried`；Auto 模式同账户编辑保留锁标，换户/换所/切手动立即清空锁标。
6. **断连/降级保护与 5 步粉尘闭环**：WS 发送（3s）/关闭（500ms）/建连全链路有界超时；账户断连、降级（`NaN`）或 REST 权威查仓失败时**绝不解锁换币、绝不覆盖持仓为 0、绝不盲目补平**；异常补平与手动平仓均**绝不自动停用策略**；5 步粉尘闭环中第 5 步 `bump_and_flatten_leg` 失败必须显性置 `paused` 并写入 `last_error`。
7. **状态机与持久化不变量**：`OrderStore` 按 `(account_id, order_id)` 隔离防跨账户串单，5 个终态不可逆，`order_notifiers` 终态即清、`book_notifiers` 按引用计数回收；`open_rounds` 持久化于 SQLite `settings`，重启不丢；控制台日志必须经 `sanitize_error` / `sanitize_console_message` 清洗（零原始 URL / 堆栈）；保留旧 DB `spread_instant` 加载期自动清理逻辑。
8. **运行时与门禁**：全局分配器 `mimalloc`，TLS 统一 `ring` + `webpki-roots`；IPC DTO 统一 `#[serde(rename_all = "camelCase")]`；所有提交必须通过 `cargo clippy --lib -- -D warnings` 零警告门禁。

### 前端约束
1. **5 页骨架与组件纪律**：仅保留 5 个业务页；`src/components/ui/` 之外禁止原生 `<button>` / `<input>`；禁止右侧 `Drawer`、禁止 `toast.success`、禁止卡片套卡片、禁止 Unicode 图标（统一 SVG `Icon`）；严禁渲染未打通后端的伪选项。
2. **表格、成对数值与表单**：`DataTable` 全站 100% 左对齐且固定行高，行数变化不重置 `scrollTop`；成对数值统一使用 `<SplitPair>`；数值/时间格式化统一收口至 `src/lib/format.ts`；默认值与提示放进 `placeholder`，不堆砌多行说明。
3. **数据流安全**：前端实时状态合并严格按时间戳单调防回退；数据页仅手动提交搜索且锁定排序防跳行；页面流按 `owner` 隔离；业务术语统一用「标的」（禁止写「选币」）。

## 扩展 Checklist

### 接入新交易所
1. 新建 `src-tauri/src/venues/<dex>/`，实现 `Venue` 与 `ExchangeAdapter`（写路径用 `net::send_write`、格式化用 `venues::common`、准确声明 `VenueCapabilities` 与 `CredentialField`）。
2. 在 `src-tauri/src/venues/mod.rs` 的 `all()` 注册 1 行（前端由 `VenueSchema` 自动驱动，无需硬编码）。
3. 视交易所限频更新 `src-tauri/src/strategy/spread/rate_guard.rs` 下单预算（若非默认 60/min）。
4. 补充签名/解析/下单单元测试，运行全量 `clippy` 与 `test`。
5. 同步更新 `docs/VENUES.md` 与 `README.md` 交易所总表。

### 修改策略逻辑或参数
1. 在 `src-tauri/src/strategy/spread/` 完成修改（保持 `rescue/` 参数无关、不破坏平仓优先与旧 DB 兼容反序列化）。
2. 若涉及前后端 DTO/校验，同步 `src/lib/types.ts`、`src/components/strategy/` 并跑通 `npm test` 与 `npm run build`。
3. 补齐对应 Rust 单测 / `proptest!` 守门测试，确保 `prop_analyze_and_resolve_auto_ranking_identical` 等不变量全绿。
4. 同步更新 `docs/STRATEGIES.md`。
