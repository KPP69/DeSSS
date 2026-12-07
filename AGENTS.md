# DeSSS 工程指南（AGENTS.md）

本文件面向参与 DeSSS 开发的 AI Agent 与贡献者，记录仓库结构、构建命令、不可妥协的前后端工程约束及标准扩展流程。

---

## 1. 仓库地图与构建/测试命令

```text
DeSSS/
├── .github/workflows/build.yml   # Windows 便携包构建 + Linux cargo check/test + 前端 tsc/vite
├── scripts/gen_icon.py           # 本地首次构建前生成 src-tauri/icons/icon.{png,ico}
├── src/                          # React 18 + TypeScript + Tailwind + Zustand 前端
│   ├── pages/                    # 5 个业务页：AccountPage / DataPage / TradingPage / StrategyPage / SystemPage
│   ├── components/ui/            # 唯一允许原生 <button>/<input> 的基础组件库（含 Icon.tsx / Skeleton.tsx / useFloatingPosition.ts / SplitPair.tsx 等）
│   ├── components/strategy/      # 策略列表与独立编辑页：StrategyEditor(薄路由) / shared/ / spread/ / instant/
│   ├── components/trading/       # 交易页子表与弹窗
│   ├── hooks/                    # useInvoke / useLiveStream / useMarketSearch / useStrategies / useTradingData / useVenueSchemas
│   ├── store/                    # Zustand 状态（含 UI 草稿持久化：useAccountUiStore / useDataUiStore / useStrategyUiStore 等）
│   └── lib/                      # format.ts / tauri.ts / types.ts / symbol.ts / venues.ts / virtualWindow.ts / escapeStack.ts
└── src-tauri/src/                # Rust (Tauri v2) 后端
    ├── core/                     # 交易所无关基础层：types / precision / book / error / signing / market / symbol / stream_kind / util
    ├── net/                      # HTTP 客户端（send_read / send_write / read_json，ring TLS）、代理（proxy.rs）、WS（ws.rs）
    ├── bus/                      # 内存事件总线（两级 latest_books + book_notifiers + 33ms 合并推送）
    ├── accounts/                 # 账户元数据 CRUD 与凭证校验辅助
    ├── venues/                   # 交易所适配层：mod.rs / common.rs / {hyperliquid, lighter, asterdex, arcus}/
    ├── market/                   # catalog.rs（含 rank_common_symbols）/ sync.rs / reconcile.rs（兼容重导出）
    ├── reconcile/                # mod.rs（统一对账中心：20s 健康全量对账 / 1s 断线接管 / 下单短轮询 / 双边权威查仓）
    ├── data_engine/              # mod.rs（SQLite WAL + desss-order-history 后台写线程）/ realtime.rs（公共 WS 聚合）
    ├── store/                    # accounts.rs / instruments.rs / orders.rs（内存 + order_history 持久化 + 推送）
    ├── vault/                    # ./data/vault.key + vault.enc（AES-256-GCM 便携加密库）
    ├── execution/                # mod.rs（唯一写路径）/ maker.rs（Post-Only + IOC 对冲）
    ├── strategy/                 # runtime.rs（公共调度底座）/ guard.rs / rescue.rs（参数无关 5 步粉尘闭环）/ pool.rs / round_tracker.rs / spread/{mod,signal,premium,auto_pool,engine}.rs / instant/{mod,signal,auto_pool,engine}.rs
    ├── commands/                 # Tauri IPC 薄封装：{accounts, market, orders, strategy, system}.rs
    └── {lib, main, logging, portable}.rs
```

### 常用命令
```bash
# 1. 生成图标（仓库未提交 icon.png / icon.ico，首次本地构建前必须执行）
python scripts/gen_icon.py

# 2. 前端类型检查、属性测试与打包
npm ci
npm run build
npm test

# 3. 后端编译检查、死代码/无用导入门禁与全量单元测试
cargo check --manifest-path src-tauri/Cargo.toml --all-targets
cargo clippy --manifest-path src-tauri/Cargo.toml --lib -- -D warnings
cargo test --manifest-path src-tauri/Cargo.toml
```
CI 流水线见 `.github/workflows/build.yml`（含 Windows 便携包与 Linux `cargo test`）。

---

## 2. 后端不可妥协约束

1. **读写 HTTP 严格分离（`src-tauri/src/net/mod.rs`）**：
   - 所有**写请求**（下单、撤单、改杠杆等）**必须**使用 `net::send_write`（单次发送、30s 超时、**绝不自动重试**）；超时/传输异常只能映射为 `VenueError::UnknownOutcome` / `Transport` 进入对账，绝不猜成交或重发。
   - 幂等**读请求**使用 `net::send_read` / `net::read_json`（允许陈旧连接池单次重试）。
2. **金额与精度统一使用 `Decimal`**：
   - 所有价格/数量步长对齐、成交均价、字符串格式化必须通过 `rust_decimal::Decimal`（`core::precision` 与 `venues::common::format_decimal` / `format_f64_decimal`），禁止直接用 `f64::to_string()` 拼接交易所线缆参数。
3. **单一写路径（`src-tauri/src/execution/mod.rs`）**：
   - 所有下单、撤单、敞口补平都必须经过 `execution::place_order` / `execution::cancel_order` / `execution::ensure_leverage`，严禁任何模块绕过 `OrderStore` 直接调用 `adapter.place_order` 或 `adapter.cancel_order`。
4. **能力驱动，禁止硬编码交易所**：
   - 一律通过 `VenueCapabilities`（`venues/mod.rs`，含 `trading`、`trigger_orders`、`account_ws`、`set_leverage`、`ws_trading`、`isolated_margin_only`）与 `VenueSchema.symbol_prefix` 判断能力与前缀，严禁在业务层写 `exchange_id == "hyperliquid"`、`adapter.id() != "asterdex"`、`exchangeId === "entropy"` 等特判。
5. **无全局 `risk/` 模块**：
   - 已彻底移除全局 `risk/` 与风控页。不可配置的底层硬安全不变量（账户已连接、非 reduce-only 盘口未过期、正数且 Decimal 对齐、`min_notional`、未确认重复单拦截）直接内联在 `execution/mod.rs`；业务级限额（保证金、杠杆、配对数、连续失败自动停用）归各策略实例自有（`strategy/`）。
6. **策略完全独立与净敞口补平红线**：
   - 每个策略（`strategy/spread/`、`strategy/instant/`）**必须完全独立维护**各自的前置校验、自动池、信号、执行、净敞口阈值与补平参数，**严禁跨策略互相引用或共用业务规则**，`rescue.rs` 绝不读取 `inst.params`/`inst.instant_params`（改一个策略绝不影响另一个）。
   - 不在策略层设 1.5s 盘口时间差与 5s 持仓陈旧拦截；账户就绪统一看第 1 层「已连接 + `!degraded`（非 `NaN`）+ 已完成首轮权威 REST 同步（`ts > 0`）」。
   - 异常补平必须先做双边 REST 权威查仓二次确认（失败/超时按 `NaN` 中止）；无论异常补平还是手动平仓均**绝不自动停用策略**。
   - **控制台日志必须过统一清洗器**（`core::util::sanitize_error` / `sanitize_console_message`），严禁打印原始 URL 或裸 Rust 堆栈；业务术语统一使用「标的」（禁止写「选币」）。
7. **便携目录 `./data` 存储与非阻塞落盘规范**：
   - 所有持久化数据位于可执行文件同级 `./data`：SQLite 开启 `WAL` 模式，共 7 张表：`order_history`（保留 90 天，经独立后台线程 `desss-order-history` 非阻塞落盘并在退出时 `flush_order_history`）、`trade_fills`（成交明细，保留 90 天）、`strategy_records`（保留 90 天）、`premium_minutes`（保留 90 天，策略热路径走 `strategy/spread/premium.rs` 24h 内存环形缓存 `rolling_midline`）、`instruments`、`accounts`、`settings`；凭证通过 `vault`（AES-256-GCM）加密落盘，绝不写系统钥匙串或全局目录。
8. **IPC 对齐、运行时性能与静态门禁**：
   - 跨 IPC 的 Rust DTO 必须标注 `#[serde(rename_all = "camelCase")]`；订单状态更新由 `OrderStore` 经 `EventBus` 自动推送 `order://update` 至前端。
   - 全局分配器使用 `mimalloc`，TLS 统一走 `ring` + `webpki-roots`（禁止混入重复 TLS provider）；所有提交必须通过 CI 的 `cargo clippy --lib -- -D warnings` 零警告门禁。

---

## 3. 前端不可妥协约束

1. **5 页结构与零冗余浮层**：
   - 仅保留 5 个业务页：`账户 / 策略 / 交易 / 数据 / 系统`（已删除 `RiskPage`）。
   - **禁止右侧 `Drawer` 抽屉**；**禁止 `RefreshButton` 悬浮 tooltip**；**禁止 `toast.success`**（仅错误路径弹出 error toast）。
   - `src/components/ui/` 之外**禁止出现原生 `<button>` 与 `<input>`**，全部复用 UI 组件库。
2. **统一格式化与表格规范**：
   - 所有数值/价格/百分比/时间格式化统一收口至 `src/lib/format.ts`。
   - `DataTable` 仅维护单一舒适行高（`36px`），仅数字列使用 `.num` 等宽字体（中文列禁止等宽），且行数变化时**绝不重置 `scrollTop`**。
3. **数据页（`DataPage.tsx` + `useDataUiStore.ts`）**：
   - 仅支持**手动提交搜索**（`Input` + `搜索` 按钮 + `交易所` 筛选，禁止输入时自动发请求）；`重置` 按钮一键清空搜索词、结果并退订 WS。
   - 排序顺序在搜索或点击列头时锁定（禁止随实时行情跳动重排），且永不将已有价格闪烁回 `—`。
4. **策略页与账户页草稿持久化**：
   - 策略页采用**页内双栏编辑器**，表单草稿持久化在 `useStrategyUiStore`（切页不丢）。
   - 账户新增/编辑采用**居中 `Modal`**，草稿持久化在 `useAccountUiStore`。
5. **系统页（`SystemPage.tsx`）**：
   - **无顶部工具栏**，直接展示代理配置、日志与关于信息（版本号与 `./data` 路径取自 `getAppInfo()`）。
6. **成对数值对齐、全左对齐表格与极简表单规范**：
   - 所有 `A / B` 成对数值单元格（如买一/卖一、开仓价/标记价、未实现/已实现盈亏、止盈/止损）**必须**使用 `<SplitPair>`（左对齐固定左槽宽 + 居中 `/` + `tabular-nums`），确保 `/` 永不左右跳动且贴紧单元格左缘。
   - **禁止**在页面底部或弹窗内堆砌冗长的多行说明段落；默认值与输入提示一律放进输入框 `placeholder`。
   - **全站表格 100% 左对齐（编译期锁死）**：`DataTable` 已彻底删除 `aligns` 参数，禁止重新引入右对齐/居中混排或表头拖拽调列宽。
   - **严禁渲染未打通后端的假开关/伪选项**（如市价/限价切换等），所有 UI 控件必须端到端贯穿至交易所适配器生效。
7. **前端设计系统与交互原语铁律（已全量落地，详见 [docs/FRONTEND.md](./docs/FRONTEND.md) 第五节）**：
   - Operate 高密度桌面终端定位、零新增重型 UI/图标依赖、**零卡片套卡片**、**零 Unicode 图标**（统一 `1.5px` SVG `Icon.tsx`）、统一 `z-index` Token 阶梯（`sticky:10 < drawer:30 < modal:40 < popover:50 < toast:60 < tooltip:70`）、Portal 浮层碰撞翻转（`useFloatingPosition.ts`）+ `Modal` Focus Trap、骨架屏占位（`Skeleton`/`TableSkeleton`）、7 态控件矩阵、`StatCard` 左对齐紧凑化、浏览器原生表面主题化与 `prefers-reduced-motion` 全局降级。
8. **7 份文档同步规则**：
   - 改动架构、IPC、前端规范、后端模块、策略参数或交易所能力时，必须同步更新对应的文档（`README.md`、`ARCHITECTURE.md`、`AGENTS.md`、`docs/{FRONTEND,BACKEND,STRATEGIES,VENUES}.md`），禁止留存过时文档。

---

## 4. 标准扩展配方

### 4.1 新增交易所（2 步）
1. 在 `src-tauri/src/venues/<dex>/` 下实现 `Venue` 与 `ExchangeAdapter`（目录解析、认证签名、REST/WS、下单/撤单/原生触发单/`set_leverage`，写路径用 `net::send_write`，精度格式化用 `venues::common::format_f64_decimal`，准确声明 `VenueCapabilities`）。
2. 在 `src-tauri/src/venues/mod.rs` 的 `all()` 静态切片中注册该 `Venue`（1 行）；前端账户表单、能力标签与标的搜索自动通过 `get_venue_schemas` 生效。

### 4.2 新增策略（2 步）
1. 在后端新建独立目录 `src-tauri/src/strategy/<name>/{mod, signal, auto_pool, engine, tests}.rs`，完整承载该策略专属的信号评估、自动池、执行引擎、补平滑点策略与单元测试（严禁跨策略混写或互相引用），并在 `strategy/runtime.rs` 注册 1 行分发分支。
2. 在前端新建独立目录 `src/components/strategy/<name>/`（含独立编辑页组件与独立表单校验 `validate.ts`），在 `StrategyPage.tsx` 选择卡片、`StrategyEditor.tsx` 路由与 `useStrategies.ts` 校验分发中各注册 1 行。
