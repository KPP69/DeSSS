# DeUn 技术债台账（`docs/TECH_DEBT.md`）

记录当前已知且暂不阻塞发布的架构与工程技术债（基线 commit `4aa655c`，2026-12-17）。每项均给出精确源码定位、根因与可验证的退出标准。

## 一、总览台账

| 项目 | 位置（file:line） | 根因 | 退出标准 |
| --- | --- | --- | --- |
| 29 处 `clippy::too_many_arguments` | 见第二节明细（17 个文件共 29 处） | 演进中跨层依赖与订单/风控参数平铺透传，未收敛为上下文或输入结构体 | 拆分为轻量上下文/参数结构体，生产代码豁免清零且 `clippy -D warnings` 通过 |
| 14 处 `react-hooks/exhaustive-deps` | 见第三节明细（10 个文件共 14 处） | 手动省略 Hook 依赖规避重复触发，存在闭包陈旧状态（stale closure）风险 | 改用稳定回调、`useRef` 同步或拆分副作用边界，14 处 `eslint-disable` 全部清零 |
| 4 所 `VenueBase` 底座收敛 | `src-tauri/src/venues/hyperliquid/mod.rs` L154、`src-tauri/src/venues/lighter/mod.rs` L160、`src-tauri/src/venues/arcus/mod.rs` L106、`src-tauri/src/venues/ondoperps/mod.rs` L80 | 4 套适配器目录重复持有 `account_id`/`bus`/`live`/`reconcile`/`orders`/`sync`/`catalog` 字段与相似生命周期样板 | 在 `src-tauri/src/venues/common.rs` 抽出组合式 `VenueBase`，4 所改为组合接入并同步消除 `new()` 参多豁免 |
| `mimalloc` 基准实证 | `src-tauri/src/main.rs` L4、`src-tauri/Cargo.toml` L27 | 全局启用 `mimalloc` 但缺少与系统默认分配器在热路径上的定量对比，且 `lib` 目标存在未使用外部 crate 提示 | 用 `docs/BASELINES.md` 的 `hot_paths` 基准实测延迟与 RSS；净收益 < 5% 则移除，否则归档基线数据 |
| `acquire_strategy_round_lock` 非删除路径超时取消（`delete_strategy` 已闭环拒绝） | `src-tauri/src/strategy/runtime/mod.rs` L72；调用点 `src-tauri/src/commands/strategy.rs` L34、L128、L165 | 等待在途策略轮次锁超时后仅打 `warn` 并返回 `None` 继续清理，慢 I/O 场景下存在与清理并发交错窗口 | 结合 `ShutdownBarrier`（`src-tauri/src/core/types.rs` L484）实现可取消轮次或明确超时拒绝语义，并补并发属性测试 |
| `execution::place_order` 全局保证金上限 | `src-tauri/src/execution/mod.rs` L156、L279-L285 | 当前仅校验本地 `min_notional`、步长对齐与未决重复单，缺乏跨手动/策略统一的前置保证金与名义上限硬熔断 | 在 `place_order` 为非 `reduce_only` 单增加可配置前置保证金/名义上限校验（`available_usd == None` 遵守 `NaN` 原则），补单测与属性测试 |

## 二、`clippy::too_many_arguments` 明细（29 处）

| 模块 | 文件 | 行号 | 数量 |
| --- | --- | --- | --- |
| 账户与存储 | `src-tauri/src/accounts/mod.rs`、`src-tauri/src/commands/accounts.rs`、`src-tauri/src/store/accounts.rs` | L201 / L261 / L112 | 3 |
| 执行与对账 | `src-tauri/src/execution/mod.rs`、`src-tauri/src/reconcile/mod.rs`、`src-tauri/src/market/sync.rs` | L714,778,908,995 / L135,202,679 / L285 | 8 |
| 策略与救援 | `src-tauri/src/strategy/mod.rs`、`src-tauri/src/strategy/round_tracker.rs`、`src-tauri/src/strategy/rescue/mod.rs`、`src-tauri/src/strategy/spread/signal.rs` | L1298 / L118 / L455,503,566 / L226,256 | 7 |
| 交易所适配器 | `src-tauri/src/venues/common.rs`、`src-tauri/src/venues/arcus/mod.rs`、`src-tauri/src/venues/arcus/order.rs`、`src-tauri/src/venues/hyperliquid/mod.rs`、`src-tauri/src/venues/lighter/mod.rs`、`src-tauri/src/venues/lighter/sign.rs`、`src-tauri/src/venues/ondoperps/mod.rs` | L547 / L106 / L344,556,591 / L154 / L160 / L555,589,696 / L80 | 11 |

## 三、`react-hooks/exhaustive-deps` 明细（14 处）

| 区域 | 文件 | 行号 | 数量 |
| --- | --- | --- | --- |
| 基础与业务组件 | `src/components/ui/Tooltip.tsx`、`src/components/trading/ProtectionModal.tsx` | L50 / L54 | 2 |
| 页面组件 | `src/pages/AccountPage.tsx`、`src/pages/DataPage.tsx`、`src/pages/StrategyPage.tsx`、`src/pages/TradingPage.tsx` | L139 / L327,388 / L149 / L53 | 5 |
| 自定义 Hook | `src/hooks/useInvoke.ts`、`src/hooks/useMarketSearch.ts`、`src/hooks/useStrategies.ts`、`src/hooks/useTradingData.ts` | L46 / L106,128,188 / L32 / L363,390 | 7 |
