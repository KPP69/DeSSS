# DeUn 量化策略引擎文档

> 对应源码：`src-tauri/src/strategy/`（`spread/` 价差均值回归、`rotation/` 费率对冲轮换、`rescue/` 救援闭环、`runtime/` 统一调度底座）。  
> **红线**：每个账户仅可参加一个策略（跨类型、跨模式与启停状态强互斥）；手动平仓与异常补平均**绝不自动停用策略**；断连或降级期间绝不解锁切换标的。

## 一、价差均值回归（`kind = "spread"`）

### 1. 运行模式

- **手动模式（`mode = "manual"`）**：用户指定双所共同标的，统一走 24h 标定录制、2h vs 24h 防漂移闸门与上下轨门槛校验。空仓不达门槛或处于中枢漂移时跳过开仓并在状态文案提示（如 `中枢漂移 X.Xbps`）；**持仓态遇漂移或不达标时置 `close_only = true` 阻断趋势加仓，但平仓路径绝不受阻断**。
- **自动模式（`mode = "auto"`）**：按 `autoPoolSize`（`1..=200`，填 `0` 按上限 `200`）对双所共有标的进行全池并发永久录制（不驱逐已入池标的，仅补录新上线标的）。空仓时按 50/50 综合排序自上而下选取首个通过上下轨门槛且未漂移的标的并回填参数；开仓成交即锁定 `active_symbol`，直至双腿仓位归零后自动解锁切换标的。编辑策略变更 `mode`、账户或标的时，后端自动释放旧流订阅并清除旧尘仓内存状态。

### 2. 录制与 24h 标定（`src-tauri/src/strategy/spread/premium.rs`）

- **采样与预热**：每个 `pair_key` 每秒最多采样 1 次，按 UTC 整分钟聚合写入 SQLite `premium_minutes`（单事务批写 `insert_minutes_batch` + `spawn_blocking` 异步落盘，保留 90 天），并同步维护内存环形缓存 `MidlineRing`。单分钟样本数 `samples >= 10` 计为有效分钟，累计满 **30 分钟**进入就绪态。
- **标定与排序流水线（实盘与 24h 分析共享 `compute_pair_stats`）**：
  1. **24h 中线**：取近 24h 有效分钟 `premium_close` 的中位数按 0.1 bps 取整，记为 `midline_24h`。
  2. **逐分钟扣中线与双边费率**：分别计算卖 A 买 B（扣 `midline_24h`）与买 A 卖 B（扣精确倒数中线 `reciprocal_midline_bps(midline_24h)`）的净边际，并扣除账户真实双边 Taker 费率。
  3. **p90 净上下轨**：取双方向净边际的 90 分位数（0.5 bps 精度），得 `upper_bps` 与 `lower_bps`；任一方向 `<= 0` 时对应触发频次恒为 `0`。
  4. **2h vs 24h 防中枢漂移闸门（`evaluate_midline_drift`）**：取最近 2h 有效分钟（不足 15 分钟不判漂移），计算 `drift = |mid_2h - midline_24h|`、`limit = min(upper_bps, lower_bps).max(6.0)`；`drift > limit` 置 `drifting = true`，`qualified = upper_ok && lower_ok && !drifting`（由 `prop_analyze_and_resolve_auto_ranking_identical` 守门）。
  5. **全池 50/50 综合排序（`rank_pool_scores`）**：50% 权重给全通道宽度 `(upper_bps + lower_bps).max(0)` + 50% 权重给双向对称日频 `min(sell_min_per_day, buy_min_per_day)`，自上而下匹配首个 `qualified == true` 标的。

### 3. 信号评估与深度核算（`src-tauri/src/strategy/spread/signal.rs`）

1. **L1 快筛与持续确认**：校验双腿盘口未过期（各自 ≤ 10s）且未触发 `maxPriceDiffBps`（默认 `500 bps`）熔断；非空仓时**强制优先判定平仓方向**；信号需连续满足 `persistSec`（默认 `0.3s`）才进入深度核算。
2. **平仓固定 50% 对侧轨（`CLOSE_BAND_RATIO = 0.5`）**：开/加仓按 100% 轨道（加仓叠加 `inventoryScaleBps`）；平仓 L1 触发与深度目标同步按 `0.5 * upper_bps` / `0.5 * lower_bps`，`skew = 0.0` 且强制 `reduce_only = true`。
3. **`walk_depth` 乘法扣费与步长对齐**：双指针遍历两所订单簿，受 `总仓上限 = margin × min(lev_a, lev_b)` 与 `orderSliceFrac` 约束，双腿数量经 `align_qty` 对齐至双所步长最小公倍数（`lcm`）；平仓内置防残仓尾差保护与残仓全平放行。
4. **实际 `qty` 边际价设 IOC 保护价**：经 `marginal_px_for_qty` 取得实际吃满 `qty` 的最深一档价格作为基准，叠加 `legSlippageBps`（默认 `20.0 bps`）生成双腿 IOC 限价。

## 二、费率对冲轮换（`kind = "rotation"`）

> 对应源码：`src-tauri/src/strategy/rotation/`（`mod.rs` / `funding.rs` / `risk.rs` / `timing.rs` / `protect.rs` / `maker.rs` / `ranking.rs` / `engine.rs`）。

### 1. 单模式全共有标的自动轮换与资金语义

- 仅提供单一全自动模式（`mode = "auto"`）：选择两所账户后自动扫描全部共有标的并按综合分轮换持有；开仓成交即锁定当前标的，平仓清零并度过 `cooldownSec` 冷却后自动切入下一最优标的。
- 复用 DeUn 统一 `marginPerLegUsd` 作为每腿保证金，前端与后端固定采用双边可用最大杠杆（`leverageA = 0`、`leverageB = 0`），自动按逐仓规则补齐较轻腿保证金并按强平安全距离二分定仓（`sizing_binary_search`），确保任意单笔均满足双所步长最小公倍数与最小名义价值。

### 2. 6 项开仓门禁、3 档排行榜与 24h 回测

- **6 项开仓门禁（`ranking.rs`）**：每只共有标的逐一校验（1）双边最新盘口与费率在线且未触发全池费率周期异常（`funding.rs`）、（2）净年化费率 `≥ minFundingAprPct`、（3）基于深度加权成交价估算的往返点差 + 双边费率总损耗 `≤ maxRoundTripCostBps`、（4）按二分定仓后的真实/保守强平距离 `≥ minLiqDistancePct`、（5）双边最小下单量与可用保证金充足、（6）标的未处于冷却或盘后价格带暂停期。
- **3 档分级与 45/30/15/10 综合打分**：
  - **可交易（`Tradable`）**：全部 6 项硬门禁通过；
  - **观察中（`Watch`）**：基差择时等待或仅因临近门槛暂未触发；
  - **已过滤（`Filtered`）**：硬门禁未通过（展开行内展示逐项通过/告警/失败明细）。
  - 综合得分权重：**45% 净年化费率 + 30% 低往返损耗 + 15% 强平安全裕度 + 10% 盘口流动性深度**。
- **24h 仿真回测（5 秒防前视延迟）**：复用 `premium_minutes` 24h 历史数据，强制施加 5 秒信号延迟防前视偏差，拆分展示费率收益、价差收益与手续费估算；有效历史不足 30 分钟时明确提示不参与回测打分（但不阻断实盘即时评估）。

### 3. 择时、低成本执行、离线 4 单保护与风控闭环

- **基差择时与退出条件（`timing.rs`）**：空仓命中榜首后在 `maxBasisWaitMin` 内等待有利基差达到 `basisFavorBps`（超时或历史不足 30m 立即按当前最优执行）；持仓期间持续监控主动止盈（`takeProfitBps`，填 `0` 按往返损耗自动推导）、负费率退出（连续 `exitNegativeFundingHours` 小时净费率转负即退出）与强平距离保护。
- **自动低成本挂单 + 吃单对冲（`maker.rs` & `engine.rs`）**：常规开/平仓自动选择费率/滑点成本更高的一侧先发 `post_only` 挂单，成交后立刻在对侧发 IOC 对冲；若挂单超时未成交，撤单并自动降级为双边并发 IOC；紧急平仓与风控退出直接双边并发 IOC。
- **离线成对 4 单保护（`protect.rs` & `execution::place_tpsl_pair`）**：开启 `autoProtectEnabled` 且双所均支持原生触发单时，按安全强平走廊计算双边成对止损/止盈价，经 `execution::place_tpsl_pair` 并发为 A/B 腿各下发一对 `[SL, TP]`（Arcus 走单次 `positionTpsl` 批单原子提交，避免后单覆盖前单）；开新仓前先撤清残留旧保护单，持仓中定期校对并在漂移超阈值时重挂。
- **盘后价带回滚暂停与状态持久化**：若平仓一侧成交而另一侧因盘后价格带限制（`OrderErrorKind::SymbolRestricted`）失败，立即回滚已平一腿恢复对冲并置标的暂停 30 分钟；核心运行时状态持久化于 SQLite `settings` 的 `rotation_state:<id>`（反序列化损坏安全回退默认态，删除策略自动清理），平仓回合按 `rotation_take_profit` / `rotation_negative_funding` / `rotation_liq_guard` 记入 `strategy_records`。

## 三、异常兜底、限频与记账

- **跨步长尘仓全平（`src-tauri/src/strategy/spread/engine.rs`）**：双腿步长不同且反向持仓触发全平时，同时检查 `full_close_lcm = align_qty(|net|, step_a, step_b)`，满足即按双腿实仓一次清零；单腿补平按每腿未成交缺口计算并附 0 成交保护。
- **双腿结算与 5 步粉尘闭环（`src-tauri/src/strategy/rescue/mod.rs`）**：双腿下单回报经纯规划函数 `PairSettlementPlan` 分派——双终态裸腿直接零前置 I/O 触发补平；非终态先并发撤单再做双边 REST 权威持仓复核（失败/超时按未知中止），随后按 5 步收敛：重腿 4 档阶梯 `reduce_only` IOC（封顶由 `Venue::rescue_slippage_cap_bps` 声明）→ 轻腿同向补仓 → 持有期粉尘豁免 → 单边裸尾仓 `reduce_only` 全平 → 最多 1 次 `bump_and_flatten_leg`（失败置 `paused` 并写 `last_error`，**不自动停用策略**）。
- **统一错误分类与冷却（`src-tauri/src/core/error.rs` & `src-tauri/src/strategy/spread/rate_guard.rs`）**：60s 滑动下单预算由各所 `Venue::order_rate_limit_per_min` 声明；`RateLimited` 按交易所暂停开仓 10s、`InsufficientMargin` 按账户暂停开仓 10s、`SymbolRestricted` 按标的冷却且不计硬错；所有限频与冷却绝不拦截平仓与补平。
- **手动平仓与回合记账**：点击「策略平仓」调用 `close_strategy_positions`，持轮次排他锁并做双边权威查仓，并发阶梯 `reduce_only` IOC 平清双腿、解除锁标并写入 `strategy_records`（未平仓回合 `open_rounds` 持久化于 `settings`），**不自动停用策略**。

## 四、通用策略编辑页规范

所有策略的前端编辑页统一复用 `src/components/strategy/shared/StrategyEditorShell.tsx` 与 `src/components/strategy/shared/EditorPrimitives.tsx`（由 `src/__tests__/gates.test.ts` 静态门禁守门）：

1. **零变形两段式布局**：顶栏操作条（左标题 + 新建/编辑标签，右取消 / 分析 / 保存）→ 上方等高 3 卡（`A 腿账户`、`B 腿账户`、`标的与本金`）→ 下方唯一一张全宽、**不折叠（禁止 `<details>`）**、无子分类标题、锁死 4 列网格（`ParamRow`）的「策略参数」卡，底部统一放横向开关条（`SwitchBarItem`）。
2. **输入框与文案红线**：全部控件使用 `src/components/ui/` 组件（零原生 `<button>` / `<input>`）；数字输入框彻底移除浏览器上下微调箭头（`::-webkit-inner-spin-button` + `appearance: textfield`），聚焦仅高亮边框（`Input.tsx` 禁用 `ds-focus-ring`），滚轮自动失焦，单位内嵌 `suffix`；标题与单行 `hint` 使用大白话中文，严禁出现英文交易行话，详细机制收进 `Tooltip`。
3. **列表页与顶栏约束**：`src/pages/StrategyPage.tsx` 顶栏固定（左「新建策略 / 刷新」，右「全部停止」），严禁新增全局熔断横幅，所有异常状态仅在对应策略行内展示。

## 五、参数唯一真源

全部策略参数、默认值与合法区间以代码为唯一真源，不再在文档重复抄表：

- 价差均值回归：后端 `src-tauri/src/strategy/mod.rs::SpreadParams`，前端 `src/lib/types.ts::DEFAULT_PARAMS`。
- 费率对冲轮换：后端 `src-tauri/src/strategy/rotation/mod.rs::RotationParams`，前端 `src/lib/types.ts::DEFAULT_ROTATION_PARAMS`。
