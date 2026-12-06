# DeSSS 量化策略引擎文档

> 对应当前源码实现（`src-tauri/src/strategy/` + `src-tauri/src/execution/maker.rs`）。  
> **核心铁律：每个策略完全独立（零跨策略共用前置门控、净敞口规则或救腿策略）**，确保修改任意一个策略绝不会影响其他策略。手动平仓与异常补平均**绝不自动停用策略**。

---

## 一、两大独立内置策略

### 1. 策略 1：价差均值回归（`kind = "spread"`，独立前置模块 `spread_engine.rs`）

- **标的模式与全成本自动淘汰**：
  - 手动指定标的，或自动模式按用户自定 `autoPoolSize`（默认 10）维护共同标的录制池；每秒采样写入 24h 历史价差库，满 30 分钟计算 24h 中位数 `midline_bps` 与扣费 `p90` 实测空间 `raw_upper_bps`/`raw_lower_bps`（回归平仓轨下限保留 `1.0 bps` 防卡仓）。
  - **单程全成本与硬淘汰**：按每标的实时盘口/报价与 `tick_size` 计算 `tick_bps = (tick_a/mid_a + tick_b/mid_b) × 10000`、`exec_cost_bps = max(3.0, tick_bps × 1.5) + 1.0`、`auto_floor_bps = exec_cost_bps + 1.0`；仅当 `raw_upper_bps + raw_lower_bps ≥ 2 × auto_floor_bps` 且双边 `≥ 1.0 bps` 时标为 `qualified = true`，不达标标的 `hist_daily_bps = 0`（空仓禁止开仓且优先轮换出录制池）。有仓期间锁定标的直至双腿归零。
- **前置校验（独立维护）**：
  - 双腿盘口各自 ≤ 10 秒（按 `max(盘口时间, alive_ts)`），无双腿盘口时间差拦截；成交后必须等到新盘口帧（`book.ts > last_trade_ts`）。
  - 双账户已连接、`!degraded`（非降级/非 `NaN`），且已完成至少 1 次权威 REST 持仓同步（`ts > 0`）；不设策略层冗余 5 秒持仓陈旧拦截。
  - 无在途策略单与 60s 内 `Unresolved` 未决单。
- **信号、滑点封顶与薄腿优先串行执行**：
  - 实时计算溢价与多档 VWAP 扣费净空间 `exec_net_bps`；开仓/补仓除叠加 `inv_add`（库存偏斜附加，平仓不加）外，还必须满足 `exec_net_bps ≥ auto_floor_bps`，且单腿开仓 IOC 滑点保护收紧为 `min(leg_slippage_bps, max(tick_leg_bps, exec_net_bps × 0.35))`（双腿最坏合计不超过预期净空间的 70%）；平仓保留完整 `leg_slippage_bps` 优先成交，并内置**时间衰减真实开仓价差保本护栏**（0–30 分钟要求往返净利 ≥ `+2.0 bps`，30–60 分钟放宽至保本 `0 bps`，超 60 分钟或重启后无内存开仓时间记录时放开按常规回归轨平仓，防中轴漂移倒亏且绝不卡仓）。
  - 经 `walk_depth` 双指针深度校验与 `persist_sec` 持续确认后，结合 `VenueCapabilities::async_order_ack` 能力驱动调度（平仓自动带 `reduce_only`）：双边均同步终态按盘口深度/点差先发薄腿，单边异步时先发同步终态腿（薄腿未成或 0 成交直接零敞口跳过、不发厚腿且不计入连续失败；成交后按对齐数量对冲厚腿），双边均异步受理（如 Arcus + Lighter）自动回退双腿并发 IOC。
- **净敞口检查与全场景闭环**：
  - 平仓方向不受 `cap_a/cap_b` 单笔名义上限截断，并内置**防残仓尾差保护**（部分平仓通过 `align_up` 确保剩余仓位双边 ≥ `min_notional`，否则跳过等待深度够一次全平）与**残仓全平放行**（联动执行层 `!intent.reduce_only` 放行）。
  - 下单后经第 2 层立即 WS+REST 短轮询确认终态并刷新第 1 层权威 REST 持仓；按 `net = pos_a + pos_b` 判定：只要 `|net| >= max(step_a, step_b)`（涵盖单腿成交、部分成交数量不对等、双腿同向持仓），立刻对重腿按精确超额数量发 `reduce_only` 阶梯滑点 IOC（`[base, 2.5×, 5×, 150 bps]`，默认 `20 → 50 → 100 → 150 bps`）补平，不自动停用策略。
  - 支持 8 态运行状态展示（`录制中` / `监控中` / `持仓中` / `对账中` / `补平中` / `冷却中` / `已暂停` / `已停用`），`录制中`/`监控中` 每 60 秒输出 1 次心跳。

| 参数（`SpreadParams`） | 默认值 | 说明 |
|---|---|---|
| `marginPerLegUsd` | `10.0` | 单腿单组保证金（USD），单笔名义上限 = `margin × leverage` |
| `leverageA` / `leverageB` | `1`（手动）/ 自动 | 手动统一杠杆；自动模式取双所共同最大杠杆 `min(max_lev_a, max_lev_b)` |
| `pairs` | `1` | 最大同时持仓组数 |
| `autoPoolSize` | `10` | 自动模式用户自定标的录制池上限（`1..=100`） |
| `midlineBps` | `0`（24h 自动） | 价差中轴（满 30 分钟自动滚动计算） |
| `upperBps` / `lowerBps` | `10.0` / `10.0` | 上/下触发带宽（bps） |
| `persistSec` | `0.3` | 信号持续确认秒数 |
| `takeFraction` | `0.5` | 吃深度比例 `(0, 1]` |
| `feeBpsA` / `feeBpsB` | `0` / `0` | A/B 腿 Taker 手续费（bps，兼容 `feeABps`/`feeBBps` 别名） |
| `inventoryScaleBps` / `inventoryFloorFrac` | `10.0` / `0.5` | 库存偏斜附加斜坡（仅加仓方向生效） |
| `legSlippageBps` / `hedgeSlippageBps` | `8.0` / `8.0` | 开平仓与补平起始保护滑点（bps） |
| `maxConsecutiveFailures` | `3` | 单策略连续下单/对冲失败自动停用阈值（`0` 为关闭） |
| `maxPriceDiffBps` | `500.0` | 跨所异常价差过滤上限（bps） |
| `cooldownSec` | `0.0` | 成交后冷却秒数 |

---

### 2. 策略 2：即时价差套利（`kind = "spread_instant"`，独立前置模块 `instant_engine.rs`）

- **定位与标的模式**：
  - A 腿为 Maker（`post_only` 挂单），B 腿为 Hedge（IOC 市价对冲），不等价差回归；支持手动指定标的或自动模式按 `autoPoolSize` 扫描净价差最高且深度/保证金充足的标的（持仓期间锁定标的直至平清）。
- **前置校验（独立维护）**：
  - 双腿盘口各自 ≤ 10 秒（按 `max(盘口时间, alive_ts)`，含 `execution/maker.rs` 同步统一为 10 秒），无 1.5 秒盘口时间差、无策略层 5 秒持仓陈旧拦截；双账户已连接、`!degraded` 且 `ts > 0`（已完成首轮权威同步）。
- **信号与执行闭环**：
  - 按真实挂单价计算净价差：做多 `long_px = maker_ask - tick`，做空 `short_px = maker_bid + tick`，扣减双边费率并校验对冲腿可吃深度 `>= size_base`。
  - 挂单后通过 `OrderStore::notifier_for(cloid)` 事件驱动等待成交，超时自动走第 2 层撤单并 REST 终态核实：0 成交直接放弃信号（绝不降级成市价单）；全成或部分成交按实际成交量对 B 腿发 IOC 对冲。
  - 若 B 腿对冲不足：先加宽 1 tick 补发 1 次 IOC；仍不足则对 A 腿剩余裸仓走 4 档阶梯滑点 `reduce_only` 止损，并在策略层立即触发双边 REST 复核补平残仓，绝不遗漏。
- **净敞口巡检**：
  - 常规每轮巡检沿用 `|pos_a + pos_b| > 2 × size_base` 触发双边 REST 复核与阶梯 `reduce_only` 补平；本轮明确对冲失败时不受 `2 × size_base` 限制直接复核补平；均不自动停用策略。

| 参数（`InstantParams` + 共享字段） | 默认值 | 说明 |
|---|---|---|
| `marginPerLegUsd` / `leverage` / `pairs` | 必填 | 统一推导单笔量 `sizeBase` 与最大仓位 `maxPositionBase` |
| `enterBps` | `10.0` | 默认入场/平仓净价差门槛（bps） |
| `longThresholdBps` / `shortThresholdBps` | 留空用 `enterBps` | 开多 / 开空独立门槛 |
| `feeMakerBps` / `feeTakerBps` | `3.0` / `3.0` | Maker / Taker 费率（bps） |
| `fillTimeoutMs` | `1500` | Maker 挂单等待超时（ms） |
| `slippageBps` / `hedgeSlippageBps` | `50.0` / `20.0` | 挂单与对冲腿保护滑点（bps） |
| `cooldownSec` | `0.0` | 每轮完成后冷却秒数 |

---

## 二、手动一键「策略平仓」与收益记账
- 前端点击「策略平仓」调用 `close_strategy_positions`，并发阶梯 `reduce_only` IOC 平掉双腿仓位、解除自动模式标的锁定，并将净收益、手续费、持仓时长与结束方式写入 `strategy_records`，**不自动停用策略**。
