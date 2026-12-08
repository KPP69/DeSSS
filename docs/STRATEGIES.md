# DeSSS 量化策略引擎文档

> 对应当前源码实现（`src-tauri/src/strategy/` + `src-tauri/src/execution/maker.rs`）。  
> **核心铁律：每个策略完全独立（零跨策略共用前置门控、净敞口规则或敞口补平策略）**，确保修改任意一个策略绝不会影响其他策略。**每个账户仅可参加一个策略**（跨策略类型与启停状态均互斥，保存与启用时强校验）。手动平仓与异常补平均**绝不自动停用策略**。

---

## 一、两大独立内置策略

### 1. 策略 1：价差均值回归（`kind = "spread"`，独立子模块 `strategy/spread/`）

- **永久全量录制、三条件门槛与三级排序**：
  - 手动指定单标的，或自动模式按 `autoPoolSize`（默认/填 `0` 按上限 `200`，可配 `1..=200`）永久录制全部双所共有标的 WS（永不轮换、永不驱逐已入池标的，仅补录新上线标的）；**手动与自动统一**每秒采样写入 24h 历史价差库，满 30 分钟计算 24h 中位数 `midline_bps` 与扣费 `p90` 实测空间 `raw_upper_bps`/`raw_lower_bps`，达门槛后各减 `0.3 bps` 且不低于单轨门槛回填执行轨 `upper_bps = (raw_upper_bps - 0.3).max(autoMinSideBps)`、`lower_bps = (raw_lower_bps - 0.3).max(autoMinSideBps)`（未达门槛不填轨、不开仓）。
  - **三条件合格门控（与 IOC 滑点保护及单格跳动完全解耦，支持按策略独立配置）**：同时满足 ① 双边单程 `raw_upper_bps ≥ autoMinSideBps && raw_lower_bps ≥ autoMinSideBps`（默认/填 `0` 按 `3.0 bps`）；② 来回总空间 `raw_upper_bps + raw_lower_bps ≥ autoMinRoundTripBps`（默认/填 `0` 按 `16.0 bps`）；③ 当前实时盘口多档深度吃得下单笔名义额（`has_live_depth_for_notional`），才标为合格。合格标的按 **① 24h 双向稳定闭环日化净收益（`hist_daily_bps = rt_per_day × (raw_upper + raw_lower)`）→ ② 实时盘口吃深扣费净空间（`live_exec_net_bps`）→ ③ `raw_upper + raw_lower`** 三级排序择优；空仓时仅允许对合格标的开仓，有仓期间锁定标的直至双腿归零。
- **前置校验与限流冷却（独立维护，均绝不拦截平仓与敞口补平）**：
  - 双腿盘口各自 ≤ 10 秒（按 `max(盘口时间, alive_ts)`），无双腿盘口时间差拦截；每次发单（含双腿 `[未成交已撤]`）按 `(策略, 交易对)` 刷新 `last_send_book_ts`，同标的必须等到新盘口帧才再开火，自动切标的互不干扰。
  - 按交易所维护滑动 60 秒主动下单预算（Hyperliquid/Entropy `120` 单/分、Lighter/RH Lighter `30` 单/分、AsterDEX/Arcus `60` 单/分，仅拦截开仓/加仓）；遇 HTTP 429/418 限流按交易所暂停 10 秒、遇保证金不足（如 HL `PerpMargin`、Aster `-2019`）按账户暂停开仓 10 秒，自动模式遇单标的限制（如 HL `Oracle`/`OpenInterestCap`/`MinTradeNtl`、Lighter `21753`/`21638`、Aster `-4164`）复用 `cooldownSec` 仅冷却该标的（填 0 则关闭隔离并计入失败），均不计入 `maxConsecutiveFailures` 停用计数；开仓/加仓连续 3 次未成交（含 HL/Entropy `IocCancel`）或触发敞口补平后自动冷却 `cooldownSec` 秒（默认 10 秒，平仓阶段不计入，自动模式按标的冷却并立刻切去其他健康标的）。
  - 双账户已连接、`!degraded`（非降级/非 `NaN`），且已完成至少 1 次权威 REST 持仓同步（`ts > 0`）；不设策略层冗余 5 秒持仓陈旧拦截。
  - 无在途策略单与 60s 内 `Unresolved` 未决单。
- **信号、统一滑点与双腿并发执行**：
  - 实时计算溢价与多档 VWAP 扣费净空间 `exec_net_bps`；开仓/补仓叠加 `inv_add`（加仓步进，每多持仓一份抬升默认 `5 bps`，平仓不加），平仓达到回归轨即执行（已移除时间衰减平仓保本护栏）；开仓、补仓、平仓统一使用完整配置的「滑点保护」（`leg_slippage_bps`，默认/填 `0` 按 `20.0 bps`）发单。
  - 经 `walk_depth` 双指针深度校验与 `persist_sec` 持续确认后，并发双腿 IOC 下单（平仓自动带 `reduce_only`；反向持仓触发全平时双腿分别按各自实仓 `|net_a|` / `|net_b|` 对齐清零，持有期豁免的粉尘差额随整仓一笔归零）。
- **净敞口检查与粉尘不等量 5 步闭环**：
  - 平仓方向不受 `cap_a/cap_b` 单笔名义上限截断，并内置**防残仓尾差保护**（部分平仓通过 `align_up` 确保剩余仓位双边 ≥ `min_notional`，否则跳过等待深度够一次全平）与**残仓全平放行**（联动执行层 `!intent.reduce_only` 放行）。
  - 下单后经第 2 层立即 WS+REST 短轮询确认终态并刷新第 1 层权威 REST 持仓；统一通过参数无关的 `rescue/` 按 5 步闭环收敛（绝不自动停用策略、绝不死循环）：① 双腿不等量先对重腿发 `reduce_only` 阶梯 IOC（按配置的起始滑点 `base` 自动推导 4 档 `[base, min(base+10, 80), min(base+20, 80), 80]`，默认 `20 → 30 → 40 → 80 bps`，遇最小名义硬拒单立刻中止加档）；② 遇最小名义拒单则在轻腿按 `align_down` 差额尝试 1 次同向补仓（1.05x 可用保证金校验）；③ 双边均无法执行则记入持有期粉尘豁免（后续 tick 在 500ms/REST 前快速放行，差额扩大重触发、平仓/归零自动清除）；④ 单边裸尾仓直接发 `reduce_only` 全平单；⑤ 若单边裸尾仓全平仍被最小名义拒单，仅触发 1 次 `bump_and_flatten_leg`（按 `max(min_notional, 10) × 1.15` 同向凑单，仅实成 `> 0` 时按最新总仓位全平归零，失败即停手报警）。
  - 前端状态列统一收敛为 **4 态**展示（`已停用` / `运行中`（预热未满 30m 附 `预热 X/30m`） / `持仓中` / `异常`），`录制中`/`监控中` 每 60 秒输出 1 次心跳。

| 参数（`SpreadParams`） | 默认值 | 说明 |
|---|---|---|
| `marginPerLegUsd` | `10.0` | 每腿投入的最大保证金本金（USD），总仓名义上限 = `margin × min(lev_a, lev_b)` |
| `leverageA` / `leverageB` | `1`（手动）/ 自动 | 手动统一杠杆；自动模式取双所共同最大杠杆 `min(max_lev_a, max_lev_b)` |
| `orderSliceFrac` | `0.5` | 单笔比例（大于 0 且不超过 1），单笔开仓/加仓上限 = `总仓上限 × orderSliceFrac` |
| `autoPoolSize` | `200` | 自动模式标的录制池上限（`1..=200`，填 `0` 按 `200` 全量永久录制不驱逐） |
| `autoMinRoundTripBps` / `autoMinSideBps` | `16.0` / `3.0` | 筛选标的的来回总净空间与双边单程净空间下限（bps，手动与自动均生效，填 `0` 用默认） |
| `midlineBps` | `0`（24h 自动） | 价差中线（满 30 分钟自动滚动计算） |
| `upperBps` / `lowerBps` | `24h p90 - 0.3` | 达门槛后由近 24h `p90` 各减 `0.3 bps` 自动回填（保底不低于单轨门槛，默认 `3.0`） |
| `persistSec` | `0.3` | 信号持续确认秒数 |
| `takeFraction` | `0.5` | 吃深度比例（大于 0 且不超过 1） |
| `feeBpsA` / `feeBpsB` | 自动取账户 | 运行期由账户 `maker_fee_pct`/`taker_fee_pct` 自动覆盖（只读展示） |
| `inventoryScaleBps` / `inventoryFloorFrac` | `5.0` / `0` | 加仓步进（每多持仓一份额外抬升的 bps，默认 5）与偏移起点（0 全程 1 关闭，仅加仓方向生效） |
| `legSlippageBps` / `hedgeSlippageBps` | `20.0` / `20.0` | 开平仓与补平起始保护滑点（bps） |
| `maxConsecutiveFailures` | `3` | 单策略连续下单/对冲失败自动停用阈值（`0` 为关闭） |
| `maxPriceDiffBps` | `500.0` | 跨所异常价差过滤上限（bps） |
| `cooldownSec` | `10.0` | 开仓/加仓连 3 次未成交或补平（及自动模式单标的限制）后冷却秒数，平仓不计入，`0` 关闭 |

---

### 2. 策略 2：即时价差套利（`kind = "spread_instant"`，独立子模块 `strategy/instant/`）

- **定位与标的模式**：
  - A 腿为 Maker（`post_only` 挂单），B 腿为 Hedge（IOC 市价对冲），不等价差回归；支持手动指定标的或自动模式按 `autoPoolSize`（上限 `200`）扫描净价差最高且深度/保证金充足的标的（自动与手动开仓路径均校验实时盘口 `price_deviation_bps <= max_price_diff_bps`，持仓期间锁定标的直至平清）。
- **前置校验（独立维护）**：
  - 双腿盘口各自 ≤ 10 秒（按 `max(盘口时间, alive_ts)`，含 `execution/maker.rs` 同步统一为 10 秒），无 1.5 秒盘口时间差、无策略层 5 秒持仓陈旧拦截；双账户已连接、`!degraded` 且 `ts > 0`（已完成首轮权威同步）。
- **信号与执行闭环**：
  - 按真实挂单价计算净价差：做多 `long_px = maker_ask - tick`，做空 `short_px = maker_bid + tick`，扣减双边费率并校验对冲腿可吃深度 `>= size_base`；平仓阶段按当前完整持仓 `pos_a.abs()` 对齐下单，多组持仓平仓时按整仓量重走对冲腿深度 VWAP 校验，避免分拆平仓遗留残仓。
  - 挂单后通过 `OrderStore::notifier_for(cloid)` 事件驱动等待成交，超时自动走第 2 层撤单并 REST 终态核实：0 成交直接放弃信号（绝不降级成市价单）；部分成交若撤单返回非终态，先按已成交量对冲 B 腿再重试撤单，仍非终态则置 `Unresolved` 报错阻断；`MakerHedgeOutcome` 回传实际加权对冲均价 `hedge_avg_px` 用于准确记账。
  - 若 B 腿对冲不足：先加宽 1 tick 补发 1 次 IOC；仍不足则对 A 腿剩余裸仓走 4 档阶梯滑点 `reduce_only` 止损，并在策略层立即经 `rescue::check_holding_orphan_immediate` 跳过 5s 宽限期即时触发双边 REST 权威复核与 **5 步粉尘闭环**（按策略 2 自有 `hedgeSlippageBps` 起始滑点执行，极端单次凑单全平失败即置 `paused` 显性告警），绝不遗漏。
- **净敞口巡检**：
  - 常规每轮巡检沿用 `|pos_a + pos_b| > 2 × size_base` 触发双边 REST 复核与阶梯 `reduce_only` 补平；本轮明确对冲失败时不受 `2 × size_base` 限制直接复核补平；均不自动停用策略。

| 参数（`InstantParams` + 共享字段） | 默认值 | 说明 |
|---|---|---|
| `marginPerLegUsd` / `leverage` / `pairs` | `10.0` / `1`（自动取最大） / `1` | 统一推导单笔量 `sizeBase` 与最大仓位 `maxPositionBase` |
| `autoPoolSize` | `200` | 自动模式标的池扫描上限（`1..=200`，填 `0` 按上限 `200`） |
| `maxPriceDiffBps` | `500.0` | 跨所异常价差过滤上限（bps，自动与手动模式均生效） |
| `maxConsecutiveFailures` | `3` | 单策略连续下单/对冲失败自动停用阈值（`0` 为关闭） |
| `enterBps` | `10.0` | 默认入场/平仓净价差门槛（bps） |
| `longThresholdBps` / `shortThresholdBps` | 留空用 `enterBps` | 开多 / 开空独立门槛 |
| `feeMakerBps` / `feeTakerBps` | 自动取账户 | 运行期由账户 `maker_fee_pct`/`taker_fee_pct` 自动覆盖（只读展示） |
| `fillTimeoutMs` | `1500` | Maker 挂单等待超时（ms） |
| `slippageBps` / `hedgeSlippageBps` | `50.0` / `20.0` | 挂单与对冲腿保护滑点（bps） |
| `cooldownSec` | `0.0` | 每轮完成后冷却秒数 |

---

## 二、手动一键「策略平仓」与收益记账
- 前端点击「策略平仓」调用 `close_strategy_positions`，先获取该策略的轮次排他锁 `STRATEGY_ROUND_LOCKS` 并经 `fetch_pair_positions_authoritative` 双边权威查仓，再并发阶梯 `reduce_only` IOC 平掉双腿仓位、解除自动模式标的锁定，并将净收益、手续费、持仓时长与结束方式写入 `strategy_records`（未平仓回合 `open_rounds` 持久化于 SQLite `settings`，重启不丢），**不自动停用策略**；停用任一策略时 `residual_position_warn` 覆盖双策略与对冲残仓提醒。
