# DeSSS 量化策略引擎文档

> 对应当前源码实现（`src-tauri/src/strategy/` + `src-tauri/src/execution/maker.rs`）。  
> 内置 **2 个实盘永续合约跨所套利策略**，均支持 **Manual / Auto** 选币模式、统一单腿保证金与统一杠杆、连续失败自动停用、**内置孤腿平仓**以及自动回合收益记账（`strategy_records`）。

---

## 一、两大内置策略原理与全量参数

### 1. 价差均值回归（`kind = "spread"`）

- **核心原理**：
  - 实时计算两所盘口溢价 $\text{premium\_bps} = (E_{\text{mid}} / H_{\text{mid}} - 1) \times 10000$。
  - **开仓**：当卖 A 买 B（或买 A 卖 B）的净溢价超过 `midline_bps ± upper/lower_bps + fee_a + fee_b + inv_add`，且连续持续满 `persist_sec` 秒时，按 `walk_depth` 吃穿可成交深度，取最深所吃档位边际价 ± `leg_slippage_bps` 并发双腿 IOC 下单（数量经 `Decimal` LCM 对齐双腿步长）。
  - **平仓**：持仓后当价差反向越过另一侧阈值时自动反向平仓（平仓方向 `inv_add = 0`），往返扣费净收益 $\ge \text{upper\_bps} + \text{lower\_bps}$。
  - **库存偏斜附加（仅加仓方向生效）**：设仓位利用率 $u = \min(|\text{pos}| \cdot \text{mid} / (\text{margin} \cdot \text{lev} \cdot \text{pairs}), 1)$，当 $u > \text{floor\_frac}$ 时附加 $\text{scale\_bps} \cdot \frac{u - \text{floor\_frac}}{1 - \text{floor\_frac}}$。

| 参数（`SpreadParams`） | 默认值 | 说明 |
|---|---|---|
| `marginPerLegUsd` | 必填 | 单腿单组保证金（USD），单笔名义上限 = `margin × leverage` |
| `leverageA` / `leverageB` | `1`（手动）/ 自动 | 手动模式统一输入杠杆；Auto 模式自动匹配双所共同允许的最大杠杆 `min(max_lev_a, max_lev_b)` |
| `pairs` | `1` | 最大同时持仓组数 |
| `midlineBps` | `0`（24h 自动） | 价差中轴（Auto/记录满 30 分钟自动从 24h 滚动中轴计算） |
| `upperBps` / `lowerBps` | `4.0` / `4.0` | 上/下触发带宽（bps） |
| `persistSec` | `0.3` | 信号持续确认秒数 |
| `takeFraction` | `0.5` | 吃深度比例 `(0, 1]` |
| `feeABps` / `feeBBps` | `0` / `0` | A/B 腿 Taker 手续费（bps，兼容回退旧字段 `feeBpsA` / `feeBpsB`） |
| `tpBps` / `slBps` | `0` / `0` | 止盈 / 止损触发单距离（bps，`0` 表示不挂） |
| `profitTargetPct` / `profitClosePct` | `0` / `100.0` | 软件侧收益率止盈目标（%，`0` 关闭）与触发时平仓比例 `(0, 100]` |
| `inventoryScaleBps` | `10.0` | 库存偏斜最大附加门槛（bps） |
| `inventoryFloorFrac` | `0.5` | 库存附加起算仓位比例 `[0, 1]` |
| `legSlippageBps` | `50.0` | 开平仓 IOC 限价保护滑点（bps） |
| `hedgeSlippageBps` | `20.0` | 孤腿平仓起始滑点（bps，后续阶梯升级至 150 bps） |
| `cooldownSec` | `0.0` | 成交后冷却秒数 |
| `maxConsecutiveFailures` | `3` | 连续失败自动停用阈值（`0` 关闭；任意单腿失败即累计） |

*(注：`StrategyInstance` 另含实例级 `recordOnly` 开关，开启后仅录盘口与溢价、不发任何下单请求。)*

---

### 2. 即时价差套利（`kind = "spread_instant"`）

- **核心原理**：
  - A 腿为 Maker（`post_only` 挂单），B 腿为 Hedge（IOC 吃单）。
  - 当双所盘口扣费净价差超过开多/开空阈值（且对冲腿可吃深度 `>= size_base`）时，在 A 腿挂 post-only 单，通过 `OrderStore::notifier_for(cloid)` 监听成交（**<0.1ms** 唤醒，零 200ms 轮询延迟），成交瞬间在 B 腿发 IOC 对冲；若 Maker 被拒或超时撤单未成交则直接放弃，绝不降级为市价单。

| 参数（`InstantParams` + 共享字段） | 默认值 | 说明 |
|---|---|---|
| `marginPerLegUsd` / `leverage` / `pairs` | 必填 | 统一推导单笔量 `sizeBase` 与最大仓位 `maxPositionBase` |
| `enterBps` | `10.0` | 默认对称入场/平仓净价差门槛（bps） |
| `longThresholdBps` / `shortThresholdBps` | 留空用 `enterBps` | 开多 / 开空独立门槛（应对长期单边贴水/升水） |
| `feeMakerBps` / `feeTakerBps` | `3.0` / `3.0` | Maker / Taker 费率（bps） |
| `fillTimeoutMs` | `1500` | Maker 挂单等待超时（ms） |
| `slippageBps` | `50.0` | Maker/开仓保护滑点（bps） |
| `hedgeSlippageBps` | `20.0` | 对冲腿 IOC 保护滑点（bps） |
| `cooldownSec` | `0.0` | 每轮完成后冷却秒数 |
| `maxConsecutiveFailures` | `3` | 连续失败自动停用阈值 |

---

## 二、Auto 选币、24h 滚动中轴与防呆门控

1. **Auto 模式与持仓锁定**：
   - 空仓时按 `MarketCatalog::rank_common_symbols` 对双所公共标的按 `(|spread_bps| DESC, volume_24h_usd DESC)` 排行，自动录制 Top 5 的 24h 分钟级溢价（`strategy/premium.rs` 内存环形缓存，零热路径 SQLite 扫描；满 30 个有效分钟即可计算 `rolling_midline`）。
   - 一旦任意腿进入非空仓位（含异步 `Unresolved` 后 WS 成交），立即锁定 `active_symbol` 并保持该币真实 `min(max_lev_a, max_lev_b)`，直至双腿均回到 `is_flat` 才解锁；账户临时断连/不可读视为 `Unknown`（绝不当 `0.0` 解锁）。
2. **前置门控（`strategy/guard.rs`）**：
   - 双账户已连接、非降级、盘口未过时（≤5s）、**防旧盘口二次触发（`book.ts > last_trade_ts`）**、无在途普通策略单、无 60s 内未决单（`fresh_unresolved`）、不处于冷却期（`cooldown_sec`）。
3. **内置孤腿平仓（`strategy/rescue.rs`）**：
   - **开仓瞬间孤腿**：双腿并发后若仅一腿成交，立即调用 `rescue_orphan_with_base` 按 **4 档滑点阶梯（`base → 2.5× → 5× → 150 bps`）** 重读盘口追平残量。
   - **持仓期孤腿 / 同向双倍裸仓**：检测到单边裸仓或同向持仓（`net_a * net_b > 0`）时，先排除 5s 成交宽限期、降级与在途单 → 等待 `500ms` 后**并发 `await` 双边交易所 REST 实时查仓（5s 超时）**，失败/超时按 `NaN` 中止、REST 实查正常拦截误平 → 仅在 REST 权威快照仍确认异常后阶梯 IOC 平仓，且**不自动停用策略**（成功继续监控，失败本轮拦截开新仓并持续自动重试直至归零）。
4. **手动一键「策略平仓」与收益记账**：
   - 前端点击「策略平仓」调用 `close_strategy_positions`，并发阶梯平掉该策略双腿仓位、解除 Auto 锁定，并将本轮净收益、手续费、持仓时长与结束方式写入 `strategy_records`。
