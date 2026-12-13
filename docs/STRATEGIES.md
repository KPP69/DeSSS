# DeSSS 量化策略引擎文档（唯一真相源）

> 对应源码：`src-tauri/src/strategy/`（核心实现位于 `src-tauri/src/strategy/spread/`，救援闭环位于 `src-tauri/src/strategy/rescue/`）。  
> **红线**：每个账户仅可参加一个策略（跨模式与启停状态强互斥）；手动平仓与异常补平均**绝不自动停用策略**；断连或降级期间绝不解锁换标。

## 一、运行模式（`kind = "spread"`）

- **手动模式（`mode = "manual"`）**：用户指定双所共同标的，统一走 24h 标定录制、2h vs 24h 防漂移闸门与上下轨门槛校验；空仓不达门槛或处于中枢漂移时跳过开仓并在状态文案明确提示（如 `中枢漂移 X.Xbps`）；**持仓态遇漂移或不达标时置 `close_only = true` 阻断趋势加仓，但平仓路径绝不受阻断**。
- **自动模式（`mode = "auto"`）**：按 `autoPoolSize`（`1..=200`，填 `0` 按上限 `200`）对双所共有标的进行全池并发永久录制（不驱逐已入池标的，仅补录新上线标的）。空仓时按 50/50 综合排序自上而下选取首个通过上下轨门槛且未漂移的标的并回填参数；一旦开仓成交即锁定 `active_symbol`，直至双腿仓位归零后自动解锁换标。编辑策略变更 `mode`、账户或标的时，后端自动释放旧流订阅并清除旧尘仓内存状态。

## 二、录制机制与 24h 标定精确计算顺序

### 1. 录制与缓存（`src-tauri/src/strategy/spread/premium.rs`）
- **采样限频**：每个 `(pair_key)` 每秒最多采样 1 次，按 UTC 整分钟聚合写入 SQLite `premium_minutes`（单事务批写 `insert_minutes_batch` + `spawn_blocking` 异步落盘，保留 90 天），并同步维护内存环形缓存 `MidlineRing`（冷启动 `prewarm_auto_rings_async` 预热）。
- **有效分钟与预热**：单分钟样本数 `samples >= 10` 才计入有效分钟；有效分钟累计满 **30 分钟**进入就绪态（未满时前端状态显示 `预热 X/30m`）。

### 2. 标定与排序计算顺序（实盘选标与 24h 分析面板 100% 同源）
1. **24h 中线**：取近 24h 有效分钟 `premium_close` 的中位数并按 0.1 bps 取整，记为 `midline_24h`。
2. **逐分钟扣中线与双边费率**：对每分钟计算卖 A 买 B（扣 `midline_24h`）与买 A 卖 B（扣精确倒数中线 `reciprocal_midline_bps(midline_24h)`，消除非零中线 AM-GM 虚增偏差）方向的净边际并扣除账户真实双边 Taker 费率。
3. **p90 净上下轨**：取双方向净边际的 90 分位数（0.5 bps 精度，不做人为下限截断或偏移），得 `upper_bps` 与 `lower_bps`；若任一方向 `<= 0`，对应触发频次恒为 `0`。
4. **2h vs 24h 防中枢漂移闸门（`evaluate_midline_drift`）**：
   - 取最近 `DRIFT_WINDOW_MS = 2h` 内有效分钟的 `premium_close`；若不足 `DRIFT_MIN_MINUTES = 15` 分钟则不判漂移；
   - 否则计算 `mid_2h = round1(median)`、`drift = |mid_2h - midline_24h|`、`limit = min(upper_bps, lower_bps).max(6.0)`（`DRIFT_FLOOR_BPS = 6.0`）；当 `drift > limit` 时置 `drifting = true`；
   - `qualified = upper_ok && lower_ok && !drifting`，实盘 `rolling_profile_with_thresholds` 与 24h 分析面板 `analyze_auto_pool` 共用同一函数并由 `prop_analyze_and_resolve_auto_ranking_identical` 守门；分析面板透传 `drifting` / `driftBps` 优先展示漂移标签，行展开与手动单标明细按 50% 平仓口径展示 `单趟保底净赚 ≥ min(upper + 0.5*lower, lower + 0.5*upper) bps（50%平仓）`。
5. **全池 50/50 综合排序（`rank_pool_scores`）**：对池内全部就绪标的独立计算池内百分位（并列取平均秩），`50%` 权重给全通道宽度 `(upper_bps + lower_bps).max(0)` + `50%` 权重给双向对称日频 `min(sell_min_per_day, buy_min_per_day)`，从高到低排序后自上而下匹配首个 `qualified == true` 标的。

## 三、信号评估与深度核算（`src-tauri/src/strategy/spread/signal.rs`）

1. **L1 快筛与持续确认**：实时校验盘口未过期（各自 ≤ 10s，按 `max(盘口时间, alive_ts)`）且跨所价差未触发 `maxPriceDiffBps`（默认 `500 bps`）熔断；非空仓时**强制优先判定平仓方向**，永不被加仓信号遮蔽；信号需连续满足 `persistSec`（默认 `0.3s`）才进入深度核算。
2. **平仓固定 50% 对侧轨**：
   - 模块常量 `CLOSE_BAND_RATIO = 0.5`；
   - 开仓与加仓仍按 100% `upper_bps` / `lower_bps`（加仓额外叠加库存偏移 `inventoryScaleBps` 与开仓底线）；
   - 平仓方向的 L1 触发线与深度遍历目标同步采用 `0.5 * upper_bps` / `0.5 * lower_bps`，且 `skew = 0.0`、`open_floor = 0.0`，下单强制带 `reduce_only = true`。
3. **`walk_depth` 乘法扣费与仓位步长对齐**：双指针遍历两所订单簿，按乘法扣双边费率累计满足目标净空间的深度并乘以 `takeFraction`；开仓/加仓受 `总仓上限 = margin × min(lev_a, lev_b)` 与 `单笔上限 = 总仓上限 × orderSliceFrac` 约束，双腿数量经 `align_qty` 对齐至双所步长最小公倍数（`lcm`）；平仓内置防残仓尾差保护（部分平仓确保双边剩余均 ≥ `min_notional`，否则等待深度足够一次全平）与残仓全平放行。
4. **实际 `qty` 边际价设 IOC 保护价**：通过 `marginal_px_for_qty(levels, qty)` 取得实际吃满 `qty` 所触及的最深一档价格作为基准，再叠加完整配置的 `legSlippageBps`（默认 `20.0 bps`）生成双腿 IOC 限价，避免拿全深度最差价导致滑点过宽。

## 四、不顺兜底全闭环与实盘归因（`engine.rs` / `rescue/` / `rate_guard.rs`）

- **跨步长尘仓全平修复（`src-tauri/src/strategy/spread/engine.rs`）**：
  - 当双腿步长不同（如 A `0.01` / B `0.1`）且反向持仓触发全平时，同时检查 `full_close_lcm = align_qty(|net|, step_a, step_b)`，满足即按双腿各自实仓 `align_down(|net_a|, step_a)` / `align_down(|net_b|, step_b)` 一次清零；
  - 平仓单腿补平按每腿未成交缺口 `unfill_a / unfill_b` 计算（并加双腿 0 成交保护防误补尘仓差额）；成交汇总同时核算 `rem_a` 与 `rem_b` 均平才记全平。
- **单腿补平与 5 步粉尘闭环（`src-tauri/src/strategy/rescue/`）**：
  - 下单后经 WS+REST 短轮询确认终态并刷新权威持仓；异常敞口先做双边 REST 权威复核（失败/超时按 `NaN` 中止），再按 5 步闭环收敛：① 重腿 4 档阶梯 `reduce_only` IOC（默认 `20 → 30 → 40 → 80 bps`，遇最小名义硬拒单即停加档）；② 最小名义拒单则在轻腿尝试 1 次同向补仓（1.05x 保证金校验）；③ 双边不可执行则记入持有期粉尘豁免（差额扩大重触发、平仓自动清除）；④ 单边裸尾仓直接 `reduce_only` 全平；⑤ 单边裸尾仓仍被最小名义拒单时，最多触发 1 次 `bump_and_flatten_leg`（同向凑单后按最新总仓全平），失败即置 `status_phase = "paused"` 并写入 `last_error`。
- **限频与冷却（`src-tauri/src/strategy/spread/rate_guard.rs`，绝不拦截平仓与补平）**：
  - 60 秒滑动下单预算：Hyperliquid / Entropy `120` 单/分、Lighter / RH Lighter `30` 单/分、Arcus / Ondo Perps `60` 单/分；
  - HTTP 429/418 按交易所暂停开仓 10s（绝不阻断 `reduce_only` 平仓），保证金不足按账户暂停开仓 10s；自动模式单标的硬限制按标的冷却 `cooldownSec`；开仓/加仓连续未成交或触发单腿补平各计 1 次 strike，累计 3 次后冷却 `cooldownSec`（默认 10s，自动模式切其他健康标的）；同标的一次发单后刷新 `last_send_book_ts` 等待新盘口帧。
- **实盘滑点归因日志**：成交后复用 `signal::vwap_for_qty` 计算盘口预期净边际并与实盘成交价对比，日志直接输出 `预期净 / 实盘净 bps（滑点 bps）`。

## 五、参数表与手动平仓记账

| 参数（`SpreadParams`） | 前端默认值（`DEFAULT_PARAMS`） | 说明 |
| --- | --- | --- |
| `marginPerLegUsd` | `10.0` | 每腿保证金（USD），总仓名义上限 = `margin × min(lev_a, lev_b)` |
| `leverageA` / `leverageB` | `1` / 自动 | 手动指定杠杆；自动模式取双所共同最大杠杆 `min(max_lev_a, max_lev_b)` |
| `orderSliceFrac` | `0.5` | 单笔开仓/加仓占总仓上限比例 `(0, 1]` |
| `autoPoolSize` | `200` | 自动模式全池录制上限 `1..=200`（`0` 按 `200`） |
| `autoMinUpperBps` / `autoMinLowerBps` | `4.0` / `4.0` | 上轨（卖 A 买 B）/ 下轨（买 A 卖 B）净空间门槛（bps） |
| `persistSec` / `takeFraction` | `0.3` / `0.5` | 信号持续确认秒数 / 吃深度比例 |
| `inventoryScaleBps` / `inventoryFloorFrac` | `5.0` / `0` | 加仓步进（bps）与偏移起点（仅加仓方向生效） |
| `legSlippageBps` / `hedgeSlippageBps` | `20.0` / `20.0` | 开平仓与补平起始保护滑点（bps） |
| `maxPriceDiffBps` / `cooldownSec` / `maxConsecutiveFailures` | `500.0` / `10.0` / `3` | 异常价差熔断 / 失败冷却秒数 / 连续失败自动停用阈值（`0` 关闭） |

手动点击「策略平仓」调用 `close_strategy_positions`：获取策略轮次排他锁并做双边权威查仓，并发阶梯 `reduce_only` IOC 平清双腿、解除自动锁标，并将净收益/手续费/时长写入 `strategy_records`（未平仓回合 `open_rounds` 持久化于 SQLite `settings`，重启不丢），**不自动停用策略**；停用策略时 `residual_position_warn` 按双腿独立检查残仓并提醒。
