# DeSSS 永续合约 DEX 交易所接入文档

> 对应当前源码实现（`src-tauri/src/venues/`）。  
> 全仓严格以 `VenueCapabilities` 驱动能力判断，**严禁在任何业务代码中硬编码 `exchange_id == "..."`**。

---

## 一、6 家交易所全能力矩阵

| 交易所 ID | 显示名称 | 开平仓 (`trading`) | 触发单 (`trigger_orders`) | 调杠杆 (`set_leverage`) | 私有 WS 交易 (`ws_trading`) | 仅逐仓 (`isolated_margin_only`) | 账户同步方式 (`account_ws`) | 资金费周期 |
|---|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|
| `hyperliquid` | Hyperliquid | ✅ | ✅（市价/限价触发） | ✅ | ✅ | ❌ | 私有 WS + 统一对账 | 1h |
| `entropy` | Entropy (`io`) | ✅ | ✅（市价/限价触发） | ✅ | ✅ | ✅ | 私有 WS + 统一对账 | 1h |
| `lighter` | Lighter | ✅ | ✅（SL/TP 触发单） | ✅（`SignUpdateLeverage`） | ✅ | ❌ | 私有 WS + 统一对账 | 8h（已换算 1h） |
| `lighter_robinhood` | RH Lighter | ✅ | ✅（SL/TP 触发单） | ✅（`SignUpdateLeverage`） | ✅ | ❌ | 私有 WS + 统一对账 | 8h（已换算 1h） |
| `asterdex` | AsterDEX | ✅ | ✅（V3 `STOP`/`TAKE_PROFIT`） | ✅ | ❌ | ❌ | 私有 WS + 统一对账 | 按合约元信息 |
| `arcus` | Arcus | ✅ | ✅（`batchPlaceOrders op=4`） | ✅ | ✅ | ❌ | 私有 WS + 统一对账 | 1h |

### 统一通道与同步契约（第 1 层铁律）
1. **传输层级**：由 `VenueCapabilities.ws_trading` 驱动写路径（Hyperliquid / Entropy / Lighter / RH Lighter / Arcus 支持私有 WS 写路径，AsterDEX 走 REST）；实时订单/成交/持仓推送 6 所全部接入私有 WS；主动查单与权威持仓全量同步统一走 REST。
2. **心跳与连接保活（完全对齐交易所协议）**：
   - 公共行情 WS 与私有账户 WS 统一 **20s** 单一心跳：Hyperliquid / Entropy 发 JSON `{"method":"ping"}`；Lighter / Arcus / AsterDEX 发协议层 `Ping`（已彻底移除 Lighter 主动 JSON ping；Arcus 与 Lighter 仍被动回复服务端应用层 ping）。
   - 私有 WS **30s** 无帧标降级、**50s** 静默强制断线；公共 WS **45s** 读静默强制断线；退避重连统一 **`0.5s → 1s → 2s → 4s → 10s`**；任何入站帧（含 `pong`）刷新 `alive_ts`。
3. **单一账户级全量对账循环（`reconcile::run_account_reconcile_loop` + `wake_sync`）**：
   - 私有 WS 健康时：**20s** 全量校对一次（余额/保证金 + 全部持仓 + 活跃挂单 + 未决单）。
   - 私有 WS 断线时：自动切换 **1s** REST 账户接管（Lighter 严格遵守 **1.05s** 串行门禁防 429），并每 **5 轮（约 5s）**同步一次挂单与未决单。
   - 私有 WS 重连（带 `force: true` 绕过宽限期）、下单/撤单/成交/持仓变更时：在循环内原生合并 5s 宽限期内的多次唤醒为期满后 1 次权威 REST 同步（不另起定时器，遵守各交易所最小安全间隔防 429）。
4. **`NaN` 安全底线**：REST 超时、断连或 5xx 一律视为未知（`NaN`），绝不将持仓覆盖为 0，绝不将订单标为未成交；置 `degraded = true`，阻断策略开仓与敞口补平并按接管节奏自动重试；鉴权失败触发通道熔断。

---

## 二、各交易所协议契约与防坑要点

### 1. Hyperliquid & Entropy（HIP-3 `io`）— `venues/hyperliquid/`
- **认证与签名**：主账户地址（构造时统一 `.to_lowercase()`）+ Agent 私钥；EIP-712 phantom agent（`chainId: 1337`）；`NonceAllocator` 按 Agent 地址跨 HL/Entropy 共享分桶。
- **精度与方向取整**：下单强制走 `hyperliquid_tick_size(price, sz_decimals)`（≤5 有效数字且小数位 ≤ `6 - szDecimals`），Taker 激进取整、Maker 被动取整。
- **隔离与健壮性**：
  - `account_ws` 的 `openOrders` / `orderUpdates` / `userFills` 全部按 `coin_matches_dex`（是否含 `io:` 前缀）严格隔离，同钱包双开零串台；
  - 私有 WS 20s 应用层 `{"method":"ping"}` + 30s 降级 / 50s 静默强制断线重连，收到 `pong` / `Message::Pong` 立即刷新 `alive_ts`（防僵尸连接与误降级）；
  - 同钱包多账户常规轮询（`force = false`）共享 **3s** 单飞钱包快照（`WALLET_SNAP_CACHE`），`force = true` 重连基线、成交唤醒与敞口补平权威查仓（`fetch_positions_rest`）强制穿透直查最新持仓；
  - REST 持仓具备闪 0 粘性保护（需连续 2 次空仓才清空非零快照）；
  - HTTP `400` → `Rejected`、`429` → `RateLimited`（不再误标 `UnknownOutcome`）；
  - 连接时异步执行 `extraAgents` `validUntil` 过期预检（过期或 24h 内到期输出告警）。

### 2. Lighter & RH Lighter — `venues/lighter/`
- **端点与链 ID**：主网 `chainId: 304`；Robinhood 链 `chainId: 466324`。
- **签名实现**：纯 Rust 内置 ECgFp5 Schnorr + Goldilocks Poseidon2 签名（`venues/lighter/{sign,tx}.rs`，精确锁定 `goldilocks-crypto = "=0.1.2"` 与 `poseidon-hash = "=0.1.4"`，对齐 `lighter-go` v1.0.12），零外部 DLL 依赖。
- **并发与防坑**：
  - 每个 `LighterSigner` 实例独立持有 `(chain_id, account_index, api_key_index, secret)`，主网（304）与 RH（466324）完全无锁并发互不干扰；采用 hedged nonce + 内存去重防 nonce 复用，`Drop` 时通过 `zeroize` 清零私钥；
  - `write_lock` + 本地单调 `LAST_NONCES` 防止 mempool 滞后导致的 nonce 碰撞（遇 `invalid nonce` 自动重置）；REST 轮询与唤醒严格遵守 `1.05s` 最小间隔防 429；
  - 私有 WS 20s 协议 `Ping` + 30s/50s 保活，且连接满 **6h** 主动平滑重连续期 7h `auth_token`；公共 WS 检测 `begin_nonce / nonce` 断号立即触发重订阅；
  - `symbol_for` 优先直读全局 `MarketCatalog`，目录已就绪时连接期跳过重复拉取 `/api/v1/orderBooks`；
  - 严格拒绝协议保留账户 `account_index == 0` 与保留 `api_key_index`（`0..=3`、RH `157`）；
  - `funding-rates` 严格过滤 `exchange == "lighter"` 并除以 `8.0` 归一为 1h 费率；`min_base_amount` 按基础币数量校验；`fetch_markets` 启动失败后自动重试。

### 3. AsterDEX（V3）— `venues/asterdex/`
- **认证与签名**：V3 EIP-712 签名（微秒 `nonce` 按 `signer` 地址进程级共享，`write_lock` 串行写操作）。
- **防坑要点**：
  - 全部价格/数量经 `common::format_f64_decimal` 格式化（零科学计数法）；
  - HTTP `418` / `429` 走 `common::CoolDown` 冷却保护；`GTX` post-only 立即返 HTTP 200 `EXPIRED` 明确映射为 `Err(Rejected)`；`-2013` 映射为 `UNKNOWN_OID`；
  - 账户常规轮询在空仓（`positions.is_empty()`）时跳过 `/fapi/v3/positionRisk`，直接节省 50% REST 权重；私有 WS 保留 25m `listenKey` 续期与 23h 主动换连；
  - 规格缓存 `SPECS_AT` 空结果不打时间戳（避免锁死重试 1 小时）；原生触发单支持 `STOP_MARKET` / `TAKE_PROFIT_MARKET` 与 `STOP` / `TAKE_PROFIT`。

### 4. Arcus — `venues/arcus/`
- **认证与签名**：Ed25519；Scheme 1（按键排序紧凑 JSON，下单 `op=1` / 撤单 `op=2` / 整仓 TPSL `op=4`，`goodTilTime` ≥ now+32d，`g = gtt_us * 1000` ns）；Scheme 2（`ts + action + canonicalJSON`，用于设杠杆等）。进程级单调 `now_ns()` + `write_lock` 串行发送。
- **防坑要点**：
  - `tickTiers` 分段步长全程走 `Decimal` 直通 `to_ticks_decimal`（零 `f64` 往返漂移），Taker 激进取整、Maker 被动取整；
  - HTTP `200` 返回 `REJECTED`/`ERROR`/`MARGIN_CANCELED` 强制判失败（覆盖 Scheme 1 与 Scheme 2）；HTTP `202` 映射为 `Submitted`；显式识别盘后价格带拒单 `FILL_WILL_EXCEED_TRADING_BOUND`；
  - `mark_price` 缓存 60s TTL；连接时非阻塞预检 `/v1/time`（本机时钟偏差 >30s 输出告警）。

---

## 三、新增交易所 2 步标准配方

1. 新建 `src-tauri/src/venues/<dex>/`（`mod.rs`, `catalog.rs`, `stream.rs`, `rest.rs`, `order.rs`, `account_ws.rs`, `sign.rs`），实现 `Venue` 与 `ExchangeAdapter` trait（复用 `venues::common::{format_decimal, format_f64_decimal, id_str, to_ms, CoolDown}`）。
2. 在 `src-tauri/src/venues/mod.rs` 的 `all()` 注册 1 行。前端账户表单、数据筛选、策略选择与能力判断均由后端 `VenueSchema` 自动驱动，**前端零硬编码改动**。
