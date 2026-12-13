# DeSSS 永续合约 DEX 交易所文档（唯一真相源）

> 对应源码：`src-tauri/src/venues/`。  
> 全仓严格以 `VenueCapabilities` 驱动能力判断，**严禁在任何业务代码中硬编码 `exchange_id == "..."`**。

## 一、6 家交易所能力矩阵

| 交易所 ID | 显示名称 | 下单 (`trading`) | 触发单 (`trigger_orders`) | 调杠杆 (`set_leverage`) | 私有 WS 交易 (`ws_trading`) | 仅逐仓 (`isolated_margin_only`) | 账户同步 (`account_ws`) | 资金费周期 |
| --- | --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `hyperliquid` | Hyperliquid | ✅ | ✅（市价/限价触发） | ✅ | ✅ | ❌ | 私有 WS + 统一对账 | 1h |
| `entropy` | Entropy (`io`) | ✅ | ✅（市价/限价触发） | ✅ | ✅ | ✅ | 私有 WS + 统一对账 | 1h |
| `lighter` | Lighter | ✅ | ✅（SL/TP 触发单） | ✅（tx type 20） | ✅ | ❌ | 私有 WS + 统一对账 | 8h（已换算 1h） |
| `lighter_robinhood` | RH Lighter | ✅ | ✅（SL/TP 触发单） | ✅（tx type 20） | ✅ | ❌ | 私有 WS + 统一对账 | 8h（已换算 1h） |
| `arcus` | Arcus | ✅ | ✅（`batchPlaceOrders op=4`） | ✅ | ✅ | ❌ | 私有 WS + 统一对账 | 1h |
| `ondoperps` | Ondo Perps | ✅ | ✅（市价触发，`POST /v1/perps/stop_order`） | ✅ | ❌（REST 写） | ❌ | 私有 WS + 统一对账 | 1h |

## 二、统一传输、心跳与账户对账契约

1. **写路径与实时推送**：由 `VenueCapabilities.ws_trading` 决定写路径（Hyperliquid / Entropy / Lighter / RH Lighter / Arcus 走私有 WS，Ondo Perps 走 REST）；6 所全部接入私有 WS 实时推送订单/成交/持仓；主动查单与权威持仓全量同步统一走 REST。
2. **心跳与保活**：公共与私有 WS 统一 **20s** 心跳（HL/Entropy 发 JSON `{"method":"ping"}`，Ondo Perps 发 JSON `{"op":"ping"}`，Lighter/Arcus 发协议层 `Ping` 并被动回复应用层 ping）；私有 WS **30s** 无帧标降级、**50s** 静默强制断线；公共 WS **45s** 读静默断线；重连退避 `0.5s → 1s → 2s → 4s → 10s`；任意入站帧刷新 `alive_ts`。
3. **统一对账循环（`src-tauri/src/reconcile/mod.rs`）**：私有 WS 健康时 **20s** 全量校对一次；断线时切换 **1s** REST 账户接管（Lighter 遵守 **1.05s** 串行门禁防 429）并每 5 轮同步挂单与未决单；WS 重连（`force = true` 绕过宽限期）与交易唤醒原生合并为宽限期后 1 次权威 REST 同步。
4. **`NaN` 安全底线**：REST 超时、断连或 5xx 一律视为未知（`NaN`），绝不将持仓覆盖为 0 或将订单判未成交；置 `degraded = true` 阻断开仓与盲目补平，鉴权失败触发通道熔断。

## 三、各交易所协议契约与防坑要点

### 1. Hyperliquid & Entropy（HIP-3 `io`）— `src-tauri/src/venues/hyperliquid/`
- **认证与签名**：主账户地址（统一 `.to_lowercase()`）+ Agent 私钥；EIP-712 phantom agent（`chainId: 1337`）；`NonceAllocator` 按 Agent 地址跨 HL/Entropy 共享分桶。
- **精度与隔离**：下单走 `hyperliquid_tick_size(price, sz_decimals)`（≤5 有效数字且小数位 ≤ `6 - szDecimals`）；`account_ws` 按 `coin_matches_dex`（是否含 `io:` 前缀）严格隔离，同钱包双开零串台。
- **健壮性**：同钱包常规轮询共享 **3s** 单飞快照缓存，`force = true` 与敞口权威查仓强制穿透；REST 持仓具备闪 0 粘性保护（连续 2 次空仓才清零）；HTTP `400` → `Rejected`、`429` → `RateLimited`；连接时异步预检 `extraAgents` `validUntil` 过期告警。

### 2. Lighter & RH Lighter — `src-tauri/src/venues/lighter/`
- **双链与纯 Rust 签名**：主网 `chainId: 304`、Robinhood 链 `chainId: 466324`；全量内置纯 Rust **ECgFp5 Schnorr + Goldilocks Poseidon2** 签名（`sign.rs` / `tx.rs`，锁版本 `goldilocks-crypto = "=0.1.2"` 与 `poseidon-hash = "=0.1.4"`，对齐 `lighter-go` v1.0.12），**零外部 DLL / FFI 依赖**。
- **安全与防坑**：
  - 采用 hedged nonce（SHA3-512 混合域标签、密钥、消息与 32B OS 随机数）+ 内存去重防 nonce 复用，`LighterSigner::drop` 使用 `zeroize` 清零私钥；
  - 双链实例独立无锁并发；`write_lock` + 本地单调 `LAST_NONCES` 防止 mempool 滞后 nonce 碰撞（遇 `invalid nonce` 自动重置）；REST 轮询遵守 `1.05s` 最小间隔防 429；
  - 私有 WS 满 **6h** 主动平滑重连续期 7h `auth_token`；公共 WS 检测 `begin_nonce / nonce` 断号立即重订阅；
  - 拒绝协议保留账户 `account_index == 0` 与保留 `api_key_index`（`0..=3`、RH `157`）；`funding-rates` 严格过滤 `exchange == "lighter"` 并除以 `8.0` 归一为 1h 费率；`min_base_amount` 按基础币数量校验。

### 3. Arcus — `src-tauri/src/venues/arcus/`
- **认证与签名**：Ed25519；Scheme 1（按键排序紧凑 JSON，下单 `op=1` / 撤单 `op=2` / 整仓 TPSL `op=4`，`goodTilTime` = `now + 40d`，`g = gtt_us * 1000` ns）；Scheme 2（`ts + action + canonicalJSON`，用于设杠杆）；进程级单调 `now_ns()` + `write_lock` 串行发送。
- **防坑要点**：`tickTiers` 分段步长全程走 `Decimal` 直通 `to_ticks_decimal`（零 `f64` 漂移）；HTTP `200` 返回 `REJECTED`/`ERROR`/`MARGIN_CANCELED` 强制判失败，HTTP `202` 映射 `Submitted`；显式识别盘后价格带拒单 `FILL_WILL_EXCEED_TRADING_BOUND`；`mark_price` 缓存 60s；连接时预检 `/v1/time`（时钟偏差 >30s 告警）。

### 4. Ondo Perps — `src-tauri/src/venues/ondoperps/`
- **主网接口与频道**：REST `https://api.ondoperps.xyz`，WS `wss://api.ondoperps.xyz/ws`；公共目录合并 `GET /v1/markets` 与 `GET /v1/perps/contracts`，公共盘口订阅 `depthBooksPerps`；私有 WS 订阅 `balancePerps`、`positionsPerps`、`ordersPerps`、`fillsPerps`；交易走 REST（`POST /v1/perps/orders`、`POST /v1/perps/stop_order`、`DELETE /v1/perps/orders/{id}`、`POST /v1/perps/leverage`）。
- **认证与时钟校准（`sign.rs`）**：
  - REST 携带 `ONDO-KEY-ID`（保留 `ondoKeyId_` 前缀）、`ONDO-TIMESTAMP`（毫秒）、`ONDO-SIGN`（`HMAC-SHA256(api_secret, ts + METHOD + pathAndQuery + body)` 小写 hex）；私有 WS 登录发签名 `{"op":"login",...}`；
  - 服务端严格拒绝超前 >1s 的时间戳（允许滞后 10s）：进程级维护 `CLOCK_OFFSET_MS`，一方面从 HTTP 响应头 `Date` 校准（带 `-500ms` 安全偏置且偏差 >600ms 才更新防整秒抖动），另一方面在遇到 `timestamp_too_far` 报错时直接解析 `current time unixMilli` 实现毫秒级精确校准。
- **防坑要点**：凭证字段校验非空且日志仅打印掩码 `mask_key_id`；`precision_cache` 缓存 `quoteIncrement` / `baseIncrement`；HTTP 429 走 `common::CoolDown` 冷却保护。

## 四、新增交易所 5 步清单

1. 新建 `src-tauri/src/venues/<dex>/`（`mod.rs`, `catalog.rs`, `stream.rs`, `rest.rs`, `order.rs`, `account_ws.rs`, `sign.rs`），实现 `Venue` 与 `ExchangeAdapter`（写路径走 `net::send_write`，精度与格式化复用 `src-tauri/src/venues/common.rs`）。
2. 在 `src-tauri/src/venues/mod.rs` 的 `all()` 静态数组注册 1 行（前端表单与能力判断由 `VenueSchema` 自动驱动）。
3. 若该所存在特殊限频上限或公有 WS 路由，直接在 `Venue` trait 覆写 `order_rate_limit_per_min` 与 `mux_endpoint`（禁止在 `rate_guard.rs` 或 `realtime.rs` 硬编码 `exchange_id`）。
4. 补齐签名向量、盘口/账户解析与下单错误映射单元测试，通过 `cargo clippy --all-targets -- -D warnings` 与 `cargo test`。
5. 同步更新 `docs/VENUES.md` 与 `README.md` 交易所总表。
