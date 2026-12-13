# DeSSS 永续合约 DEX 交易所文档

> 对应源码：`src-tauri/src/venues/`。  
> 全仓以 `Venue` trait 与 `VenueCapabilities` / `VenueSchema` 驱动能力判断，**严禁在业务代码中硬编码 `exchange_id`**。

## 一、统一架构与传输契约

- **写路径与实时推送**：由 `VenueCapabilities.ws_trading` 决定交易写路径（前 5 所走私有 WS，Ondo Perps 走 REST）；6 所全部接入私有 WS 实时推送订单、成交与持仓（统一复用 `src-tauri/src/venues/common.rs` 的 `PrivateWsHandler` + `run_private_ws_loop`）；主动查单与权威持仓同步统一走 REST。
- **心跳与重连**：公/私 WS 统一 **20s** 心跳（HL / Entropy 发 JSON `{"method":"ping"}`，Ondo Perps 发 JSON `{"op":"ping"}`，Lighter / Arcus 发协议层 `Ping` 并被动回复应用层 ping）；私有 WS **30s** 无帧标降级、**50s** 静默强制断线；公共 WS **45s** 读静默断线；重连退避 `0.5s → 1s → 2s → 4s → 10s`；任意入站帧刷新 `alive_ts`。
- **统一对账（`src-tauri/src/reconcile/mod.rs`）**：私有 WS 健康时每 **20s** 全量校对一次；断线时切换 **1s** REST 账户接管（Lighter 遵守 **1.05s** 串行门禁防 429）并每 5 轮同步挂单与未决单；WS 重连（`force = true`）穿透宽限期立即校对，交易唤醒原生合并为宽限期后 1 次权威 REST 同步。
- **代理热生效与写安全（`src-tauri/src/net/mod.rs`）**：HTTP 客户端统一经 `shared_http_client()` 读取全局代理，修改代理后自动重建生效；所有写请求走 `send_write`（单次发送、30s 超时、绝不重试）。
- **`NaN` 安全底线**：REST 超时、断连或 5xx 一律视为未知（`NaN`），绝不清零持仓或猜成交；置 `degraded = true` 阻断开仓与盲目补平，鉴权失败触发通道熔断。

## 二、6 家交易所详解

### 1. Hyperliquid（`hyperliquid`）

- **源码**：`src-tauri/src/venues/hyperliquid/`
- **能力与限频**：支持下单、市价/限价触发单、调杠杆、私有 WS 交易、账户 WS；支持全仓/逐仓；资金费周期 `1h`；60s 下单预算 `120` 单/分。
- **认证与签名**：主账户地址（统一 `.to_lowercase()`）+ Agent 私钥；EIP-712 phantom agent（`chainId: 1337`）；连接时异步预检 `extraAgents` `validUntil` 到期告警。
- **协议与防坑**：下单价格走 `hyperliquid_tick_size(price, sz_decimals)`（≤5 有效数字且小数位 ≤ `6 - szDecimals`）；同钱包常规轮询共享 **3s** 单飞快照缓存（`force = true` 与敞口查仓强制穿透）；REST 持仓具备闪 0 粘性保护（连续 2 次空仓才清零）；HTTP `400` 映射 `Rejected`、`429` 映射 `RateLimited`。

### 2. Entropy（`entropy`，HIP-3 `io`）

- **源码**：`src-tauri/src/venues/hyperliquid/`
- **能力与限频**：支持下单、市价/限价触发单、调杠杆、私有 WS 交易、账户 WS；**仅逐仓（`isolated_margin_only = true`）**；资金费周期 `1h`；60s 下单预算 `120` 单/分。
- **认证与隔离**：与 Hyperliquid 共用主钱包资金池与 Agent EIP-712 签名体系，`NonceAllocator` 按 Agent 地址跨所共享分桶；`account_ws` 按 `coin_matches_dex`（是否带 `io:` 前缀）严格隔离，同钱包双开零串台。

### 3. Lighter 主网（`lighter`）

- **源码**：`src-tauri/src/venues/lighter/`
- **能力与限频**：支持下单、SL/TP 触发单、调杠杆（`tx type 20`）、私有 WS 交易、账户 WS；支持全仓/逐仓；资金费周期 `8h`（已自动除以 `8.0` 归一为 `1h`）；60s 下单预算 `30` 单/分。
- **认证与签名**：`chainId: 304`；全量内置纯 Rust **ECgFp5 Schnorr + Goldilocks Poseidon2** 签名（`sign.rs` / `tx.rs`，锁版本 `goldilocks-crypto = "=0.1.2"` 与 `poseidon-hash = "=0.1.4"`，**零外部 DLL / FFI**）；hedged nonce（SHA3-512 混合域标签、密钥、消息与 32B OS 随机数）+ 内存去重，`LighterSigner::drop` 使用 `zeroize` 清零私钥。
- **协议与防坑**：`write_lock` + 本地单调 `LAST_NONCES` 防 mempool 滞后 nonce 碰撞（遇 `invalid nonce` 自动重置）；REST 轮询遵守 `1.05s` 最小间隔防 429；私有 WS 满 **6h** 平滑重连续期 7h `auth_token`；公共 WS 检测 `begin_nonce / nonce` 断号立即重订阅；拒绝协议保留账户 `account_index == 0` 与保留 `api_key_index`（`0..=3`）；`funding-rates` 严格过滤 `exchange == "lighter"`；`min_base_amount` 按基础币数量校验。

### 4. RH Lighter（`lighter_robinhood`）

- **源码**：`src-tauri/src/venues/lighter/`
- **能力与限频**：与 Lighter 主网一致（下单、SL/TP 触发单、调杠杆、私有 WS 交易、账户 WS；资金费 `8h` 已归一 `1h`；60s 下单预算 `30` 单/分）。
- **链与隔离差异**：Robinhood Chain（`chainId: 466324`），双链独立实例无锁并发，与 Lighter 主网互不阻塞；除主网保留索引外，额外拒绝保留 `api_key_index == 157`。

### 5. Arcus（`arcus`）

- **源码**：`src-tauri/src/venues/arcus/`
- **能力与限频**：支持下单、整仓 TPSL 触发单（`batchPlaceOrders op=4`）、调杠杆、私有 WS 交易、账户 WS；支持全仓/逐仓；资金费周期 `1h`；60s 下单预算 `60` 单/分。
- **认证与签名**：Ed25519；Scheme 1（按键排序紧凑 JSON，下单 `op=1` / 撤单 `op=2` / TPSL `op=4`，`goodTilTime = now + 40d`，`g = gtt_us * 1000` ns）；Scheme 2（`ts + action + canonicalJSON`，用于设杠杆）；进程级单调 `now_ns()` + `write_lock` 串行发送。
- **协议与防坑**：`tickTiers` 分段步长全程走 `Decimal` 直通 `to_ticks_decimal`（零 `f64` 漂移）；HTTP `200` 返回 `REJECTED` / `ERROR` / `MARGIN_CANCELED` 强制判失败，HTTP `202` 映射 `Submitted`；显式识别盘后价格带拒单 `FILL_WILL_EXCEED_TRADING_BOUND`；`mark_price` 缓存 60s；连接时预检 `/v1/time`（时钟偏差 >30s 告警）。

### 6. Ondo Perps（`ondoperps`）

- **源码**：`src-tauri/src/venues/ondoperps/`
- **能力与限频**：支持下单、市价触发单（`POST /v1/perps/stop_order`）、调杠杆、账户 WS；**交易走 REST**（`ws_trading = false`）；支持全仓/逐仓；资金费周期 `1h`；60s 下单预算 `60` 单/分。
- **接口与频道**：REST `https://api.ondoperps.xyz`，WS `wss://api.ondoperps.xyz/ws`；公共目录合并 `GET /v1/markets` 与 `GET /v1/perps/contracts`，公共盘口订阅 `depthBooksPerps`；私有 WS 订阅 `balancePerps`、`positionsPerps`、`ordersPerps`、`fillsPerps`；交易端点为 `/v1/perps/orders`、`/v1/perps/stop_order`、`/v1/perps/leverage`。
- **认证与时钟校准**：REST 携带 `ONDO-KEY-ID`（保留 `ondoKeyId_` 前缀）、`ONDO-TIMESTAMP`（毫秒）、`ONDO-SIGN`（`HMAC-SHA256(api_secret, ts + METHOD + pathAndQuery + body)` 小写 hex）；私有 WS 登录发签名 `login`。服务端严格拒绝超前 >1s 的时间戳（允许滞后 10s），进程级维护 `CLOCK_OFFSET_MS`：从 HTTP `Date` 响应头校准（`-500ms` 安全偏置，偏差 >600ms 才更新），并在遇 `timestamp_too_far` 时解析 `current time unixMilli` 实现毫秒级校准。
- **协议与防坑**：凭证校验非空且日志仅打印掩码 `mask_key_id`；`precision_cache` 缓存 `quoteIncrement` / `baseIncrement`；HTTP 429 走 `common::CoolDown` 冷却保护。

## 三、新增交易所 5 步清单

1. 新建 `src-tauri/src/venues/<dex>/`（`mod.rs`、`catalog.rs`、`stream.rs`、`rest.rs`、`order.rs`、`account_ws.rs`、`sign.rs`），实现 `Venue` 与 `ExchangeAdapter`（写路径走 `net::send_write`，精度与私有 WS 循环复用 `src-tauri/src/venues/common.rs`）。
2. 在 `src-tauri/src/venues/mod.rs` 的 `all()` 静态数组注册 1 行（前端表单、前缀与能力判断由 `VenueSchema` 自动驱动）。
3. 若该所有特殊限频或公有 WS 路由，直接在 `Venue` trait 覆写 `order_rate_limit_per_min` 与 `mux_endpoint`（严禁在 `src-tauri/src/strategy/spread/rate_guard.rs` 或 `src-tauri/src/data_engine/realtime.rs` 硬编码 `exchange_id`）。
4. 补齐签名向量、盘口/账户解析与错误映射单元测试，通过 `cargo clippy --locked --all-targets -- -D warnings` 与 `cargo test --locked`。
5. 同步更新 `docs/VENUES.md` 与 `README.md`。
