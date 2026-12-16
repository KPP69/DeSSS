<div align="center">
  <img src="./docs/assets/logo.svg" alt="DeUn" width="84" height="84" />
  <h3>DeUn</h3>
  <p>便携式桌面策略交易终端</p>
</div>

<br />

## 界面功能

深色低眩光默认主题（支持石纸浅色切换），固定 5 个页面，切页自动保留草稿与视图状态：

- **账户**：多所凭证本地 AES-256-GCM 加密（Vault）、单行独立连接/断开与同主钱包去重权益统计。
- **策略**：策略类型选择页、通用策略编辑模板（价差均值回归 / 费率对冲轮换）、24 小时标定/全池排行榜分析面板与一键「全部停止」。
- **交易**：实时持仓分组与一键平仓、部分减仓 IOC、原生止盈止损保护单、活动委托、策略回合与成交明细。
- **数据**：本地标的目录手动搜索、六所实时盘口（33ms 合并）与资金费率对比、锁定排序防跳行。
- **系统**：主题切换、全局本地代理（REST + WS 热生效）、目录状态与数据/日志目录快捷入口。

<br />

## 交易所

6 家永续 DEX 均支持实盘下单、原生止盈止损触发单、账户 WS 实时推送与杠杆调整，核心差异如下（协议与防坑细节见 [`docs/VENUES.md`](./docs/VENUES.md)）：

| 交易所 | ID | 交易写路径 | 费率周期 / 限频 |
| --- | --- | --- | --- |
| Hyperliquid | `hyperliquid` | 私有 WS | 1h · 120/分 |
| Entropy (`io`) | `entropy` | 私有 WS（仅逐仓） | 1h · 120/分 |
| Lighter | `lighter` | 私有 WS | 8h→1h · 30/分 |
| RH Lighter | `lighter_robinhood` | 私有 WS | 8h→1h · 30/分 |
| Arcus | `arcus` | 私有 WS | 1h · 60/分 |
| Ondo Perps | `ondoperps` | REST 写 | 1h · 60/分 |

<br />

## 策略

内置两套跨所双腿永续合约策略引擎（完整算法、参数与通用编辑规范见 [`docs/STRATEGIES.md`](./docs/STRATEGIES.md)）：

- **价差均值回归（`spread`）**：
  - **24h 标定与自动选标**：支持手动标的与自动标的池（上限 200），按 24h 中位数中线、扣费 `p90` 净上下轨与 2h vs 24h 防中枢漂移闸门筛选，50/50 综合排序命中锁标直至平清解锁。
  - **深度执行与 50% 对侧轨平仓**：L1 快筛 → 持续确认 → 多档深度乘法扣费 → 实际吃单边际价设 IOC 保护价；开/加仓按 100% 轨道，平仓固定瞄准 50% 对侧轨。
  - **兜底闭环与安全底线**：跨步长尘仓全平、5 步粉尘兜底闭环、60s 滑动下单预算与 429/保证金冷却；手动平仓与异常补平均绝不自动停用策略。
- **费率对冲轮换（`rotation`）**：
  - **全标的优选与 6 项门禁**：选择两所账户后自动扫描全部共有标的，按净年化费率、往返损耗、安全强平距离等 6 项门禁分为「可交易 / 观察中 / 已过滤」3 档，45/30/15/10 综合打分并附带 24h（5 秒防前视延迟）回测。
  - **低成本执行与离线成对保护**：按每腿保证金与双边最大杠杆自动算仓（逐仓自动补齐），优先低成本挂单 + 对冲补平（超时自动降级双边同时吃单），建仓后原子下发双边成对 4 单止盈止损保护；支持基差择时、主动止盈、负费率退出与盘后价带回滚暂停。

<br />

## 技术架构

- **核心技术栈**：Tauri v2（Rust 后端 + React 18 / TypeScript / Tailwind CSS / Zustand 前端 + 内嵌 SQLite WAL）；TLS 统一使用纯 Rust `ring`，无 OpenSSL/外部 DLL 依赖。
- **安全与一致性**：前端零直连外网（CSP 仅允许 `'self'`、`ipc:` 与 `http://ipc.localhost`）；全部写操作经 `execution/` 单一写路径与 `net::send_write`（绝不重试），超时交 `reconcile/` 统一对账；全景链路见 [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md)。
- **便携单目录持久化**：所有数据仅读写可执行文件同级 `./data`，不写入 `%APPDATA%` 或 `~/.config`：

```text
DeUn/
  deun.exe
  data/
    deun.db     # SQLite WAL（7 张业务表）
    vault.key    # AES-256-GCM 主密钥（迁移需与 vault.enc 同拷）
    vault.enc    # 加密后的交易所凭证
    proxy.json   # 自定义本地代理配置（可选）
    logs/        # app.log（5 MB 滚动）与 crash.log
    webview/     # WebView2 本地缓存
```

`deun.db` 包含 7 张表：`settings`、`accounts`、`instruments`、`order_history`、`trade_fills`、`strategy_records`、`premium_minutes`。

<br />

## 快速开始

```bash
npm install
python scripts/gen_icon.py    # 首次本地构建生成图标
npm run tauri dev             # 启动桌面端开发模式

npm run build                 # 前端类型检查与生产构建
npm test                      # 前端 Vitest + fast-check 测试
cargo clippy --locked --manifest-path src-tauri/Cargo.toml \
  --all-targets -- -D warnings
cargo test --locked --manifest-path src-tauri/Cargo.toml
```

推送非 `main` 分支或 PR 后，`.github/workflows/build.yml` 自动执行 Linux 全量检查与 Windows 便携包构建。

<br />

## 文档索引

| 文档 | 说明 |
| --- | --- |
| [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) | 系统全景地图、三大核心链路、存储边界与扩展入口 |
| [`docs/VENUES.md`](./docs/VENUES.md) | 6 家永续 DEX 能力、签名协议、风险字段与接入清单 |
| [`docs/STRATEGIES.md`](./docs/STRATEGIES.md) | `spread` 与 `rotation` 策略引擎、风控闭环与通用编辑页规范 |
| [`AGENTS.md`](./AGENTS.md) | 开发者与 AI Agent 工程入口（CI 门禁、文档同步与核心红线） |
