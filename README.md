# DeSSS

便携式永续合约 DEX 桌面量化交易终端，基于 **Tauri v2**（Rust 后端 + React / TypeScript / Tailwind CSS / Zustand 前端 + SQLite WAL）。

所有行情、账户、持仓与下单均由 Rust 后端直连交易所并统一代理，前端不直接发起外部网络请求（CSP `connect-src` 仅允许 `'self'`、`ipc:` 与 `http://ipc.localhost`）。

## 核心功能

深色低眩光默认主题（支持暖纸浅色切换），固定 5 个页面，切页自动保留表单草稿与视图状态：

- **账户**：多所凭证本地 AES-256-GCM 加密（Vault）、单行独立连接/断开与同主钱包去重权益统计。
- **策略**：策略类型选择页、双腿跨所价差均值回归编辑、24 小时标定分析面板与一键「全部停止」。
- **交易**：实时持仓分组与一键平仓、部分减仓 IOC、原生止盈止损保护单、活动委托、策略回合与成交明细。
- **数据**：本地标的目录手动搜索、六所实时盘口（33ms 合并）与资金费率对比、锁定排序防跳行。
- **系统**：主题切换、全局本地代理（REST + WS 热生效）、目录状态与数据/日志目录快捷入口。

## 支持交易所与策略

- **6 家永续 DEX**：Hyperliquid、Entropy (HIP-3 `io`)、Lighter 主网、RH Lighter、Arcus、Ondo Perps。详见 [`docs/VENUES.md`](./docs/VENUES.md)。
- **内置策略引擎**：价差均值回归（`spread`），支持手动标的与自动标的池 24h 标定、2h/24h 防漂移闸门、50% 对侧轨平仓与 5 步粉尘兜底闭环。详见 [`docs/STRATEGIES.md`](./docs/STRATEGIES.md)。

## 便携数据目录

所有持久化数据仅读写可执行文件同级 `./data`，不写入 `%APPDATA%` 或 `~/.config`：

```text
DeSSS/
  desss.exe
  data/
    desss.db     # SQLite WAL（7 张业务表）
    vault.key    # AES-256-GCM 主密钥（迁移需与 vault.enc 同拷）
    vault.enc    # 加密后的交易所凭证
    proxy.json   # 自定义本地代理配置（可选）
    logs/        # app.log（5 MB 滚动）与 crash.log
    webview/     # WebView2 本地缓存
```

`desss.db` 包含 7 张表：`settings`、`accounts`、`instruments`、`order_history`、`trade_fills`、`strategy_records`、`premium_minutes`。

## 构建与测试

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

推送非 `main` 分支或 PR 后，`.github/workflows/build.yml` 自动执行 Linux 检查与 Windows 便携包构建。

## 文档索引

| 文档 | 说明 |
| --- | --- |
| [`docs/VENUES.md`](./docs/VENUES.md) | 6 家永续 DEX 能力、协议契约、统一对账与接入清单 |
| [`docs/STRATEGIES.md`](./docs/STRATEGIES.md) | `spread` 策略标定、信号、深度核算、兜底闭环与参数说明 |
| [`AGENTS.md`](./AGENTS.md) | 开发者与 AI Agent 工程入口（CI 门禁、文档同步与核心红线） |
