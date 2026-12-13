# DeSSS

便携式永续合约 DEX 桌面量化交易终端 — 基于 **Tauri v2**（Rust 后端 + React / TypeScript / Tailwind CSS / Zustand 前端 + 内嵌 SQLite WAL）。

所有行情、账户、持仓与订单均直连真实交易所并由 Rust 后端统一代理，前端不直接发起外部网络请求（CSP `connect-src` 仅允许 `'self'`、`ipc:` 与 `http://ipc.localhost`）。

## 核心页面

深色低眩光默认主题（支持暖纸浅色切换），侧边栏固定为 **账户 / 策略 / 交易 / 数据 / 系统** 5 个页面，切页自动保留表单草稿与视图状态：

- **账户**：多交易所账户增删改（AES-256-GCM 本地加密 Vault）、单行独立连接/断开、同主钱包去重总权益统计。
- **策略**：双腿跨所价差均值回归策略管理、页内向导编辑、24 小时标定分析面板与一键「全部停止」。
- **交易**：实时持仓（按策略分组、部分减仓 IOC、原生止盈止损保护单、一键策略平仓）、委托挂单（实时推送与二次确认撤单）、策略回合记录与成交明细。
- **数据**：本地 SQLite 标的目录手动搜索、六所实时盘口（33ms Latest-Wins 合并）与资金费率对比、锁定排序防跳行。
- **系统**：主题切换、全局本地代理（REST + WS 生效）、目录状态与数据/日志目录快捷打开。

## 支持的 6 家永续 DEX 交易所

| 交易所 ID | 名称 | 下单 (`trading`) | 触发保护单 (`trigger_orders`) | 私有 WS 交易 (`ws_trading`) | 账户 WS (`account_ws`) | 调杠杆 (`set_leverage`) | 签名与特性说明 |
| --- | --- | :---: | :---: | :---: | :---: | :---: | --- |
| `hyperliquid` | Hyperliquid | ✅ | ✅ | ✅ | ✅ | ✅ | Agent EIP-712 签名 + `extraAgents` 到期预检 |
| `entropy` | Entropy (HIP-3 `io`) | ✅ | ✅ | ✅ | ✅ | ✅ | Agent EIP-712 签名，与 HL 共用主钱包资金池，仅逐仓 |
| `lighter` | Lighter（主网） | ✅ | ✅ | ✅ | ✅ | ✅ | 纯 Rust 内置 ECgFp5 Schnorr + Poseidon2 签名（零外部 DLL） |
| `lighter_robinhood` | RH Lighter | ✅ | ✅ | ✅ | ✅ | ✅ | Robinhood Chain（`chainId: 466324`），纯 Rust 内置签名，双链独立并发 |
| `arcus` | Arcus | ✅ | ✅ | ✅ | ✅ | ✅ | Ed25519（Scheme 1 下单/撤单/TPSL + Scheme 2 设杠杆 + `/v1/time` 预检） |
| `ondoperps` | Ondo Perps | ✅ | ✅ | ❌（REST 写） | ✅ | ✅ | HMAC-SHA256 API Key 认证 + HTTP `Date` / 服务端毫秒错误自动时钟校准 |

## 内置策略引擎

当前内置唯一双腿跨所策略 **价差均值回归（`spread`）**，支持 **手动标的** 与 **自动标的** 两种模式：

- **24h 标定与自动选标**：手动与自动统一每秒录制分钟级价差入库，满 30 分钟计算 24h 中位数中线与扣费 `p90` 净上下轨，并通过 **2h vs 24h 防中枢漂移闸门**过滤单边漂移标的；自动模式按 50% 净空间 + 50% 双向日频综合打分排序，命中后锁标运行直至平清解锁。
- **执行与兜底闭环**：L1 快筛 → 持续确认 → 多档深度扣费遍历 → 实际成交量边际价设 IOC 保护价；开仓/加仓打 100% 轨道（加仓叠加库存偏移），平仓固定瞄准 **50% 对侧轨**；内置跨步长尘仓全平、5 步粉尘闭环、60s 交易所下单预算与 429/保证金冷却，手动平仓与异常补平均绝不自动停用策略。详见 [`docs/STRATEGIES.md`](./docs/STRATEGIES.md)。

## 便携式 `./data` 目录结构

所有持久化数据仅读写可执行文件同级的 `./data` 目录，不写入 `%APPDATA%` 或 `~/.config`：

```text
DeSSS/
  desss.exe
  data/
    desss.db          # SQLite WAL 共 7 表：settings / accounts / instruments / order_history / trade_fills / strategy_records / premium_minutes
    vault.key         # AES-256-GCM 本地主密钥（迁移时需与 vault.enc 一同拷贝）
    vault.enc         # 加密后的交易所凭证
    proxy.json        # 自定义本地代理配置（可选）
    logs/
      app.log         # Rust tracing 诊断日志（5 MB 滚动；底部控制台展示 EventBus 运行日志）
      crash.log       # 进程 panic 崩溃日志
    webview/          # WebView2 本地缓存
```

## 本地构建与测试

```bash
npm install
python scripts/gen_icon.py                                                   # 首次本地构建生成图标
npm run tauri dev                                                            # 启动桌面端开发模式

npm run build                                                                # 前端类型检查与生产构建
npm test                                                                     # 前端 Vitest + fast-check 测试
cargo clippy --locked --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings
cargo test --locked --manifest-path src-tauri/Cargo.toml
```

推送非 `main` 分支或提交 PR 后，GitHub Actions（`.github/workflows/build.yml`）自动执行 `check-linux`（前端构建/测试 + Rust `check`/`clippy`/`test`）与 `build-windows`（打包便携版 `desss.exe` 产物 `DeSSS-windows-portable`）。

## 文档导航（4 份核心文档 + `CLAUDE.md` 入口）

| 文档 | 职责 |
| --- | --- |
| [`README.md`](./README.md) | 用户总览、6 所能力表、策略简介、`./data` 目录与构建命令 |
| [`AGENTS.md`](./AGENTS.md) | AI Agent 与开发者精简工程入口：构建命令、文档同步契约与 5 条不可机械化红线 |
| [`docs/STRATEGIES.md`](./docs/STRATEGIES.md) | `spread` 策略唯一真相源：录制、24h 标定、防漂移闸门、深度核算、执行与兜底闭环 |
| [`docs/VENUES.md`](./docs/VENUES.md) | 6 家永续 DEX 唯一真相源：能力矩阵、统一对账层、各所协议与坑点、接入清单 |
