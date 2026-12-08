# DeSSS

便携式永续 DEX 桌面量化交易终端 — 基于 **Tauri v2**（Rust 后端 + React / TypeScript / Tailwind CSS / Zustand 前端 + 内嵌 SQLite）。

所有行情、账户、持仓与订单均直连真实交易所并由 Rust 后端统一代理，前端不直接发起外部网络请求（CSP `connect-src` 仅允许 `'self'` 与 `ipc:`）。

---

## 核心能力

### 1. 五个统一页面

采用深色低眩光默认主题（支持暖纸主题切换），侧边栏按 **账户 / 策略 / 交易 / 数据 / 系统** 排列，各页面共享统一标题栏与工具栏骨架，切换页面时表单草稿与视图状态自动保留：

- **账户**：多交易所账户管理（居中弹窗增删改、AES-256-GCM 本地加密 Vault）、单行独立连接/断开、主钱包去重总权益统计。
- **策略**：内置双腿跨所策略管理、页内向导式创建与编辑、24 小时溢价标定分析与一键「全部停止」。
- **交易**：实时持仓（按策略分组、支持部分减仓 IOC 仅减仓平仓、真市价/限价止盈止损保护单与一键策略平仓）、委托挂单（`order://update` 实时推送 + 撤单二次确认）、策略记录（`strategy_records` 回合收益）与成交明细。
- **数据**：本地 SQLite 标的目录手动搜索、六所实时盘口（WS 33ms / 30fps Latest-Wins 合并）与资金费率对比、锁定排序防跳行、行展开查看合约步长与规则。
- **系统**：主题切换、自定义本地代理（REST + WS 生效）、目录状态与数据/日志目录快捷打开。

### 2. 六家永续 DEX 交易所支持

| 交易所 ID | 名称 | 下单 (`trading`) | 触发保护单 (`trigger_orders`) | 账户 WS (`account_ws`) | 杠杆设置 (`set_leverage`) | 签名与说明 |
| --- | --- | :---: | :---: | :---: | :---: | --- |
| `hyperliquid` | Hyperliquid | ✅ | ✅ | ✅ | ✅ | Agent EIP-712 签名 + `extraAgents` 到期预检 |
| `entropy` | Entropy (HIP-3 `io`) | ✅ | ✅ | ✅ | ✅ | Agent EIP-712 签名（与 HL 共用主钱包资金池） |
| `lighter` | Lighter（主网） | ✅ | ✅ | ✅ | ✅ | 需同级放置 `lighter-signer-windows-amd64.dll`（SL/TP + `SignUpdateLeverage`） |
| `lighter_robinhood` | RH Lighter | ✅ | ✅ | ✅ | ✅ | 同上（Robinhood Chain，需同级 Windows Go 签名 DLL） |
| `asterdex` | AsterDEX | ✅ | ✅ | ✅ | ✅ | V3 EIP-712 Agent 钱包签名（`STOP`/`TAKE_PROFIT` + 设杠杆） |
| `arcus` | Arcus | ✅ | ✅ | ✅ | ✅ | Ed25519（Scheme 1 `op=4` `positionTpsl` + Scheme 2 设杠杆 + `/v1/time` 预检） |

### 3. 内置策略引擎

内置两种双腿跨所策略，支持 **手动标的**（按两所共同标的实时价差排行选择）与 **自动标的**（自动筛选最优共同标的并在持仓期间锁定）：

- **价差均值回归 (`spread`)**：监控两所同一标的价差偏离中线时开仓、回归时平仓；自动模式支持滚动窗口溢价录制与 24h 标定分析。
- **即时价差套利 (`spread_instant`)**：A 腿挂单成交后 B 腿即时市价对冲，捕捉跨所瞬时价差。
- **安全与敞口机制**：两种策略在前后端均按独立目录物理隔离、互不混写；单策略独立配置每腿保证金（USD）、两腿杠杆、最大价差保护、单笔比例（策略 1）/ 配对数（策略 2）、演练（只录不下单）与连续失败停用（双腿费率自动取自账户设置）；内置 **敞口补平与 5 步粉尘不等量闭环**（双腿持仓失衡先平重腿 → 最小名义拒单试补轻腿 → 仍不可执行则持有期豁免并在正常全平时按各自实仓清零；单边裸尾仓直接 `reduce_only` 全平 → 极端拒单触发最多 1 次小额凑单归零，绝不自动停用策略）。

---

## 便携式目录结构

所有持久化数据仅读写可执行文件同级的 `./data` 目录，不写入 `%APPDATA%` 或 `~/.config`：

```text
DeSSS/
  desss.exe
  lighter-signer-windows-amd64.dll   # 使用 Lighter / RH Lighter 下单时放置于此
  data/
    desss.db                         # 账户元数据、标的目录、策略配置、订单历史、成交明细、策略回合记录与溢价分钟数据（SQLite WAL，共 7 表）
    vault.key                        # 本地加密密钥（迁移电脑需与 vault.enc 一同拷贝）
    vault.enc                        # AES-256-GCM 加密后的交易所凭证
    proxy.json                       # 自定义代理配置（可选）
    logs/
      app.log                        # 运行日志（5 MB 滚动，底部控制台实时同源显示）
      crash.log                      # 进程 panic 崩溃日志
    webview/                         # WebView2 本地缓存
```

---

## 本地开发与构建

### 本地运行

```bash
npm install
python scripts/gen_icon.py                         # 首次本地构建需生成 src-tauri/icons/icon.{png,ico}
npm run tauri dev                                  # 启动桌面应用（需 Rust 工具链）
```

### 前端与后端检查

```bash
npx tsc --noEmit                                                                       # 前端 TypeScript 类型检查
npm run build                                                                          # 前端生产构建（tsc && vite build）
npm test                                                                               # 前端 Vitest + fast-check 属性测试
cargo check --manifest-path src-tauri/Cargo.toml --all-targets                         # Rust 后端编译检查
cargo clippy --manifest-path src-tauri/Cargo.toml --lib -- -D warnings                 # 零警告静态门禁
cargo test --manifest-path src-tauri/Cargo.toml                                        # Rust 后端单元测试（440+ 含 proptest）
```

### CI 便携版产物

推送分支后，GitHub Actions（`.github/workflows/build.yml`）会自动执行：
- **Linux (`check-linux`)**：前端 `npm run build` + `npm test`（11 套 Vitest / fast-check 属性测试）+ 后端 `cargo check --all-targets`、`cargo clippy --lib -- -D warnings` 与 `cargo test`（440+ 单元测试，含 20 组 `proptest!` 属性测试）。
- **Windows (`build-windows`)**：打包无安装器便携版 `desss.exe`（`mimalloc` + `ring` TLS + `thin LTO`），自动下载并校验 `lighter-signer-windows-amd64.dll` `v1.0.12`（SHA256 + `scripts/test_lighter_dll.py` 冒烟测试），上传 Artifact **`DeSSS-windows-portable`**。

---

## 文档导航（共 7 份，与源码 1:1 同步）

| 文档 | 内容 |
|---|---|
| [README.md](./README.md) | 项目总览、功能矩阵、目录结构与构建说明 |
| [ARCHITECTURE.md](./ARCHITECTURE.md) | 系统四层架构图、端到端数据流、持久化与 32 个 IPC 契约 |
| [AGENTS.md](./AGENTS.md) | 面向 AI 与开发者的不可违背不变量、UI 规范与扩展配方 |
| [docs/FRONTEND.md](./docs/FRONTEND.md) | 前端设计哲学、5 页面交互、组件规范、性能优化与前端属性测试 |
| [docs/BACKEND.md](./docs/BACKEND.md) | Rust 后端模块分层、网络/锁/存储架构、安全与 CI 门禁 |
| [docs/STRATEGIES.md](./docs/STRATEGIES.md) | 两大策略数学公式、全量原始参数、Auto 锁标与内置敞口补平 |
| [docs/VENUES.md](./docs/VENUES.md) | 6 家永续 DEX 协议契约、全能力矩阵、防坑要点与新所接入配方 |
