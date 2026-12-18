<div align="center">
  <img src="./docs/assets/logo.svg" alt="DeUn" width="84" height="84" />
  <h3>DeUn</h3>
  <p>便携式桌面策略交易终端</p>
</div>

<br />

## 界面功能

深色低眩光默认主题（支持石纸浅色切换），固定 5 个页面经 `React.lazy` 按路由懒加载（主 JS gzip `77.19 kB`），切页自动保留草稿与视图状态：

- **账户**：多所凭证本地 AES-256-GCM 加密（Vault）、单行独立连接/断开与同主钱包去重权益统计。
- **策略**：策略类型选择页、双腿跨所价差均值回归（`spread`）与费率对冲轮换（`rotation`）编辑、24 小时标定 / 信号数据面板与一键「全部停止」。
- **交易**：实时持仓分组与一键平仓、部分减仓 IOC、原生止盈止损保护单、活动委托、策略回合与成交明细。
- **数据**：本地标的目录手动搜索、六所实时盘口（33ms 批量 `market://books`）与资金费率对比、锁定排序防跳行。
- **系统**：主题切换、全局本地代理（REST + WS 热生效）、目录状态与数据/日志目录快捷入口。

<br />

## 交易所

内置 6 家永续 DEX（Hyperliquid、Entropy `io`、Lighter、RH Lighter、Arcus、Ondo Perps），均支持实盘下单、原生止盈止损触发单、账户私有 WS 实时推送与杠杆调整；写路径、费率周期、限频与协议防坑详见 [`docs/VENUES.md`](./docs/VENUES.md)。

<br />

## 策略

内置双腿跨所**价差均值回归（`spread`）**与**费率对冲轮换（`rotation`）**双引擎（完整算法与参数见 [`docs/STRATEGIES.md`](./docs/STRATEGIES.md)）：

- **24h 标定与自动选标**：`spread` 支持手动标的与自动标的池（上限 200），按 24h 中位数中线、扣费 `p90` 净上下轨与 2h vs 24h 防中枢漂移闸门筛选，50/50 综合排序命中锁标直至平清解锁；自动恢复守卫绝不劫持无主单腿手动仓位或已被占用的标的。
- **深度执行与费率轮换**：`spread` 走 L1 快筛 → 持续确认 → 敞口异常守卫 → 多档深度乘法扣费 → 50% 对侧轨平仓；`rotation` 按标准化资金费率、强平走廊与滚动基差自动轮换，平仓路径禁止 `reduce_only` 反向回滚且 `CloseCompleted` 严格门控于 ≥ 98% 成交。
- **兜底闭环与安全底线**：跨步长尘仓全平、5 步粉尘兜底闭环、60s 滑动下单预算与 429/保证金冷却；手动平仓与异常补平均绝不自动停用策略。

<br />

## 技术架构

- **核心技术栈**：Tauri v2（Rust 后端 + React 18 / TypeScript / Tailwind CSS / Zustand 前端 + 内嵌 SQLite WAL）；TLS 统一使用纯 Rust `ring`，无 OpenSSL/外部 DLL 依赖。
- **安全、性能与形式化验证**：前端零直连外网（CSP `connect-src` 仅允许 `'self'`、`ipc:` 与 `http://ipc.localhost`）；全部写操作经 `execution/` 单一写路径（含 `src-tauri/src/execution/hedge.rs` TP/SL 与对冲护栏）与 `net::send_write`（绝不重试）；`OrderStore` 采用 `VecDeque` O(1) 终态淘汰（26.7× 提速），超时交 `reconcile/`（含 `reconcile::SyncWatermark` 按账户单调快照守卫）统一对账；静态红线由 `src-tauri/tests/gates.rs`（含 `p0_regression_static_gates_hold`）守门，核心状态机与并发不变量由 `src-tauri/tests/formal_invariants.rs` 提供有界穷举模型检验与 `#[cfg(kani)]` 符号证明钩子；全景链路见 [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md)。
- **便携单目录持久化**：所有数据仅读写可执行文件同级 `./data`，不写入 `%APPDATA%` 或 `~/.config`：

```text
DeUn/
  deun.exe
  data/
    deun.db      # SQLite WAL（基础 7 表 + v1 迁移 2 表）
    vault.key    # AES-256-GCM 主密钥（迁移需与 vault.enc 同拷）
    vault.enc    # 加密后的交易所凭证
    proxy.json   # 自定义本地代理配置（可选）
    logs/        # app.log（5 MB 滚动）与 crash.log
    webview/     # WebView2 本地缓存
```

`deun.db` 包含基础 7 张表（`settings`、`accounts`、`instruments`、`order_history`、`trade_fills`、`strategy_records`、`premium_minutes`）及 v1 迁移新增的 `rotation_state`、`rotation_cycles`。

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

推送任意分支或 PR 后，`.github/workflows/build.yml` 自动执行 Linux 全量检查与 Windows 便携包构建（同分支旧运行自动去重，`main` 分支不取消）。

<br />

## 文档索引

| 文档 | 说明 |
| --- | --- |
| [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) | 系统全景地图、三大核心链路、存储边界与扩展入口 |
| [`docs/VENUES.md`](./docs/VENUES.md) | 6 家永续 DEX 能力、签名协议、统一对账与接入清单 |
| [`docs/STRATEGIES.md`](./docs/STRATEGIES.md) | `spread` 与 `rotation` 策略引擎、风控守卫、兜底闭环与参数表 |
| [`docs/TECH_DEBT.md`](./docs/TECH_DEBT.md) | 已知技术债台账（定位、根因与退出标准） |
| [`docs/BASELINES.md`](./docs/BASELINES.md) | 实测性能/体积基线、验证命令与指令消融实验协议 |
| [`AGENTS.md`](./AGENTS.md) | 开发者与 AI Agent 工程入口（CI 门禁、文档同步与 4 条核心工作原则） |
