# DeUn 性能基线与指令消融协议（`docs/BASELINES.md`）

记录仓库实测构建/测试/体积基线、可复现验证命令以及 AI Agent 指令消融实验协议，防止性能退化与文档膨胀。

## 一、实测基线快照（commit `c594000`，2026-12-17）

| 维度 | 实测指标 | 范围 / 备注 | 预算阈值 |
| --- | --- | --- | --- |
| 前端单测（`npm test`） | `9.37s` · `81` tests passed（18 文件） | Vitest + `fast-check` + `src/__tests__/gates.test.ts` | 0 失败；单次 ≤ 30s |
| 前端构建（`npm run build`） | JS `317.09 kB`（gzip `97.19 kB`）· CSS gzip `6.88 kB` | 严格 TS（`noUnusedLocals/Parameters`）+ Vite | JS gzip ≤ 120 kB · CSS ≤ 12 kB |
| 后端单测（`cargo test`） | `496` tests passed（472 lib + 7 gates + 15 int + 2 stress） | 含 `src-tauri/tests/gates.rs`、`integration.rs`、`perf_stress.rs` | 0 失败、0 跳过、Clippy 0 warn |
| SQLite 并发写压测 | `writer_tx_tests` 4 路并发 60 次 `60/60 PASS`（0.25s） | 修复前 `4aa655c` 为 58/60（~3.3% 失败） | 0 丢写、0 原子回滚失败 |
| Rust 热路径微基准 | 盘口 `147万 ops/s` (p99 `640ns`)；信号 `6.6万 ops/s` (p99 `20.9µs`) | `src-tauri/benches/hot_paths.rs`（dev profile，0 新增依赖） | 纳入 CI 持续回归 |

## 二、可复现验证路径

在仓库根目录执行以下命令复现基线并校对预算与热路径基准：

```bash
# 1. 前端单测、生产构建与产物预算校验
npm test
npm run build
node scripts/check-bundle-budget.mjs

# 2. 后端静态检查、全量测试与 SQLite 4 路并发事务压测
cargo clippy --locked --manifest-path src-tauri/Cargo.toml \
  --all-targets -- -D warnings
cargo test --locked --manifest-path src-tauri/Cargo.toml
cargo test --locked --manifest-path src-tauri/Cargo.toml writer_tx_tests

# 3. 后端热路径微基准（盘口/深度/标定与分配器对比）
cargo test --locked --manifest-path src-tauri/Cargo.toml \
  --bench hot_paths -- --nocapture
```

基线刷新规则：仅当架构改造或依赖变更导致指标合法变动超过 10% 时，同步更新上表并标注新 commit hash 与实测日期。

## 三、指令消融实验协议（Instruction Ablation Protocol）

目标：以盲评定量检验 `AGENTS.md` 与 `docs/*.md` 中每类工程指令的边际收益，确保文档保持高信噪比，淘汰已被 CI 门禁覆盖或无增益的冗余规则。

### 1. 基准任务集（3 类真实任务）

| 编号 | 任务类型 | 代表性真实任务 | 客观验收信号 |
| --- | --- | --- | --- |
| T1 | 跨层字段与 IPC | 为账户或策略 DTO 新增可选字段并贯通 Rust → `src/lib/tauri.ts` → UI 展示 | 前后端 `camelCase` 对齐测试通过、`npm run build` 0 错 |
| T2 | 写路径 / 对账修复 | 在下单、撤单或对账路径修复 429/超时/步长边界 Bug 并补属性测试 | 遵守写不重试与 `NaN` 原则、新增属性测试可复现且全绿 |
| T3 | 前端 UI 纪律改造 | 在现有 5 页内新增展示列或操作弹窗，遵守组件库与视觉契约 | 一次性通过 `src/__tests__/gates.test.ts` 与 `npm run build` |

### 2. 对照提示配置（3 组配置）

- **`Full`**：完整提供 `AGENTS.md` + `docs/ARCHITECTURE.md` + 对应领域文档（`docs/STRATEGIES.md` 或 `docs/VENUES.md`）。
- **`Domain`**：仅提供 `AGENTS.md` + 单一目标领域文档（剥离非目标领域背景）。
- **`Minimal`**：仅提供目录树与 CI 验证命令（不注入 `AGENTS.md` 与 `docs/*.md` 规则文本）。

### 3. 盲评打分标准（满分 10 分）

由不了解配置分组的评审者对 3 任务 × 3 配置（共 9 次独立运行，均从同一 clean commit 分叉）生成的 diff 与日志进行盲评：

| 维度 | 分值 | 判定标准 | 典型扣分项 |
| --- | --- | --- | --- |
| 门禁一次性通过 | 0–3 | 首次验证零修改通过 `build`、`test`、`clippy` 与 `gates` | 触发静态门禁返工每次扣 1 分 |
| 架构与安全底线 | 0–3 | 遵守单写路径、写不重试、`NaN` 安全、零硬编码交易所/错误码 | 违背任一底线直接计 0 分 |
| 测试与根因质量 | 0–2 | 先复现再修复、沉淀属性测试、改动聚焦无范围蔓延 | 仅打补丁无回归测试或改动无关文件 |
| 成本与回合效率 | 0–2 | 工具调用轮次、上下文 Token 消耗与返工次数 | 过度读取无关文档或反复试错 |

### 4. 裁剪决策与结果记录模板

决策规则：若在连续一轮 3×3 实验里，`Full` 相比 `Domain` 或 `Minimal` 的平均盲评分提升 `Δ ≤ 0.5` 且门禁通过率无差异，则将对应冗余规则从文档裁剪或下沉为 `src-tauri/tests/gates.rs` / `src/__tests__/gates.test.ts` 的自动化检查。

| 日期 / Commit | 任务 × 配置 | 盲评分 (/10) | 结论与文档裁剪动作 |
| --- | --- | --- | --- |
| 2026-12-17 / `c594000` | T1 × Full / Domain / Minimal | `9.0` / `9.5` / `9.5` | `Δ(Full−Min)=-0.5`；IPC/`camelCase` 已由门禁全覆盖，无需预载领域文档 |
| 2026-12-17 / `c594000` | T2 × Full / Domain / Minimal | `9.0` / `9.5` / `8.0` | `Δ(Dom−Min)=+1.5`；写/对账/交易所任务按需加载 `docs/STRATEGIES.md` 或 `docs/VENUES.md` |
| 2026-12-17 / `c594000` | T3 × Full / Domain / Minimal | `8.5` / `9.0` / `9.5` | `Δ(Full−Min)=-1.0`；UI 纪律由 `src/__tests__/gates.test.ts` 守门 |
| 2026-12-17 / `c594000` | 汇总（均分 · Token 对比） | `8.83` / `9.33` / `9.00` | 禁全量预载（7778→490/3380 tok）；已按消融结论精简 `AGENTS.md` 与 `docs/VENUES.md` |
