# DeUn Agent Guide (`AGENTS.md`)

精简工程入口：首次接手先读 `docs/ARCHITECTURE.md`；架构边界、单写路径、零生产 `.unwrap()`、零硬编码交易所/错误码、不自动停策略、前端 5 页/无多余 Drawer/通用编辑模板/表格左对齐/UI 纪律均已下沉为 `src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts` 的 CI 门禁（`.github/workflows/build.yml`）。

## 构建与验证（提交前必须全绿、零错误零警告）

- `npm run build`
- `npm test`
- `cargo clippy --locked --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings`
- `cargo test --locked --manifest-path src-tauri/Cargo.toml`

## 核心工作原则与新策略开发铁律

1. **单一写路径、绝不重试**：下单、成对保护单批单（`place_tpsl_pair`）、撤单、调杠杆全部经 `src-tauri/src/execution/mod.rs` 单次发送，超时或未知结果交 `src-tauri/src/reconcile/mod.rs` 对账，绝不猜成交或重发，策略模块严禁直调适配器写方法。
2. **零生产 panic 与 `NaN` 安全底线**：策略与后端生产代码严禁 `.unwrap()` / `.expect()` / `panic!()`；REST 超时、5xx、断连或降级一律视为未知（`NaN`），绝不将持仓覆盖为 0、绝不解锁自动锁标、绝不盲目补平。
3. **复用通用编辑模板**：新策略前端编辑页必须复用 `src/components/strategy/shared/StrategyEditorShell.tsx` 与 4 列锁死 `ParamRow`（无折叠手风琴、无原生 `<button>`/`<input>`、无微调箭头、无 `ds-focus-ring`、无全局熔断横幅、大白话中文文案）。
4. **实证优先与隐式不变量测试**：改生产逻辑前先写最小失败测试复现并记录基线；每个 Bug、边界与策略不变量必须沉淀为 Rust `proptest` 或前端 `fast-check` 属性测试。
5. **文档同步**：结构/数据流改动同步 `docs/ARCHITECTURE.md`，策略/救援改动同步 `docs/STRATEGIES.md`，交易所改动同步 `docs/VENUES.md` 与 `README.md`。
