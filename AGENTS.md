# DeUn Agent Guide (`AGENTS.md`)

精简工程入口：首次接手先读 `docs/ARCHITECTURE.md`；架构边界、单写路径、零生产 `.unwrap()`、零硬编码交易所/错误码、不自动停策略、前端 5 页/无多余 Drawer/表格左对齐/UI 纪律均已下沉为 `src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts` 的 CI 门禁（`.github/workflows/build.yml`）。技术债台账见 `docs/TECH_DEBT.md`，实测基线与消融协议见 `docs/BASELINES.md`。

## 构建与验证

- `npm run build` & `npm test`
- `cargo clippy --locked --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings`
- `cargo test --locked --manifest-path src-tauri/Cargo.toml`

## 核心工作原则（CI 无法完全静态覆盖的底线）

1. **写请求绝不重试**：下单、撤单、调杠杆经 `src-tauri/src/execution/mod.rs` 单次发送，超时或未知结果交 `src-tauri/src/reconcile/mod.rs` 对账，绝不猜成交或重发。
2. **`NaN` 安全底线**：REST 超时、5xx、断连或降级一律视为未知（`NaN`），绝不将持仓覆盖为 0、绝不解锁自动锁标、绝不盲目补平。
3. **实证优先与属性测试**：改生产逻辑前先写最小失败测试复现并记录基线；每个 Bug 与不变量必须沉淀为属性测试或强约束测试。
4. **文档同步**：结构/数据流改动同步 `docs/ARCHITECTURE.md`，策略/救援改动同步 `docs/STRATEGIES.md`，交易所改动同步 `docs/VENUES.md` 与 `README.md`。
