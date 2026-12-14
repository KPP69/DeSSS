# DeSSS Agent Guide (`AGENTS.md`)

面向 AI Agent 与开发者的**精简工程入口**（首次接手先看 `docs/ARCHITECTURE.md` 掌握模块地图与数据流；可静态检查的约束已全部下沉至 `src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts` 的 CI 门禁）。

## 构建与测试（CI 门禁：`.github/workflows/build.yml`）

- `python scripts/gen_icon.py`（首次本地构建生成图标）
- `npm run build` 与 `npm test`
- `cargo clippy --locked --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings`
- `cargo test --locked --manifest-path src-tauri/Cargo.toml`

## 文档同步规则（由 `src-tauri/tests/gates.rs` 门禁守护）

- 顶层目录、核心数据流、IPC 或 SQLite 表结构变更 → 同步 `docs/ARCHITECTURE.md`
- 策略逻辑、标定/漂移算法、信号/深度、参数或救援闭环变更 → 同步 `docs/STRATEGIES.md`
- 增删交易所、修改签名/认证、费率、下单预算、限频或能力声明 → 同步 `docs/VENUES.md` 与 `README.md`
- 所有仓库文档保持简洁、免横向滚动（表格 ≤ 4 列，代码块每行 ≤ 78 显示列宽，由 CI 门禁守护）

## 5 条核心工程红线（修改 `strategy/` 或 `venues/` 前先读对应 `docs/`）

1. **写请求绝不重试**：下单、撤单、调杠杆写请求统一走 `src-tauri/src/net/mod.rs` 的 `send_write` 并经 `src-tauri/src/execution/mod.rs` 单一写路径；超时或未知结果交 `src-tauri/src/reconcile/mod.rs` 对账，绝不猜成交或重发。
2. **`NaN` 安全底线**：REST 超时、5xx、断连或降级一律视为未知（`NaN`），绝不将持仓覆盖为 0、绝不解锁自动锁标、绝不盲目补平。
3. **绝不自动停策略**：异常敞口补平与手动平仓均绝不自动停用策略；5 步粉尘闭环第 5 步 `bump_and_flatten_leg` 失败必须显性置 `status_phase = "paused"` 并写入 `last_error`。
4. **能力驱动**：交易所差异一律通过 `Venue` trait（`order_rate_limit_per_min` / `mux_endpoint`）与 `VenueCapabilities` / `VenueSchema` 表达，业务层零硬编码 `exchange_id`。
5. **前端极简纪律**：固定 5 个业务页；禁止右侧 `Drawer`、禁止 `toast.success`、禁止卡片套卡片、禁止未打通后端的伪开关；全站 `DataTable` 100% 左对齐、成对数值用 `<SplitPair>`、数值格式化收口至 `src/lib/format.ts`；业务术语统一用「标的」。
