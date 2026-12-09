# DeSSS 前端设计与工程文档

> 对应当前源码实现（React 18 + TypeScript + Vite 6 + Tailwind CSS 3.4 + Zustand 5 + Vitest / fast-check）。  
> 设计哲学融合现代极简桌面终端美学（借鉴 `shadcn/ui`、`Radix`、`Tailwind`、`Emil Kowalski`、`Impeccable` 等高信噪比克制设计原则）：**零视觉噪音、高信息密度、精确对齐、可预测交互**。

---

## 一、核心设计铁律（不可违背）

1. **5 页面单栏结构，零抽屉**：全站仅保留 **账户 / 策略 / 交易 / 数据 / 系统** 5 个页面；无独立风控页，无右侧 `Drawer` 抽屉。
   - **账户新增/编辑**：居中 `Modal`，非密码草稿持久化于 `useAccountUiStore`（密码/私钥字段严格保存在组件局部 state，关闭或切页即清空）。
   - **策略新建/编辑**：页内双栏视图，由极薄路由 `StrategyEditor` 按类型分发至完全独立的 `spread/SpreadStrategyEditor.tsx` 与 `instant/InstantStrategyEditor.tsx`（纯 UI 原语在 `shared/EditorPrimitives.tsx`），草稿持久化于 `useStrategyUiStore`，切页返回零丢失。
   - **系统页**：无顶部工具栏。
2. **表格全站 100% 左对齐（编译期强制）**：
   - `DataTable` 已彻底删除 `aligns` 参数——所有表头 `<th>` 与单元格 `<td>` 强制 `text-left`，遵循“去掉线框但保留表格左缘对齐”的原理，彻底消灭“左右混排撞字”与“列间大黑洞”。
   - 表格统一单密度：`36px` 行高（`h-9`）、`px-2.5 py-2` 内边距、`13px` 正文；纯数字值使用 `.num`（`tabular-nums` 等宽数字），绝不把 `.num` 误套到中文文本。
   - 不做表头鼠标拖拽调列宽，靠合理列宽比例与 `truncate` + `Tooltip` 保证默认 `1280×800`（内容区净宽 `1040px`）下零溢出、零叠行。
3. **成对数值防跳动（`<SplitPair>`）**：
   - 全站所有成对组合数值（数据页 `买/卖` 与 `资金费/年化`、持仓页 `开仓价 → 标记价`（传入 `separator="→"` 区分汇总行）、`盈亏`、`保护`）统一使用 `src/components/ui/SplitPair.tsx`：紧凑 `inline-flex items-baseline gap-1 num whitespace-nowrap` 排版，默认 `/` 分隔，消除短数字右侧大空隙。
4. **控件高度与视觉统一**：
   - **顶部工具栏所有控件一律 `h-8`（`32px`、`text-[13px]`）**：`Button (md)`、`RefreshButton`（默认 `size="md"`，无 hover 悬浮提示）、`SegmentedControl`、`Input`、`SelectDropdown`。
   - **表格行内操作按钮一律 `size="sm"`（`h-7 px-2.5 text-xs`，`28px`）**。
   - 下拉框 `SelectDropdown` / `MultiSelectDropdown` 使用 `flex items-center justify-between gap-2` + `truncate` + `shrink-0` 箭头，严禁 `float-right`。
   - 堆叠 `Modal` / `ConfirmDialog` 通过模块级栈按 LIFO 处理 `Escape`，仅在最后一个弹窗关闭时恢复 `body.overflow`。
5. **零废话文案与零假开关**：
   - 禁止在表格底部或弹窗内堆叠大段灰色解释说明；默认值与输入提示一律放进输入框 `placeholder`（点入输入即消失，无需删除）。
   - 严禁出现前端已画开关但后端未真实接通的假按钮（例如止盈止损的「市价 / 限价」已真实透传 `triggerIsMarket` 至全部 6 家交易所）。
   - 严禁 `toast.success`（成功状态由页面数据实时刷新体现），仅在失败/告警时使用错误提示。
   - 业务页面禁止出现裸 `<button>` / `<input>`，统一使用 `src/components/ui/` 原语。

---

## 二、视觉 Token 与主题体系

定义于 `src/styles/tokens.css` 与 `tailwind.config.js`，**暗色主题为默认**，暖色主题可选：

| 语义 | 暗色默认 Token | 用途 |
|---|---|---|
| 背景 / 面板 / 次级面板 | `#0B0E11` / `#11161B` / `#181F26` | Obsidian Graphite 中性冷炭灰层级，去青偏置 |
| 主色 / 涨 / 跌 / 信息 | `#2EC4B6` / `#22C58B` / `#EF5B6C` / `#5EA8F7` | 四语义色相彻底分离，全色全线 WCAG AA ≥ 4.7:1 |
| 边框 / 强调线 | `--ds-line` / `--ds-line-strong` | 仅保留横线分隔，无竖线噪点 |
| 间距节奏 | `mb-4`（区段） / `gap-3`（统计卡） / `gap-4`（双栏表单与卡片） | 全站统一 |

---

## 三、页面职责与关键交互

- 策略列表（`StrategyList.tsx`）提供独立「状态」列，使用 4 态语义 `Badge`（**已停用** / **运行中** / **持仓中** / **异常**）展示运行状态：预热未满 30m 时「运行中」副文本显示 `预热 X/30m`，异常时展示极短原因，绝不重复胶囊词。

| 页面 | 路径 | 核心交互与不变量 |
|---|---|---|
| **账户** | `src/pages/AccountPage.tsx` | 工具栏：`添加账户` → `刷新`。共享 `walletKey` 账户聚合权益置换不变（合并非空 `availableUsd`）；无 `walletKey` 按 `account.id` 隔离防碰撞。 |
| **策略** | `src/pages/StrategyPage.tsx` | 顶栏左侧排列 `新建策略` / `刷新`，右侧独立放置危险操作 `全部停止`。双卡选类型 → 独立编辑页（`SpreadStrategyEditor` / `InstantStrategyEditor`，全量参数直展无折叠区，两行简明标注 + 默认值统一放 `placeholder`，账户迷你信息条与全站表格 100% 左对齐）。 |
| **交易** | `src/pages/TradingPage.tsx` | 4 子标签：**持仓 / 委托 / 策略记录 / 成交**；顶部 3 张统计卡（今日成交额、今日已实现盈亏、今日手续费）。持仓为**单表按策略分组**：双腿策略组放一键「策略平仓」（不自动停用策略），手动组展开标题为 `保护单`（含真「市价/限价」止盈止损弹窗）；手动平仓默认 `20 bps` IOC，盘口新鲜度 `10s` 与后端一致。 |
| **数据** | `src/pages/DataPage.tsx` | 工具栏：`刷新` → `重置`。手动提交搜索（`Input` + `搜索` + `交易所`）；搜索/点表头时锁定排序，实时跳价绝不重排（冷启动全空价首帧到达后自动重锁一次）；WS 空帧不覆盖已缓存盘口（价格永不闪 `—`）；价格格用 `React.memo` 细粒度订阅。 |
| **系统** | `src/pages/SystemPage.tsx` | 无工具栏；代理配置、便携目录信息（与侧边栏共享 `useAppStore` 单例 `appInfo`）、主题切换与日志控制台。 |

---

## 四、性能架构与属性测试

- **渲染与状态优化**：
  - `DataPage` 价格格下沉 `React.memo`（仅重绘变价行）；
  - `DataTable` `rows` 路径先切片再映射 + `computeFixedWindow` O(1) 虚拟窗口；
  - `ConsoleDrawer` 关闭即 `return null` 退订 `app://log`；
  - `useTradingData` 收到 `order://update` 原地 upsert 状态，仅在成交状态转移时 500ms 防抖刷新成交与策略记录；
  - `src/lib/format.ts` 缓存模块级 `Intl.NumberFormat`，`fmtClock` 整数补零零分配，且保证 `fmtUsd(-0.001) === "$0.00"`。
- **前端属性测试（Vitest + `fast-check`，共 12 套，CI `npm test` 自动执行）**：
  1. `src/lib/__tests__/format.prop.test.ts`（`NaN`/`Infinity`/`-0`/`-$0.00`/超大超小数）
  2. `src/lib/__tests__/virtualWindow.prop.test.ts`（虚拟窗口高度守恒）
  3. `src/pages/__tests__/dataSortLock.prop.test.ts`（实时行情锁序不变性）
  4. `src/pages/__tests__/walletDedup.prop.test.ts`（钱包去重置换不变性）
  5. `src/hooks/__tests__/tradingHelpers.prop.test.ts`（止盈止损不等式与 20 bps 平仓保护价）
  6. `src/hooks/__tests__/useMarketSearch.prop.test.ts`（`streamSignature` 排序去重不变性）
  7. `src/store/__tests__/orderQueue.prop.test.ts`（`order://update` 双键合并防幽灵单 + 队列有界 + `sawFill` 保全）
  8. `src/components/ui/__tests__/floatingPosition.prop.test.ts`、`src/lib/__tests__/{escapeStack,strategyForm,v5_ui,v7_ui}.prop.test.ts`（含 `mergeLiveUpdate`/`mergeBookUpdate` 单调时间戳保护、删户清实时态与双策略边界独立校验；页面流 `owner` 隔离由后端 `v7_props::p7_16` 实测）

---

## 五、前端设计系统与交互原语规范（已全量落地）

> **当前状态**：Phase 1–4 已全量落地至 `src/` 并通过静态与属性测试复核（0 Unicode 图标、0 `z-[9999]`/`z-40`/`shadow-2xl`、0 业务页裸 `<button>`/`<input>`、0 卡片嵌套），并由 CI 执行 `npm run build` 与 `npm test`（全部 11 套 `fast-check` 属性测试）。

### 5.1 设计定位与硬性禁令（Operate 高密度桌面终端）
- **零新增重型依赖**：吸收 `shadcn/ui`、`Radix UI`、`Tailwind CSS`、`Lucide` 思想，保持 `package.json` 零新增第三方 UI/动效/图标运行时依赖。
- **严格零卡片套卡片（Zero Card-in-Card）**：已带边框/底色的容器内严禁再嵌圆角边框或虚线 `EmptyState` 盒，统一使用 1px 横向分割线、凹陷底色带（`bg-ds-bg-2`）或留白分组（`DataTable` 空态、`PositionsSection` 展开保护单子表、`StrategyPage` 选型页、`AccountModal` 只读信息区、`SystemPage` 内嵌 `PageState` 均已去嵌套）。
- **禁止侧边单边色条与营销化居中卡**：`Sidebar` 采用左侧 `2px` `bg-ds-accent` 竖条 + 背景浅染 + 前置 `16px` 图标；`StatCard` 统一为左对齐紧凑指标卡（盈利/亏损带左侧 2px 语义边线）。
- **零 Unicode 图标与严禁 `.num` 误用**：全仓禁止用 `▾`/`▴`/`×`/`↑`/`↓` 等 Unicode 符号充当 UI 图标；`.num` 严格仅包裹数值/路径/地址，禁止套在中文标签上。

### 5.2 Token 体系与浏览器原生表面（`tokens.css` / `tailwind.config.js` / `index.css`）
- **双主题 WCAG AA 锁定**：保留 Dark 默认 / Warm 暖纸双主题（全部文本对比度 ≥ 4.5:1，控件边框 ≥ 3.0:1）。
- **结构性 Token**：
  - **锐利圆角**：`--ds-radius-xs: 4px` / `sm: 6px` / `md: 8px` / `pill: 9999px`（对应 `rounded-ds-{xs,sm,md,pill}`）。
  - **投影与动效**：`--ds-shadow-{card,popover,modal}`（Warm 主题配低饱和暖投影）；快速动效 `--ds-dur-press: 100ms` / `fast: 140ms` / `normal: 180ms` + `cubic-bezier(0.16, 1, 0.3, 1)`（`duration-ds-*` / `ease-ds-out`）。
  - **统一 `z-index` 层级阶梯**：`sticky (10) < drawer (30) < modal (40) < popover (50) < toast (60) < tooltip (70)`（`z-ds-*`），确保 Modal 始终浮于 `ConsoleDrawer` 之上、Modal 内下拉菜单浮于 Modal 之上、`Tooltip` 永远位于最顶层。
- **浏览器原生表面与无障碍**：`src/index.css` 完整配置 `color-scheme`、`caret-color`、`::selection`、标准 `scrollbar-color` + WebKit 悬停态、统一 `.ds-focus-ring`、`@media (prefers-reduced-motion: reduce)` 与 `@media (prefers-contrast: more)`。

### 5.3 布局规格与自托管核心原语
- **AppShell 紧凑骨架**：`Sidebar` `w-40`（`160px`，支持折叠至 `w-14` `56px` 并持久化于 `localStorage`），合并为单行 `52px`（`min-h-[52px]`）顶栏，`ConsoleDrawer` 内嵌于右侧栏底部且支持拖拽调高（`160–520px`）；`DataPage` 资金费/年化列已接入 `<SplitPair>`。
- **自托管核心原语（`src/components/ui/`）**：
  1. `Icon.tsx`：统一 `1.5px` 线宽几何 SVG 图标集（`chevron-down` / `chevron-up` / `close` / `refresh` / `arrow-up` / `arrow-down` / `check` / `terminal` / `wallet` / `layers` / `activity` / `database` / `settings` / `alert-circle` / `info` / `plus`）。
  2. `useFloatingPosition.ts`：统一 `createPortal` + 底部/顶部视口碰撞翻转（Flip & Clamp）与 `transform-origin` 锚定，供 `Tooltip`、`SelectDropdown`、`MultiSelectDropdown` 复用。
  3. `Modal.tsx`：`createPortal` + `Tab`/`Shift+Tab` 键盘焦点陷阱（Focus Trap）+ LIFO 栈关闭恢复原焦点。
  4. `Skeleton.tsx`：提供 `Skeleton` / `TableSkeleton` 用于页面/表格/面板首次加载占位（按钮提交态保留内联 `Spinner`）。
  5. **7 态交互控件矩阵**：`Button`/`SegmentedControl` 具备 100ms `:active scale(0.97/0.98)` 按压反馈；`Input` 显式 `text-[13px]` + `aria-invalid`/`aria-describedby`；下拉框具备 `error` 态与 `bg-ds-bg-disabled` 禁用态；`Switch (sm)` 滑块轨道精确对齐且使用禁用 Token。
