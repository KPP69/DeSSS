# DeSSS 前端设计与工程文档

> 对应分支 `test`（React 18 + TypeScript + Vite 6 + Tailwind CSS 3.4 + Zustand 5 + Vitest / fast-check）。  
> 设计哲学融合现代极简桌面终端美学（借鉴 `shadcn/ui`、`Radix`、`Tailwind`、`Emil Kowalski`、`Impeccable` 等高信噪比克制设计原则）：**零视觉噪音、高信息密度、精确对齐、可预测交互**。

---

## 一、核心设计铁律（不可违背）

1. **5 页面单栏结构，零抽屉**：全站仅保留 **账户 / 数据 / 交易 / 策略 / 系统** 5 个页面；无独立风控页，无右侧 `Drawer` 抽屉。
   - **账户新增/编辑**：居中 `Modal`，非密码草稿持久化于 `useAccountUiStore`（密码/私钥字段严格保存在组件局部 state，关闭或切页即清空）。
   - **策略新建/编辑**：页内双栏视图 `StrategyEditor`，草稿持久化于 `useStrategyUiStore`，切页返回零丢失。
   - **系统页**：无顶部工具栏。
2. **表格全站 100% 左对齐（编译期强制）**：
   - `DataTable` 已彻底删除 `aligns` 参数——所有表头 `<th>` 与单元格 `<td>` 强制 `text-left`，遵循“去掉线框但保留表格左缘对齐”的原理，彻底消灭“左右混排撞字”与“列间大黑洞”。
   - 表格统一单密度：`36px` 行高（`h-9`）、`px-2.5 py-2` 内边距、`13px` 正文；纯数字值使用 `.num`（`tabular-nums` 等宽数字），绝不把 `.num` 误套到中文文本。
   - 不做表头鼠标拖拽调列宽，靠合理列宽比例与 `truncate` + `Tooltip` 保证默认 `1280×800`（内容区净宽 `1008px`）下零溢出、零叠行。
3. **成对数值防跳动（`<SplitPair>`）**：
   - 全站所有 `A / B` 组合数值（数据页 `买/卖`、持仓页 `开仓价 / 标记价`、`盈亏`、`保护`）统一使用 `src/components/ui/SplitPair.tsx`：左对齐固定左槽宽 `minmax(4.75rem, max-content)` + 居中 `/` + 右值，小数位变化时 `/` 绝不左右跳动。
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
| 背景 / 面板 / 次级面板 | `#0F1216` / `#161A20` / `#1D222B` | 极低对比层级，长时间盯盘不刺眼 |
| 涨 / 多 / 盈利 (`--ds-up`) | `#3FB68B` | 买一价、多头徽章、正盈亏 |
| 跌 / 空 / 亏损 (`--ds-down`) | `#E06C6C` | 卖一价、空头徽章、负盈亏、错误 |
| 边框 / 强调线 | `--ds-line` / `--ds-line-strong` | 仅保留横线分隔，无竖线噪点 |
| 间距节奏 | `mb-4`（区段） / `gap-3`（统计卡） / `gap-4`（双栏表单与卡片） | 全站统一 |

---

## 三、页面职责与关键交互

| 页面 | 路径 | 核心交互与不变量 |
|---|---|---|
| **账户** | `src/pages/AccountPage.tsx` | 工具栏：`添加账户` → `刷新`。共享 `walletKey` 账户聚合权益置换不变（合并非空 `availableUsd`）；无 `walletKey` 按 `account.id` 隔离防碰撞。 |
| **数据** | `src/pages/DataPage.tsx` | 工具栏：`刷新` → `重置`。手动提交搜索（`Input` + `搜索` + `交易所`）；搜索/点表头时锁定排序，实时跳价绝不重排（冷启动全空价首帧到达后自动重锁一次）；WS 空帧不覆盖已缓存盘口（价格永不闪 `—`）；价格格用 `React.memo` 细粒度订阅。 |
| **交易** | `src/pages/TradingPage.tsx` | 4 子标签：**持仓 / 委托 / 策略记录 / 成交**；顶部 3 张统计卡（今日成交额、今日已实现盈亏、今日手续费）。持仓为**单表按策略分组**：双腿策略组右侧放一键「策略平仓」，手动组点击「保护」直接打开极简真「市价/限价」止盈止损弹窗、行内紧贴展开标题为 `保护`；手动平仓默认 `20 bps` IOC。 |
| **策略** | `src/pages/StrategyPage.tsx` | 工具栏：`新建策略` → `刷新`，右：`全部停止`。双卡选类型 → 页内双栏 `StrategyEditor`（主区极简常用参数 + 可折叠「高级参数」覆盖原文档全部参数）。 |
| **系统** | `src/pages/SystemPage.tsx` | 无工具栏；代理配置、便携目录信息（与侧边栏共享 `useAppStore` 单例 `appInfo`）、主题切换与日志控制台。 |

---

## 四、性能架构与属性测试

- **渲染与状态优化**：
  - `DataPage` 价格格下沉 `React.memo`（仅重绘变价行）；
  - `DataTable` `rows` 路径先切片再映射 + `computeFixedWindow` O(1) 虚拟窗口；
  - `ConsoleDrawer` 关闭即 `return null` 退订 `app://log`；
  - `useTradingData` 收到 `order://update` 原地 upsert 状态，仅在成交状态转移时 500ms 防抖刷新成交与策略记录；
  - `src/lib/format.ts` 缓存模块级 `Intl.NumberFormat`，`fmtClock` 整数补零零分配，且保证 `fmtUsd(-0.001) === "$0.00"`。
- **前端属性测试（Vitest + `fast-check`，CI `npm test` 自动执行）**：
  1. `src/lib/__tests__/format.prop.test.ts`（`NaN`/`Infinity`/`-0`/`-$0.00`/超大超小数）
  2. `src/lib/__tests__/virtualWindow.prop.test.ts`（虚拟窗口高度守恒）
  3. `src/pages/__tests__/dataSortLock.prop.test.ts`（实时行情锁序不变性）
  4. `src/pages/__tests__/walletDedup.prop.test.ts`（钱包去重置换不变性）
  5. `src/hooks/__tests__/tradingHelpers.prop.test.ts`（止盈止损不等式与 20 bps 平仓保护价）
  6. `src/hooks/__tests__/useMarketSearch.prop.test.ts`（并发乱序搜索 `requestId` 竞态）
