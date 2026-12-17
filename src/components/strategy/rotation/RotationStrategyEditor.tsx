import { useCallback, useEffect, useMemo, useState } from "react";
import { Button, ConfirmDialog, SelectDropdown, Switch } from "../../ui";
import { pushEscape } from "../../../lib/escapeStack";
import { displaySymbol } from "../../../lib/symbol";
import { DEFAULT_ROTATION_PARAMS } from "../../../lib/types";
import type {
  AccountView,
  MakerLegMode,
  RotationFormValues,
  RotationNumericParamKey,
  SaveOutcome,
  StrategyView,
  VenueSchema,
} from "../../../lib/types";
import { useStrategyUiStore } from "../../../store/useStrategyUiStore";
import {
  EDITOR_LABEL_CLS,
  EditorField,
  ReadonlyBadgeField,
} from "../shared/EditorPrimitives";

const SECTION_CARD_CLS =
  "rounded-ds-md border border-ds-line bg-ds-panel px-4 py-3.5 shadow-ds-card";

const MAKER_LEG_OPTIONS: { value: MakerLegMode; label: string }[] = [
  { value: "AutoLowFee", label: "自动低费腿" },
  { value: "LegA", label: "固定 A 腿 Maker" },
  { value: "LegB", label: "固定 B 腿 Maker" },
  { value: "None", label: "双腿吃单 IOC" },
];

type RotationStrategyEditorProps = {
  instance: StrategyView | null;
  onSaved: () => void;
  onCancel: () => void;
  registerBack?: (fn: (() => void) | null) => void;
  onAnalyze?: (v: StrategyView) => void;
  analyzing?: boolean;
  tradable: VenueSchema[];
  names: Record<string, string>;
  accounts: AccountView[];
  saveRotation: (form: RotationFormValues) => Promise<SaveOutcome>;
  saving: boolean;
};

export default function RotationStrategyEditor({
  instance,
  onSaved,
  onCancel,
  registerBack,
  onAnalyze,
  analyzing,
  tradable,
  names,
  accounts,
  saveRotation,
  saving,
}: RotationStrategyEditorProps) {
  const rotDraft = useStrategyUiStore((x) => x.rotationDraft);
  const initialSnap = useStrategyUiStore((x) => x.initialRotationSnap);
  const patchRot = useStrategyUiStore((x) => x.patchRotationDraft);
  const setRotParam = useStrategyUiStore((x) => x.setRotationParam);

  const [errors, setErrors] = useState<Record<string, string>>({});
  const [confirmDiscard, setConfirmDiscard] = useState<"back" | "analyze" | null>(null);

  const isDirty = useMemo(
    () => JSON.stringify(rotDraft) !== initialSnap,
    [rotDraft, initialSnap],
  );

  const tryBack = useCallback(() => {
    if (isDirty) setConfirmDiscard("back");
    else onCancel();
  }, [isDirty, onCancel]);

  useEffect(() => {
    registerBack?.(tryBack);
    return () => registerBack?.(null);
  }, [registerBack, tryBack]);

  useEffect(() => pushEscape(tryBack), [tryBack]);

  const exchangeOptions = useMemo(
    () => tradable.map((v) => ({ value: v.id, label: names[v.id] ?? v.name })),
    [tradable, names],
  );
  const accountsA = useMemo(
    () =>
      accounts
        .filter((a) => a.exchangeId === rotDraft.exA)
        .map((a) => ({ value: a.id, label: a.label })),
    [accounts, rotDraft.exA],
  );
  const accountsB = useMemo(
    () =>
      accounts
        .filter((a) => a.exchangeId === rotDraft.exB)
        .map((a) => ({ value: a.id, label: a.label })),
    [accounts, rotDraft.exB],
  );

  const handleSubmit = async () => {
    const res = await saveRotation({
      id: instance?.id ?? null,
      legA: { exchangeId: rotDraft.exA, accountId: rotDraft.accA, symbol: "" },
      legB: { exchangeId: rotDraft.exB, accountId: rotDraft.accB, symbol: "" },
      params: rotDraft.params,
      makerLegMode: rotDraft.makerLegMode,
      protectOrders: rotDraft.protectOrders,
      enabled: rotDraft.enabled,
      recordOnly: rotDraft.recordOnly,
    });
    if (!res) return;
    if (!res.ok) {
      setErrors(res.errors);
      return;
    }
    setErrors({});
    onSaved();
  };

  const p = (k: RotationNumericParamKey) => rotDraft.params[k] ?? "";
  const setP = (k: RotationNumericParamKey) => (v: string) => {
    setRotParam(k, v);
    if (errors[k]) {
      setErrors((prev) => {
        const next = { ...prev };
        delete next[k];
        return next;
      });
    }
  };

  const lockedBadge = instance?.activeSymbol
    ? `自动动态选标的 — 当前锁定：${displaySymbol(instance.activeSymbol)}`
    : "自动动态选标的";

  return (
    <div className="h-full flex flex-col min-h-0">
      <div className="shrink-0 flex items-center justify-between gap-3 pb-3 mb-3 border-b border-ds-line">
        <div className="flex items-center gap-2.5 min-w-0">
          <div className="text-base font-semibold text-ds-text-1">费率对冲轮换</div>
          <span className="text-xs px-2 py-0.5 rounded-ds-xs font-medium bg-ds-panel-2 text-ds-text-2 border border-ds-line-strong">
            自动模式
          </span>
        </div>
        <div className="flex items-center gap-2">
          {instance && onAnalyze && (
            <Button
              variant="secondary"
              size="md"
              loading={analyzing}
              onClick={() => {
                if (isDirty) setConfirmDiscard("analyze");
                else onAnalyze(instance);
              }}
            >
              信号数据
            </Button>
          )}
        </div>
      </div>

      <div className="flex-1 min-h-0 overflow-y-auto space-y-3 pr-0.5">
        {/* Top 3 cards: Leg A, Leg B, Position Params */}
        <div className="grid grid-cols-1 lg:grid-cols-3 gap-3">
          {/* Card 1: Leg A */}
          <div className={`${SECTION_CARD_CLS} space-y-2.5`}>
            <div className="text-[13px] font-semibold text-ds-text-1">A 腿通道</div>
            <div>
              <label className={EDITOR_LABEL_CLS}>交易所</label>
              <SelectDropdown
                options={exchangeOptions}
                value={rotDraft.exA}
                onChange={(v) => patchRot({ exA: v, accA: "" })}
                placeholder="选择交易所"
              />
              {errors.legA && <p className="text-xs text-ds-down mt-1">{errors.legA}</p>}
            </div>
            <div>
              <label className={EDITOR_LABEL_CLS}>账户</label>
              <SelectDropdown
                options={accountsA}
                value={rotDraft.accA}
                onChange={(v) => patchRot({ accA: v })}
                placeholder="选择账户"
              />
              {errors.accA && <p className="text-xs text-ds-down mt-1">{errors.accA}</p>}
            </div>
          </div>

          {/* Card 2: Leg B */}
          <div className={`${SECTION_CARD_CLS} space-y-2.5`}>
            <div className="text-[13px] font-semibold text-ds-text-1">B 腿通道</div>
            <div>
              <label className={EDITOR_LABEL_CLS}>交易所</label>
              <SelectDropdown
                options={exchangeOptions}
                value={rotDraft.exB}
                onChange={(v) => patchRot({ exB: v, accB: "" })}
                placeholder="选择交易所"
              />
              {errors.legB && <p className="text-xs text-ds-down mt-1">{errors.legB}</p>}
            </div>
            <div>
              <label className={EDITOR_LABEL_CLS}>账户</label>
              <SelectDropdown
                options={accountsB}
                value={rotDraft.accB}
                onChange={(v) => patchRot({ accB: v })}
                placeholder="选择账户"
              />
              {errors.accB && <p className="text-xs text-ds-down mt-1">{errors.accB}</p>}
            </div>
          </div>

          {/* Card 3: Position Params */}
          <div className={`${SECTION_CARD_CLS} space-y-2.5`}>
            <div className="text-[13px] font-semibold text-ds-text-1">仓位参数</div>
            <ReadonlyBadgeField label="选择标的" badge={lockedBadge} tone="info" />
            <div className="grid grid-cols-2 gap-2.5">
              <EditorField
                label="单腿保证金"
                unit="USD"
                hint="每腿投入保证金"
                value={p("marginPerLegUsd")}
                onChange={setP("marginPerLegUsd")}
                placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.marginPerLegUsd}`}
                error={errors.marginPerLegUsd}
              />
              <ReadonlyBadgeField
                label="两腿杠杆"
                hint="按开仓走廊自动测算"
                badge="自动安全杠杆"
                tone="info"
              />
            </div>
          </div>
        </div>

        {/* Strategy Params: Flat 5x4 Grid (20 cells, zero collapsible sections) */}
        <div className={`${SECTION_CARD_CLS} space-y-3`}>
          <div className="text-[13px] font-semibold text-ds-text-1">策略参数</div>
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-x-3 gap-y-3">
            {/* Row 1 */}
            <EditorField
              label="标的池上限"
              unit="个"
              hint="参与费率排序的共同标的数量上限"
              value={p("autoPoolSize")}
              onChange={setP("autoPoolSize")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.autoPoolSize}`}
              integerOnly
              error={errors.autoPoolSize}
            />
            <EditorField
              label="基差均值窗口"
              unit="小时"
              hint="计算开平仓基差中线的滚动窗口"
              value={p("basisWindowHours")}
              onChange={setP("basisWindowHours")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.basisWindowHours}`}
              error={errors.basisWindowHours}
            />
            <ReadonlyBadgeField
              label="安全防护"
              hint="单腿孤儿回滚 + 价格边界暂停"
              badge="安全防护内置"
              tone="info"
            />
            <div className="flex flex-col justify-between">
              <div>
                <label className="block text-xs font-medium text-ds-text-1">Maker 挂单腿</label>
                <p className="text-xs leading-snug text-ds-text-3 mt-0.5 mb-1">
                  优先以 Post-Only 挂单执行的一侧
                </p>
              </div>
              <SelectDropdown
                options={MAKER_LEG_OPTIONS}
                value={rotDraft.makerLegMode}
                onChange={(v) => patchRot({ makerLegMode: v as MakerLegMode })}
              />
            </div>

            {/* Row 2 */}
            <EditorField
              label="净年化门槛"
              unit="%"
              hint="扣减轮换手续费后的最低开仓年化"
              value={p("minAprPct")}
              onChange={setP("minAprPct")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.minAprPct}`}
              error={errors.minAprPct}
            />
            <EditorField
              label="轮换周期下限"
              unit="分钟"
              hint="常规费率退化或换仓的最短持仓"
              value={p("holdMinutes")}
              onChange={setP("holdMinutes")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.holdMinutes}`}
              error={errors.holdMinutes}
            />
            <EditorField
              label="轮换周期上限"
              unit="分钟"
              hint="到达上限后触发本轮平仓轮换"
              value={p("holdMinutesMax")}
              onChange={setP("holdMinutesMax")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.holdMinutesMax}`}
              error={errors.holdMinutesMax}
            />
            <EditorField
              label="轮换冷却"
              unit="秒"
              hint="平仓或修复结束后进入下轮扫描间隔"
              value={p("cooldownSeconds")}
              onChange={setP("cooldownSeconds")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.cooldownSeconds}`}
              error={errors.cooldownSeconds}
            />

            {/* Row 3 */}
            <EditorField
              label="开仓走廊下限"
              unit="%"
              hint="双腿强平距离下限，用于反推安全杠杆"
              value={p("minCorridorPct")}
              onChange={setP("minCorridorPct")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.minCorridorPct}`}
              error={errors.minCorridorPct}
            />
            <EditorField
              label="绝对平仓走廊"
              unit="%"
              hint="价格偏离锚点达到此幅度即紧急平仓"
              value={p("closeCorridorPct")}
              onChange={setP("closeCorridorPct")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.closeCorridorPct}`}
              error={errors.closeCorridorPct}
            />
            <EditorField
              label="走廊平仓比例"
              unit="比例"
              hint="实际强平走廊乘以此比例作为软平仓线"
              value={p("monitorCloseFraction")}
              onChange={setP("monitorCloseFraction")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.monitorCloseFraction}`}
              error={errors.monitorCloseFraction}
            />
            <EditorField
              label="防强平缓冲"
              unit="%"
              hint="保护止损单距强平价向内预留的缓冲"
              value={p("protectLiqBufferPct")}
              onChange={setP("protectLiqBufferPct")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.protectLiqBufferPct}`}
              error={errors.protectLiqBufferPct}
            />

            {/* Row 4 */}
            <EditorField
              label="深度成本上限"
              unit="bps"
              hint="双腿盘口来回冲击成本高于此值拦截"
              value={p("depthCostCapBps")}
              onChange={setP("depthCostCapBps")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.depthCostCapBps}`}
              error={errors.depthCostCapBps}
            />
            <EditorField
              label="开仓基差优势"
              unit="bps"
              hint="开仓需相对基差中线占优的最低点数"
              value={p("entryEdgeBps")}
              onChange={setP("entryEdgeBps")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.entryEdgeBps}`}
              error={errors.entryEdgeBps}
            />
            <EditorField
              label="平仓基差优势"
              unit="bps"
              hint="常规平仓需相对基差中线占优的点数"
              value={p("exitEdgeBps")}
              onChange={setP("exitEdgeBps")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.exitEdgeBps}`}
              error={errors.exitEdgeBps}
            />
            <EditorField
              label="择时超时"
              unit="分钟"
              hint="等待基差优势超过此时长后直接执行"
              value={p("timingTimeoutMin")}
              onChange={setP("timingTimeoutMin")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.timingTimeoutMin}`}
              error={errors.timingTimeoutMin}
            />

            {/* Row 5 */}
            <EditorField
              label="Maker 超时"
              unit="秒"
              hint="Post-Only 挂单等待超时后转吃单"
              value={p("makerTimeoutSec")}
              onChange={setP("makerTimeoutSec")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.makerTimeoutSec}`}
              error={errors.makerTimeoutSec}
            />
            <EditorField
              label="吃单滑点上限"
              unit="bps"
              hint="IOC 吃单允许的最大价格偏移上限"
              value={p("orderSlippageBps")}
              onChange={setP("orderSlippageBps")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.orderSlippageBps}`}
              error={errors.orderSlippageBps}
            />
            <EditorField
              label="浮盈止盈缓冲"
              unit="bps"
              hint="浮盈止盈额外覆盖的滑点与成本缓冲"
              value={p("tpBufferBps")}
              onChange={setP("tpBufferBps")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.tpBufferBps}`}
              error={errors.tpBufferBps}
            />
            <EditorField
              label="止盈最低净赚"
              unit="USD"
              hint="净浮盈达到此金额触发提前止盈，0 关闭"
              value={p("takeProfitMinUsd")}
              onChange={setP("takeProfitMinUsd")}
              placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.takeProfitMinUsd}`}
              error={errors.takeProfitMinUsd}
            />
          </div>
        </div>
      </div>

      {/* Footer toggles & save bar */}
      <div className="shrink-0 mt-3 pt-3 border-t border-ds-line flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-5">
          <div className="flex items-center gap-2">
            <Switch
              checked={rotDraft.protectOrders}
              onChange={(v) => patchRot({ protectOrders: v })}
              label="保护性 TP/SL 委托"
            />
            <span className="text-xs text-ds-text-2">保护性 TP/SL</span>
          </div>
          <div className="flex items-center gap-2">
            <Switch
              checked={rotDraft.recordOnly}
              onChange={(v) => patchRot({ recordOnly: v })}
              label="仅记录演练"
            />
            <span className="text-xs text-ds-text-2">仅记录演练</span>
          </div>
          <div className="flex items-center gap-2">
            <Switch
              checked={rotDraft.enabled}
              onChange={(v) => patchRot({ enabled: v })}
              label="保存后启用"
            />
            <span className="text-xs text-ds-text-2">启用策略</span>
          </div>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="secondary" onClick={tryBack}>
            取消
          </Button>
          <Button onClick={() => void handleSubmit()} loading={saving}>
            {instance ? "保存修改" : "创建策略"}
          </Button>
        </div>
      </div>

      <ConfirmDialog
        open={confirmDiscard !== null}
        title="放弃未保存的改动？"
        confirmText="放弃改动"
        message={
          confirmDiscard === "analyze"
            ? "当前策略参数有未保存的改动，进入信号数据将丢失这些修改。"
            : "当前策略参数有未保存的改动，返回列表将丢失这些修改。"
        }
        onCancel={() => setConfirmDiscard(null)}
        onConfirm={() => {
          const mode = confirmDiscard;
          setConfirmDiscard(null);
          if (mode === "analyze" && instance && onAnalyze) onAnalyze(instance);
          else onCancel();
        }}
      />
    </div>
  );
}
