import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Button, ConfirmDialog, SelectDropdown, Switch } from "../../ui";
import { pushEscape } from "../../../lib/escapeStack";
import { fmtUsd } from "../../../lib/format";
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
import { useLiveStore } from "../../../store/useLiveStore";
import { useStrategyUiStore } from "../../../store/useStrategyUiStore";
import {
  EDITOR_LABEL_CLS,
  EditorField,
  ReadonlyBadgeField,
} from "../shared/EditorPrimitives";

const SECTION_CARD_CLS = "rounded-ds-md border border-ds-line bg-ds-bg-2/40 p-3.5";
const PARAM_ROW_CLS = "grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4";

const MAKER_LEG_OPTIONS: { value: MakerLegMode; label: string }[] = [
  { value: "AutoLowFee", label: "自动低费腿" },
  { value: "LegA", label: "固定 A 腿 Maker" },
  { value: "LegB", label: "固定 B 腿 Maker" },
  { value: "None", label: "双腿吃单 IOC" },
];

type RotationStrategyEditorProps = {
  instance: StrategyView | null;
  instances?: StrategyView[];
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
  instances = [],
  onSaved,
  onCancel,
  registerBack,
  onAnalyze,
  analyzing = false,
  tradable,
  names,
  accounts,
  saveRotation,
  saving,
}: RotationStrategyEditorProps) {
  const live = useLiveStore((s) => s.live);
  const editingId = useStrategyUiStore((x) => x.editingId);
  const rotDraft = useStrategyUiStore((x) => x.rotationDraft);
  const initialSnap = useStrategyUiStore((x) => x.initialRotationSnap);
  const patchRot = useStrategyUiStore((x) => x.patchRotationDraft);
  const setRotParam = useStrategyUiStore((x) => x.setRotationParam);

  const [errors, setErrors] = useState<Record<string, string>>({});
  const [confirmDiscard, setConfirmDiscard] = useState<"back" | "analyze" | null>(null);
  const formBodyRef = useRef<HTMLDivElement>(null);

  const isDirty = useMemo(
    () => JSON.stringify(rotDraft) !== initialSnap,
    [rotDraft, initialSnap],
  );
  const isEdit = editingId !== null;

  const usedAccountIds = useMemo(() => {
    const used = new Set<string>();
    for (const s of instances) {
      if (s.id === editingId) continue;
      if (s.legA.accountId) used.add(s.legA.accountId);
      if (s.legB.accountId) used.add(s.legB.accountId);
    }
    return used;
  }, [instances, editingId]);

  const exchangeOptions = useMemo(
    () => tradable.map((v) => ({ value: v.id, label: names[v.id] ?? v.name })),
    [tradable, names],
  );
  const allAccountsA = accounts.filter((a) => a.exchangeId === rotDraft.exA);
  const allAccountsB = accounts.filter((a) => a.exchangeId === rotDraft.exB);
  const accountsA = allAccountsA.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== rotDraft.accB) || a.id === rotDraft.accA,
  );
  const accountsB = allAccountsB.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== rotDraft.accA) || a.id === rotDraft.accB,
  );
  const accountAObj = accounts.find((a) => a.id === rotDraft.accA) ?? null;
  const accountBObj = accounts.find((a) => a.id === rotDraft.accB) ?? null;
  const availA = rotDraft.accA ? live[rotDraft.accA]?.availableUsd : undefined;
  const availB = rotDraft.accB ? live[rotDraft.accB]?.availableUsd : undefined;
  const marginUsd = Number(rotDraft.params.marginPerLegUsd) || null;
  const lowA = availA != null && marginUsd != null && marginUsd > 0 && availA < marginUsd;
  const lowB = availB != null && marginUsd != null && marginUsd > 0 && availB < marginUsd;

  const handleSubmit = async () => {
    if (saving) return;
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
      requestAnimationFrame(() => {
        formBodyRef.current
          ?.querySelector<HTMLElement>('[aria-invalid="true"]')
          ?.scrollIntoView({ block: "center", behavior: "smooth" });
      });
      return;
    }
    setErrors({});
    onSaved();
  };

  const handleSubmitRef = useRef(handleSubmit);
  handleSubmitRef.current = handleSubmit;

  const tryBack = useCallback(() => {
    if (saving) return;
    if (isDirty) setConfirmDiscard("back");
    else onCancel();
  }, [saving, isDirty, onCancel]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && !e.altKey && !e.shiftKey && e.key.toLowerCase() === "s") {
        e.preventDefault();
        void handleSubmitRef.current();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const tryBackRef = useRef(tryBack);
  tryBackRef.current = tryBack;

  useEffect(() => pushEscape(() => tryBackRef.current()), []);

  useEffect(() => {
    if (!registerBack) return;
    registerBack(() => tryBackRef.current());
    return () => registerBack(null);
  }, [registerBack]);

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
    <div className="max-h-full flex flex-col overflow-hidden rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card">
      <div className="shrink-0 flex flex-wrap items-center justify-between gap-2 px-4 py-3 border-b border-ds-line">
        <div className="flex items-center gap-3">
          <div className="text-base font-semibold text-ds-text-1">费率对冲轮换</div>
        </div>
        {isEdit && instance && onAnalyze && (
          <Button
            variant="secondary"
            size="sm"
            loading={analyzing}
            disabled={!instance.legA.exchangeId || !instance.legB.exchangeId}
            onClick={() => (isDirty ? setConfirmDiscard("analyze") : onAnalyze(instance))}
          >
            信号数据
          </Button>
        )}
      </div>

      <div ref={formBodyRef} className="flex-1 min-h-0 overflow-y-auto p-4 space-y-3">
        {/* Top row: 3 equal-height cards */}
        <div className="grid grid-cols-1 gap-3 lg:grid-cols-3">
          {/* Card 1: Leg A */}
          <div className={`${SECTION_CARD_CLS} flex flex-col justify-between gap-3`}>
            <div className="text-[13px] font-semibold text-ds-text-1">A 腿</div>
            <div className="space-y-2.5 flex-1">
              <div>
                <label className={EDITOR_LABEL_CLS}>交易所</label>
                <SelectDropdown
                  options={exchangeOptions}
                  value={rotDraft.exA}
                  onChange={(v) => patchRot({ exA: v, accA: "" })}
                />
              </div>
              <div>
                <label className={EDITOR_LABEL_CLS}>账户</label>
                <SelectDropdown
                  options={accountsA.map((a) => ({ value: a.id, label: a.label }))}
                  value={rotDraft.accA}
                  onChange={(v) => patchRot({ accA: v })}
                  placeholder={
                    allAccountsA.length === 0
                      ? "暂无账户"
                      : accountsA.length === 0
                        ? "无可用账户"
                        : "请选择账户"
                  }
                  error={errors.accA ?? errors.legA}
                />
              </div>
            </div>
            <div className="mt-auto border-t border-ds-line/70 pt-2.5 grid grid-cols-3 gap-2 text-xs">
              <div className="text-left min-w-0">
                <div className="text-ds-text-3">可用资金</div>
                <div
                  className={`num mt-0.5 truncate ${lowA ? "text-ds-warn font-medium" : "text-ds-text-1"}`}
                  title={lowA ? "可用资金低于每腿保证金" : undefined}
                >
                  {availA != null ? fmtUsd(availA) : "—"}
                </div>
              </div>
              <div className="text-left min-w-0">
                <div className="text-ds-text-3" title="Taker 手续费自动取自账户设置">
                  手续费
                </div>
                <div className="num mt-0.5 truncate text-ds-text-2">
                  {accountAObj?.takerFeePct ?? 0}%
                </div>
              </div>
              <div className="text-left min-w-0">
                <div className="text-ds-text-3">最大杠杆</div>
                <div className="num mt-0.5 truncate text-ds-text-1">—</div>
              </div>
            </div>
          </div>

          {/* Card 2: Leg B */}
          <div className={`${SECTION_CARD_CLS} flex flex-col justify-between gap-3`}>
            <div className="text-[13px] font-semibold text-ds-text-1">B 腿</div>
            <div className="space-y-2.5 flex-1">
              <div>
                <label className={EDITOR_LABEL_CLS}>交易所</label>
                <SelectDropdown
                  options={exchangeOptions}
                  value={rotDraft.exB}
                  onChange={(v) => patchRot({ exB: v, accB: "" })}
                />
              </div>
              <div>
                <label className={EDITOR_LABEL_CLS}>账户</label>
                <SelectDropdown
                  options={accountsB.map((a) => ({ value: a.id, label: a.label }))}
                  value={rotDraft.accB}
                  onChange={(v) => patchRot({ accB: v })}
                  placeholder={
                    allAccountsB.length === 0
                      ? "暂无账户"
                      : accountsB.length === 0
                        ? "无可用账户"
                        : "请选择账户"
                  }
                  error={errors.accB ?? errors.legB}
                />
              </div>
            </div>
            <div className="mt-auto border-t border-ds-line/70 pt-2.5 grid grid-cols-3 gap-2 text-xs">
              <div className="text-left min-w-0">
                <div className="text-ds-text-3">可用资金</div>
                <div
                  className={`num mt-0.5 truncate ${lowB ? "text-ds-warn font-medium" : "text-ds-text-1"}`}
                  title={lowB ? "可用资金低于每腿保证金" : undefined}
                >
                  {availB != null ? fmtUsd(availB) : "—"}
                </div>
              </div>
              <div className="text-left min-w-0">
                <div className="text-ds-text-3" title="Taker 手续费自动取自账户设置">
                  手续费
                </div>
                <div className="num mt-0.5 truncate text-ds-text-2">
                  {accountBObj?.takerFeePct ?? 0}%
                </div>
              </div>
              <div className="text-left min-w-0">
                <div className="text-ds-text-3">最大杠杆</div>
                <div className="num mt-0.5 truncate text-ds-text-1">—</div>
              </div>
            </div>
          </div>

          {/* Card 3: Position Params */}
          <div className={`${SECTION_CARD_CLS} flex flex-col justify-between gap-3`}>
            <div className="space-y-2.5">
              <div className="text-[13px] font-semibold text-ds-text-1">仓位参数</div>
              <ReadonlyBadgeField label="选择标的" badge={lockedBadge} tone="info" />
            </div>

            <div className="grid grid-cols-2 gap-3">
              <ReadonlyBadgeField
                label="两腿杠杆"
                unit="x"
                hint="按开仓走廊自动测算安全杠杆"
                badge="自动安全杠杆"
                tone="info"
              />
              <EditorField
                label="每腿保证金"
                unit="USD"
                hint="每条腿投入的最大保证金本金"
                value={p("marginPerLegUsd")}
                onChange={setP("marginPerLegUsd")}
                placeholder={`默认 ${DEFAULT_ROTATION_PARAMS.marginPerLegUsd}`}
                error={errors.marginPerLegUsd}
              />
            </div>
          </div>
        </div>

        {/* Bottom card: Strategy Params (5 rows, 4-column grid, zero collapsible sections) */}
        <div className={`${SECTION_CARD_CLS} space-y-3`}>
          <div className="text-[13px] font-semibold text-ds-text-1">策略参数</div>

          {/* Row 1 */}
          <div className={PARAM_ROW_CLS}>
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
          </div>

          {/* Row 2 */}
          <div className={PARAM_ROW_CLS}>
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
          </div>

          {/* Row 3 */}
          <div className={PARAM_ROW_CLS}>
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
          </div>

          {/* Row 4 */}
          <div className={PARAM_ROW_CLS}>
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
          </div>

          {/* Row 5 */}
          <div className={PARAM_ROW_CLS}>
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

      <div className="shrink-0 px-4 py-3 border-t border-ds-line bg-ds-panel flex flex-wrap items-center justify-between gap-4">
        <div className="flex flex-wrap items-center gap-4">
          <div className="flex items-center gap-2">
            <Switch
              checked={rotDraft.protectOrders}
              onChange={(v) => patchRot({ protectOrders: v })}
              label="保护性 TP/SL"
            />
            <span className="text-xs text-ds-text-2">保护性 TP/SL</span>
          </div>
          <div className="flex items-center gap-2">
            <Switch
              checked={rotDraft.recordOnly}
              onChange={(v) => patchRot({ recordOnly: v })}
              label="演练（只录不下单）"
            />
            <span className="text-xs text-ds-text-2">演练（只录不下单）</span>
          </div>
          <div className="flex items-center gap-2">
            <Switch
              checked={rotDraft.enabled}
              onChange={(v) => patchRot({ enabled: v })}
              label="保存后启用"
            />
            <span className="text-xs text-ds-text-2">保存后启用</span>
          </div>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="secondary" onClick={tryBack} disabled={saving}>
            取消
          </Button>
          <Button onClick={() => void handleSubmit()} loading={saving}>
            保存
          </Button>
        </div>
      </div>

      <ConfirmDialog
        open={confirmDiscard !== null}
        title="放弃未保存的修改"
        confirmText="确认放弃"
        tone="primary"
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
