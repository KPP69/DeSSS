import { useEffect, useState } from "react";
import { Button, Checkbox, Input } from "../ui";
import { LegSection } from "./SpreadForm";
import { displaySymbol } from "../../lib/symbol";
import {
  DEFAULT_INSTANT_PARAMS,
  DEFAULT_PARAMS,
} from "../../lib/types";
import type {
  AccountView,
  InstantParams,
  LegForm,
  SaveOutcome,
  StrategyFormValues,
  StrategyView,
  VenueSchema,
} from "../../lib/types";

/** Numeric params as the form's string values. */
const toStrings = <T extends Record<string, number>>(p: T): Record<keyof T, string> =>
  Object.fromEntries(Object.entries(p).map(([k, v]) => [k, String(v)])) as Record<keyof T, string>;

type InstantFormProps = {
  /** The instance to edit, or null for a new one. */
  instance: StrategyView | null;
  onSaved: () => void;
  onCancel: () => void;
  tradable: VenueSchema[];
  accounts: AccountView[];
  symbolOptions: string[] | null;
  symbolsLoading: boolean;
  loadSymbols: (a: string, b: string) => Promise<void>;
  save: (form: StrategyFormValues, options: string[] | null) => Promise<SaveOutcome>;
  saving: boolean;
};

/** Instant cross-venue arbitrage ("spread_instant") config form:
 * legs / qty & position / threshold & fees / execution. Owns its
 * editing state (the page only decides which instance is edited);
 * remounted by the page (via `key`) on every open. */
export default function InstantForm({
  instance,
  onSaved,
  onCancel,
  tradable,
  accounts,
  symbolOptions,
  symbolsLoading,
  loadSymbols,
  save,
  saving,
}: InstantFormProps) {
  const [legA, setLegA] = useState<LegForm>(() =>
    instance
      ? { ...instance.legA, symbol: displaySymbol(instance.legA.symbol) }
      : { exchangeId: tradable[0]?.id ?? "hyperliquid", accountId: "", symbol: "BTC" },
  );
  const [legB, setLegB] = useState<LegForm>(() =>
    instance
      ? { ...instance.legB, symbol: displaySymbol(instance.legB.symbol) }
      : { exchangeId: tradable[1]?.id ?? tradable[0]?.id ?? "entropy", accountId: "", symbol: "BTC" },
  );
  const [instantParams, setInstantParams] = useState<Record<keyof InstantParams, string>>(() =>
    instance && instance.instantParams ? toStrings(instance.instantParams) : toStrings(DEFAULT_INSTANT_PARAMS),
  );
  const [enabled, setEnabled] = useState(instance?.enabled ?? true);
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);

  // Load the symbol intersection for the leg pair.
  useEffect(() => {
    void loadSymbols(legA.exchangeId, legB.exchangeId);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [legA.exchangeId, legB.exchangeId]);

  const noIntersection = symbolOptions !== null && symbolOptions.length === 0;

  const handleSave = async () => {
    if (saving || noIntersection) return;
    setFieldErrors({});
    const out = await save(
      {
        id: instance?.id ?? null,
        kind: "spread_instant",
        legA,
        legB,
        params: toStrings(DEFAULT_PARAMS),
        instantParams,
        enabled,
        // No checkbox for this kind; preserve the stored value.
        recordOnly: instance?.recordOnly ?? false,
      },
      symbolOptions,
    );
    if (out === null) return; // API failed; the toast is shown.
    if (!out.ok) return setFieldErrors(out.errors);
    if (out.warning) setFormWarning(out.warning);
    else onSaved();
  };

  const instantParamField = (key: keyof InstantParams, label: string, unit: string, desc: string) => (
    <label key={key} className="block">
      <span className="mb-1 block text-xs text-ds-text-2">{label}</span>
      <span className="flex items-center gap-1.5">
        <span className="min-w-0 flex-1">
          <Input
            type="number"
            value={instantParams[key]}
            onChange={(e) => setInstantParams((p) => ({ ...p, [key]: e.target.value }))}
            inputMode="decimal"
            error={fieldErrors[key]}
          />
        </span>
        {unit && <span className="w-8 shrink-0 text-xs text-ds-text-3">{unit}</span>}
      </span>
      <span className="mt-1 block text-xs text-ds-text-2">{desc}</span>
    </label>
  );

  const legProps = { tradable, accounts, symbolOptions, symbolsLoading };

  return (
    <div className="mb-5 rounded-[10px] border border-ds-line bg-ds-panel p-4">
      <div className="mb-4 text-[13px] font-semibold text-ds-text-1">
        {instance ? "编辑实例" : "新建实例"} · 即时价差
      </div>
      <div className="mb-4 text-[13px] font-semibold text-ds-text-1">两条腿</div>
      <div className="grid grid-cols-2 gap-4">
        <LegSection title="挂单腿" leg={legA} onChange={setLegA} error={fieldErrors.legA} {...legProps} />
        <LegSection title="市价腿" leg={legB} onChange={setLegB} error={fieldErrors.legB} {...legProps} />
      </div>
      <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">数量与仓位</div>
      <div className="grid grid-cols-3 gap-3">
        {instantParamField("sizeBase", "每笔数量", "", "每笔基础数量（基础货币）")}
        {instantParamField("maxPositionBase", "仓位上限", "", "挂单腿单边仓位上限，必须 > 0")}
      </div>
      <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">门槛与费率</div>
      <div className="grid grid-cols-3 gap-3">
        {instantParamField("enterBps", "进场门槛", "bps", "计费后价差超过多少触发")}
        {instantParamField("feeMakerBps", "挂单费率", "bps", "maker 腿费率")}
        {instantParamField("feeTakerBps", "市价费率", "bps", "taker 腿费率")}
      </div>
      <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">执行</div>
      <div className="grid grid-cols-3 gap-3">
        {instantParamField("fillTimeoutMs", "成交超时", "毫秒", "挂单多久未成交就撤单")}
        {instantParamField("slippageBps", "滑点保护", "bps", "市价腿价格保护")}
      </div>
      <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">提示</div>
      <div className="space-y-1 text-xs text-ds-text-2">
        <p>挂单被拒或撤单未成交时直接放弃这笔信号，不降级为市价单。</p>
        <p>两腿净敞口超过 2 × 每笔数量时停用实例；停用时若仍有未平仓位会记一条警告，请在交易页平仓。</p>
        {noIntersection && <p className="text-ds-warn">两所无共同品种，无法保存。</p>}
        {formWarning && <p className="text-ds-warn">{formWarning}</p>}
      </div>
      <Checkbox
        className="mt-4"
        label="保存后启用"
        checked={enabled}
        onChange={(e) => setEnabled(e.target.checked)}
      />
      <div className="mt-4 flex gap-2">
        <Button onClick={() => void handleSave()} loading={saving} disabled={noIntersection}>
          保存
        </Button>
        <Button variant="secondary" onClick={onCancel}>
          取消
        </Button>
      </div>
    </div>
  );
}
