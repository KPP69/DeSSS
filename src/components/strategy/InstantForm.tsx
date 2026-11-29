import { useEffect, useState } from "react";
import { Button, Checkbox, Input } from "../ui";
import PositionRiskPanel, { type LegCore } from "./PositionRiskPanel";
import { displaySymbol } from "../../lib/symbol";
import { DEFAULT_INSTANT_PARAMS, DEFAULT_PARAMS } from "../../lib/types";
import type {
  AccountView,
  InstantParams,
  SaveOutcome,
  SpreadParams,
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
  maxLeverage: (exchangeId: string, symbol: string) => number | null;
  save: (form: StrategyFormValues, options: string[] | null) => Promise<SaveOutcome>;
  saving: boolean;
};

/** Instant cross-venue arbitrage ("spread_instant") config form:
 * two columns — the shared position/risk panel on the left, the
 * instant params on the right. Owns its editing state (the page only
 * decides which instance is edited); remounted by the page (via
 * `key`) on every open. At >= 900px the columns sit side by side;
 * narrower windows stack them. */
export default function InstantForm({
  instance,
  onSaved,
  onCancel,
  tradable,
  accounts,
  symbolOptions,
  symbolsLoading,
  loadSymbols,
  maxLeverage,
  save,
  saving,
}: InstantFormProps) {
  const [legA, setLegA] = useState<LegCore>(() =>
    instance
      ? { exchangeId: instance.legA.exchangeId, accountId: instance.legA.accountId }
      : { exchangeId: tradable[0]?.id ?? "hyperliquid", accountId: "" },
  );
  const [legB, setLegB] = useState<LegCore>(() =>
    instance
      ? { exchangeId: instance.legB.exchangeId, accountId: instance.legB.accountId }
      : { exchangeId: tradable[1]?.id ?? tradable[0]?.id ?? "entropy", accountId: "" },
  );
  const [symbol, setSymbol] = useState(() =>
    instance ? displaySymbol(instance.legA.symbol) : "BTC",
  );
  // The shared left-column fields live in `params` for both kinds;
  // the spread-only fields stay at their defaults here.
  const [params, setParams] = useState<Record<keyof SpreadParams, string>>(() =>
    instance ? toStrings(instance.params) : toStrings(DEFAULT_PARAMS),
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
        legA: { ...legA, symbol },
        legB: { ...legB, symbol },
        params,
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

  const setParam = (key: keyof SpreadParams, value: string) =>
    setParams((p) => ({ ...p, [key]: value }));

  /** One 32px instant-param row: label + input + unit. */
  const field = (key: keyof InstantParams, label: string, unit: string) => (
    <div key={key} className="flex h-8 items-center gap-2">
      <span className="w-16 shrink-0 text-xs text-ds-text-2">{label}</span>
      <span className="flex min-w-0 flex-1 items-center gap-1.5">
        <span className="min-w-0 flex-1">
          <Input
            type="number"
            value={instantParams[key]}
            onChange={(e) => setInstantParams((p) => ({ ...p, [key]: e.target.value }))}
            inputMode="decimal"
            error={fieldErrors[key]}
          />
        </span>
        {unit && <span className="shrink-0 text-xs text-ds-text-3">{unit}</span>}
      </span>
    </div>
  );

  // Changing a leg's exchange invalidates the shared symbol (the
  // intersection is recomputed); clear it so the dropdown re-prompts.
  const handleLegA = (l: LegCore) => {
    if (l.exchangeId !== legA.exchangeId) setSymbol("");
    setLegA(l);
  };
  const handleLegB = (l: LegCore) => {
    if (l.exchangeId !== legB.exchangeId) setSymbol("");
    setLegB(l);
  };

  const panelProps = {
    legA,
    setLegA: handleLegA,
    legB,
    setLegB: handleLegB,
    legALabel: "挂单腿",
    legBLabel: "市价腿",
    symbol,
    setSymbol,
    symbolOptions,
    symbolsLoading,
    tradable,
    accounts,
    params,
    setParam,
    getMaxLeverage: maxLeverage,
    isEdit: instance !== null,
    fieldErrors,
  };

  return (
    <div className="mb-5 rounded-[10px] border border-ds-line bg-ds-panel p-3">
      <div className="mb-3 text-[13px] font-semibold text-ds-text-1">
        {instance ? "编辑实例" : "新建实例"} · 即时价差
      </div>
      <div className="grid grid-cols-1 gap-x-4 min-[900px]:grid-cols-2">
        <div>
          <div className="mb-1 text-[13px] font-semibold text-ds-text-1">仓位与风险</div>
          <PositionRiskPanel {...panelProps} />
        </div>
        <div>
          <div className="mb-1 text-[13px] font-semibold text-ds-text-1">参数</div>
          {field("sizeBase", "每笔数量", "")}
          {field("maxPositionBase", "仓位上限", "")}
          {field("enterBps", "进场门槛", "bps")}
          {field("feeMakerBps", "挂单费率", "bps")}
          {field("feeTakerBps", "市价费率", "bps")}
          {field("fillTimeoutMs", "成交超时", "毫秒")}
          {field("slippageBps", "滑点保护", "bps")}
        </div>
      </div>
      <div className="mt-2 space-y-1 text-xs text-ds-text-2">
        <p>挂单被拒或撤单未成交时直接放弃这笔信号，不降级为市价单。</p>
        <p>两腿净敞口超过 2 × 每笔数量时停用实例；停用时若仍有未平仓位会记一条警告，请在交易页平仓。</p>
        <p>收益目标由软件执行，程序退出后不再生效；达到目标按平仓比例 reduce-only IOC 平仓，每对只触发一次。</p>
        {noIntersection && <p className="text-ds-warn">两所无共同品种，无法保存。</p>}
        {formWarning && <p className="text-ds-warn">{formWarning}</p>}
      </div>
      <Checkbox
        className="mt-2"
        label="保存后启用"
        checked={enabled}
        onChange={(e) => setEnabled(e.target.checked)}
      />
      <div className="mt-3 flex gap-2">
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
