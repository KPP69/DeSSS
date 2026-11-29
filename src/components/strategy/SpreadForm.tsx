import { useEffect, useState } from "react";
import { Button, Checkbox, Input } from "../ui";
import PositionRiskPanel, { type LegCore } from "./PositionRiskPanel";
import { displaySymbol } from "../../lib/symbol";
import { DEFAULT_INSTANT_PARAMS, DEFAULT_PARAMS } from "../../lib/types";
import type {
  AccountView,
  SaveOutcome,
  SpreadParams,
  StrategyFormValues,
  StrategyView,
  VenueSchema,
} from "../../lib/types";

/** Numeric params as the form's string values. */
const toStrings = <T extends Record<string, number>>(p: T): Record<keyof T, string> =>
  Object.fromEntries(Object.entries(p).map(([k, v]) => [k, String(v)])) as Record<keyof T, string>;

type SpreadFormProps = {
  /** The instance to edit, or null for a new one. */
  instance: StrategyView | null;
  paramOverride?: Partial<Record<keyof SpreadParams, string>>;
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

/** Mean-reversion ("spread") config form: two columns — the shared
 * position/risk panel on the left, the spread params on the right.
 * Owns its editing state; remounted by the page (via `key`) on every
 * open. At >= 900px the columns sit side by side; narrower windows
 * stack them. */
export default function SpreadForm({
  instance,
  paramOverride,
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
}: SpreadFormProps) {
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
  const [params, setParams] = useState<Record<keyof SpreadParams, string>>(() =>
    instance ? { ...toStrings(instance.params), ...paramOverride } : toStrings(DEFAULT_PARAMS),
  );
  const [enabled, setEnabled] = useState(instance?.enabled ?? true);
  const [recordOnly, setRecordOnly] = useState(instance?.recordOnly ?? false);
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
        kind: "spread",
        legA: { ...legA, symbol },
        legB: { ...legB, symbol },
        params,
        instantParams: toStrings(DEFAULT_INSTANT_PARAMS),
        enabled,
        recordOnly,
      },
      symbolOptions,
    );
    if (out === null) return; // API failed; the toast is shown.
    if (!out.ok) return setFieldErrors(out.errors);
    if (out.warning) setFormWarning(out.warning);
    else onSaved();
  };

  /** Midline warning (same rule + wording as the backend): live, never blocks saving. */
  const midlineWarning =
    Number(params.midlineBps) === 0 && Number(params.feeBpsA) + Number(params.feeBpsB) > 0
      ? "midline 未标定，建议先录数据校准"
      : null;

  const setParam = (key: keyof SpreadParams, value: string) =>
    setParams((p) => ({ ...p, [key]: value }));

  /** One 32px param row: label + input + unit. */
  const field = (key: keyof SpreadParams, label: string, unit: string) => (
    <div key={key} className="flex h-8 items-center gap-2">
      <span className="w-16 shrink-0 text-xs text-ds-text-2">{label}</span>
      <span className="flex min-w-0 flex-1 items-center gap-1.5">
        <span className="min-w-0 flex-1">
          <Input
            type="number"
            value={params[key]}
            onChange={(e) => setParam(key, e.target.value)}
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
    legALabel: "A 腿",
    legBLabel: "B 腿",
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
        {instance ? "编辑实例" : "新建实例"} · 均值回归
      </div>
      <div className="grid grid-cols-1 gap-x-4 min-[900px]:grid-cols-2">
        <div>
          <div className="mb-1 text-[13px] font-semibold text-ds-text-1">仓位与风险</div>
          <PositionRiskPanel {...panelProps} />
        </div>
        <div>
          <div className="mb-1 text-[13px] font-semibold text-ds-text-1">参数</div>
          {field("midlineBps", "中线", "bps")}
          {field("upperBps", "上轨", "bps")}
          {field("lowerBps", "下轨", "bps")}
          {field("persistSec", "持续秒数", "秒")}
          {field("takeFraction", "吃深度比例", "")}
          {field("feeBpsA", "A 腿费率", "bps")}
          {field("feeBpsB", "B 腿费率", "bps")}
          <div className="flex h-8 items-center">
            <Checkbox
              label="只录不下单（用于标定）"
              checked={recordOnly}
              onChange={(e) => setRecordOnly(e.target.checked)}
            />
          </div>
        </div>
      </div>
      <div className="mt-2 space-y-1 text-xs text-ds-text-2">
        <p>止盈 / 止损为 0 表示不挂保护单；保护单为 reduce-only 触发单，由交易所执行。</p>
        <p>收益目标由软件执行，程序退出后不再生效；达到目标按平仓比例 reduce-only IOC 平仓，每对只触发一次。</p>
        {noIntersection && <p className="text-ds-warn">两所无共同品种，无法保存。</p>}
        {midlineWarning && <p className="text-ds-warn">{midlineWarning}</p>}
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
