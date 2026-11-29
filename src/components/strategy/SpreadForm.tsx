import { useEffect, useState } from "react";
import { Button, Checkbox, Input, SelectDropdown } from "../ui";
import { displaySymbol } from "../../lib/symbol";
import {
  DEFAULT_INSTANT_PARAMS,
  DEFAULT_PARAMS,
} from "../../lib/types";
import type {
  AccountView,
  LegForm,
  SaveOutcome,
  SpreadParams,
  StrategyFormValues,
  StrategyView,
  VenueSchema,
} from "../../lib/types";

type LegSectionProps = {
  title: string;
  leg: LegForm;
  onChange: (l: LegForm) => void;
  error: string | undefined;
  tradable: VenueSchema[];
  accounts: AccountView[];
  symbolOptions: string[] | null;
  symbolsLoading: boolean;
};

/** One leg's exchange / account / symbol selectors. Shared by both forms. */
export function LegSection({
  title,
  leg,
  onChange,
  error,
  tradable,
  accounts,
  symbolOptions,
  symbolsLoading,
}: LegSectionProps) {
  const legAccounts = accounts.filter((a) => a.exchangeId === leg.exchangeId);
  return (
    <div className="rounded-[10px] border border-ds-line bg-ds-panel-2/50 p-4">
      <div className="mb-3 text-[13px] font-semibold text-ds-text-1">{title}</div>
      {/* Exchange column is 130px (F4.3): fits Hyperliquid without truncating. */}
      <div className="grid grid-cols-[130px_minmax(0,1fr)_minmax(0,1fr)] gap-3">
        <label className="block">
          <span className="mb-1 block text-xs text-ds-text-2">交易所</span>
          <SelectDropdown
            options={tradable.map((s) => ({ value: s.id, label: s.name }))}
            value={leg.exchangeId}
            onChange={(v) => onChange({ ...leg, exchangeId: v, accountId: "", symbol: "" })}
          />
        </label>
        <label className="block">
          <span className="mb-1 block text-xs text-ds-text-2">账户</span>
          <SelectDropdown
            options={legAccounts.map((a) => ({ value: a.id, label: a.label }))}
            value={leg.accountId}
            onChange={(v) => onChange({ ...leg, accountId: v })}
            placeholder={legAccounts.length === 0 ? "该交易所暂无账户" : "请选择"}
          />
        </label>
        <label className="block">
          <span className="mb-1 block text-xs text-ds-text-2">品种</span>
          <SelectDropdown
            options={(symbolOptions ?? []).map((s) => ({ value: s, label: s }))}
            value={leg.symbol}
            onChange={(v) => onChange({ ...leg, symbol: v })}
            placeholder={
              symbolsLoading
                ? "加载品种…"
                : symbolOptions !== null && symbolOptions.length === 0
                  ? "两所无共同品种"
                  : "请选择品种"
            }
            disabled={symbolsLoading || symbolOptions === null || symbolOptions.length === 0}
          />
        </label>
      </div>
      {error && <div className="mt-2 text-xs text-ds-down">{error}</div>}
    </div>
  );
}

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
  save: (form: StrategyFormValues, options: string[] | null) => Promise<SaveOutcome>;
  saving: boolean;
};

/** Mean-reversion ("spread") config form: legs / params / protection / hints.
 * Owns its editing state; remounted by the page (via `key`) on every open. */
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
  save,
  saving,
}: SpreadFormProps) {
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
        legA,
        legB,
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

  const paramField = (key: keyof SpreadParams, label: string, unit: string, desc: string) => (
    <label key={key} className="block">
      <span className="mb-1 block text-xs text-ds-text-2">{label}</span>
      <span className="flex items-center gap-1.5">
        <span className="min-w-0 flex-1">
          <Input
            type="number"
            value={params[key]}
            onChange={(e) => setParams((p) => ({ ...p, [key]: e.target.value }))}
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
        {instance ? "编辑实例" : "新建实例"} · 均值回归
      </div>
      <div className="mb-4 text-[13px] font-semibold text-ds-text-1">两条腿</div>
      <div className="grid grid-cols-2 gap-4">
        <LegSection title="A 腿" leg={legA} onChange={setLegA} error={fieldErrors.legA} {...legProps} />
        <LegSection title="B 腿" leg={legB} onChange={setLegB} error={fieldErrors.legB} {...legProps} />
      </div>
      <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">参数</div>
      <div className="grid grid-cols-3 gap-3">
        {paramField("midlineBps", "中线", "bps", "两所价差长期均值，需实测")}
        {paramField("upperBps", "上轨", "bps", "偏离多少触发")}
        {paramField("lowerBps", "下轨", "bps", "偏离多少触发")}
        {paramField("persistSec", "持续秒数", "秒", "信号需保持多久")}
        {paramField("takeFraction", "仓位比例", "", "吃可成交深度的比例")}
        {paramField("maxNotionalUsd", "最大名义", "USD", "单次开仓上限")}
        {paramField("feeBpsA", "A 腿费率", "bps", "taker 费率，计入门槛")}
        {paramField("feeBpsB", "B 腿费率", "bps", "taker 费率，计入门槛")}
      </div>
      <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">保护</div>
      <div className="grid grid-cols-3 gap-3">
        {paramField("tpBps", "止盈", "bps", "开仓后挂的保护")}
        {paramField("slBps", "止损", "bps", "开仓后挂的保护")}
      </div>
      <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">提示</div>
      <div className="space-y-1 text-xs text-ds-text-2">
        <p>止盈 / 止损为 0 表示不挂保护单；保护单为 reduce-only 触发单。</p>
        <p>仓位比例 (0, 1]：每轮最多用该比例的名义开仓。</p>
        {noIntersection && <p className="text-ds-warn">两所无共同品种，无法保存。</p>}
        {midlineWarning && <p className="text-ds-warn">{midlineWarning}</p>}
        {formWarning && <p className="text-ds-warn">{formWarning}</p>}
      </div>
      <Checkbox
        className="mt-4"
        label="保存后启用"
        checked={enabled}
        onChange={(e) => setEnabled(e.target.checked)}
      />
      <Checkbox
        className="mt-2"
        label="只录不下单（用于标定）"
        checked={recordOnly}
        onChange={(e) => setRecordOnly(e.target.checked)}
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
