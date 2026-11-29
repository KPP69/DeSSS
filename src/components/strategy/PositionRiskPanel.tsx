import { useEffect, useRef } from "react";
import { Input, SelectDropdown } from "../ui";
import { useLiveStore } from "../../store/useLiveStore";
import type {
  AccountView,
  LegForm,
  SpreadParams,
  VenueSchema,
} from "../../lib/types";

/** Leg without the symbol (the symbol is one shared dropdown). */
export type LegCore = Omit<LegForm, "symbol">;

type RowProps = {
  label: string;
  children: React.ReactNode;
};

/** One 32px row: fixed label + control(s). */
function Row({ label, children }: RowProps) {
  return (
    <div className="flex h-8 items-center gap-2">
      <span className="w-16 shrink-0 text-xs text-ds-text-2">{label}</span>
      <span className="flex min-w-0 flex-1 items-center gap-2">{children}</span>
    </div>
  );
}

type PanelProps = {
  legA: LegCore;
  setLegA: (l: LegCore) => void;
  legB: LegCore;
  setLegB: (l: LegCore) => void;
  legALabel: string;
  legBLabel: string;
  symbol: string;
  setSymbol: (s: string) => void;
  symbolOptions: string[] | null;
  symbolsLoading: boolean;
  tradable: VenueSchema[];
  accounts: AccountView[];
  params: Record<keyof SpreadParams, string>;
  setParam: (key: keyof SpreadParams, value: string) => void;
  getMaxLeverage: (exchangeId: string, symbol: string) => number | null;
  /** True when editing a saved instance (its leverage stays put). */
  isEdit: boolean;
  fieldErrors: Record<string, string>;
};

/** Left column (shared by both kinds): legs / symbol / leverage /
 * available margin / margin / pairs / TP-SL / profit target. The
 * leverage inputs default to the symbol's max leverage until the
 * user types one in (edits never auto-fill). */
export default function PositionRiskPanel({
  legA,
  setLegA,
  legB,
  setLegB,
  legALabel,
  legBLabel,
  symbol,
  setSymbol,
  symbolOptions,
  symbolsLoading,
  tradable,
  accounts,
  params,
  setParam,
  getMaxLeverage,
  isEdit,
  fieldErrors,
}: PanelProps) {
  const live = useLiveStore((s) => s.live);
  const levTouched = useRef({ a: isEdit, b: isEdit });
  const maxA = symbol ? getMaxLeverage(legA.exchangeId, symbol) : null;
  const maxB = symbol ? getMaxLeverage(legB.exchangeId, symbol) : null;

  // Smart default: while the user hasn't typed a leverage, follow
  // the selected symbol's max leverage (per leg).
  useEffect(() => {
    if (!levTouched.current.a && maxA != null) setParam("leverageA", String(maxA));
    if (!levTouched.current.b && maxB != null) setParam("leverageB", String(maxB));
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [symbol, maxA, maxB, symbolOptions]);

  const legRow = (leg: LegCore, setLeg: (l: LegCore) => void, label: string, err?: string) => {
    const legAccounts = accounts.filter((a) => a.exchangeId === leg.exchangeId);
    return (
      <Row label={label}>
        <span className="min-w-0 flex-1">
          <SelectDropdown
            options={tradable.map((s) => ({ value: s.id, label: s.name }))}
            value={leg.exchangeId}
            onChange={(v) => setLeg({ exchangeId: v, accountId: "" })}
          />
        </span>
        <span className="min-w-0 flex-1">
          <SelectDropdown
            options={legAccounts.map((a) => ({ value: a.id, label: a.label }))}
            value={leg.accountId}
            onChange={(v) => setLeg({ ...leg, accountId: v })}
            placeholder={legAccounts.length === 0 ? "该交易所暂无账户" : "请选择"}
          />
        </span>
        {err && <span className="text-xs text-ds-down">{err}</span>}
      </Row>
    );
  };

  const numField = (
    key: keyof SpreadParams,
    unit: string,
    touched?: "a" | "b",
    suffix?: React.ReactNode,
  ) => (
    <span className="flex min-w-0 flex-1 items-center gap-1.5">
      <span className="min-w-0 flex-1">
        <Input
          type="number"
          value={params[key]}
          onChange={(e) => {
            if (touched) levTouched.current[touched] = true;
            setParam(key, e.target.value);
          }}
          inputMode="decimal"
          error={fieldErrors[key]}
        />
      </span>
      {unit && <span className="shrink-0 text-xs text-ds-text-3">{unit}</span>}
      {suffix}
    </span>
  );

  const avail = (accountId: string) => {
    const v = accountId ? live[accountId]?.availableUsd : undefined;
    return v == null ? "—" : v.toLocaleString("en-US", { maximumFractionDigits: 2 });
  };

  return (
    <div className="space-y-0">
      {legRow(legA, setLegA, legALabel, fieldErrors.legA)}
      {legRow(legB, setLegB, legBLabel, fieldErrors.legB)}
      <Row label="标的">
        <span className="min-w-0 flex-1">
          <SelectDropdown
            options={(symbolOptions ?? []).map((s) => ({ value: s, label: s }))}
            value={symbol}
            onChange={setSymbol}
            placeholder={
              symbolsLoading
                ? "加载品种…"
                : symbolOptions !== null && symbolOptions.length === 0
                  ? "两所无共同品种"
                  : "请选择品种"
            }
            disabled={symbolsLoading || symbolOptions === null || symbolOptions.length === 0}
          />
        </span>
      </Row>
      <Row label="A 腿杠杆">
        {numField("leverageA", "", "a", maxA != null && <span className="shrink-0 text-xs text-ds-text-3">最大 {maxA}x</span>)}
      </Row>
      <Row label="B 腿杠杆">
        {numField("leverageB", "", "b", maxB != null && <span className="shrink-0 text-xs text-ds-text-3">最大 {maxB}x</span>)}
      </Row>
      <Row label="A 腿可用">
        <span className="text-xs tabular-nums text-ds-text-1">{avail(legA.accountId)} USD</span>
      </Row>
      <Row label="B 腿可用">
        <span className="text-xs tabular-nums text-ds-text-1">{avail(legB.accountId)} USD</span>
      </Row>
      <Row label="保证金">{numField("marginPerLegUsd", "USD")}</Row>
      <Row label="配对">{numField("pairs", "对")}</Row>
      <Row label="止盈 / 止损">
        {numField("tpBps", "bps")}
        {numField("slBps", "bps")}
      </Row>
      <Row label="收益">
        {numField("profitTargetPct", "%")}
        {numField("profitClosePct", "%")}
      </Row>
    </div>
  );
}
