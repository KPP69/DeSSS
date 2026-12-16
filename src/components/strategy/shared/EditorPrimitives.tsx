import React from "react";
import { Badge, Icon, Input, Switch, Tooltip } from "../../ui";
import { fmtUsd } from "../../../lib/format";
import type {
  AccountView,
  CommonSymbolRank,
  RotationFormValues,
  SaveOutcome,
  StrategyFormValues,
  StrategyView,
  VenueSchema,
} from "../../../lib/types";

export type StrategyEditorProps = {
  instance: StrategyView | null;
  instances?: StrategyView[];
  onSaved: () => void;
  onCancel: () => void;
  onAnalyze?: (v: StrategyView) => void;
  analyzing?: boolean;
  tradable: VenueSchema[];
  names: Record<string, string>;
  accounts: AccountView[];
  rankedSymbols: CommonSymbolRank[] | null;
  symbolsLoading: boolean;
  loadRankedSymbols: (exA: string, exB: string, kind: string) => Promise<void>;
  save: (form: StrategyFormValues, ranked: CommonSymbolRank[] | null) => Promise<SaveOutcome>;
  saveRotation?: (form: RotationFormValues) => Promise<SaveOutcome>;
  saving: boolean;
};

export const EDITOR_LABEL_CLS = "block text-xs font-medium text-ds-text-2 mb-1";

/**
 * Locked 4-column parameter row used inside the full-width「策略参数」card.
 * Keeps every field's column width, rhythm, and vertical gridline identical
 * regardless of whether a strategy has 5, 11, or 14 parameters.
 */
export function ParamRow({
  children,
  className = "",
}: {
  children: React.ReactNode;
  className?: string;
}) {
  return (
    <div className={`grid grid-cols-2 lg:grid-cols-4 gap-x-5 gap-y-4 ${className}`}>
      {children}
    </div>
  );
}

/**
 * Unified numeric parameter field:
 * Title + optional Tooltip -> Input (with embedded unit suffix + wheel blur)
 * -> single-line plain Chinese hint -> validation error (rendered by Input).
 */
export function EditorField({
  label,
  hint,
  tooltip,
  value,
  onChange,
  unit,
  placeholder,
  error,
  integerOnly = false,
}: {
  label: string;
  hint: string;
  tooltip?: string;
  value: string;
  onChange: (v: string) => void;
  unit?: string;
  placeholder?: string;
  error?: string;
  integerOnly?: boolean;
}) {
  return (
    <div className="min-w-0 flex flex-col">
      <div className="flex items-center gap-1 mb-1.5 min-w-0">
        <label className="text-xs font-medium text-ds-text-1 truncate">{label}</label>
        {tooltip && (
          <Tooltip content={tooltip}>
            <span className="inline-flex shrink-0 text-ds-text-3 hover:text-ds-text-2 cursor-help">
              <Icon name="info" size={14} />
            </span>
          </Tooltip>
        )}
      </div>
      <Input
        type={integerOnly ? "text" : "number"}
        inputMode={integerOnly ? "numeric" : "decimal"}
        suffix={unit}
        value={value}
        placeholder={placeholder}
        error={error}
        onWheel={(e) => e.currentTarget.blur()}
        onChange={(e) =>
          onChange(integerOnly ? e.target.value.replace(/[^0-9]/g, "") : e.target.value)
        }
      />
      <p className="text-xs text-ds-text-3 truncate mt-1" title={hint}>
        {hint}
      </p>
    </div>
  );
}

export function ReadonlyBadgeField({
  label,
  hint,
  tooltip,
  badge,
  tone,
}: {
  label: string;
  hint: string;
  tooltip?: string;
  badge: string;
  tone: "info" | "neutral";
}) {
  return (
    <div className="min-w-0 flex flex-col">
      <div className="flex items-center gap-1 mb-1.5 min-w-0">
        <label className="text-xs font-medium text-ds-text-1 truncate">{label}</label>
        {tooltip && (
          <Tooltip content={tooltip}>
            <span className="inline-flex shrink-0 text-ds-text-3 hover:text-ds-text-2 cursor-help">
              <Icon name="info" size={14} />
            </span>
          </Tooltip>
        )}
      </div>
      <div className="flex items-center h-8">
        <Badge tone={tone} size="md">
          {badge}
        </Badge>
      </div>
      <p className="text-xs text-ds-text-3 truncate mt-1" title={hint}>
        {hint}
      </p>
    </div>
  );
}

/** Horizontal switch item placed in the bottom divider bar of the「策略参数」card. */
export function SwitchBarItem({
  label,
  hint,
  checked,
  onChange,
}: {
  label: string;
  hint?: string;
  checked: boolean;
  onChange: (next: boolean) => void;
}) {
  return (
    <div className="flex items-center gap-2.5 rounded-ds-sm border border-ds-line/70 bg-ds-bg-2/50 px-3 py-1.5">
      <Switch checked={checked} onChange={onChange} label={label} />
      <div className="min-w-0">
        <div className="text-xs font-medium text-ds-text-1 whitespace-nowrap">{label}</div>
        {hint && <div className="text-xs text-ds-text-3 whitespace-nowrap">{hint}</div>}
      </div>
    </div>
  );
}

/**
 * Compact per-leg account summary shown inside A/B leg account cards.
 * Displays available balance (amber warning when below marginPerLegUsd),
 * account taker fee, and optional symbol max leverage (retained for manual spread).
 */
export function AccountMiniSummary({
  availUsd,
  feePct,
  maxLeverage,
  showMaxLeverage = false,
  marginPerLegUsd,
}: {
  availUsd: number | null | undefined;
  feePct: number | null | undefined;
  maxLeverage?: number | null;
  showMaxLeverage?: boolean;
  marginPerLegUsd?: number | null;
}) {
  const lowAvail =
    availUsd != null &&
    marginPerLegUsd != null &&
    Number.isFinite(marginPerLegUsd) &&
    marginPerLegUsd > 0 &&
    availUsd < marginPerLegUsd;

  return (
    <div className="mt-auto pt-2.5 border-t border-ds-line/70 space-y-1.5 text-xs">
      <div className="flex items-center justify-between gap-2">
        <span className="text-ds-text-3">可用资金</span>
        <span
          className={`num font-medium ${lowAvail ? "text-ds-warn" : "text-ds-text-1"}`}
          title={lowAvail ? "可用资金低于每腿保证金，开仓可能失败" : undefined}
        >
          {availUsd != null ? fmtUsd(availUsd) : "—"}
          {lowAvail ? "（低于每腿保证金）" : ""}
        </span>
      </div>
      <div className="flex items-center justify-between gap-2">
        <span className="text-ds-text-3">账户手续费</span>
        <span className="num text-ds-text-2">
          {feePct != null ? `${feePct}%` : "—"}
        </span>
      </div>
      {showMaxLeverage && (
        <div className="flex items-center justify-between gap-2">
          <span className="text-ds-text-3">标的最大杠杆</span>
          <span className="num font-medium text-ds-text-1">
            {maxLeverage != null ? `${maxLeverage}x` : "—"}
          </span>
        </div>
      )}
    </div>
  );
}
