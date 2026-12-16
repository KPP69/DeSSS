import React from "react";
import { Input } from "../../ui";
import type {
  AccountView,
  CommonSymbolRank,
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
  registerBack?: (fn: (() => void) | null) => void;
  onAnalyze?: (v: StrategyView) => void;
  analyzing?: boolean;
  tradable: VenueSchema[];
  names: Record<string, string>;
  accounts: AccountView[];
  rankedSymbols: CommonSymbolRank[] | null;
  symbolsLoading: boolean;
  loadRankedSymbols: (exA: string, exB: string, kind: string) => Promise<void>;
  save: (form: StrategyFormValues, ranked: CommonSymbolRank[] | null) => Promise<SaveOutcome>;
  saving: boolean;
};

export const EDITOR_LABEL_CLS = "block text-xs text-ds-text-2 mb-1";

export function EditorField({
  label,
  hint,
  value,
  onChange,
  unit,
  placeholder,
  error,
  integerOnly = false,
  disabled = false,
}: {
  label: string;
  hint: string;
  value: string;
  onChange: (v: string) => void;
  unit?: string;
  placeholder?: string;
  error?: string;
  integerOnly?: boolean;
  disabled?: boolean;
}) {
  return (
    <div className="flex flex-col justify-between">
      <div>
        <label
          className={`block text-xs font-medium ${disabled ? "text-ds-text-3" : "text-ds-text-1"}`}
        >
          {label}
          {unit ? <span className="text-ds-text-3 font-normal ml-1">({unit})</span> : null}
        </label>
        <p className="text-xs leading-snug text-ds-text-3 mt-0.5 mb-1">{hint}</p>
      </div>
      <Input
        type={disabled || integerOnly ? "text" : "number"}
        inputMode={disabled ? undefined : integerOnly ? "numeric" : "decimal"}
        value={disabled ? "" : value}
        placeholder={placeholder}
        disabled={disabled}
        error={disabled ? undefined : error}
        onChange={(e) =>
          onChange(integerOnly ? e.target.value.replace(/[^0-9]/g, "") : e.target.value)
        }
      />
    </div>
  );
}

const READONLY_TONE_CLS: Record<"info" | "warn", string> = {
  info: "border-ds-info/30 bg-ds-info-soft/10 text-ds-info",
  warn: "border-ds-warn/30 bg-ds-bg-disabled text-ds-warn",
};

export function ReadonlyBadgeField({
  label,
  unit,
  hint,
  badge,
  tone,
}: {
  label: string;
  unit?: string;
  hint?: string;
  badge: string;
  tone: "info" | "warn";
}) {
  return (
    <div className="flex flex-col justify-between">
      <div>
        <label className="block text-xs font-medium text-ds-text-1">
          {label}
          {unit ? <span className="text-ds-text-3 font-normal ml-1">({unit})</span> : null}
        </label>
        {hint ? (
          <p className="text-xs leading-snug text-ds-text-3 mt-0.5 mb-1">{hint}</p>
        ) : (
          <div className="mb-1" />
        )}
      </div>
      <div
        className={`h-8 px-3 rounded-ds-sm border flex items-center text-[13px] font-medium select-none truncate ${READONLY_TONE_CLS[tone]}`}
      >
        {badge}
      </div>
    </div>
  );
}
