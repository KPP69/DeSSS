import { create } from "zustand";
import { displaySymbol } from "../lib/symbol";
import { DEFAULT_INSTANT_PARAMS, DEFAULT_PARAMS, PARAM_KEYS } from "../lib/types";
import type {
  InstantParams,
  PremiumAnalysis,
  NumericSpreadParamKey,
  SpreadParams,
  StrategyView,
} from "../lib/types";

export type StrategyUiView = "list" | "pick" | "edit" | "analyze";

export type StrategyDraft = {
  mode: "manual" | "auto";
  exA: string;
  accA: string;
  exB: string;
  accB: string;
  symbol: string;
  /** Single unified leverage input written to both leverageA & leverageB on save. */
  leverage: string;
  params: Record<NumericSpreadParamKey, string>;
  liquidityFilterEnabled: boolean;
  instantParams: Record<keyof InstantParams, string>;
  enabled: boolean;
  recordOnly: boolean;
};

export type AnalyzeTarget = {
  id: string;
  legs: string;
  result: PremiumAnalysis;
};

const toStrings = <T extends Record<string, number | undefined>>(p: T): Record<keyof T, string> =>
  Object.fromEntries(
    Object.entries(p).map(([k, v]) => [k, v == null ? "" : String(v)]),
  ) as Record<keyof T, string>;

const toBlankStrings = <T extends Record<string, number | undefined>>(p: T): Record<keyof T, string> =>
  Object.fromEntries(Object.keys(p).map((k) => [k, ""])) as Record<keyof T, string>;

function makeBlankDraft(exA: string, exB: string): StrategyDraft {
  return {
    mode: "manual",
    exA,
    accA: "",
    exB,
    accB: "",
    symbol: "",
    leverage: "",
    params: Object.fromEntries(PARAM_KEYS.map((k) => [k, ""])) as Record<NumericSpreadParamKey, string>,
    liquidityFilterEnabled: DEFAULT_PARAMS.liquidityFilterEnabled ?? true,
    instantParams: toBlankStrings(DEFAULT_INSTANT_PARAMS),
    enabled: true,
    recordOnly: false,
  };
}

function makeEditDraft(
  v: StrategyView,
  override?: Partial<Record<NumericSpreadParamKey, string>>,
): StrategyDraft {
  const numericMerged = Object.fromEntries(
    PARAM_KEYS.map((k) => {
      const val = (v.params as Record<string, unknown>)[k] ?? (DEFAULT_PARAMS as Record<string, unknown>)[k];
      return [k, val == null ? "" : String(val)];
    }),
  ) as Record<NumericSpreadParamKey, string>;
  const merged = { ...numericMerged, ...override };
  const instantParams = v.instantParams
    ? toStrings({ ...DEFAULT_INSTANT_PARAMS, ...v.instantParams })
    : toBlankStrings(DEFAULT_INSTANT_PARAMS);
  const levNum = v.params.leverageA || v.params.leverageB || 0;
  return {
    mode: v.mode ?? "manual",
    exA: v.legA.exchangeId,
    accA: v.legA.accountId,
    exB: v.legB.exchangeId,
    accB: v.legB.accountId,
    symbol: v.legA.symbol ? displaySymbol(v.legA.symbol) : "",
    leverage: v.mode === "auto" ? "" : String(levNum || 1),
    params: merged,
    liquidityFilterEnabled: v.params.liquidityFilterEnabled ?? true,
    instantParams,
    enabled: v.enabled,
    recordOnly: v.recordOnly,
  };
}

type S = {
  view: StrategyUiView;
  editingId: string | null;
  selectedKind: string;
  draft: StrategyDraft;
  analyzeTarget: AnalyzeTarget | null;
  openPick: () => void;
  selectKind: (kind: string, defaultExA: string, defaultExB: string) => void;
  openEdit: (
    instance: StrategyView,
    override?: Partial<Record<NumericSpreadParamKey, string>>,
  ) => void;
  openAnalyze: (target: AnalyzeTarget) => void;
  backToList: () => void;
  patchDraft: (partial: Partial<StrategyDraft>) => void;
  setParam: (key: NumericSpreadParamKey, value: string) => void;
  setInstantParam: (key: keyof InstantParams, value: string) => void;
};

export const useStrategyUiStore = create<S>((set) => ({
  view: "list",
  editingId: null,
  selectedKind: "spread",
  draft: makeBlankDraft("hyperliquid", "entropy"),
  analyzeTarget: null,
  openPick: () => set({ view: "pick", editingId: null }),
  selectKind: (kind, defaultExA, defaultExB) =>
    set({
      view: "edit",
      editingId: null,
      selectedKind: kind,
      draft: makeBlankDraft(defaultExA, defaultExB),
    }),
  openEdit: (instance, override) =>
    set({
      view: "edit",
      editingId: instance.id,
      selectedKind: instance.kind,
      draft: makeEditDraft(instance, override),
    }),
  openAnalyze: (target) => set({ view: "analyze", analyzeTarget: target }),
  backToList: () => set({ view: "list", editingId: null, analyzeTarget: null }),
  patchDraft: (partial) => set((s) => ({ draft: { ...s.draft, ...partial } })),
  setParam: (key, value) =>
    set((s) => ({ draft: { ...s.draft, params: { ...s.draft.params, [key]: value } } })),
  setInstantParam: (key, value) =>
    set((s) => ({
      draft: {
        ...s.draft,
        instantParams: { ...s.draft.instantParams, [key]: value },
      },
    })),
}));
