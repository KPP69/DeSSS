import { create } from "zustand";
import { displaySymbol } from "../lib/symbol";
import { DEFAULT_PARAMS } from "../lib/types";
import type {
  AutoPoolAnalysis,
  PremiumAnalysis,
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
  params: Record<keyof SpreadParams, string>;
  enabled: boolean;
  recordOnly: boolean;
};

export type AnalyzeTarget =
  | { mode: "auto"; id: string; legs: string; pool: AutoPoolAnalysis }
  | { mode: "manual"; id: string; legs: string; result: PremiumAnalysis };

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
    params: toBlankStrings(DEFAULT_PARAMS),
    enabled: true,
    recordOnly: false,
  };
}

function makeEditDraft(
  v: StrategyView,
  override?: Partial<Record<keyof SpreadParams, string>>,
): StrategyDraft {
  const merged = { ...toStrings({ ...DEFAULT_PARAMS, ...v.params }), ...override };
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
    enabled: v.enabled,
    recordOnly: v.recordOnly,
  };
}

type S = {
  view: StrategyUiView;
  editingId: string | null;
  draft: StrategyDraft;
  initialDraftSnap: string;
  analyzeTarget: AnalyzeTarget | null;
  openPick: () => void;
  openNew: (defaultExA: string, defaultExB: string) => void;
  openEdit: (
    instance: StrategyView,
    override?: Partial<Record<keyof SpreadParams, string>>,
  ) => void;
  openAnalyze: (target: AnalyzeTarget) => void;
  backToList: () => void;
  patchDraft: (partial: Partial<StrategyDraft>) => void;
  setParam: (key: keyof SpreadParams, value: string) => void;
};

const INITIAL_BLANK = makeBlankDraft("", "");

export const useStrategyUiStore = create<S>((set) => ({
  view: "list",
  editingId: null,
  draft: INITIAL_BLANK,
  initialDraftSnap: JSON.stringify(INITIAL_BLANK),
  analyzeTarget: null,
  openPick: () => set({ view: "pick", editingId: null, analyzeTarget: null }),
  openNew: (defaultExA, defaultExB) => {
    const draft = makeBlankDraft(defaultExA, defaultExB);
    set({
      view: "edit",
      editingId: null,
      draft,
      initialDraftSnap: JSON.stringify(draft),
    });
  },
  openEdit: (instance, override) => {
    const draft = makeEditDraft(instance, override);
    set({
      view: "edit",
      editingId: instance.id,
      draft,
      initialDraftSnap: JSON.stringify(draft),
    });
  },
  openAnalyze: (target) => set({ view: "analyze", analyzeTarget: target }),
  backToList: () =>
    set({
      view: "list",
      editingId: null,
      analyzeTarget: null,
      initialDraftSnap: JSON.stringify(INITIAL_BLANK),
    }),
  patchDraft: (partial) => set((s) => ({ draft: { ...s.draft, ...partial } })),
  setParam: (key, value) =>
    set((s) => ({ draft: { ...s.draft, params: { ...s.draft.params, [key]: value } } })),
}));
