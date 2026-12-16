import { create } from "zustand";
import { displaySymbol } from "../lib/symbol";
import { DEFAULT_PARAMS, DEFAULT_ROTATION_PARAMS, ROTATION_NUMERIC_KEYS } from "../lib/types";
import type {
  AutoPoolAnalysis,
  PremiumAnalysis,
  RotationNumericKey,
  RotationPoolAnalysis,
  SpreadParams,
  StrategyView,
} from "../lib/types";

export type StrategyUiView = "list" | "pick" | "edit" | "analyze";
export type StrategyKind = "spread" | "rotation";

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

export type RotationDraft = {
  exA: string;
  accA: string;
  exB: string;
  accB: string;
  params: Record<RotationNumericKey, string>;
  autoProtectEnabled: boolean;
  enabled: boolean;
  recordOnly: boolean;
};

export type AnalyzeTarget =
  | { mode: "auto"; id: string; legs: string; pool: AutoPoolAnalysis }
  | { mode: "manual"; id: string; legs: string; result: PremiumAnalysis }
  | { mode: "rotation"; id: string; legs: string; pool: RotationPoolAnalysis };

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

function makeBlankRotationDraft(exA: string, exB: string): RotationDraft {
  const blankParams = Object.fromEntries(
    ROTATION_NUMERIC_KEYS.map((k) => [k, ""]),
  ) as Record<RotationNumericKey, string>;
  return {
    exA,
    accA: "",
    exB,
    accB: "",
    params: {
      ...blankParams,
      leverageA: "0",
      leverageB: "0",
      feeBpsA: "0",
      feeBpsB: "0",
    },
    autoProtectEnabled: DEFAULT_ROTATION_PARAMS.autoProtectEnabled,
    enabled: true,
    recordOnly: false,
  };
}

function makeEditRotationDraft(v: StrategyView): RotationDraft {
  const rp = { ...DEFAULT_ROTATION_PARAMS, ...(v.rotationParams ?? {}) };
  const params = Object.fromEntries(
    ROTATION_NUMERIC_KEYS.map((k) => [k, String(rp[k] ?? DEFAULT_ROTATION_PARAMS[k])]),
  ) as Record<RotationNumericKey, string>;
  return {
    exA: v.legA.exchangeId,
    accA: v.legA.accountId,
    exB: v.legB.exchangeId,
    accB: v.legB.accountId,
    params: {
      ...params,
      leverageA: "0",
      leverageB: "0",
      feeBpsA: String(rp.feeBpsA ?? 0),
      feeBpsB: String(rp.feeBpsB ?? 0),
    },
    autoProtectEnabled: rp.autoProtectEnabled ?? true,
    enabled: v.enabled,
    recordOnly: v.recordOnly,
  };
}

type S = {
  view: StrategyUiView;
  editingId: string | null;
  editingKind: StrategyKind;
  draft: StrategyDraft;
  initialDraftSnap: string;
  rotationDraft: RotationDraft;
  initialRotationSnap: string;
  analyzeTarget: AnalyzeTarget | null;
  openPick: () => void;
  openNew: (kind: StrategyKind, defaultExA: string, defaultExB: string) => void;
  openEdit: (
    instance: StrategyView,
    override?: Partial<Record<keyof SpreadParams, string>>,
  ) => void;
  openAnalyze: (target: AnalyzeTarget) => void;
  backToList: () => void;
  patchDraft: (partial: Partial<StrategyDraft>) => void;
  setParam: (key: keyof SpreadParams, value: string) => void;
  patchRotationDraft: (partial: Partial<RotationDraft>) => void;
  setRotationParam: (key: RotationNumericKey, value: string) => void;
};

const INITIAL_BLANK = makeBlankDraft("", "");
const INITIAL_ROTATION_BLANK = makeBlankRotationDraft("", "");

export const useStrategyUiStore = create<S>((set) => ({
  view: "list",
  editingId: null,
  editingKind: "spread",
  draft: INITIAL_BLANK,
  initialDraftSnap: JSON.stringify(INITIAL_BLANK),
  rotationDraft: INITIAL_ROTATION_BLANK,
  initialRotationSnap: JSON.stringify(INITIAL_ROTATION_BLANK),
  analyzeTarget: null,
  openPick: () => set({ view: "pick", editingId: null, analyzeTarget: null }),
  openNew: (kind, defaultExA, defaultExB) => {
    if (kind === "rotation") {
      const rotationDraft = makeBlankRotationDraft(defaultExA, defaultExB);
      set({
        view: "edit",
        editingId: null,
        editingKind: "rotation",
        rotationDraft,
        initialRotationSnap: JSON.stringify(rotationDraft),
      });
    } else {
      const draft = makeBlankDraft(defaultExA, defaultExB);
      set({
        view: "edit",
        editingId: null,
        editingKind: "spread",
        draft,
        initialDraftSnap: JSON.stringify(draft),
      });
    }
  },
  openEdit: (instance, override) => {
    if (instance.kind === "rotation") {
      const rotationDraft = makeEditRotationDraft(instance);
      set({
        view: "edit",
        editingId: instance.id,
        editingKind: "rotation",
        rotationDraft,
        initialRotationSnap: JSON.stringify(rotationDraft),
      });
    } else {
      const draft = makeEditDraft(instance, override);
      set({
        view: "edit",
        editingId: instance.id,
        editingKind: "spread",
        draft,
        initialDraftSnap: JSON.stringify(draft),
      });
    }
  },
  openAnalyze: (target) => set({ view: "analyze", analyzeTarget: target }),
  backToList: () =>
    set({
      view: "list",
      editingId: null,
      analyzeTarget: null,
      initialDraftSnap: JSON.stringify(INITIAL_BLANK),
      initialRotationSnap: JSON.stringify(INITIAL_ROTATION_BLANK),
    }),
  patchDraft: (partial) => set((s) => ({ draft: { ...s.draft, ...partial } })),
  setParam: (key, value) =>
    set((s) => ({ draft: { ...s.draft, params: { ...s.draft.params, [key]: value } } })),
  patchRotationDraft: (partial) =>
    set((s) => ({ rotationDraft: { ...s.rotationDraft, ...partial } })),
  setRotationParam: (key, value) =>
    set((s) => ({
      rotationDraft: {
        ...s.rotationDraft,
        params: { ...s.rotationDraft.params, [key]: value },
      },
    })),
}));
