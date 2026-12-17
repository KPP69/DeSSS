import { create } from "zustand";
import { displaySymbol } from "../lib/symbol";
import { DEFAULT_PARAMS, DEFAULT_ROTATION_PARAMS } from "../lib/types";
import type {
  AutoPoolAnalysis,
  MakerLegMode,
  PremiumAnalysis,
  RotationNumericParamKey,
  RotationSignalReport,
  SpreadParams,
  StrategyView,
} from "../lib/types";
import { ROTATION_NUMERIC_KEYS } from "../components/strategy/rotation/validate";

type StrategyUiView = "list" | "pick" | "edit" | "analyze";
export type StrategyKind = "spread" | "rotation";

type StrategyDraft = {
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
  params: Record<RotationNumericParamKey, string>;
  makerLegMode: MakerLegMode;
  protectOrders: boolean;
  enabled: boolean;
  recordOnly: boolean;
};

export type AnalyzeTarget =
  | { mode: "auto"; id: string; legs: string; pool: AutoPoolAnalysis }
  | { mode: "manual"; id: string; legs: string; result: PremiumAnalysis }
  | { mode: "rotation"; id: string; legs: string; report: RotationSignalReport };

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
  const params = Object.fromEntries(
    ROTATION_NUMERIC_KEYS.map((k) => [k, ""]),
  ) as Record<RotationNumericParamKey, string>;
  return {
    exA,
    accA: "",
    exB,
    accB: "",
    params,
    makerLegMode: DEFAULT_ROTATION_PARAMS.makerLegMode,
    protectOrders: DEFAULT_ROTATION_PARAMS.protectOrders,
    enabled: true,
    recordOnly: false,
  };
}

function makeEditRotationDraft(v: StrategyView): RotationDraft {
  const src = { ...DEFAULT_ROTATION_PARAMS, ...(v.rotationParams ?? {}) };
  const params = Object.fromEntries(
    ROTATION_NUMERIC_KEYS.map((k) => [k, String(src[k])]),
  ) as Record<RotationNumericParamKey, string>;
  return {
    exA: v.legA.exchangeId,
    accA: v.legA.accountId,
    exB: v.legB.exchangeId,
    accB: v.legB.accountId,
    params,
    makerLegMode: src.makerLegMode,
    protectOrders: src.protectOrders,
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
  openNew: (defaultExA: string, defaultExB: string) => void;
  openNewRotation: (defaultExA: string, defaultExB: string) => void;
  openEdit: (
    instance: StrategyView,
    override?: Partial<Record<keyof SpreadParams, string>>,
  ) => void;
  openAnalyze: (target: AnalyzeTarget) => void;
  backToList: () => void;
  patchDraft: (partial: Partial<StrategyDraft>) => void;
  setParam: (key: keyof SpreadParams, value: string) => void;
  patchRotationDraft: (partial: Partial<RotationDraft>) => void;
  setRotationParam: (key: RotationNumericParamKey, value: string) => void;
};

const INITIAL_BLANK = makeBlankDraft("", "");
const INITIAL_ROT_BLANK = makeBlankRotationDraft("", "");

export const useStrategyUiStore = create<S>((set) => ({
  view: "list",
  editingId: null,
  editingKind: "spread",
  draft: INITIAL_BLANK,
  initialDraftSnap: JSON.stringify(INITIAL_BLANK),
  rotationDraft: INITIAL_ROT_BLANK,
  initialRotationSnap: JSON.stringify(INITIAL_ROT_BLANK),
  analyzeTarget: null,
  openPick: () => set({ view: "pick", editingId: null, analyzeTarget: null }),
  openNew: (defaultExA, defaultExB) => {
    const draft = makeBlankDraft(defaultExA, defaultExB);
    set({
      view: "edit",
      editingId: null,
      editingKind: "spread",
      draft,
      initialDraftSnap: JSON.stringify(draft),
    });
  },
  openNewRotation: (defaultExA, defaultExB) => {
    const rotationDraft = makeBlankRotationDraft(defaultExA, defaultExB);
    set({
      view: "edit",
      editingId: null,
      editingKind: "rotation",
      rotationDraft,
      initialRotationSnap: JSON.stringify(rotationDraft),
    });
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
      return;
    }
    const draft = makeEditDraft(instance, override);
    set({
      view: "edit",
      editingId: instance.id,
      editingKind: "spread",
      draft,
      initialDraftSnap: JSON.stringify(draft),
    });
  },
  openAnalyze: (target) => set({ view: "analyze", analyzeTarget: target }),
  backToList: () => set({ view: "list", editingId: null, analyzeTarget: null }),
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
