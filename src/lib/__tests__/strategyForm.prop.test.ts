import { describe, expect, it } from "vitest";
import fc from "fast-check";
import {
  DEFAULT_PARAMS,
  DEFAULT_ROTATION_PARAMS,
  ROTATION_NUMERIC_KEYS,
  type RotationFormValues,
  type StrategyFormValues,
} from "../types";
import { validateSpreadForm } from "../../components/strategy/spread/validate";
import { validateRotationForm } from "../../components/strategy/rotation/validate";
import { useStrategyUiStore } from "../../store/useStrategyUiStore";

function mkForm(overrides: Partial<StrategyFormValues> = {}): StrategyFormValues {
  const baseParams: Record<string, string> = {};
  for (const [k, v] of Object.entries(DEFAULT_PARAMS)) {
    baseParams[k] = String(v);
  }
  return {
    id: "s-1",
    kind: "spread",
    mode: "auto",
    legA: { exchangeId: "arcus", accountId: "acc-a", symbol: "" },
    legB: { exchangeId: "ondoperps", accountId: "acc-b", symbol: "" },
    params: baseParams as StrategyFormValues["params"],
    enabled: false,
    recordOnly: false,
    ...overrides,
  };
}

function mkRotationForm(overrides: Partial<RotationFormValues> = {}): RotationFormValues {
  const baseParams: Record<string, string> = {};
  for (const k of ROTATION_NUMERIC_KEYS) {
    baseParams[k] = String(DEFAULT_ROTATION_PARAMS[k]);
  }
  return {
    id: "r-1",
    legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "" },
    legB: { exchangeId: "entropy", accountId: "acc-b", symbol: "" },
    params: baseParams as RotationFormValues["params"],
    autoProtectEnabled: DEFAULT_ROTATION_PARAMS.autoProtectEnabled,
    enabled: false,
    recordOnly: false,
    ...overrides,
  };
}

describe("Strategy form real validation property tests", () => {
  it("validateSpreadForm enforces autoPoolSize integer bounds [0, 200] in BOTH auto and manual modes", () => {
    fc.assert(
      fc.property(
        fc.constantFrom<"auto" | "manual">("auto", "manual"),
        fc.integer({ min: -50, max: 350 }),
        (mode, poolSize) => {
          const base = mkForm({
            mode,
            legA: { exchangeId: "arcus", accountId: "acc-a", symbol: mode === "manual" ? "NVDA" : "" },
            legB: { exchangeId: "ondoperps", accountId: "acc-b", symbol: mode === "manual" ? "NVDA" : "" },
          });
          base.params.autoPoolSize = String(poolSize);
          const ranked =
            mode === "manual"
              ? [
                  {
                    baseSymbol: "NVDA",
                    symbolA: "NVDA-USD",
                    symbolB: "NVDA-USD.P",
                    spreadBps: 1,
                    maxLeverageA: 10,
                    maxLeverageB: 10,
                    maxLeverage: 10,
                    priceA: 130,
                    priceB: 130,
                    volume24hUsd: 1_000_000,
                  },
                ]
              : null;
          const res = validateSpreadForm(base, ranked, null, null);
          if (poolSize >= 0 && poolSize <= 200) {
            expect(res.ok).toBe(true);
          } else {
            expect(res.ok).toBe(false);
            if (!res.ok) expect(res.errors.autoPoolSize).toBeTruthy();
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  it("DEFAULT_PARAMS reflects updated Stage 1 defaults", () => {
    expect(DEFAULT_PARAMS.marginPerLegUsd).toBe(10);
    expect(DEFAULT_PARAMS.autoPoolSize).toBe(200);
    expect(DEFAULT_PARAMS.upperBps).toBe(10);
    expect(DEFAULT_PARAMS.lowerBps).toBe(10);
    expect(DEFAULT_PARAMS.legSlippageBps).toBe(20);
    expect(DEFAULT_PARAMS.hedgeSlippageBps).toBe(20);
    expect(DEFAULT_PARAMS.autoMinUpperBps).toBe(4);
    expect(DEFAULT_PARAMS.autoMinLowerBps).toBe(4);
    expect(DEFAULT_PARAMS.orderSliceFrac).toBe(0.5);
    expect(DEFAULT_PARAMS.inventoryFloorFrac).toBe(0);
    expect(DEFAULT_PARAMS.inventoryScaleBps).toBe(5);
  });

  it("P0-15: validateSpreadForm rejects new manual save while ranked===null and preserves existing suffixed symbols", () => {
    const baseParams: Record<string, string> = {};
    for (const [k, v] of Object.entries(DEFAULT_PARAMS)) {
      baseParams[k] = String(v);
    }
    const form: StrategyFormValues = {
      id: "s-1",
      kind: "spread",
      mode: "manual",
      legA: { exchangeId: "arcus", accountId: "acc-a", symbol: "NVDA" },
      legB: { exchangeId: "ondoperps", accountId: "acc-b", symbol: "NVDA" },
      params: baseParams as StrategyFormValues["params"],
      enabled: false,
      recordOnly: false,
    };
    // Without existingInstance and ranked === null, must NOT strip suffixes via fallback.
    const rejected = validateSpreadForm(form, null, null, null);
    expect(rejected.ok).toBe(false);

    // With matching existingInstance and ranked === null, preserves exact wire suffixes.
    const preserved = validateSpreadForm(form, null, null, {
      legA: { exchangeId: "arcus", symbol: "NVDA-USD" },
      legB: { exchangeId: "ondoperps", symbol: "NVDA-USD.P" },
    });
    expect(preserved.ok).toBe(true);
    if (preserved.ok) {
      expect(preserved.input.legA.symbol).toBe("NVDA-USD");
      expect(preserved.input.legB.symbol).toBe("NVDA-USD.P");
    }
  });

  it("validateSpreadForm enforces orderSliceFrac in (0, 1]", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.double({ min: -10, max: 0, noNaN: true }),
          fc.double({ min: 1.001, max: 10, noNaN: true }),
        ),
        (badSlice) => {
          const form = mkForm();
          form.params.orderSliceFrac = String(badSlice);
          const res = validateSpreadForm(form, null, null);
          expect(res.ok).toBe(false);
        },
      ),
      { numRuns: 100 },
    );
  });

  it("validateSpreadForm rejects choosing the same accountId for legA and legB", () => {
    fc.assert(
      fc.property(fc.string({ minLength: 1, maxLength: 24 }), (sameAcc) => {
        const res = validateSpreadForm(
          mkForm({
            legA: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "" },
            legB: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "" },
          }),
          null,
          null,
        );
        expect(res.ok).toBe(false);
      }),
      { numRuns: 50 },
    );
  });

  it("validateRotationForm accepts defaults and emits kind=rotation, mode=auto, leverageA/B=0", () => {
    const res = validateRotationForm(mkRotationForm());
    expect(res.ok).toBe(true);
    if (res.ok) {
      expect(res.input.kind).toBe("rotation");
      expect(res.input.mode).toBe("auto");
      expect(res.input.legA.symbol).toBe("");
      expect(res.input.legB.symbol).toBe("");
      expect(res.input.rotationParams?.leverageA).toBe(0);
      expect(res.input.rotationParams?.leverageB).toBe(0);
      expect(res.input.rotationParams?.autoProtectEnabled).toBe(true);
    }
  });

  it("validateRotationForm matches backend RotationParams::validate() bounds for minLiqDistancePct and positive bps fields", () => {
    fc.assert(
      fc.property(fc.double({ min: -20, max: 150, noNaN: true }), (liqPct) => {
        const form = mkRotationForm();
        form.params.minLiqDistancePct = String(liqPct);
        const res = validateRotationForm(form);
        if (liqPct >= 0.5 && liqPct <= 50) {
          expect(res.ok).toBe(true);
        } else {
          expect(res.ok).toBe(false);
          if (!res.ok) expect(res.errors.minLiqDistancePct).toBeTruthy();
        }
      }),
      { numRuns: 150 },
    );

    fc.assert(
      fc.property(
        fc.constantFrom<"maxRoundTripCostBps" | "legSlippageBps" | "hedgeSlippageBps">(
          "maxRoundTripCostBps",
          "legSlippageBps",
          "hedgeSlippageBps",
        ),
        fc.double({ min: -50, max: 700, noNaN: true }),
        (field, val) => {
          const form = mkRotationForm();
          form.params[field] = String(val);
          const res = validateRotationForm(form);
          if (val > 0 && val <= 500) {
            expect(res.ok).toBe(true);
          } else {
            expect(res.ok).toBe(false);
            if (!res.ok) expect(res.errors[field]).toBeTruthy();
          }
        },
      ),
      { numRuns: 150 },
    );

    // Explicit boundary checks for 0 on strictly positive fields
    for (const field of ["maxRoundTripCostBps", "legSlippageBps", "hedgeSlippageBps"] as const) {
      const zeroForm = mkRotationForm();
      zeroForm.params[field] = "0";
      expect(validateRotationForm(zeroForm).ok).toBe(false);
    }

    const sameAcc = validateRotationForm(
      mkRotationForm({
        legA: { exchangeId: "hyperliquid", accountId: "dup-1", symbol: "" },
        legB: { exchangeId: "entropy", accountId: "dup-1", symbol: "" },
      }),
    );
    expect(sameAcc.ok).toBe(false);
  });

  it("useStrategyUiStore supports pick -> edit (spread & rotation) -> backToList and persists dirty snapshots", () => {
    const store = useStrategyUiStore.getState();
    store.openPick();
    expect(useStrategyUiStore.getState().view).toBe("pick");

    store.openNew("spread", "hyperliquid", "entropy");
    expect(useStrategyUiStore.getState().view).toBe("edit");
    expect(useStrategyUiStore.getState().editingKind).toBe("spread");
    const snap0 = useStrategyUiStore.getState().initialDraftSnap;
    expect(JSON.stringify(useStrategyUiStore.getState().draft)).toBe(snap0);
    useStrategyUiStore.getState().patchDraft({ symbol: "BTC" });
    expect(useStrategyUiStore.getState().initialDraftSnap).toBe(snap0);
    expect(JSON.stringify(useStrategyUiStore.getState().draft)).not.toBe(snap0);

    store.openNew("rotation", "hyperliquid", "entropy");
    expect(useStrategyUiStore.getState().view).toBe("edit");
    expect(useStrategyUiStore.getState().editingKind).toBe("rotation");
    const rotSnap0 = useStrategyUiStore.getState().initialRotationSnap;
    expect(JSON.stringify(useStrategyUiStore.getState().rotationDraft)).toBe(rotSnap0);
    useStrategyUiStore.getState().setRotationParam("minFundingAprPct", "25");
    expect(useStrategyUiStore.getState().initialRotationSnap).toBe(rotSnap0);
    expect(JSON.stringify(useStrategyUiStore.getState().rotationDraft)).not.toBe(rotSnap0);

    useStrategyUiStore.getState().backToList();
    expect(useStrategyUiStore.getState().view).toBe("list");
  });
});
