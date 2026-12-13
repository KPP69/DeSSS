import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { DEFAULT_PARAMS, type StrategyFormValues } from "../types";
import { validateSpreadForm } from "../../components/strategy/spread/validate";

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
});
