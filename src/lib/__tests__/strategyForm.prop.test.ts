import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { DEFAULT_PARAMS, type StrategyFormValues } from "../types";
import { validateSpreadForm } from "../../components/strategy/spread/validate";

/** Mirrors StrategyEditor integer-only input sanitizer. */
function sanitizeIntegerInput(raw: string): string {
  return raw.replace(/[^0-9]/g, "");
}

/** Mirrors backend SpreadParams::effective_auto_pool_size & frontend validation bounds. */
function effectiveAutoPoolSize(n: number): number {
  if (!Number.isFinite(n) || n <= 0) return 200;
  return Math.min(200, Math.max(1, Math.trunc(n)));
}

function isValidAutoPoolSize(n: number): boolean {
  return Number.isInteger(n) && n >= 0 && n <= 200;
}

describe("Stage 1 strategy form property tests (P10)", () => {
  it("integer-only sanitizer strips decimals, signs, and all non-digits", () => {
    fc.assert(
      fc.property(fc.string(), (raw) => {
        const cleaned = sanitizeIntegerInput(raw);
        expect(/^[0-9]*$/.test(cleaned)).toBe(true);
        expect(cleaned.includes(".")).toBe(false);
        expect(cleaned.includes("-")).toBe(false);
      }),
      { numRuns: 300 },
    );
  });

  it("valid autoPoolSize values match backend effective_auto_pool_size identically", () => {
    fc.assert(
      fc.property(fc.integer({ min: -50, max: 350 }), (n) => {
        if (isValidAutoPoolSize(n)) {
          expect(effectiveAutoPoolSize(n)).toBe(n === 0 ? 200 : n);
        } else {
          const eff = effectiveAutoPoolSize(n);
          expect(eff).toBeGreaterThanOrEqual(1);
          expect(eff).toBeLessThanOrEqual(200);
        }
      }),
      { numRuns: 300 },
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
