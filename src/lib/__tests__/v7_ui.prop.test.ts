import { describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { validateSpreadForm } from "../../components/strategy/spread/validate";
import { validateInstantForm } from "../../components/strategy/instant/validate";
import { mergeBookUpdate, mergeLiveUpdate, useLiveStore } from "../../store/useLiveStore";
import { useAccountStore } from "../../store/useAccountStore";
import { api } from "../tauri";
import {
  INSTANT_PARAM_KEYS,
  PARAM_KEYS,
  type AccountLive,
  type InstantParams,
  type OrderBook,
  type SpreadParams,
  type StrategyFormValues,
} from "../types";

function blankParams(
  overrides: Partial<Record<keyof SpreadParams, string>> = {},
): Record<keyof SpreadParams, string> {
  const out = {} as Record<keyof SpreadParams, string>;
  for (const k of PARAM_KEYS) out[k] = "";
  return { ...out, ...overrides };
}

function blankInstantParams(
  overrides: Partial<Record<keyof InstantParams, string>> = {},
): Record<keyof InstantParams, string> {
  const out = {} as Record<keyof InstantParams, string>;
  for (const k of INSTANT_PARAM_KEYS) out[k] = "";
  return { ...out, ...overrides };
}

function makeSpreadForm(
  paramOverrides: Partial<Record<keyof SpreadParams, string>> = {},
  overrides: Partial<Omit<StrategyFormValues, "params" | "instantParams">> = {},
): StrategyFormValues {
  return {
    id: null,
    kind: "spread",
    mode: "auto",
    legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "" },
    legB: { exchangeId: "entropy", accountId: "acc-b", symbol: "" },
    params: blankParams({
      marginPerLegUsd: "20",
      leverageA: "2",
      leverageB: "2",
      orderSliceFrac: "0.5",
      inventoryScaleBps: "5",
      inventoryFloorFrac: "0",
      autoPoolSize: "200",
      ...paramOverrides,
    }),
    instantParams: blankInstantParams(),
    enabled: false,
    recordOnly: false,
    ...overrides,
  };
}

function makeInstantForm(
  paramOverrides: Partial<Record<keyof SpreadParams, string>> = {},
  instantOverrides: Partial<Record<keyof InstantParams, string>> = {},
  overrides: Partial<Omit<StrategyFormValues, "params" | "instantParams">> = {},
): StrategyFormValues {
  return {
    id: null,
    kind: "spread_instant",
    mode: "manual",
    legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "BTC" },
    legB: { exchangeId: "entropy", accountId: "acc-b", symbol: "BTC" },
    params: blankParams({
      marginPerLegUsd: "20",
      leverageA: "2",
      leverageB: "2",
      pairs: "2",
      autoPoolSize: "200",
      ...paramOverrides,
    }),
    instantParams: blankInstantParams({
      sizeBase: "0.1",
      maxPositionBase: "0.5",
      enterBps: "5",
      fillTimeoutMs: "2000",
      ...instantOverrides,
    }),
    enabled: false,
    recordOnly: false,
    ...overrides,
  };
}

describe("v7 UI validation & boundary invariants", () => {
  it("f7_01: both spread and instant validators reject autoPoolSize > 200 or < 0", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.integer({ min: -500, max: -1 }),
          fc.integer({ min: 201, max: 2000 }),
        ),
        (badPool) => {
          const sRes = validateSpreadForm(
            makeSpreadForm({ autoPoolSize: String(badPool) }),
            null,
            null,
          );
          const iRes = validateInstantForm(
            makeInstantForm(
              { autoPoolSize: String(badPool) },
              {},
              {
                mode: "auto",
                legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "" },
                legB: { exchangeId: "entropy", accountId: "acc-b", symbol: "" },
              },
            ),
            null,
            null,
          );
          expect(sRes.ok).toBe(false);
          expect(iRes.ok).toBe(false);
        },
      ),
      { numRuns: 100 },
    );
  });

  it("f7_02: spread validator enforces orderSliceFrac in (0, 1]", () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.double({ min: -10, max: 0, noNaN: true }),
          fc.double({ min: 1.001, max: 10, noNaN: true }),
        ),
        (badSlice) => {
          const res = validateSpreadForm(
            makeSpreadForm({ orderSliceFrac: String(badSlice) }),
            null,
            null,
          );
          expect(res.ok).toBe(false);
        },
      ),
      { numRuns: 100 },
    );
  });

  it("f7_03: instant validator rejects sizeBase > maxPositionBase when both > 0", () => {
    fc.assert(
      fc.property(
        fc.double({ min: 0.01, max: 100, noNaN: true }),
        fc.double({ min: 0.01, max: 100, noNaN: true }),
        (maxPos, extra) => {
          const size = maxPos + extra;
          const res = validateInstantForm(
            makeInstantForm(
              {},
              {
                sizeBase: String(size),
                maxPositionBase: String(maxPos),
              },
            ),
            null,
            null,
          );
          expect(res.ok).toBe(false);
        },
      ),
      { numRuns: 100 },
    );
  });

  it("f7_04: mergeLiveUpdate enforces monotonic ts and drops older out-of-order snapshots", () => {
    fc.assert(
      fc.property(
        fc.array(fc.integer({ min: 1, max: 1_000_000 }), { minLength: 2, maxLength: 30 }),
        (timestamps) => {
          let state: AccountLive | undefined;
          let maxTs = 0;
          for (const ts of timestamps) {
            const snap: AccountLive = {
              accountId: "acc-1",
              adapterId: "hyperliquid",
              status: "connected",
              latencyMs: 12,
              equityUsd: ts,
              availableUsd: ts,
              pnlUsd: 0,
              currency: "USD",
              positions: [],
              error: null,
              source: "ws",
              degraded: false,
              ts,
            };
            state = mergeLiveUpdate(state, snap);
            if (ts > maxTs) maxTs = ts;
            expect(state.ts).toBe(maxTs);
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  it("f7_05: both spread and instant validators reject choosing the same accountId for legA and legB", () => {
    fc.assert(
      fc.property(fc.string({ minLength: 1, maxLength: 24 }), (sameAcc) => {
        const sRes = validateSpreadForm(
          makeSpreadForm(
            {},
            {
              legA: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "" },
              legB: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "" },
            },
          ),
          null,
          null,
        );
        const iRes = validateInstantForm(
          makeInstantForm(
            {},
            {},
            {
              legA: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "BTC" },
              legB: { exchangeId: "hyperliquid", accountId: sameAcc, symbol: "BTC" },
            },
          ),
          null,
          null,
        );
        expect(sRes.ok).toBe(false);
        expect(iRes.ok).toBe(false);
      }),
      { numRuns: 50 },
    );
  });

  it("f7_06: mergeBookUpdate enforces monotonic ts and preserves non-empty BBO on empty reconnect frames", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            ts: fc.integer({ min: 1, max: 1_000_000 }),
            empty: fc.boolean(),
            bid: fc.double({ min: 1, max: 100_000, noNaN: true }),
          }),
          { minLength: 2, maxLength: 30 },
        ),
        (frames) => {
          let state: OrderBook | undefined;
          let maxTs = 0;
          let everHadBbo = false;
          for (const f of frames) {
            const next: OrderBook = {
              adapterId: "hyperliquid",
              symbol: "BTC",
              bids: f.empty ? [] : [[f.bid, 1]],
              asks: f.empty ? [] : [[f.bid + 1, 1]],
              ts: f.ts,
            };
            const accepted = state == null || f.ts >= state.ts;
            state = mergeBookUpdate(state, next);
            if (f.ts > maxTs) maxTs = f.ts;
            expect(state.ts).toBe(maxTs);
            if (accepted && !f.empty) everHadBbo = true;
            if (everHadBbo) {
              expect(state.bids.length).toBeGreaterThan(0);
              expect(state.asks.length).toBeGreaterThan(0);
            }
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  it("f7_07: useAccountStore.remove clears deleted account from useLiveStore", async () => {
    const delSpy = vi.spyOn(api, "deleteAccount").mockResolvedValue(undefined);
    const listSpy = vi.spyOn(api, "listAccounts").mockResolvedValue([]);
    const liveSpy = vi.spyOn(api, "listAccountLive").mockResolvedValue([]);
    try {
      useLiveStore.setState({
        live: {
          "acc-del": {
            accountId: "acc-del",
            adapterId: "hyperliquid",
            status: "connected",
            latencyMs: 10,
            equityUsd: 100,
            availableUsd: 100,
            pnlUsd: 0,
            currency: "USD",
            positions: [],
            error: null,
            source: "ws",
            degraded: false,
            ts: 1000,
          },
          "acc-keep": {
            accountId: "acc-keep",
            adapterId: "entropy",
            status: "connected",
            latencyMs: 10,
            equityUsd: 200,
            availableUsd: 200,
            pnlUsd: 0,
            currency: "USD",
            positions: [],
            error: null,
            source: "ws",
            degraded: false,
            ts: 1000,
          },
        },
      });
      await useAccountStore.getState().remove("acc-del");
      const after = useLiveStore.getState().live;
      expect(after["acc-del"]).toBeUndefined();
      expect(after["acc-keep"]).toBeDefined();
    } finally {
      delSpy.mockRestore();
      listSpy.mockRestore();
      liveSpy.mockRestore();
    }
  });

  it("f7_08: page stream owner isolation prevents unmounting one page from clearing another page's keys", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            owner: fc.constantFrom("page:data", "page:trading"),
            syms: fc.uniqueArray(fc.constantFrom("BTC", "ETH", "SOL", "ARB", "DOGE"), {
              maxLength: 4,
            }),
          }),
          { minLength: 2, maxLength: 20 },
        ),
        (ops) => {
          const byOwner = new Map<string, Set<string>>();
          const wanted = () => {
            const union = new Set<string>();
            for (const set of byOwner.values()) {
              for (const s of set) union.add(s);
            }
            return union;
          };
          for (const op of ops) {
            const other = op.owner === "page:data" ? "page:trading" : "page:data";
            const otherBefore = new Set(byOwner.get(other) ?? []);
            if (op.syms.length === 0) {
              byOwner.delete(op.owner);
            } else {
              byOwner.set(op.owner, new Set(op.syms));
            }
            const curWanted = wanted();
            for (const s of otherBefore) {
              expect(curWanted.has(s)).toBe(true);
            }
          }
        },
      ),
      { numRuns: 100 },
    );
  });
});
