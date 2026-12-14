import { describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { mergeBookUpdate, mergeLiveUpdate, useLiveStore } from "../useLiveStore";
import { useAccountStore } from "../useAccountStore";
import { api } from "../../lib/tauri";
import type { AccountLive, OrderBook } from "../../lib/types";

describe("useLiveStore & useAccountStore property invariants", () => {
  it("mergeLiveUpdate enforces monotonic ts and drops older out-of-order snapshots", () => {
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

  it("mergeBookUpdate enforces monotonic ts and preserves non-empty BBO on empty reconnect frames", () => {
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

  it("useAccountStore.remove clears deleted account from useLiveStore", async () => {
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
});
