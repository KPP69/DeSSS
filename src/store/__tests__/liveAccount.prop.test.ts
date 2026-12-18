import { describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { mergeBookUpdate, mergeLiveUpdate, useLiveStore } from "../useLiveStore";
import { useAccountStore } from "../useAccountStore";
import { bookFresh } from "../../hooks/useTradingData";
import { api } from "../../lib/tauri";
import type { AccountLive, AccountView, OrderBook } from "../../lib/types";

function makeAccount(id: string): AccountView {
  return {
    id,
    label: id,
    exchangeId: "hyperliquid",
    maskedIdentifier: "0x...1234",
    createdAt: 1000,
    updatedAt: 1000,
    status: "active",
    credentialConfigured: true,
    makerFeePct: 0.01,
    takerFeePct: 0.04,
  };
}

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

  it("P0-3b: mergeLiveUpdate does not overwrite authoritative positions when delayed ts <= 0 frame arrives", () => {
    const authoritative: AccountLive = {
      accountId: "acc-1",
      adapterId: "hyperliquid",
      status: "connected",
      latencyMs: 12,
      equityUsd: 10_000,
      availableUsd: 8_000,
      pnlUsd: 250,
      currency: "USD",
      positions: [
        { symbol: "BTC", side: "long", qty: 0.5, entryPrice: 90_000, markPrice: 90_500, unrealizedPnl: 250 },
      ],
      error: null,
      source: "ws",
      degraded: false,
      ts: 1_700_000_000_000,
    };
    const delayedZero: AccountLive = {
      ...authoritative,
      status: "connecting",
      equityUsd: 0,
      availableUsd: null,
      pnlUsd: null,
      positions: [],
      ts: 0,
    };
    const merged = mergeLiveUpdate(authoritative, delayedZero);
    expect(merged.positions).toEqual(authoritative.positions);
    expect(merged.equityUsd).toBe(10_000);
    expect(merged.ts).toBe(authoritative.ts);
  });

  it("mergeBookUpdate enforces monotonic ts and preserves non-empty BBO without bumping ts on empty reconnect frames", () => {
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
          let expectedTs = 0;
          let everHadBbo = false;
          for (const f of frames) {
            const next: OrderBook = {
              adapterId: "hyperliquid",
              symbol: "BTC",
              bids: f.empty ? [] : [[f.bid, 1]],
              asks: f.empty ? [] : [[f.bid + 1, 1]],
              ts: f.ts,
            };
            const acceptedTs = state == null || f.ts >= state.ts;
            const prevTs = state?.ts ?? 0;
            state = mergeBookUpdate(state, next);
            if (everHadBbo && f.empty) {
              // Empty reconnect frame over cached BBO must NOT bump ts
              expect(state.ts).toBe(prevTs);
            } else if (acceptedTs) {
              expectedTs = f.ts;
              expect(state.ts).toBe(expectedTs);
            } else {
              expect(state.ts).toBe(prevTs);
            }
            if (acceptedTs && !f.empty) everHadBbo = true;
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

  it("P0-3b: mergeBookUpdate does not mark a 5-minute-old cached book fresh on an empty reconnect frame", () => {
    const now = 1_700_000_300_000;
    const stalePrev: OrderBook = {
      adapterId: "hyperliquid",
      symbol: "BTC",
      bids: [[90_000, 1]],
      asks: [[90_010, 1]],
      ts: now - 300_000,
    };
    const emptyReconnect: OrderBook = {
      adapterId: "hyperliquid",
      symbol: "BTC",
      bids: [],
      asks: [],
      ts: now,
    };
    const merged = mergeBookUpdate(stalePrev, emptyReconnect);
    expect(merged.bids).toEqual(stalePrev.bids);
    expect(merged.asks).toEqual(stalePrev.asks);
    expect(merged.ts).toBe(stalePrev.ts);
    expect(bookFresh(merged, now)).toBe(false);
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

  it("P0-3b: stale in-flight fetchAll() cannot overwrite a newer remove(id) and resurrect a deleted account", async () => {
    let resolveSlowList!: (v: AccountView[]) => void;
    const slowListPromise = new Promise<AccountView[]>((r) => {
      resolveSlowList = r;
    });

    let callCount = 0;
    const listSpy = vi.spyOn(api, "listAccounts").mockImplementation(() => {
      callCount += 1;
      if (callCount === 1) return slowListPromise;
      return Promise.resolve([makeAccount("acc-keep")]);
    });
    const vaultSpy = vi.spyOn(api, "getVaultStatus").mockResolvedValue(null);
    const delSpy = vi.spyOn(api, "deleteAccount").mockResolvedValue(undefined);
    const liveSpy = vi.spyOn(api, "listAccountLive").mockResolvedValue([]);
    const connSpy = vi.spyOn(api, "connectAccount").mockRejectedValue(new Error("skip"));

    try {
      useAccountStore.setState({
        accounts: [makeAccount("acc-del"), makeAccount("acc-keep")],
      });

      // 1) Start a slow fetchAll() that will eventually return both accounts
      const slowFetch = useAccountStore.getState().fetchAll();

      // 2) While slowFetch is in flight, delete acc-del (which triggers a newer fetchAll)
      await useAccountStore.getState().remove("acc-del");
      expect(useAccountStore.getState().accounts.map((a) => a.id)).toEqual(["acc-keep"]);

      // 3) Now the stale slowFetch resolves with the deleted account still present
      resolveSlowList([makeAccount("acc-del"), makeAccount("acc-keep")]);
      await slowFetch;

      // Deleted account MUST NOT be resurrected
      expect(useAccountStore.getState().accounts.map((a) => a.id)).toEqual(["acc-keep"]);
    } finally {
      listSpy.mockRestore();
      vaultSpy.mockRestore();
      delSpy.mockRestore();
      liveSpy.mockRestore();
      connSpy.mockRestore();
    }
  });
});
