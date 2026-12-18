import { describe, it, expect } from "vitest";
import fc from "fast-check";
import { MAX_ORDER_QUEUE, sameOrder, useLiveStore } from "../useLiveStore";
import { applyOrderUpdates } from "../../hooks/useTradingData";
import type { OrderInfo, OrderStatus } from "../../lib/types";

function mkOrder(overrides: Partial<OrderInfo> = {}): OrderInfo {
  return {
    orderId: "",
    clientOrderId: "0x01",
    exchangeId: "hyperliquid",
    accountId: "acc-1",
    symbol: "BTC",
    side: "buy",
    orderType: "ioc",
    status: "submitted",
    price: 90000,
    quantity: 0.1,
    filledQuantity: 0,
    remainingQuantity: 0.1,
    averageFillPrice: null,
    triggerPx: null,
    tpsl: null,
    error: null,
    origin: "strategy:s1",
    createdAt: 1000,
    updatedAt: 1000,
    ...overrides,
  };
}

describe("useLiveStore order update queue & H16/H17/P11 reducer", () => {
  it("preserves every distinct back-to-back order://update in FIFO order up to cap", () => {
    fc.assert(
      fc.property(
        fc.uniqueArray(fc.uuid(), { minLength: 1, maxLength: 30 }),
        fc.array(
          fc.constantFrom<OrderStatus>("open", "filled", "canceled", "partially_filled"),
          { minLength: 30, maxLength: 30 },
        ),
        (ids, statuses) => {
          useLiveStore.getState().drainOrderUpdates();
          useLiveStore.getState().consumeOrderFillFlag();
          ids.forEach((id, i) => {
            const st = statuses[i];
            useLiveStore.getState().pushOrderUpdate(
              mkOrder({
                orderId: id,
                clientOrderId: id,
                status: st,
                filledQuantity: st === "filled" ? 0.1 : 0,
                remainingQuantity: st === "filled" ? 0 : 0.1,
                averageFillPrice: 90000,
              }),
            );
          });
          const drained = useLiveStore.getState().drainOrderUpdates();
          expect(drained.length).toBe(ids.length);
          expect(drained.map((d) => d.orderId)).toEqual(ids);
          expect(useLiveStore.getState().drainOrderUpdates().length).toBe(0);
        },
      ),
      { numRuns: 50 },
    );
  });

  it("H16: dual-key applyOrderUpdates leaves zero duplicate rows or ghost open orders when orderId arrives", () => {
    fc.assert(
      fc.property(
        fc.uniqueArray(fc.uuid(), { minLength: 1, maxLength: 20 }),
        fc.array(
          fc.constantFrom<OrderStatus>("filled", "canceled", "expired", "rejected"),
          { minLength: 20, maxLength: 20 },
        ),
        (cloids, terminalStatuses) => {
          // Phase 1: initial `submitted` events with empty `orderId: ""`
          const initialBatch = cloids.map((c) =>
            mkOrder({ clientOrderId: c, orderId: "", status: "submitted" }),
          );
          let state = applyOrderUpdates([], [], initialBatch);
          expect(state.records.length).toBe(cloids.length);
          expect(state.openOrders.length).toBe(cloids.length);

          // Phase 2: venue assigns `orderId` and transitions to terminal status
          const terminalBatch = cloids.map((c, i) =>
            mkOrder({
              clientOrderId: c,
              orderId: `oid-${i}`,
              status: terminalStatuses[i],
              filledQuantity: terminalStatuses[i] === "filled" ? 0.1 : 0,
              remainingQuantity: 0,
            }),
          );
          state = applyOrderUpdates(state.records, state.openOrders, terminalBatch);
          expect(state.records.length).toBe(cloids.length);
          expect(state.openOrders.length).toBe(0);
        },
      ),
      { numRuns: 50 },
    );
  });

  it("P0-3b: pushOrderUpdate & applyOrderUpdates enforce terminal-status and updatedAt monotonicity", () => {
    fc.assert(
      fc.property(
        fc.constantFrom<OrderStatus>("filled", "canceled", "rejected", "expired", "failed"),
        fc.constantFrom<OrderStatus>("pending", "submitted", "open", "partially_filled"),
        fc.integer({ min: 1000, max: 100_000 }),
        fc.integer({ min: -500, max: 500 }),
        (termStatus, activeStatus, termTs, delta) => {
          const terminalOrder = mkOrder({
            clientOrderId: "cid-mono",
            orderId: "oid-mono",
            status: termStatus,
            updatedAt: termTs,
          });
          const lateActiveOrder = mkOrder({
            clientOrderId: "cid-mono",
            orderId: "oid-mono",
            status: activeStatus,
            updatedAt: Math.max(1, termTs + delta),
          });

          // 1) pushOrderUpdate must never overwrite terminal with non-terminal
          useLiveStore.getState().drainOrderUpdates();
          useLiveStore.getState().pushOrderUpdate(terminalOrder);
          useLiveStore.getState().pushOrderUpdate(lateActiveOrder);
          const drained = useLiveStore.getState().drainOrderUpdates();
          expect(drained).toHaveLength(1);
          expect(drained[0].status).toBe(termStatus);

          // 2) applyOrderUpdates must never overwrite terminal record or resurrect into openOrders
          const s1 = applyOrderUpdates([], [], [terminalOrder]);
          expect(s1.records).toHaveLength(1);
          expect(s1.openOrders).toHaveLength(0);

          const s2 = applyOrderUpdates(s1.records, s1.openOrders, [lateActiveOrder]);
          expect(s2.records).toHaveLength(1);
          expect(s2.records[0].status).toBe(termStatus);
          expect(s2.openOrders).toHaveLength(0);
        },
      ),
      { numRuns: 50 },
    );

    // 3) Older updatedAt non-terminal must not overwrite newer non-terminal
    const newerOpen = mkOrder({
      clientOrderId: "cid-ts",
      orderId: "oid-ts",
      status: "partially_filled",
      filledQuantity: 0.05,
      updatedAt: 5000,
    });
    const olderSubmitted = mkOrder({
      clientOrderId: "cid-ts",
      orderId: "oid-ts",
      status: "submitted",
      filledQuantity: 0,
      updatedAt: 4000,
    });

    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().pushOrderUpdate(newerOpen);
    useLiveStore.getState().pushOrderUpdate(olderSubmitted);
    const drainedTs = useLiveStore.getState().drainOrderUpdates();
    expect(drainedTs).toHaveLength(1);
    expect(drainedTs[0].status).toBe("partially_filled");
    expect(drainedTs[0].updatedAt).toBe(5000);

    const applied = applyOrderUpdates([newerOpen], [newerOpen], [olderSubmitted]);
    expect(applied.records[0].status).toBe("partially_filled");
    expect(applied.openOrders[0].status).toBe("partially_filled");
  });

  it("H17/P11: queue stays bounded at MAX_ORDER_QUEUE and preserves sawFill flag across overflow", () => {
    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().consumeOrderFillFlag();
    // First event is a fill; then push MAX_ORDER_QUEUE + 50 non-fill orders.
    useLiveStore
      .getState()
      .pushOrderUpdate(mkOrder({ clientOrderId: "fill-0", orderId: "f-0", status: "filled" }));
    for (let i = 0; i < MAX_ORDER_QUEUE + 50; i++) {
      useLiveStore
        .getState()
        .pushOrderUpdate(mkOrder({ clientOrderId: `c-${i}`, orderId: `o-${i}`, status: "open" }));
    }
    const drained = useLiveStore.getState().drainOrderUpdates();
    expect(drained.length).toBe(MAX_ORDER_QUEUE);
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(true);
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(false);
  });

  it("P0-16: isolates identical numeric orderId across distinct accounts and sets sawFill on partial-fill canceled/expired IOC", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 1_000_000 }).map(String),
        fc.constantFrom<OrderStatus>("canceled", "expired"),
        fc.double({ min: 0.001, max: 10, noNaN: true, noDefaultInfinity: true }),
        (sharedOid, termStatus, partialQty) => {
          const a = mkOrder({
            accountId: "acc-1",
            clientOrderId: "c-1",
            orderId: sharedOid,
            status: "open",
          });
          const b = mkOrder({
            accountId: "acc-2",
            clientOrderId: "c-2",
            orderId: sharedOid,
            status: termStatus,
            filledQuantity: partialQty,
          });
          expect(sameOrder(a, b)).toBe(false);
          useLiveStore.getState().drainOrderUpdates();
          useLiveStore.getState().consumeOrderFillFlag();
          useLiveStore.getState().pushOrderUpdate(a);
          useLiveStore.getState().pushOrderUpdate(b);
          expect(useLiveStore.getState().drainOrderUpdates()).toHaveLength(2);
          expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(true);
        },
      ),
      { numRuns: 50 },
    );
  });

  it("P0-14: hydrateLiveBatch updates live store synchronously so autoConnect sees connected accounts immediately", () => {
    useLiveStore.getState().removeLive("acc-sync-1");
    useLiveStore.getState().hydrateLiveBatch([
      {
        accountId: "acc-sync-1",
        adapterId: "hyperliquid",
        status: "connected",
        latencyMs: 12,
        equityUsd: 1000,
        availableUsd: 800,
        pnlUsd: 0,
        currency: "USDC",
        positions: [],
        source: "rest",
        degraded: false,
        error: null,
        ts: Date.now(),
      },
    ]);
    expect(useLiveStore.getState().live["acc-sync-1"]?.status).toBe("connected");
    useLiveStore.getState().removeLive("acc-sync-1");
  });
});
