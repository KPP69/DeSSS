import { describe, it, expect } from "vitest";
import fc from "fast-check";
import { useLiveStore } from "../useLiveStore";
import type { OrderInfo } from "../../lib/types";

describe("useLiveStore lossless order update queue (N10)", () => {
  it("preserves every back-to-back order://update in FIFO order without coalescing loss", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            id: fc.uuid(),
            status: fc.constantFrom("open", "filled", "canceled", "partially_filled"),
          }),
          { minLength: 1, maxLength: 30 },
        ),
        (events) => {
          useLiveStore.getState().drainOrderUpdates();
          for (const ev of events) {
            useLiveStore.getState().pushOrderUpdate({
              orderId: ev.id,
              clientOrderId: ev.id,
              exchangeId: "hyperliquid",
              accountId: "acc-1",
              symbol: "BTC",
              side: "buy",
              orderType: "ioc",
              status: ev.status,
              price: 90000,
              quantity: 0.1,
              filledQuantity: ev.status === "filled" ? 0.1 : 0,
              remainingQuantity: ev.status === "filled" ? 0 : 0.1,
              averageFillPrice: 90000,
              error: null,
              origin: "strategy:s1",
              createdAt: 1000,
              updatedAt: 1000,
            } as OrderInfo);
          }
          const drained = useLiveStore.getState().drainOrderUpdates();
          expect(drained.length).toBe(events.length);
          expect(drained.map((d) => d.orderId)).toEqual(events.map((e) => e.id));
          expect(useLiveStore.getState().drainOrderUpdates().length).toBe(0);
        },
      ),
      { numRuns: 50 },
    );
  });
});
