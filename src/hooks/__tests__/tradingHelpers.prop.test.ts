import { describe, expect, it } from "vitest";
import fc from "fast-check";
import {
  closePrice,
  fetchOpenOrdersSafe,
  mergeRestOpenOrders,
  orderMapKey,
  validateProtect,
  type PositionRow,
} from "../useTradingData";
import type { OrderBook, OrderInfo, OrderStatus } from "../../lib/types";

const ACTIVE_STATUSES: readonly OrderStatus[] = [
  "pending",
  "submitted",
  "open",
  "partially_filled",
];

const TERMINAL_STATUSES: readonly OrderStatus[] = [
  "filled",
  "canceled",
  "failed",
  "rejected",
];

function makeOrder(
  overrides: Partial<OrderInfo> & Pick<OrderInfo, "clientOrderId" | "orderId" | "status" | "updatedAt">,
): OrderInfo {
  return {
    exchangeId: "hl",
    accountId: "acc-1",
    symbol: "BTC",
    side: "buy",
    orderType: "limit",
    price: 50_000,
    quantity: 1,
    filledQuantity: 0,
    remainingQuantity: 1,
    averageFillPrice: null,
    error: null,
    triggerPx: null,
    tpsl: null,
    origin: "manual",
    createdAt: 1_000,
    ...overrides,
  };
}

describe("useTradingData pure helper property tests", () => {
  it("validateProtect enforces long (tp > mark > sl) and short (tp < mark < sl)", () => {
    fc.assert(
      fc.property(
        fc.constantFrom("long", "short"),
        fc.double({ min: 1, max: 100_000, noNaN: true, noDefaultInfinity: true }),
        fc.double({ min: 0.01, max: 200_000, noNaN: true, noDefaultInfinity: true }),
        fc.double({ min: 0.01, max: 200_000, noNaN: true, noDefaultInfinity: true }),
        (side, mark, tp, sl) => {
          const errs = validateProtect(side, mark, String(tp), String(sl));
          if (side === "long") {
            expect(errs.tp == null).toBe(tp > mark);
            expect(errs.sl == null).toBe(sl < mark);
          } else {
            expect(errs.tp == null).toBe(tp < mark);
            expect(errs.sl == null).toBe(sl > mark);
          }
        },
      ),
    );
  });

  it("P0-3b: validateProtect rejects non-finite inputs (Infinity, -Infinity, 1e309, NaN)", () => {
    for (const side of ["long", "short"] as const) {
      for (const bad of ["Infinity", "-Infinity", "+Infinity", "1e309", "NaN"]) {
        const tpErr = validateProtect(side, 50_000, bad, "");
        expect(tpErr.tp, `side=${side} tp=${bad}`).toBeTruthy();
        const slErr = validateProtect(side, 50_000, "", bad);
        expect(slErr.sl, `side=${side} sl=${bad}`).toBeTruthy();
      }
    }
  });

  it("closePrice gives 20 bps passive-crossing margin (long <= bestBid, short >= bestAsk)", () => {
    fc.assert(
      fc.property(
        fc.constantFrom("long", "short"),
        fc.double({ min: 1, max: 100_000, noNaN: true, noDefaultInfinity: true }),
        fc.double({ min: 0.001, max: 100, noNaN: true, noDefaultInfinity: true }),
        (side, bid, spread) => {
          const ask = bid + spread;
          const pos: PositionRow = {
            accountId: "a1",
            adapterId: "hl",
            symbol: "BTC",
            side,
            qty: 1,
            entryPrice: bid,
            markPrice: bid,
            unrealizedPnl: 0,
            currency: "USD",
          };
          const book: OrderBook = {
            adapterId: "hl",
            symbol: "BTC",
            bids: [[bid, 10]],
            asks: [[ask, 10]],
            ts: Date.now(),
          };
          const px = closePrice(pos, book);
          expect(px).not.toBeNull();
          if (side === "long") expect(px!).toBeLessThan(bid);
          else expect(px!).toBeGreaterThan(ask);
        },
      ),
    );
  });

  it("mergeRestOpenOrders never resurrects an order that transitioned to terminal via WS after pollStartedAt", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 10_000, max: 1_000_000 }),
        fc.integer({ min: 0, max: 10_000 }),
        fc.integer({ min: 1, max: 1_000_000 }),
        fc.constantFrom(...ACTIVE_STATUSES),
        fc.constantFrom(...TERMINAL_STATUSES),
        fc.boolean(),
        (pollStartedAt, deltaAfterPoll, restUpdatedAt, restStatus, terminalStatus, keyByClientId) => {
          const cid = "cid-race-1";
          const oid = "oid-race-1";
          const terminalAt = pollStartedAt + deltaAfterPoll;

          const staleRestOrder = makeOrder({
            clientOrderId: cid,
            orderId: oid,
            status: restStatus,
            updatedAt: restUpdatedAt,
          });
          const wsTerminalOrder = makeOrder({
            clientOrderId: cid,
            orderId: oid,
            status: terminalStatus,
            updatedAt: terminalAt,
          });

          const key = orderMapKey("acc-1", keyByClientId ? cid : oid);
          const wsTerminalAt = new Map<string, number>([[key, terminalAt]]);
          const wsLatestByKey = new Map<string, OrderInfo>([[key, wsTerminalOrder]]);

          const merged = mergeRestOpenOrders(
            [],
            [staleRestOrder],
            wsTerminalAt,
            wsLatestByKey,
            pollStartedAt,
          );
          expect(merged).toHaveLength(0);
        },
      ),
    );
  });

  it("P0-3b: mergeRestOpenOrders scopes wsTerminalAt and wsLatestByKey by accountId so identical sequential orderIds across accounts never collide", () => {
    const sharedOid = "1001";
    const pollStartedAt = 20_000;
    const acc1Terminal = makeOrder({
      accountId: "acc-1",
      clientOrderId: "cid-a1",
      orderId: sharedOid,
      status: "filled",
      updatedAt: 25_000,
    });
    const acc2Open = makeOrder({
      accountId: "acc-2",
      clientOrderId: "cid-a2",
      orderId: sharedOid,
      status: "open",
      updatedAt: 19_000,
    });

    const wsTerminalAt = new Map<string, number>([
      [orderMapKey("acc-1", sharedOid), 25_000],
      [orderMapKey("acc-1", "cid-a1"), 25_000],
    ]);
    const wsLatestByKey = new Map<string, OrderInfo>([
      [orderMapKey("acc-1", sharedOid), acc1Terminal],
      [orderMapKey("acc-1", "cid-a1"), acc1Terminal],
    ]);

    const merged = mergeRestOpenOrders(
      [],
      [acc2Open],
      wsTerminalAt,
      wsLatestByKey,
      pollStartedAt,
    );
    expect(merged).toHaveLength(1);
    expect(merged[0].accountId).toBe("acc-2");
    expect(merged[0].orderId).toBe(sharedOid);
  });

  it("P0-3b: fetchOpenOrdersSafe isolates per-account HTTP 429 failures and mergeRestOpenOrders preserves prior open orders for failed accounts", async () => {
    const acc1PrevOrder = makeOrder({
      accountId: "acc-1",
      clientOrderId: "cid-1",
      orderId: "oid-1",
      status: "open",
      updatedAt: 10_000,
    });
    const acc2FreshOrder = makeOrder({
      accountId: "acc-2",
      clientOrderId: "cid-2",
      orderId: "oid-2",
      status: "open",
      updatedAt: 20_000,
    });

    const { open, failedAccountIds } = await fetchOpenOrdersSafe(
      ["acc-1", "acc-2"],
      async (id) => {
        if (id === "acc-1") throw new Error("HTTP 429 Too Many Requests");
        return [acc2FreshOrder];
      },
    );

    expect(open).toEqual([acc2FreshOrder]);
    expect(failedAccountIds.has("acc-1")).toBe(true);
    expect(failedAccountIds.has("acc-2")).toBe(false);

    const merged = mergeRestOpenOrders(
      [acc1PrevOrder],
      open,
      new Map(),
      new Map(),
      21_000,
      failedAccountIds,
    );
    expect(merged).toHaveLength(2);
    expect(merged.some((o) => o.accountId === "acc-1" && o.orderId === "oid-1")).toBe(true);
    expect(merged.some((o) => o.accountId === "acc-2" && o.orderId === "oid-2")).toBe(true);
  });

  it("mergeRestOpenOrders never overwrites an open order with an older updatedAt than live WS state", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 10_000, max: 1_000_000 }),
        fc.integer({ min: 1, max: 50_000 }),
        fc.constantFrom(...ACTIVE_STATUSES),
        fc.constantFrom(...ACTIVE_STATUSES),
        fc.double({ min: 0.01, max: 0.99, noNaN: true, noDefaultInfinity: true }),
        (restUpdatedAt, newerDelta, restStatus, wsStatus, wsFilledQty) => {
          const wsUpdatedAt = restUpdatedAt + newerDelta;
          const cid = "cid-open-1";
          const oid = "oid-open-1";

          const staleRestOrder = makeOrder({
            clientOrderId: cid,
            orderId: oid,
            status: restStatus,
            filledQuantity: 0,
            remainingQuantity: 1,
            updatedAt: restUpdatedAt,
          });
          const newerWsOrder = makeOrder({
            clientOrderId: cid,
            orderId: oid,
            status: wsStatus,
            filledQuantity: wsFilledQty,
            remainingQuantity: 1 - wsFilledQty,
            updatedAt: wsUpdatedAt,
          });

          const wsLatestByKey = new Map<string, OrderInfo>([[orderMapKey("acc-1", cid), newerWsOrder]]);
          const merged = mergeRestOpenOrders(
            [newerWsOrder],
            [staleRestOrder],
            new Map(),
            wsLatestByKey,
            restUpdatedAt,
          );

          expect(merged).toHaveLength(1);
          expect(merged[0].updatedAt).toBe(wsUpdatedAt);
          expect(merged[0].status).toBe(wsStatus);
          expect(merged[0].filledQuantity).toBe(wsFilledQty);
        },
      ),
    );
  });

  it("mergeRestOpenOrders preserves fresh REST orders not contradicted by newer WS updates", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 10_000, max: 1_000_000 }),
        fc.array(
          fc.record({
            id: fc.integer({ min: 1, max: 500 }),
            status: fc.constantFrom(...ACTIVE_STATUSES),
            updatedAt: fc.integer({ min: 10_000, max: 1_000_000 }),
            hasOlderWs: fc.boolean(),
          }),
          { minLength: 1, maxLength: 10 },
        ),
        (pollStartedAt, specs) => {
          // Deduplicate IDs so each REST order is distinct
          const seen = new Set<number>();
          const uniqueSpecs = specs.filter((s) => {
            if (seen.has(s.id)) return false;
            seen.add(s.id);
            return true;
          });

          const restOpen: OrderInfo[] = [];
          const wsLatestByKey = new Map<string, OrderInfo>();

          for (const s of uniqueSpecs) {
            const cid = `cid-${s.id}`;
            const oid = `oid-${s.id}`;
            const restOrder = makeOrder({
              clientOrderId: cid,
              orderId: oid,
              status: s.status,
              updatedAt: s.updatedAt,
            });
            restOpen.push(restOrder);

            if (s.hasOlderWs) {
              const olderWs = makeOrder({
                clientOrderId: cid,
                orderId: oid,
                status: "pending",
                updatedAt: s.updatedAt - 1,
              });
              wsLatestByKey.set(orderMapKey("acc-1", cid), olderWs);
            }
          }

          const merged = mergeRestOpenOrders(
            [],
            restOpen,
            new Map(),
            wsLatestByKey,
            pollStartedAt,
          );

          expect(merged).toHaveLength(restOpen.length);
          for (const expected of restOpen) {
            const found = merged.find((o) => o.clientOrderId === expected.clientOrderId);
            expect(found).toBeDefined();
            expect(found!.updatedAt).toBe(expected.updatedAt);
            expect(found!.status).toBe(expected.status);
          }
        },
      ),
    );
  });
});
