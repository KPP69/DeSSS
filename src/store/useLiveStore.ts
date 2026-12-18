import { create } from "zustand";
import type { AccountLive, OrderBook, OrderInfo } from "../lib/types";

/**
 * Live read-only exchange state. Ephemeral only.
 *
 * Book updates are throttled at 250ms (max 4 Hz) so rapid WS feeds
 * stay calm and readable over long sessions without DOM thrashing.
 */
const BOOK_FLUSH_MS = 250;
const LIVE_FLUSH_MS = 100;
/** H17/P11: cap queued order updates when off TradingPage so memory stays bounded. */
export const MAX_ORDER_QUEUE = 200;

export function isTerminalOrderStatus(st: string): boolean {
  return (
    st === "filled" ||
    st === "canceled" ||
    st === "failed" ||
    st === "rejected" ||
    st === "expired"
  );
}

/**
 * Monotonic order update guard:
 * - Never allow a non-terminal status to overwrite an already-terminal order.
 * - Never allow a strictly older `updatedAt` (when both > 0) to overwrite a newer snapshot,
 *   unless transitioning from non-terminal to terminal.
 */
export function shouldAcceptOrderUpdate(
  prev: OrderInfo | undefined,
  next: OrderInfo,
): boolean {
  if (!prev) return true;
  const prevTerminal = isTerminalOrderStatus(prev.status);
  const nextTerminal = isTerminalOrderStatus(next.status);
  if (prevTerminal && !nextTerminal) return false;
  if (prev.updatedAt > 0 && next.updatedAt > 0 && next.updatedAt < prev.updatedAt) {
    if (!prevTerminal && nextTerminal) return true;
    return false;
  }
  return true;
}

/** H16: match two OrderInfo records within the same account by clientOrderId or orderId. */
export function sameOrder(a: OrderInfo, b: OrderInfo): boolean {
  if (a.accountId && b.accountId && a.accountId !== b.accountId) return false;
  return (
    (Boolean(a.clientOrderId) && a.clientOrderId === b.clientOrderId) ||
    (Boolean(a.orderId) && a.orderId === b.orderId)
  );
}

/** Monotonic timestamp guard: ignore out-of-order older or delayed ts <= 0 snapshots for the same account. */
export function mergeLiveUpdate(
  prev: AccountLive | undefined,
  next: AccountLive,
): AccountLive {
  if (prev != null && prev.ts > 0 && (next.ts <= 0 || next.ts < prev.ts)) {
    return prev;
  }
  return next;
}

/** Preserve last non-empty BBO if a WS reconnect emits an empty book frame without bumping ts. */
export function mergeBookUpdate(
  prev: OrderBook | undefined,
  next: OrderBook,
): OrderBook {
  if (prev != null && prev.ts > 0 && next.ts > 0 && next.ts < prev.ts) {
    return prev;
  }
  if (
    next.bids.length === 0 &&
    next.asks.length === 0 &&
    prev != null &&
    (prev.bids.length > 0 || prev.asks.length > 0)
  ) {
    return prev;
  }
  return next;
}

type S = {
  live: Record<string, AccountLive>;
  books: Record<string, OrderBook>;
  /** Bounded, coalesced FIFO queue of `order://update` events (N10 + H17/P11). */
  orderUpdateQueue: OrderInfo[];
  /** Preserves fill-refresh signal even if queue coalesces/trims while off TradingPage. */
  orderUpdateSawFill: boolean;
  orderUpdateSeq: number;
  setLive: (a: AccountLive) => void;
  hydrateLiveBatch: (list: AccountLive[]) => void;
  removeLive: (accountId: string) => void;
  setBook: (b: OrderBook) => void;
  pushBookBatch: (books: OrderBook[]) => void;
  pushOrderUpdate: (o: OrderInfo) => void;
  drainOrderUpdates: () => OrderInfo[];
  consumeOrderFillFlag: () => boolean;
};

export const useLiveStore = create<S>((set) => {
  let pending = new Map<string, OrderBook>();
  let timer: ReturnType<typeof setTimeout> | null = null;
  let pendingLive = new Map<string, AccountLive>();
  let liveTimer: ReturnType<typeof setTimeout> | null = null;
  const flush = () => {
    timer = null;
    if (pending.size === 0) return;
    const batch = pending;
    pending = new Map();
    set((s) => {
      const nextBooks = { ...s.books };
      batch.forEach((book, key) => {
        nextBooks[key] = mergeBookUpdate(nextBooks[key], book);
      });
      return { books: nextBooks };
    });
  };
  const flushLive = () => {
    liveTimer = null;
    if (pendingLive.size === 0) return;
    const batch = pendingLive;
    pendingLive = new Map();
    set((s) => {
      const nextLive = { ...s.live };
      batch.forEach((acc, id) => {
        nextLive[id] = mergeLiveUpdate(nextLive[id], acc);
      });
      return { live: nextLive };
    });
  };
  return {
    live: {},
    books: {},

    orderUpdateQueue: [],
    orderUpdateSawFill: false,
    orderUpdateSeq: 0,
    setLive: (a) => {
      pendingLive.set(a.accountId, mergeLiveUpdate(pendingLive.get(a.accountId), a));
      if (liveTimer === null) liveTimer = setTimeout(flushLive, LIVE_FLUSH_MS);
    },
    hydrateLiveBatch: (list) => {
      if (list.length === 0) return;
      if (liveTimer !== null) {
        clearTimeout(liveTimer);
        liveTimer = null;
      }
      const batch = pendingLive;
      pendingLive = new Map();
      for (const a of list) {
        batch.set(a.accountId, mergeLiveUpdate(batch.get(a.accountId), a));
      }
      set((s) => {
        const nextLive = { ...s.live };
        batch.forEach((acc, id) => {
          nextLive[id] = mergeLiveUpdate(nextLive[id], acc);
        });
        return { live: nextLive };
      });
    },
    removeLive: (accountId) => {
      pendingLive.delete(accountId);
      set((s) => {
        const live = { ...s.live };
        delete live[accountId];
        return { live };
      });
    },
    setBook: (b) => {
      const key = `${b.adapterId}:${b.symbol}`;
      pending.set(key, mergeBookUpdate(pending.get(key), b));
      if (timer === null) timer = setTimeout(flush, BOOK_FLUSH_MS);
    },
    pushBookBatch: (books) => {
      if (books.length === 0) return;
      for (const b of books) {
        const key = `${b.adapterId}:${b.symbol}`;
        pending.set(key, mergeBookUpdate(pending.get(key), b));
      }
      if (timer === null) timer = setTimeout(flush, BOOK_FLUSH_MS);
    },
    pushOrderUpdate: (o) =>
      set((s) => {
        const idx = s.orderUpdateQueue.findIndex((x) => sameOrder(x, o));
        if (idx >= 0 && !shouldAcceptOrderUpdate(s.orderUpdateQueue[idx], o)) {
          return s;
        }
        const isFill =
          o.status === "filled" ||
          o.status === "partially_filled" ||
          ((o.status === "canceled" || o.status === "expired") && o.filledQuantity > 0);
        let next: OrderInfo[];
        if (idx >= 0) {
          next = [...s.orderUpdateQueue];
          next[idx] = o;
        } else {
          next = [...s.orderUpdateQueue, o];
          if (next.length > MAX_ORDER_QUEUE) {
            next = next.slice(next.length - MAX_ORDER_QUEUE);
          }
        }
        return {
          orderUpdateQueue: next,
          orderUpdateSawFill: s.orderUpdateSawFill || isFill,
          orderUpdateSeq: s.orderUpdateSeq + 1,
        };
      }),
    drainOrderUpdates: () => {
      let drained: OrderInfo[] = [];
      set((s) => {
        if (s.orderUpdateQueue.length === 0) return s;
        drained = s.orderUpdateQueue;
        return { orderUpdateQueue: [] };
      });
      return drained;
    },
    consumeOrderFillFlag: () => {
      let saw = false;
      set((s) => {
        if (!s.orderUpdateSawFill) return s;
        saw = true;
        return { orderUpdateSawFill: false };
      });
      return saw;
    },
  };
});
