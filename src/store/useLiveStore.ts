import { create } from "zustand";
import type { AccountLive, OrderBook, OrderInfo } from "../lib/types";

/**
 * Live read-only exchange state. Ephemeral only.
 *
 * Book updates are throttled at 250ms (max 4 Hz) so rapid WS feeds
 * stay calm and readable over long sessions without DOM thrashing.
 */
const BOOK_FLUSH_MS = 250;

type S = {
  live: Record<string, AccountLive>;
  books: Record<string, OrderBook>;
  /** Incremented on every `order://update` push so TradingPage refreshes immediately. */
  ordersVersion: number;
  lastOrderUpdate: OrderInfo | null;
  setLive: (a: AccountLive) => void;
  removeLive: (accountId: string) => void;
  setBook: (b: OrderBook) => void;
  pushOrderUpdate: (o: OrderInfo) => void;
};

export const useLiveStore = create<S>((set) => {
  let pending = new Map<string, OrderBook>();
  let timer: ReturnType<typeof setTimeout> | null = null;
  const flush = () => {
    timer = null;
    if (pending.size === 0) return;
    const next = pending;
    pending = new Map();
    set((s) => ({ books: { ...s.books, ...Object.fromEntries(next) } }));
  };
  return {
    live: {},
    books: {},
    ordersVersion: 0,
    lastOrderUpdate: null,
    setLive: (a) => set((s) => ({ live: { ...s.live, [a.accountId]: a } })),
    removeLive: (accountId) =>
      set((s) => {
        const live = { ...s.live };
        delete live[accountId];
        return { live };
      }),
    setBook: (b) => {
      pending.set(`${b.adapterId}:${b.symbol}`, b);
      if (timer === null) timer = setTimeout(flush, BOOK_FLUSH_MS);
    },
    pushOrderUpdate: (o) =>
      set((s) => ({ ordersVersion: s.ordersVersion + 1, lastOrderUpdate: o })),
  };
});

export function latencyTone(latencyMs: number | null, status: string): "online" | "warn" | "danger" | "offline" {
  if (status !== "connected") return status === "connecting" ? "warn" : "offline";
  if (latencyMs === null) return "warn";
  if (latencyMs < 200) return "online";
  if (latencyMs < 1000) return "warn";
  return "danger";
}
