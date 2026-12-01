import { useCallback, useEffect, useRef, useState } from "react";
import { api, onCatalogUpdated } from "../lib/tauri";
import type { CatalogStatus, MarketInfo } from "../lib/types";
import { useDataUiStore } from "../store/useDataUiStore";
import { useInvoke } from "./useInvoke";

const QUOTE_INTERVAL_MS: Record<string, number> = {
  hyperliquid: 5_000,
  entropy: 5_000,
  lighter: 15_000,
  lighter_robinhood: 15_000,
  asterdex: 5_000,
  arcus: 5_000,
};

/** Canonical order-invariant signature for deduplicating `setStreamSymbols` IPC calls. */
export function streamSignature(keys: { exchangeId: string; symbol: string }[]): string {
  return [...new Set(keys.map((k) => `${k.exchangeId}:${k.symbol}`))].sort().join(",");
}

/**
 * Data page manual search state:
 * - Typing edits `query` only; `searchNow()` submits explicitly.
 * - `clearSearch()` resets query, submittedQuery, results, and WS streams.
 * - `setStreamSymbols` is deduplicated via `lastStreamSigRef` so 2s polls
 *   never spam unchanged subscriptions.
 * - `searchGen` bumps only on fresh searches / filter changes so DataPage
 *   can lock row sort order and update live prices in-place without jumping.
 */
export function useMarketSearch() {
  const query = useDataUiStore((s) => s.query);
  const setQuery = useDataUiStore((s) => s.setQuery);
  const submittedQuery = useDataUiStore((s) => s.submittedQuery);
  const setSubmittedQuery = useDataUiStore((s) => s.setSubmittedQuery);
  const checked = useDataUiStore((s) => s.checked);
  const setChecked = useDataUiStore((s) => s.setChecked);

  const [results, setResults] = useState<MarketInfo[]>([]);
  const [searchGen, setSearchGen] = useState(0);
  const [searched, setSearched] = useState(false);
  const [searching, setSearching] = useState(false);
  const [notReady, setNotReady] = useState(false);
  const [searchError, setSearchError] = useState<string | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const [cacheUpdatedAt, setCacheUpdatedAt] = useState<number | null>(null);
  const [expandedKey, setExpandedKey] = useState<string | null>(null);
  const reqId = useRef(0);
  const lastStreamSigRef = useRef<string>("");

  const status = useInvoke(() => api.getCatalogStatus(), []);
  const venueStatus: CatalogStatus | null = status.data;

  const runSearch = useCallback(
    async (q: string, exchangeIds: string[], mode: "fresh" | "tick" = "fresh") => {
      const trimmed = q.trim();
      if (!trimmed) {
        reqId.current += 1;
        setResults([]);
        setSearchGen((g) => g + 1);
        setSearched(false);
        setSearching(false);
        setNotReady(false);
        setSearchError(null);
        setExpandedKey(null);
        return;
      }
      const id = ++reqId.current;
      if (mode === "fresh") setSearching(true);
      try {
        const rows = await api.searchMarketInfo(trimmed, exchangeIds);
        if (reqId.current === id) {
          setResults(rows);
          setSearched(true);
          setNotReady(false);
          setSearchError(null);
          if (mode === "fresh") {
            setExpandedKey(null);
            setSearchGen((g) => g + 1);
            if (rows.some((r) => r.quoteAt == null || r.markPx == null) && exchangeIds.length > 0) {
              void api.refreshQuotes(exchangeIds, false).catch(() => {});
            }
          }
          if (rows.length > 0) {
            setCacheUpdatedAt(Math.max(...rows.map((r) => r.updatedAt)));
          }
        }
      } catch (e) {
        if (reqId.current === id && mode === "fresh") {
          const msg = e instanceof Error ? e.message : String(e);
          setResults([]);
          setSearched(true);
          if (msg.includes("目录未就绪")) {
            setNotReady(true);
            setSearchError(null);
          } else {
            setNotReady(false);
            setSearchError(msg);
          }
        }
      } finally {
        if (reqId.current === id) setSearching(false);
      }
    },
    [],
  );

  // Re-run submitted query when venue filter changes or page remounts.
  useEffect(() => {
    if (!submittedQuery.trim()) {
      void runSearch("", checked, "fresh");
      return;
    }
    void runSearch(submittedQuery, checked, "fresh");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [checked]);

  useEffect(() => {
    let unlisten: (() => void) | undefined;
    let cancelled = false;
    void onCatalogUpdated(() => {
      status.refresh();
      const s = useDataUiStore.getState();
      if (s.submittedQuery.trim()) {
        void runSearch(s.submittedQuery, s.checked, "tick");
      }
    })
      .then((u) => {
        if (cancelled) u();
        else unlisten = u;
      })
      .catch(() => {});
    return () => {
      cancelled = true;
      unlisten?.();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [runSearch]);

  // 2s local tick while a query is active.
  useEffect(() => {
    if (!submittedQuery.trim()) return;
    const t = setInterval(() => void runSearch(submittedQuery, checked, "tick"), 2000);
    return () => clearInterval(t);
  }, [submittedQuery, checked, runSearch]);

  // Per-venue batch quote refresh (5s / 15s).
  const lastQuoteAt = useRef<Map<string, number>>(new Map());
  useEffect(() => {
    if (!submittedQuery.trim()) return;
    const t = setInterval(() => {
      const now = Date.now();
      const due = checked.filter((id) => {
        const last = lastQuoteAt.current.get(id) ?? 0;
        return now - last >= (QUOTE_INTERVAL_MS[id] ?? 5_000);
      });
      if (due.length === 0) return;
      for (const id of due) lastQuoteAt.current.set(id, now);
      void api.refreshQuotes(due, false).catch(() => {});
    }, 5000);
    return () => clearInterval(t);
  }, [submittedQuery, checked]);

  // Reconcile WS streams ONLY when the serialized sorted key set actually changes.
  useEffect(() => {
    const keys =
      !submittedQuery.trim()
        ? []
        : results.map((r) => ({ exchangeId: r.exchangeId, symbol: r.symbol }));
    const sig = streamSignature(keys);
    if (sig === lastStreamSigRef.current) return;
    lastStreamSigRef.current = sig;
    void api.setStreamSymbols(keys).catch(() => {});
  }, [submittedQuery, results]);

  // Unsubscribe on unmount.
  useEffect(() => () => {
    if (lastStreamSigRef.current !== "") {
      lastStreamSigRef.current = "";
      void api.setStreamSymbols([]).catch(() => {});
    }
  }, []);

  const searchNow = useCallback(() => {
    const q = query.trim();
    setSubmittedQuery(q);
    void runSearch(q, checked, "fresh");
  }, [query, checked, runSearch, setSubmittedQuery]);

  const clearSearch = useCallback(() => {
    setQuery("");
    setSubmittedQuery("");
    void runSearch("", checked, "fresh");
    if (lastStreamSigRef.current !== "") {
      lastStreamSigRef.current = "";
      void api.setStreamSymbols([]).catch(() => {});
    }
  }, [checked, runSearch, setQuery, setSubmittedQuery]);

  const retrySearch = useCallback(() => {
    if (submittedQuery.trim()) void runSearch(submittedQuery, checked, "fresh");
  }, [submittedQuery, checked, runSearch]);

  const onRefresh = useCallback(async () => {
    setRefreshing(true);
    try {
      const r = await api.refreshMarketCatalog(checked);
      await api.refreshQuotes(checked, true);
      if (r.updatedAt > 0) setCacheUpdatedAt(r.updatedAt);
      status.refresh();
      if (submittedQuery.trim()) await runSearch(submittedQuery, checked, "fresh");
    } finally {
      setRefreshing(false);
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [checked, submittedQuery, runSearch]);

  return {
    query,
    setQuery,
    submittedQuery,
    checked,
    setChecked,
    results,
    searchGen,
    searched,
    searching,
    notReady,
    searchError,
    retrySearch,
    refreshing,
    cacheUpdatedAt,
    venueStatus,
    expandedKey,
    setExpandedKey,
    searchNow,
    clearSearch,
    onRefresh,
  };
}
