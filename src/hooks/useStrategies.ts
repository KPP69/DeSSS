import { useEffect, useRef, useState } from "react";
import { api } from "../lib/tauri";
import { displaySymbol } from "../lib/symbol";
import {
  INSTANT_PARAM_KEYS,
  PARAM_KEYS,
  toNativeSymbol,
} from "../lib/types";
import type {
  InstantParams,
  LegForm,
  MarketInfo,
  PremiumAnalysis,
  SaveStrategyInput,
  SaveOutcome,
  SpreadParams,
  StrategyFormValues,
  StrategyView,
} from "../lib/types";
import { useInvoke } from "./useInvoke";
import { useVenueSchemas } from "./useVenueSchemas";
import { useAccountStore } from "../store/useAccountStore";
import { useVenueStore } from "../store/useVenueStore";
import { toast } from "../store/useToastStore";

/** Validate one leg (account chosen, symbol in the intersection). */
const validateLeg = (
  leg: LegForm,
  label: string,
  key: "legA" | "legB",
  options: string[] | null,
  errors: Record<string, string>,
) => {
  if (!leg.accountId) errors[key] = `${label}请选择账户。`;
  if (!leg.symbol.trim()) errors[key] = `${label}请选择品种。`;
  else if (options !== null && !options.includes(leg.symbol.trim())) errors[key] = `${label}品种不在两所交集中。`;
};

/** Parse the form's numeric fields; invalid ones land in `errors`. */
const parseNumbers = (
  values: Record<string, string>,
  keys: readonly string[],
  errors: Record<string, string>,
): Record<string, number> => {
  const out: Record<string, number> = {};
  for (const k of keys) {
    const n = Number(values[k]);
    if (!Number.isFinite(n)) {
      errors[k] = "必须是数字。";
      continue;
    }
    if (n < 0) {
      errors[k] = "不能为负数。";
      continue;
    }
    out[k] = n;
  }
  return out;
};

/** Strategy data + actions: instance list (10s refresh), symbol
 * intersection, and save / enable / disable / delete / analyze. */
export function useStrategies() {
  // Instance list (Phase 2, I11); a 10s refresh keeps last-eval /
  // last-error / orders live, same as the Risk page drawdown poll.
  const list = useInvoke(() => api.listStrategies(), []);
  const { schemas } = useVenueSchemas();
  const names = useVenueStore((s) => s.names);
  const accounts = useAccountStore((s) => s.accounts);
  const fetchAll = useAccountStore((s) => s.fetchAll);

  useEffect(() => {
    fetchAll();
  }, [fetchAll]);

  useEffect(() => {
    const t = setInterval(() => list.refresh(), 10_000);
    return () => clearInterval(t);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const tradable = (schemas ?? []).filter((s) => s.supportsTrading);
  const instances = list.data ?? [];

  // Symbol intersection (F4.1): display names both legs share. The
  // backend refuses empty queries, so the list is built by sweeping
  // a-z0-9 and intersecting the two sets. Cached per exchange.
  const [symbolOptions, setSymbolOptions] = useState<string[] | null>(null);
  const [symbolsLoading, setSymbolsLoading] = useState(false);
  const symbolCache = useRef(new Map<string, string[]>());
  // Max leverage per (exchange, display symbol), captured by the
  // same sweep — the leverage inputs default to it.
  const leverageCache = useRef(new Map<string, number>());

  const fetchVenueSymbols = async (exchangeId: string): Promise<string[]> => {
    const cached = symbolCache.current.get(exchangeId);
    if (cached) return cached;
    const probes = "abcdefghijklmnopqrstuvwxyz0123456789".split("");
    const lists = await Promise.all(
      probes.map((q) =>
        api.searchMarketInfo(q, [exchangeId]).catch(() => [] as MarketInfo[]),
      ),
    );
    const set = new Set<string>();
    for (const rows of lists) {
      for (const r of rows) {
        const disp = displaySymbol(r.symbol);
        set.add(disp);
        if (r.maxLeverage != null) {
          leverageCache.current.set(`${exchangeId}|${disp}`, r.maxLeverage);
        }
      }
    }
    const out = [...set].sort();
    symbolCache.current.set(exchangeId, out);
    return out;
  };

  /** Max leverage for a symbol on an exchange (null until swept). */
  const maxLeverage = (exchangeId: string, symbol: string): number | null =>
    leverageCache.current.get(`${exchangeId}|${symbol}`) ?? null;

  // A newer load invalidates an older in-flight one (same role as
  // the `cancelled` flag the page effect used to carry).
  const loadGen = useRef(0);
  const loadSymbols = async (a: string, b: string) => {
    if (!a || !b) {
      setSymbolOptions(null);
      return;
    }
    const gen = ++loadGen.current;
    setSymbolsLoading(true);
    const [sa, sb] = await Promise.all([fetchVenueSymbols(a), fetchVenueSymbols(b)]);
    if (gen !== loadGen.current) return;
    const setB = new Set(sb);
    setSymbolOptions(sa.filter((s) => setB.has(s)));
    setSymbolsLoading(false);
  };

  const resetSymbols = () => setSymbolOptions(null);

  const [saving, setSaving] = useState(false);

  /** Validate the form and save. Returns the field errors, or the
   * backend warning (null when the save is clean), or null when the
   * API call itself failed. */
  const save = async (
    form: StrategyFormValues,
    options: string[] | null,
  ): Promise<SaveOutcome> => {
    const isInstant = form.kind === "spread_instant";
    const errors: Record<string, string> = {};
    validateLeg(form.legA, isInstant ? "挂单腿" : "A 腿", "legA", options, errors);
    validateLeg(form.legB, isInstant ? "市价腿" : "B 腿", "legB", options, errors);
    // The shared left-column fields are validated for both kinds.
    const parsed = parseNumbers(form.params, PARAM_KEYS, errors) as Record<keyof SpreadParams, number>;
    const parsedInstant = (isInstant ? parseNumbers(form.instantParams, INSTANT_PARAM_KEYS, errors) : {}) as Record<keyof InstantParams, number>;
    if (parsed.marginPerLegUsd !== undefined && parsed.marginPerLegUsd <= 0) errors.marginPerLegUsd = "保证金必须大于 0。";
    if (parsed.leverageA !== undefined && parsed.leverageA < 1) errors.leverageA = "杠杆必须大于等于 1。";
    if (parsed.leverageB !== undefined && parsed.leverageB < 1) errors.leverageB = "杠杆必须大于等于 1。";
    if (parsed.pairs !== undefined && parsed.pairs < 1) errors.pairs = "配对必须大于等于 1。";
    if (parsed.profitClosePct !== undefined && (parsed.profitClosePct <= 0 || parsed.profitClosePct > 100)) errors.profitClosePct = "平仓比例必须在 (0, 100] 之间。";
    if (isInstant) {
      if (parsedInstant.sizeBase !== undefined && parsedInstant.sizeBase <= 0) errors.sizeBase = "每笔数量必须大于 0。";
      if (parsedInstant.maxPositionBase !== undefined && parsedInstant.maxPositionBase <= 0) errors.maxPositionBase = "仓位上限必须大于 0，否则不下单。";
      if (parsedInstant.enterBps !== undefined && parsedInstant.enterBps <= 0) errors.enterBps = "进场门槛必须大于 0。";
      if (parsedInstant.fillTimeoutMs !== undefined && parsedInstant.fillTimeoutMs <= 0) errors.fillTimeoutMs = "超时必须大于 0。";
    } else if (parsed.takeFraction !== undefined && (parsed.takeFraction <= 0 || parsed.takeFraction > 1)) {
      errors.takeFraction = "仓位比例必须在 (0, 1] 之间。";
    }
    if (Object.keys(errors).length > 0) {
      return { ok: false, errors };
    }
    const input: SaveStrategyInput = {
      id: form.id,
      kind: form.kind,
      legA: { ...form.legA, symbol: toNativeSymbol(form.legA.exchangeId, form.legA.symbol.trim()) },
      legB: { ...form.legB, symbol: toNativeSymbol(form.legB.exchangeId, form.legB.symbol.trim()) },
      // Both kinds carry the shared left-column fields in `params`
      // (the instant form keeps the spread-only fields at defaults).
      params: parsed,
      instantParams: isInstant ? parsedInstant : null,
      enabled: form.enabled,
      recordOnly: form.recordOnly,
    };
    setSaving(true);
    try {
      const res = await api.saveStrategy(input);
      list.refresh();
      toast.success("策略已保存");
      return { ok: true, warning: res.warning };
    } catch (e) {
      // Backend failure: toast the backend's own words (F1).
      toast.error(e instanceof Error ? e.message : String(e));
      return null;
    } finally {
      setSaving(false);
    }
  };

  const [togglingId, setTogglingId] = useState<string | null>(null);

  const toggle = async (v: StrategyView, next: boolean) => {
    if (togglingId) return;
    setTogglingId(v.id);
    try {
      await api.setStrategyEnabled(v.id, next);
      list.refresh();
      toast.success(next ? "策略已启用" : "策略已停用");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setTogglingId(null);
    }
  };

  const remove = async (v: StrategyView) => {
    try {
      await api.deleteStrategy(v.id);
      list.refresh();
      toast.success("策略已删除");
    } catch (e) {
      // Backend failure: toast the backend's own words (F1).
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const [analyzingId, setAnalyzingId] = useState<string | null>(null);

  /** Run the calibration analysis for one instance (24h window). */
  const analyze = async (v: StrategyView): Promise<PremiumAnalysis | null> => {
    if (analyzingId) return null;
    setAnalyzingId(v.id);
    try {
      const pairKey = `${v.legA.exchangeId}|${v.legA.symbol}|${v.legB.exchangeId}|${v.legB.symbol}`;
      return await api.analyzePremium(pairKey, 24, v.params.feeBpsA + v.params.feeBpsB);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      return null;
    } finally {
      setAnalyzingId(null);
    }
  };

  return {
    instances,
    listData: list.data, // null until the first load lands
    listLoading: list.loading,
    listError: list.error,
    refreshList: list.refresh,
    tradable,
    names,
    accounts,
    symbolOptions,
    symbolsLoading,
    loadSymbols,
    resetSymbols,
    maxLeverage,
    save,
    saving,
    toggle,
    togglingId,
    remove,
    analyze,
    analyzingId,
  };
}
