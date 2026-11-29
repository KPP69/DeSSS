import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "../lib/tauri";
import {
  DEFAULT_INSTANT_PARAMS,
  DEFAULT_PARAMS,
  INSTANT_PARAM_KEYS,
  PARAM_KEYS,
  toNativeSymbol,
} from "../lib/types";
import type {
  CommonSymbolRank,
  InstantParams,
  PremiumAnalysis,
  SaveOutcome,
  SaveStrategyInput,
  SpreadParams,
  StrategyFormValues,
  StrategySchema,
  StrategyView,
} from "../lib/types";
import { useInvoke } from "./useInvoke";
import { useVenueSchemas } from "./useVenueSchemas";
import { useAccountStore } from "../store/useAccountStore";
import { useVenueStore } from "../store/useVenueStore";
import { toast } from "../store/useToastStore";

const parseNumbers = (
  values: Record<string, string>,
  keys: readonly string[],
  errors: Record<string, string>,
  optionalZeroKeys: Set<string>,
): Record<string, number> => {
  const out: Record<string, number> = {};
  for (const k of keys) {
    const raw = (values[k] ?? "").trim();
    if (raw === "" && optionalZeroKeys.has(k)) {
      out[k] = 0;
      continue;
    }
    const n = Number(raw);
    if (raw === "" || !Number.isFinite(n)) {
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

export function useStrategies() {
  const list = useInvoke(() => api.listStrategies(), []);
  const schemaReq = useInvoke(() => api.getStrategySchemas(), []);
  const { schemas: venueSchemas } = useVenueSchemas();
  const names = useVenueStore((s) => s.names);
  const accounts = useAccountStore((s) => s.accounts);
  const fetchAll = useAccountStore((s) => s.fetchAll);

  useEffect(() => {
    void fetchAll();
  }, [fetchAll]);

  useEffect(() => {
    const t = setInterval(() => list.refresh(), 10_000);
    return () => clearInterval(t);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const tradable = (venueSchemas ?? []).filter((s) => s.capabilities?.trading ?? s.supportsTrading);
  const instances = list.data ?? [];
  const strategySchemas: StrategySchema[] = schemaReq.data ?? [];

  const [rankedSymbols, setRankedSymbols] = useState<CommonSymbolRank[] | null>(null);
  const [symbolsLoading, setSymbolsLoading] = useState(false);
  const loadGen = useRef(0);

  const loadRankedSymbols = useCallback(async (exA: string, exB: string, kind: string) => {
    if (!exA || !exB) {
      setRankedSymbols(null);
      return;
    }
    const gen = ++loadGen.current;
    setSymbolsLoading(true);
    try {
      const rows = await api.rankCommonSymbols(exA, exB, kind);
      if (gen === loadGen.current) setRankedSymbols(rows);
    } catch {
      if (gen === loadGen.current) setRankedSymbols([]);
    } finally {
      if (gen === loadGen.current) setSymbolsLoading(false);
    }
  }, []);

  const resetSymbols = useCallback(() => setRankedSymbols(null), []);

  const [saving, setSaving] = useState(false);

  const save = async (
    form: StrategyFormValues,
    ranked: CommonSymbolRank[] | null,
  ): Promise<SaveOutcome> => {
    const isInstant = form.kind === "spread_instant";
    const isAuto = form.mode === "auto";
    const errors: Record<string, string> = {};

    if (!form.legA.accountId) errors.legA = "请选择 A 腿账户。";
    if (!form.legB.accountId) errors.legB = "请选择 B 腿账户。";
    if (!isAuto) {
      const sym = form.legA.symbol.trim();
      if (!sym) {
        errors.symbol = "请选择交易标的。";
      } else if (ranked !== null && !ranked.some((r) => r.baseSymbol === sym)) {
        errors.symbol = "所选标的不在两所共同品种中。";
      }
    }

    const optionalZero = new Set<string>(
      isAuto
        ? ["leverageA", "leverageB", "maxConsecutiveFailures", "feeBpsA", "feeBpsB", "tpBps", "slBps", "profitTargetPct"]
        : ["maxConsecutiveFailures", "feeBpsA", "feeBpsB", "tpBps", "slBps", "profitTargetPct"],
    );
    const parsed = parseNumbers(form.params, PARAM_KEYS, errors, optionalZero) as Record<
      keyof SpreadParams,
      number
    >;
    const parsedInstant = (
      isInstant
        ? parseNumbers(form.instantParams, INSTANT_PARAM_KEYS, errors, new Set(["sizeBase", "maxPositionBase"]))
        : DEFAULT_INSTANT_PARAMS
    ) as Record<keyof InstantParams, number>;

    if (parsed.marginPerLegUsd !== undefined && parsed.marginPerLegUsd <= 0) {
      errors.marginPerLegUsd = "每腿保证金必须大于 0。";
    }
    if (!isAuto) {
      if (parsed.leverageA !== undefined && parsed.leverageA < 1) errors.leverageA = "杠杆必须大于等于 1。";
      if (parsed.leverageB !== undefined && parsed.leverageB < 1) errors.leverageB = "杠杆必须大于等于 1。";
    }
    if (parsed.pairs !== undefined && parsed.pairs < 1) errors.pairs = "配对数必须大于等于 1。";
    if (
      parsed.profitClosePct !== undefined &&
      (parsed.profitClosePct <= 0 || parsed.profitClosePct > 100)
    ) {
      errors.profitClosePct = "平仓比例必须在 (0, 100] 之间。";
    }
    if (isInstant) {
      if (parsedInstant.enterBps !== undefined && parsedInstant.enterBps <= 0) {
        errors.enterBps = "进场门槛必须大于 0。";
      }
      if (parsedInstant.fillTimeoutMs !== undefined && parsedInstant.fillTimeoutMs <= 0) {
        errors.fillTimeoutMs = "超时必须大于 0。";
      }
    } else if (
      parsed.takeFraction !== undefined &&
      (parsed.takeFraction <= 0 || parsed.takeFraction > 1)
    ) {
      errors.takeFraction = "吃深度比例必须在 (0, 1] 之间。";
    }

    if (Object.keys(errors).length > 0) {
      return { ok: false, errors };
    }

    const base = isAuto ? "" : form.legA.symbol.trim();
    const matched = ranked?.find((r) => r.baseSymbol === base);
    const symA = isAuto
      ? ""
      : matched?.symbolA ?? toNativeSymbol(form.legA.exchangeId, base);
    const symB = isAuto
      ? ""
      : matched?.symbolB ?? toNativeSymbol(form.legB.exchangeId, base);

    const input: SaveStrategyInput = {
      id: form.id,
      kind: form.kind,
      mode: form.mode,
      legA: { ...form.legA, symbol: symA },
      legB: { ...form.legB, symbol: symB },
      params: { ...DEFAULT_PARAMS, ...parsed },
      instantParams: isInstant ? parsedInstant : null,
      enabled: form.enabled,
      recordOnly: form.recordOnly,
    };

    setSaving(true);
    try {
      const res = await api.saveStrategy(input);
      list.refresh();
      return { ok: true, warning: res.warning };
    } catch (e) {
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
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const [disablingAll, setDisablingAll] = useState(false);
  const disableAll = async () => {
    if (disablingAll) return;
    setDisablingAll(true);
    try {
      await api.disableAllStrategies();
      list.refresh();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setDisablingAll(false);
    }
  };

  const [analyzingId, setAnalyzingId] = useState<string | null>(null);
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
    listData: list.data,
    listLoading: list.loading,
    listError: list.error,
    refreshList: list.refresh,
    strategySchemas,
    tradable,
    names,
    accounts,
    rankedSymbols,
    symbolsLoading,
    loadRankedSymbols,
    resetSymbols,
    save,
    saving,
    toggle,
    togglingId,
    remove,
    disableAll,
    disablingAll,
    analyze,
    analyzingId,
  };
}
