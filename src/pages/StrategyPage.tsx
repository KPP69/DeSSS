import React, { useEffect, useLayoutEffect, useRef, useState } from "react";
import { Badge, Button, Checkbox, ConfirmDialog, DataTable, Input, SelectDropdown, Switch, Tooltip } from "../components/ui";
import PageState from "../components/PageState";
import { useInvoke } from "../hooks/useInvoke";
import { useVenueSchemas } from "../hooks/useVenueSchemas";
import { api } from "../lib/tauri";
import { displaySymbol } from "../lib/symbol";
import { fmtClock } from "../lib/format";
import type { InstantParams, LegRef, MarketInfo, PremiumAnalysis, SaveStrategyInput, SpreadParams, StrategyView } from "../lib/types";
import { useAccountStore } from "../store/useAccountStore";
import { useShellActions } from "../store/useShellActions";
import { toast } from "../store/useToastStore";
import { useVenueStore } from "../store/useVenueStore";

/**
 * Strategy page (F3, Phase 3.1): the spread host — mean reversion
 * ("spread") and instant cross-venue arbitrage ("spread_instant").
 * Instances are listed with their live view state (last evaluation,
 * last error, orders placed) and created / edited through the inline
 * form below the toolbar. Only venues whose schema says
 * `supportsTrading` appear in the leg exchange dropdowns; everything
 * else (param ranges, account-connected checks, the midline warning)
 * is enforced backend-side and surfaced here verbatim, never silently.
 *
 * Columns: 启用（开关）· A 腿 · B 腿 · 参数摘要 · 最近评估 ·
 * 最近错误 · 累计下单 · 操作（编辑 · 删除）. Numbers are tabular; the
 * order count is right-aligned. Disabling an instance asks first
 * (it stops new opens and closes; protection orders already on the
 * exchange are unaffected). Deleting asks first too (irreversible;
 * positions and protection orders on the exchange are unaffected).
 */

type LegForm = { exchangeId: string; accountId: string; symbol: string };

const DEFAULT_PARAMS: SpreadParams = {
  midlineBps: 0,
  upperBps: 10,
  lowerBps: 10,
  persistSec: 0,
  takeFraction: 1,
  maxNotionalUsd: 5000,
  feeBpsA: 0,
  feeBpsB: 0,
  tpBps: 0,
  slBps: 0,
};

const PARAM_KEYS = Object.keys(DEFAULT_PARAMS) as (keyof SpreadParams)[];

/** Instant-spread defaults (spec): enter 10, fees 3/3, timeout 1500ms, slippage 50. */
const DEFAULT_INSTANT_PARAMS: InstantParams = {
  sizeBase: 0.05,
  maxPositionBase: 0.2,
  enterBps: 10,
  feeMakerBps: 3,
  feeTakerBps: 3,
  fillTimeoutMs: 1500,
  slippageBps: 50,
};

const INSTANT_PARAM_KEYS = Object.keys(DEFAULT_INSTANT_PARAMS) as (keyof InstantParams)[];

/**
 * Strategy types (F4.1): the picker shows display names only.
 * Both kinds run in the runner ("spread" mean reversion,
 * "spread_instant" instant cross-venue arbitrage).
 */
const STRATEGY_TYPES = [
  { kind: "spread", name: "均值回归", note: "可用", desc: "在 Hyperliquid 与 Entropy 之间做均值回归价差", available: true },
  { kind: "spread_instant", name: "即时价差", note: "可用", desc: "跨所即时价差套利", available: true },
] as const;

const KIND_NAMES: Record<string, string> = {
  spread: "均值回归",
  spread_instant: "即时价差",
};
const kindName = (kind: string) => KIND_NAMES[kind] ?? kind;

/** Native wire symbol for a display name (Entropy carries the io: prefix). */
const toNativeSymbol = (exchangeId: string, display: string) =>
  exchangeId === "entropy" ? `io:${display}` : display;

function legCell(
  leg: LegRef,
  names: Record<string, string>,
  accounts: { id: string; label: string }[],
) {
  const account = accounts.find((a) => a.id === leg.accountId);
  return (
    <div>
      <div>
        {names[leg.exchangeId] ?? leg.exchangeId} {leg.symbol}
      </div>
      <div className="text-ds-text-2 text-xs">{account?.label ?? leg.accountId}</div>
    </div>
  );
}

export default function StrategyPage() {
  // The instance list comes from useInvoke (Phase 2, I11); a 10s
  // refresh keeps last-eval / last-error / orders live, same pattern
  // as the Risk page drawdown poll.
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

  // Toolbar (F1): new-strategy action (F4.4: the running / total
  // counts on the right are gone).
  const register = useShellActions((s) => s.register);
  const unregister = useShellActions((s) => s.unregister);
  useLayoutEffect(() => {
    register("strategy", {
      actions: <Button onClick={openNew}>新建策略</Button>,
    });
    return () => unregister("strategy");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [register, unregister, schemas]);

  const [formOpen, setFormOpen] = useState(false);
  const [formStep, setFormStep] = useState<"type" | "config">("type");
  const [selectedKind, setSelectedKind] = useState<string | null>(null);
  const [editingId, setEditingId] = useState<string | null>(null);
  // Symbol intersection (F4.1): display names both legs share, from the
  // catalog. The backend refuses empty queries and never dumps the whole
  // market over IPC, so the list is built by sweeping a-z0-9 — every
  // base starts with a letter or digit — and intersecting the two sets.
  // Cached per exchange; a sweep is one parallel batch of local reads.
  const [symbolOptions, setSymbolOptions] = useState<string[] | null>(null);
  const [symbolsLoading, setSymbolsLoading] = useState(false);
  const symbolCache = useRef(new Map<string, string[]>());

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
      for (const r of rows) set.add(displaySymbol(r.symbol));
    }
    const out = [...set].sort();
    symbolCache.current.set(exchangeId, out);
    return out;
  };

  const [legA, setLegA] = useState<LegForm>({ exchangeId: "hyperliquid", accountId: "", symbol: "BTC" });
  const [legB, setLegB] = useState<LegForm>({ exchangeId: "entropy", accountId: "", symbol: "io:BTC" });
  const [params, setParams] = useState<Record<keyof SpreadParams, string>>({
    midlineBps: "0",
    upperBps: "10",
    lowerBps: "10",
    persistSec: "0",
    takeFraction: "1",
    maxNotionalUsd: "5000",
    feeBpsA: "0",
    feeBpsB: "0",
    tpBps: "0",
    slBps: "0",
  });
  const [instantParams, setInstantParams] = useState<Record<keyof InstantParams, string>>({
    sizeBase: String(DEFAULT_INSTANT_PARAMS.sizeBase),
    maxPositionBase: String(DEFAULT_INSTANT_PARAMS.maxPositionBase),
    enterBps: String(DEFAULT_INSTANT_PARAMS.enterBps),
    feeMakerBps: String(DEFAULT_INSTANT_PARAMS.feeMakerBps),
    feeTakerBps: String(DEFAULT_INSTANT_PARAMS.feeTakerBps),
    fillTimeoutMs: String(DEFAULT_INSTANT_PARAMS.fillTimeoutMs),
    slippageBps: String(DEFAULT_INSTANT_PARAMS.slippageBps),
  });
  const [enabled, setEnabled] = useState(true);
  const [recordOnly, setRecordOnly] = useState(false);
  // Calibration analysis for one instance (pair key =
  // exchangeA|symbolA|exchangeB|symbolB, same as the backend).
  const [analysis, setAnalysis] = useState<{ id: string; legs: string; result: PremiumAnalysis } | null>(null);
  const [analyzingId, setAnalyzingId] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [togglingId, setTogglingId] = useState<string | null>(null);
  const [pendingDisable, setPendingDisable] = useState<StrategyView | null>(null);
  const [pendingDelete, setPendingDelete] = useState<StrategyView | null>(null);
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);

  // Load the symbol intersection once the config step is shown for a leg pair.
  useEffect(() => {
    if (!formOpen || formStep !== "config") return;
    const a = legA.exchangeId;
    const b = legB.exchangeId;
    if (!a || !b) {
      setSymbolOptions(null);
      return;
    }
    let cancelled = false;
    setSymbolsLoading(true);
    (async () => {
      const [sa, sb] = await Promise.all([fetchVenueSymbols(a), fetchVenueSymbols(b)]);
      if (cancelled) return;
      const setB = new Set(sb);
      setSymbolOptions(sa.filter((s) => setB.has(s)));
      setSymbolsLoading(false);
    })();
    return () => {
      cancelled = true;
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [formOpen, formStep, legA.exchangeId, legB.exchangeId]);

  const openNew = () => {
    setEditingId(null);
    setSelectedKind(null);
    setFormStep("type");
    setSymbolOptions(null);
    setLegA({ exchangeId: tradable[0]?.id ?? "hyperliquid", accountId: "", symbol: "BTC" });
    setLegB({ exchangeId: tradable[1]?.id ?? tradable[0]?.id ?? "entropy", accountId: "", symbol: "BTC" });
    setParams({
      midlineBps: String(DEFAULT_PARAMS.midlineBps),
      upperBps: String(DEFAULT_PARAMS.upperBps),
      lowerBps: String(DEFAULT_PARAMS.lowerBps),
      persistSec: String(DEFAULT_PARAMS.persistSec),
      takeFraction: String(DEFAULT_PARAMS.takeFraction),
      maxNotionalUsd: String(DEFAULT_PARAMS.maxNotionalUsd),
      feeBpsA: String(DEFAULT_PARAMS.feeBpsA),
      feeBpsB: String(DEFAULT_PARAMS.feeBpsB),
      tpBps: String(DEFAULT_PARAMS.tpBps),
      slBps: String(DEFAULT_PARAMS.slBps),
    });
    setInstantParams({
      sizeBase: String(DEFAULT_INSTANT_PARAMS.sizeBase),
      maxPositionBase: String(DEFAULT_INSTANT_PARAMS.maxPositionBase),
      enterBps: String(DEFAULT_INSTANT_PARAMS.enterBps),
      feeMakerBps: String(DEFAULT_INSTANT_PARAMS.feeMakerBps),
      feeTakerBps: String(DEFAULT_INSTANT_PARAMS.feeTakerBps),
      fillTimeoutMs: String(DEFAULT_INSTANT_PARAMS.fillTimeoutMs),
      slippageBps: String(DEFAULT_INSTANT_PARAMS.slippageBps),
    });
    setEnabled(true);
    setRecordOnly(false);
    setFieldErrors({});
    setFormWarning(null);
    setFormOpen(true);
  };

  const openEdit = (v: StrategyView, paramOverride?: Partial<Record<keyof SpreadParams, string>>) => {
    setEditingId(v.id);
    setSelectedKind(v.kind);
    setFormStep("config");
    setSymbolOptions(null);
    setLegA({ ...v.legA, symbol: displaySymbol(v.legA.symbol) });
    setLegB({ ...v.legB, symbol: displaySymbol(v.legB.symbol) });
    setParams({
      midlineBps: String(v.params.midlineBps),
      upperBps: String(v.params.upperBps),
      lowerBps: String(v.params.lowerBps),
      persistSec: String(v.params.persistSec),
      takeFraction: String(v.params.takeFraction),
      maxNotionalUsd: String(v.params.maxNotionalUsd),
      feeBpsA: String(v.params.feeBpsA),
      feeBpsB: String(v.params.feeBpsB),
      tpBps: String(v.params.tpBps),
      slBps: String(v.params.slBps),
      ...paramOverride,
    });
    const ip = v.instantParams ?? DEFAULT_INSTANT_PARAMS;
    setInstantParams({
      sizeBase: String(ip.sizeBase),
      maxPositionBase: String(ip.maxPositionBase),
      enterBps: String(ip.enterBps),
      feeMakerBps: String(ip.feeMakerBps),
      feeTakerBps: String(ip.feeTakerBps),
      fillTimeoutMs: String(ip.fillTimeoutMs),
      slippageBps: String(ip.slippageBps),
    });
    setEnabled(v.enabled);
    setRecordOnly(v.recordOnly ?? false);
    setFieldErrors({});
    setFormWarning(null);
    setFormOpen(true);
  };

  /** Run the calibration analysis for one instance (24h window). */
  const onAnalyze = async (v: StrategyView) => {
    if (analyzingId) return;
    setAnalyzingId(v.id);
    try {
      const pairKey = `${v.legA.exchangeId}|${v.legA.symbol}|${v.legB.exchangeId}|${v.legB.symbol}`;
      const result = await api.analyzePremium(pairKey, 24, v.params.feeBpsA + v.params.feeBpsB);
      setAnalysis({ id: v.id, legs: `${displaySymbol(v.legA.symbol)} ↔ ${displaySymbol(v.legB.symbol)}`, result });
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setAnalyzingId(null);
    }
  };

  /** Fill the form's midline / upper / lower from an analysis (no auto-save). */
  const onFillParams = (v: StrategyView, r: PremiumAnalysis) => {
    openEdit(v, {
      midlineBps: String(r.midline),
      upperBps: String(r.upper),
      lowerBps: String(r.lower),
    });
  };

  const setParam = (key: keyof SpreadParams, value: string) =>
    setParams((p) => ({ ...p, [key]: value }));

  /** Midline warning (same rule + wording as the backend): live, from
   * the form values — shown in the 提示 section, never blocks saving. */
  const midlineWarning =
    Number(params.midlineBps) === 0 &&
    Number(params.feeBpsA) + Number(params.feeBpsB) > 0
      ? "midline 未标定，建议先录数据校准"
      : null;

  const noIntersection = symbolOptions !== null && symbolOptions.length === 0;

  const onSave = async () => {
    if (saving || noIntersection) return;
    const isInstant = selectedKind === "spread_instant";
    const errors: Record<string, string> = {};
    const legALabel = isInstant ? "挂单腿" : "A 腿";
    const legBLabel = isInstant ? "市价腿" : "B 腿";
    if (!legA.accountId) errors.legA = `${legALabel}请选择账户。`;
    if (!legA.symbol.trim()) errors.legA = `${legALabel}请选择品种。`;
    else if (symbolOptions !== null && !symbolOptions.includes(legA.symbol.trim())) {
      errors.legA = `${legALabel}品种不在两所交集中。`;
    }
    if (!legB.accountId) errors.legB = `${legBLabel}请选择账户。`;
    if (!legB.symbol.trim()) errors.legB = `${legBLabel}请选择品种。`;
    else if (symbolOptions !== null && !symbolOptions.includes(legB.symbol.trim())) {
      errors.legB = `${legBLabel}品种不在两所交集中。`;
    }
    const parsed = {} as Record<keyof SpreadParams, number>;
    const parsedInstant = {} as Record<keyof InstantParams, number>;
    if (isInstant) {
      for (const k of INSTANT_PARAM_KEYS) {
        const n = Number(instantParams[k]);
        if (!Number.isFinite(n)) {
          errors[k] = "必须是数字。";
          continue;
        }
        if (n < 0) {
          errors[k] = "不能为负数。";
          continue;
        }
        parsedInstant[k] = n;
      }
      if (parsedInstant.sizeBase !== undefined && parsedInstant.sizeBase <= 0) {
        errors.sizeBase = "每笔数量必须大于 0。";
      }
      if (parsedInstant.maxPositionBase !== undefined && parsedInstant.maxPositionBase <= 0) {
        errors.maxPositionBase = "仓位上限必须大于 0，否则不下单。";
      }
      if (parsedInstant.enterBps !== undefined && parsedInstant.enterBps <= 0) {
        errors.enterBps = "进场门槛必须大于 0。";
      }
      if (parsedInstant.fillTimeoutMs !== undefined && parsedInstant.fillTimeoutMs <= 0) {
        errors.fillTimeoutMs = "超时必须大于 0。";
      }
    } else {
      for (const k of PARAM_KEYS) {
        const n = Number(params[k]);
        if (!Number.isFinite(n)) {
          errors[k] = "必须是数字。";
          continue;
        }
        if (n < 0) {
          errors[k] = "不能为负数。";
          continue;
        }
        parsed[k] = n;
      }
      if (parsed.takeFraction !== undefined && (parsed.takeFraction <= 0 || parsed.takeFraction > 1)) {
        errors.takeFraction = "仓位比例必须在 (0, 1] 之间。";
      }
    }
    if (Object.keys(errors).length > 0) {
      setFieldErrors(errors);
      return;
    }
    setFieldErrors({});
    const input: SaveStrategyInput = {
      id: editingId,
      kind: selectedKind ?? "spread",
      legA: { ...legA, symbol: toNativeSymbol(legA.exchangeId, legA.symbol.trim()) },
      legB: { ...legB, symbol: toNativeSymbol(legB.exchangeId, legB.symbol.trim()) },
      params: isInstant ? DEFAULT_PARAMS : parsed,
      instantParams: isInstant ? parsedInstant : null,
      enabled,
      recordOnly,
    };
    setSaving(true);
    try {
      const res = await api.saveStrategy(input);
      list.refresh();
      toast.success("策略已保存");
      if (res.warning) {
        // Keep the form open so the warning is actually seen.
        setFormWarning(res.warning);
      } else {
        setFormOpen(false);
        setEditingId(null);
      }
    } catch (e) {
      // Backend failure: toast the backend's own words (F1).
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      setSaving(false);
    }
  };

  const onToggle = async (v: StrategyView, next: boolean) => {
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

  const onDelete = async (v: StrategyView) => {
    try {
      await api.deleteStrategy(v.id);
      list.refresh();
      toast.success("策略已删除");
    } catch (e) {
      // Backend failure: toast the backend's own words (F1).
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const legForm = (
    title: string,
    leg: LegForm,
    setLeg: (l: LegForm) => void,
    errorKey: "legA" | "legB",
  ) => {
    const legAccounts = accounts.filter((a) => a.exchangeId === leg.exchangeId);
    return (
      <div className="rounded-[10px] border border-ds-line bg-ds-panel-2/50 p-4">
        <div className="mb-3 text-[13px] font-semibold text-ds-text-1">{title}</div>
        {/* Exchange column is 130px (F4.3): wide enough for the
            longest venue name, Hyperliquid, without truncating the
            trigger. Account / symbol share the rest. */}
        <div className="grid grid-cols-[130px_minmax(0,1fr)_minmax(0,1fr)] gap-3">
          <label className="block">
            <span className="mb-1 block text-xs text-ds-text-2">交易所</span>
            <SelectDropdown
              options={tradable.map((s) => ({ value: s.id, label: s.name }))}
              value={leg.exchangeId}
              onChange={(v) => setLeg({ ...leg, exchangeId: v, accountId: "", symbol: "" })}
            />
          </label>
          <label className="block">
            <span className="mb-1 block text-xs text-ds-text-2">账户</span>
            <SelectDropdown
              options={legAccounts.map((a) => ({ value: a.id, label: a.label }))}
              value={leg.accountId}
              onChange={(v) => setLeg({ ...leg, accountId: v })}
              placeholder={legAccounts.length === 0 ? "该交易所暂无账户" : "请选择"}
            />
          </label>
          <label className="block">
            <span className="mb-1 block text-xs text-ds-text-2">品种</span>
            <SelectDropdown
              options={(symbolOptions ?? []).map((s) => ({ value: s, label: s }))}
              value={leg.symbol}
              onChange={(v) => setLeg({ ...leg, symbol: v })}
              placeholder={
                symbolsLoading
                  ? "加载品种…"
                  : symbolOptions !== null && symbolOptions.length === 0
                    ? "两所无共同品种"
                    : "请选择品种"
              }
              disabled={symbolsLoading || symbolOptions === null || symbolOptions.length === 0}
            />
          </label>
        </div>
        {fieldErrors[errorKey] && (
          <div className="mt-2 text-xs text-ds-down">{fieldErrors[errorKey]}</div>
        )}
      </div>
    );
  };

  const paramField = (key: keyof SpreadParams, label: string, unit: string, desc: string) => (
    <label key={key} className="block">
      <span className="mb-1 block text-xs text-ds-text-2">{label}</span>
      <span className="flex items-center gap-1.5">
        <span className="min-w-0 flex-1">
          <Input
            type="number"
            value={params[key]}
            onChange={(e) => setParam(key, e.target.value)}
            inputMode="decimal"
            error={fieldErrors[key]}
          />
        </span>
        {unit && <span className="w-8 shrink-0 text-xs text-ds-text-3">{unit}</span>}
      </span>
      <span className="mt-1 block text-xs text-ds-text-2">{desc}</span>
    </label>
  );

  const setInstantParam = (key: keyof InstantParams, value: string) =>
    setInstantParams((p) => ({ ...p, [key]: value }));

  const instantParamField = (key: keyof InstantParams, label: string, unit: string, desc: string) => (
    <label key={key} className="block">
      <span className="mb-1 block text-xs text-ds-text-2">{label}</span>
      <span className="flex items-center gap-1.5">
        <span className="min-w-0 flex-1">
          <Input
            type="number"
            value={instantParams[key]}
            onChange={(e) => setInstantParam(key, e.target.value)}
            inputMode="decimal"
            error={fieldErrors[key]}
          />
        </span>
        {unit && <span className="w-8 shrink-0 text-xs text-ds-text-3">{unit}</span>}
      </span>
      <span className="mt-1 block text-xs text-ds-text-2">{desc}</span>
    </label>
  );

  return (
    <div>
      {formOpen && formStep === "type" && !editingId && (
        <div className="mb-5 rounded-[10px] border border-ds-line bg-ds-panel p-4">
          <div className="mb-4 text-[13px] font-semibold text-ds-text-1">选择策略类型</div>
          <div className="space-y-2">
            {STRATEGY_TYPES.map((t) => (
              <div
                key={t.kind}
                onClick={
                  t.available
                    ? () => {
                        setSelectedKind(t.kind);
                        setFormStep("config");
                      }
                    : undefined
                }
                className={`flex items-center gap-3 rounded-[10px] border border-ds-line bg-ds-panel-2/50 px-4 py-3 ${
                  t.available ? "cursor-pointer hover:border-ds-accent" : "opacity-60"
                }`}
              >
                <div className="min-w-0 flex-1">
                  <div className="text-[13px] font-semibold text-ds-text-1">{t.name}</div>
                  <div className="text-xs text-ds-text-2">{t.desc}</div>
                </div>
                <Badge tone={t.available ? "up" : "neutral"}>{t.note}</Badge>
              </div>
            ))}
          </div>
          <div className="mt-4 flex gap-2">
            <Button variant="secondary" onClick={() => setFormOpen(false)}>
              取消
            </Button>
          </div>
        </div>
      )}

      {formOpen && formStep === "config" && (
        <div className="mb-5 rounded-[10px] border border-ds-line bg-ds-panel p-4">
          <div className="mb-4 text-[13px] font-semibold text-ds-text-1">
            {editingId ? "编辑实例" : "新建实例"} · {kindName(selectedKind ?? "spread")}
          </div>
          <div className="mb-4 text-[13px] font-semibold text-ds-text-1">两条腿</div>
          <div className="grid grid-cols-2 gap-4">
            {legForm(selectedKind === "spread_instant" ? "挂单腿" : "A 腿", legA, setLegA, "legA")}
            {legForm(selectedKind === "spread_instant" ? "市价腿" : "B 腿", legB, setLegB, "legB")}
          </div>
          {selectedKind === "spread_instant" ? (
            <>
              <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">数量与仓位</div>
              <div className="grid grid-cols-3 gap-3">
                {instantParamField("sizeBase", "每笔数量", "", "每笔基础数量（基础货币）")}
                {instantParamField("maxPositionBase", "仓位上限", "", "挂单腿单边仓位上限，必须 > 0")}
              </div>
              <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">门槛与费率</div>
              <div className="grid grid-cols-3 gap-3">
                {instantParamField("enterBps", "进场门槛", "bps", "计费后价差超过多少触发")}
                {instantParamField("feeMakerBps", "挂单费率", "bps", "maker 腿费率")}
                {instantParamField("feeTakerBps", "市价费率", "bps", "taker 腿费率")}
              </div>
              <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">执行</div>
              <div className="grid grid-cols-3 gap-3">
                {instantParamField("fillTimeoutMs", "成交超时", "毫秒", "挂单多久未成交就撤单")}
                {instantParamField("slippageBps", "滑点保护", "bps", "市价腿价格保护")}
              </div>
              <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">提示</div>
              <div className="space-y-1 text-xs text-ds-text-2">
                <p>挂单被拒或撤单未成交时直接放弃这笔信号，不降级为市价单。</p>
                <p>两腿净敞口超过 2 × 每笔数量时停用实例；停用时若仍有未平仓位会记一条警告，请在交易页平仓。</p>
                {noIntersection && <p className="text-ds-warn">两所无共同品种，无法保存。</p>}
                {formWarning && <p className="text-ds-warn">{formWarning}</p>}
              </div>
            </>
          ) : (
            <>
              <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">参数</div>
              <div className="grid grid-cols-3 gap-3">
                {paramField("midlineBps", "中线", "bps", "两所价差长期均值，需实测")}
                {paramField("upperBps", "上轨", "bps", "偏离多少触发")}
                {paramField("lowerBps", "下轨", "bps", "偏离多少触发")}
                {paramField("persistSec", "持续秒数", "秒", "信号需保持多久")}
                {paramField("takeFraction", "仓位比例", "", "吃可成交深度的比例")}
                {paramField("maxNotionalUsd", "最大名义", "USD", "单次开仓上限")}
                {paramField("feeBpsA", "A 腿费率", "bps", "taker 费率，计入门槛")}
                {paramField("feeBpsB", "B 腿费率", "bps", "taker 费率，计入门槛")}
              </div>
              <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">保护</div>
              <div className="grid grid-cols-3 gap-3">
                {paramField("tpBps", "止盈", "bps", "开仓后挂的保护")}
                {paramField("slBps", "止损", "bps", "开仓后挂的保护")}
              </div>
              <div className="mt-5 mb-3 text-[13px] font-semibold text-ds-text-1">提示</div>
              <div className="space-y-1 text-xs text-ds-text-2">
                <p>止盈 / 止损为 0 表示不挂保护单；保护单为 reduce-only 触发单。</p>
                <p>仓位比例 (0, 1]：每轮最多用该比例的名义开仓。</p>
                {noIntersection && <p className="text-ds-warn">两所无共同品种，无法保存。</p>}
                {midlineWarning && <p className="text-ds-warn">{midlineWarning}</p>}
                {formWarning && <p className="text-ds-warn">{formWarning}</p>}
              </div>
            </>
          )}
          <Checkbox
            className="mt-4"
            label="保存后启用"
            checked={enabled}
            onChange={(e) => setEnabled(e.target.checked)}
          />
          {selectedKind !== "spread_instant" && (
            <Checkbox
              className="mt-2"
              label="只录不下单（用于标定）"
              checked={recordOnly}
              onChange={(e) => setRecordOnly(e.target.checked)}
            />
          )}
          <div className="mt-4 flex gap-2">
            <Button onClick={onSave} loading={saving} disabled={noIntersection}>
              保存
            </Button>
            <Button variant="secondary" onClick={() => setFormOpen(false)}>
              取消
            </Button>
          </div>
        </div>
      )}

      {list.loading && list.data === null ? (
        <PageState loading loadingText="加载策略…" />
      ) : list.error ? (
        <PageState error={`策略列表加载失败：${list.error}`} onRetry={() => list.refresh()} />
      ) : instances.length === 0 && !formOpen ? (
        <PageState
          empty
          action={<Button onClick={openNew}>新建策略</Button>}
        >
          <div>
            <div className="text-[13px] font-semibold text-ds-text-1">当前没有可用策略</div>
            <div className="mt-1">新建一个策略开始。</div>
          </div>
        </PageState>
      ) : instances.length > 0 ? (
        <DataTable
          headers={["启用", "A 腿", "B 腿", "参数摘要", "最近评估", "最近错误", "累计下单", "操作"]}
          colWidths={["7%", "17%", "17%", "16%", "10%", "13%", "7%", "13%"]}
          aligns={["center", "left", "left", "center", "right", "center", "right", "center"]}
          rows={instances.map((v) => [
            <Switch
              checked={v.enabled}
              disabled={togglingId === v.id}
              label={v.enabled ? `停用策略 ${v.id}` : `启用策略 ${v.id}`}
              onChange={(next) => {
                if (next) void onToggle(v, true);
                else setPendingDisable(v);
              }}
            />,
            legCell(v.legA, names, accounts),
            legCell(v.legB, names, accounts),
            v.kind === "spread_instant" && v.instantParams ? (
              <span className="num">
                每笔 {v.instantParams.sizeBase} / 上限 {v.instantParams.maxPositionBase} / 门槛 {v.instantParams.enterBps} bps
              </span>
            ) : (
              <span className="num">
                中 {v.params.midlineBps} / 上 {v.params.upperBps} / 下 {v.params.lowerBps} bps
              </span>
            ),
            <span className="num">{fmtClock(v.lastEvalMs)}</span>,
            v.lastError ? (
              <Tooltip content={v.lastError}>
                <span className="inline-block max-w-40 truncate align-middle text-ds-down">
                  {v.lastError}
                </span>
              </Tooltip>
            ) : (
              "—"
            ),
            <span className="num">{v.ordersPlaced}</span>,
            <span className="flex items-center justify-center gap-1">
              {v.kind !== "spread_instant" && (
                <Button size="sm" variant="ghost" onClick={() => void onAnalyze(v)} disabled={analyzingId === v.id}>
                  分析
                </Button>
              )}
              <Button size="sm" variant="ghost" onClick={() => openEdit(v)}>
                编辑
              </Button>
              <Button size="sm" variant="danger" onClick={() => setPendingDelete(v)}>
                删除
              </Button>
            </span>,
          ])}
        />
      ) : null}

      {analysis && (
        <div className="mt-4 rounded-[10px] border border-ds-line bg-ds-panel p-4">
          <div className="mb-2 flex items-center justify-between">
            <div className="text-[13px] font-semibold text-ds-text-1">
              标定分析 · {analysis.legs}（24 小时）
            </div>
            <Button size="sm" variant="ghost" onClick={() => setAnalysis(null)}>
              收起
            </Button>
          </div>
          <div className="grid grid-cols-4 gap-3 text-[13px]">
            <div><div className="text-xs text-ds-text-2">中线</div><span className="num">{analysis.result.midline} bps</span></div>
            <div><div className="text-xs text-ds-text-2">上轨</div><span className="num">{analysis.result.upper} bps</span></div>
            <div><div className="text-xs text-ds-text-2">下轨</div><span className="num">{analysis.result.lower} bps</span></div>
            <div><div className="text-xs text-ds-text-2">样本分钟</div><span className="num">{analysis.result.minutes}（{analysis.result.samples} 秒）</span></div>
          </div>
          <div className="mt-3 text-xs text-ds-text-2">
            预计每天触发次数：
            {analysis.result.triggerPerDay.map((t) => (
              <span key={t.bandwidth} className="num ml-2">{t.bandwidth}→{t.perDay.toFixed(1)}</span>
            ))}
          </div>
          {analysis.result.warnings.length > 0 && (
            <div className="mt-2 text-xs text-ds-warn">{analysis.result.warnings.join("；")}</div>
          )}
          <div className="mt-3">
            <Button
              size="sm"
              onClick={() => {
                const v = instances.find((x) => x.id === analysis.id);
                if (v) onFillParams(v, analysis.result);
              }}
            >
              填入参数
            </Button>
            <span className="ml-2 text-xs text-ds-text-2">写入中线 / 上轨 / 下轨，需点保存才生效。</span>
          </div>
        </div>
      )}

      <ConfirmDialog
        open={pendingDisable !== null}
        title="确认停用策略"
        confirmText="确认停用"
        message={
          pendingDisable && (
            <>
              停用后该实例不再开仓，正在执行的平仓逻辑也会停止。
              已有仓位的保护单在交易所不受影响，仍需手动处理。
            </>
          )
        }
        onCancel={() => setPendingDisable(null)}
        onConfirm={async () => {
          if (!pendingDisable) return;
          await onToggle(pendingDisable, false);
          setPendingDisable(null);
        }}
      />

      <ConfirmDialog
        open={pendingDelete !== null}
        title="确认删除策略"
        confirmText="确认删除"
        message={
          pendingDelete && (
            <>
              即将删除：{kindName(pendingDelete.kind)}（
              {displaySymbol(pendingDelete.legA.symbol)} ↔{" "}
              {displaySymbol(pendingDelete.legB.symbol)}）。
              删除后不可恢复；已有仓位与其保护单在交易所不受影响。
            </>
          )
        }
        onCancel={() => setPendingDelete(null)}
        onConfirm={async () => {
          if (!pendingDelete) return;
          await onDelete(pendingDelete);
          setPendingDelete(null);
        }}
      />
    </div>
  );
}
