import React, { useEffect, useMemo, useState } from "react";
import {
  Badge,
  Button,
  Drawer,
  Input,
  SegmentedControl,
  SelectDropdown,
  Switch,
} from "../ui";
import { fmtBps, fmtUsd } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import { DEFAULT_INSTANT_PARAMS, DEFAULT_PARAMS } from "../../lib/types";
import type {
  AccountView,
  CommonSymbolRank,
  InstantParams,
  SaveOutcome,
  SpreadParams,
  StrategyFormValues,
  StrategySchema,
  StrategyView,
  VenueSchema,
} from "../../lib/types";
import { useLiveStore } from "../../store/useLiveStore";

const toStrings = <T extends Record<string, number | undefined>>(p: T): Record<keyof T, string> =>
  Object.fromEntries(
    Object.entries(p).map(([k, v]) => [k, v == null ? "" : String(v)]),
  ) as Record<keyof T, string>;

const FALLBACK_KINDS: { value: string; label: string }[] = [
  { value: "spread", label: "均值回归" },
  { value: "spread_instant", label: "即时价差" },
];

type Props = {
  open: boolean;
  instance: StrategyView | null;
  paramOverride?: Partial<Record<keyof SpreadParams, string>>;
  onSaved: () => void;
  onClose: () => void;
  onAnalyze?: (v: StrategyView) => void;
  analyzing?: boolean;
  strategySchemas: StrategySchema[];
  tradable: VenueSchema[];
  accounts: AccountView[];
  rankedSymbols: CommonSymbolRank[] | null;
  symbolsLoading: boolean;
  loadRankedSymbols: (exA: string, exB: string, kind: string) => Promise<void>;
  save: (form: StrategyFormValues, ranked: CommonSymbolRank[] | null) => Promise<SaveOutcome>;
  saving: boolean;
};

/**
 * Unified 480px right-side Strategy Drawer:
 * - Stacked labels (label above input) so validation errors expand cleanly.
 * - Supports Manual (ranked common symbols with live spread bps & max lev)
 *   and Auto mode (optional leverage = auto max leverage).
 * - Renders strategy-specific signal fields from `StrategySchema`.
 */
export default function StrategyDrawer({
  open,
  instance,
  paramOverride,
  onSaved,
  onClose,
  onAnalyze,
  analyzing = false,
  strategySchemas,
  tradable,
  accounts,
  rankedSymbols,
  symbolsLoading,
  loadRankedSymbols,
  save,
  saving,
}: Props) {
  const live = useLiveStore((s) => s.live);
  const isEdit = instance !== null;

  const [kind, setKind] = useState<string>(instance?.kind ?? "spread");
  const [mode, setMode] = useState<"manual" | "auto">(instance?.mode ?? "manual");
  const [exA, setExA] = useState<string>(instance?.legA.exchangeId ?? tradable[0]?.id ?? "hyperliquid");
  const [accA, setAccA] = useState<string>(instance?.legA.accountId ?? "");
  const [exB, setExB] = useState<string>(
    instance?.legB.exchangeId ?? tradable[1]?.id ?? tradable[0]?.id ?? "entropy",
  );
  const [accB, setAccB] = useState<string>(instance?.legB.accountId ?? "");
  const [symbol, setSymbol] = useState<string>(
    instance?.legA.symbol ? displaySymbol(instance.legA.symbol) : "",
  );
  const [params, setParams] = useState<Record<keyof SpreadParams, string>>(() =>
    instance
      ? { ...toStrings({ ...DEFAULT_PARAMS, ...instance.params }), ...paramOverride }
      : toStrings(DEFAULT_PARAMS),
  );
  const [instantParams, setInstantParams] = useState<Record<keyof InstantParams, string>>(() =>
    instance?.instantParams
      ? toStrings(instance.instantParams)
      : toStrings(DEFAULT_INSTANT_PARAMS),
  );
  const [enabled, setEnabled] = useState<boolean>(instance?.enabled ?? true);
  const [recordOnly, setRecordOnly] = useState<boolean>(instance?.recordOnly ?? false);
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);

  useEffect(() => {
    if (!open) return;
    setKind(instance?.kind ?? strategySchemas[0]?.kind ?? "spread");
    setMode(instance?.mode ?? "manual");
    setExA(instance?.legA.exchangeId ?? tradable[0]?.id ?? "hyperliquid");
    setAccA(instance?.legA.accountId ?? "");
    setExB(instance?.legB.exchangeId ?? tradable[1]?.id ?? tradable[0]?.id ?? "entropy");
    setAccB(instance?.legB.accountId ?? "");
    setSymbol(instance?.legA.symbol ? displaySymbol(instance.legA.symbol) : "");
    setParams(
      instance
        ? { ...toStrings({ ...DEFAULT_PARAMS, ...instance.params }), ...paramOverride }
        : toStrings(DEFAULT_PARAMS),
    );
    setInstantParams(
      instance?.instantParams
        ? toStrings(instance.instantParams)
        : toStrings(DEFAULT_INSTANT_PARAMS),
    );
    setEnabled(instance?.enabled ?? true);
    setRecordOnly(instance?.recordOnly ?? false);
    setFieldErrors({});
    setFormWarning(null);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open, instance?.id, paramOverride]);

  useEffect(() => {
    if (!open || mode !== "manual") return;
    void loadRankedSymbols(exA, exB, kind);
  }, [open, mode, exA, exB, kind, loadRankedSymbols]);

  const activeSchema = useMemo(
    () => strategySchemas.find((s) => s.kind === kind),
    [strategySchemas, kind],
  );

  const kindOptions = useMemo(
    () =>
      strategySchemas.length > 0
        ? strategySchemas.map((s) => ({ value: s.kind, label: s.name }))
        : FALLBACK_KINDS,
    [strategySchemas],
  );

  const selectedRank = useMemo(
    () => rankedSymbols?.find((r) => r.baseSymbol === symbol) ?? null,
    [rankedSymbols, symbol],
  );

  const symbolSelectOptions = useMemo(
    () =>
      (rankedSymbols ?? []).map((r) => {
        const lev = r.maxLeverage != null ? ` · 最大 ${r.maxLeverage}x` : "";
        return {
          value: r.baseSymbol,
          label: `${r.baseSymbol} · 价差 ${fmtBps(Math.abs(r.spreadBps))}${lev}`,
        };
      }),
    [rankedSymbols],
  );

  const setParam = (k: keyof SpreadParams, v: string) =>
    setParams((p) => ({ ...p, [k]: v }));

  const setInstant = (k: keyof InstantParams, v: string) =>
    setInstantParams((p) => ({ ...p, [k]: v }));

  const handleSave = async () => {
    if (saving) return;
    setFieldErrors({});
    setFormWarning(null);
    const out = await save(
      {
        id: instance?.id ?? null,
        kind,
        mode,
        legA: { exchangeId: exA, accountId: accA, symbol },
        legB: { exchangeId: exB, accountId: accB, symbol },
        params,
        instantParams,
        enabled,
        recordOnly,
      },
      rankedSymbols,
    );
    if (out === null) return;
    if (!out.ok) {
      setFieldErrors(out.errors);
      return;
    }
    if (out.warning) {
      setFormWarning(out.warning);
    } else {
      onSaved();
    }
  };

  const accountsA = accounts.filter((a) => a.exchangeId === exA);
  const accountsB = accounts.filter((a) => a.exchangeId === exB);
  const availA = accA ? live[accA]?.availableUsd : undefined;
  const availB = accB ? live[accB]?.availableUsd : undefined;
  const isInstant = kind === "spread_instant";
  const labelCls = "block text-xs text-ds-text-2 mb-1";

  // Signal-specific fields from backend schema (excluding unified risk/position keys).
  const unifiedKeys = new Set([
    "marginPerLegUsd",
    "leverageA",
    "leverageB",
    "pairs",
    "feeBpsA",
    "feeBpsB",
    "tpBps",
    "slBps",
    "profitTargetPct",
    "profitClosePct",
    "maxConsecutiveFailures",
    "recordOnly",
    "enabled",
  ]);
  const schemaSignalFields = (activeSchema?.fields ?? []).filter(
    (f) => f.fieldType === "number" && !unifiedKeys.has(f.key),
  );

  const renderNumberField = (
    key: string,
    label: string,
    value: string,
    onChange: (v: string) => void,
    unit?: string | null,
    placeholder?: string,
    hint?: string | null,
  ) => (
    <div key={key}>
      <label className={labelCls}>
        {label}
        {unit ? <span className="text-ds-text-3 ml-1">({unit})</span> : null}
      </label>
      <Input
        type="number"
        inputMode="decimal"
        value={value}
        placeholder={placeholder}
        error={fieldErrors[key]}
        onChange={(e) => onChange(e.target.value)}
      />
      {hint && <p className="text-xs text-ds-text-3 mt-1">{hint}</p>}
    </div>
  );

  return (
    <Drawer
      open={open}
      title={isEdit ? "编辑策略" : "新建策略"}
      onClose={onClose}
      footer={
        <>
          {isEdit && instance && (activeSchema?.supportsCalibration ?? kind === "spread") && onAnalyze && (
            <Button
              variant="ghost"
              size="sm"
              loading={analyzing}
              onClick={() => onAnalyze(instance)}
              className="mr-auto"
            >
              24h 标定分析
            </Button>
          )}
          <Button variant="secondary" onClick={onClose} disabled={saving}>
            取消
          </Button>
          <Button onClick={() => void handleSave()} loading={saving}>
            保存
          </Button>
        </>
      }
    >
      <div className="space-y-5">
        {/* Strategy kind & mode */}
        <div className="space-y-3">
          <div className="flex items-center justify-between gap-2">
            <div>
              <div className={labelCls}>策略类型</div>
              {isEdit ? (
                <Badge tone="info" size="md">
                  {kindOptions.find((k) => k.value === kind)?.label ?? kind}
                </Badge>
              ) : (
                <SegmentedControl
                  ariaLabel="策略类型"
                  options={kindOptions}
                  value={kind}
                  onChange={setKind}
                />
              )}
            </div>
            <div>
              <div className={labelCls}>选币模式</div>
              <SegmentedControl
                ariaLabel="选币模式"
                options={[
                  { value: "manual", label: "手动" },
                  { value: "auto", label: "自动" },
                ]}
                value={mode}
                onChange={(v) => setMode(v as "manual" | "auto")}
              />
            </div>
          </div>
          {activeSchema?.description && (
            <p className="text-xs text-ds-text-3">{activeSchema.description}</p>
          )}
        </div>

        {/* Legs & Symbol */}
        <div className="border-t border-ds-line pt-4 space-y-3">
          <div className="text-[13px] font-semibold text-ds-text-1">交易腿与标的</div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className={labelCls}>{isInstant ? "挂单腿交易所" : "A 腿交易所"}</label>
              <SelectDropdown
                options={tradable.map((s) => ({ value: s.id, label: s.name }))}
                value={exA}
                onChange={(v) => {
                  setExA(v);
                  setAccA("");
                  setSymbol("");
                }}
              />
            </div>
            <div>
              <label className={labelCls}>
                {isInstant ? "挂单腿账户" : "A 腿账户"}
                {availA != null && <span className="num text-ds-text-3 ml-1">可用 {fmtUsd(availA)}</span>}
              </label>
              <SelectDropdown
                options={accountsA.map((a) => ({ value: a.id, label: a.label }))}
                value={accA}
                onChange={setAccA}
                placeholder={accountsA.length === 0 ? "暂无账户" : "请选择账户"}
              />
              {fieldErrors.legA && <p className="text-xs text-ds-down mt-1">{fieldErrors.legA}</p>}
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className={labelCls}>{isInstant ? "市价腿交易所" : "B 腿交易所"}</label>
              <SelectDropdown
                options={tradable.map((s) => ({ value: s.id, label: s.name }))}
                value={exB}
                onChange={(v) => {
                  setExB(v);
                  setAccB("");
                  setSymbol("");
                }}
              />
            </div>
            <div>
              <label className={labelCls}>
                {isInstant ? "市价腿账户" : "B 腿账户"}
                {availB != null && <span className="num text-ds-text-3 ml-1">可用 {fmtUsd(availB)}</span>}
              </label>
              <SelectDropdown
                options={accountsB.map((a) => ({ value: a.id, label: a.label }))}
                value={accB}
                onChange={setAccB}
                placeholder={accountsB.length === 0 ? "暂无账户" : "请选择账户"}
              />
              {fieldErrors.legB && <p className="text-xs text-ds-down mt-1">{fieldErrors.legB}</p>}
            </div>
          </div>

          <div>
            <label className={labelCls}>交易标的</label>
            {mode === "auto" ? (
              <div className="flex items-center gap-2 py-1">
                <Badge tone="info" size="md">自动选择最优标的</Badge>
                {instance?.activeSymbol && (
                  <span className="text-xs text-ds-text-2 num">
                    当前锁定：{displaySymbol(instance.activeSymbol)}
                  </span>
                )}
              </div>
            ) : (
              <>
                <SelectDropdown
                  options={symbolSelectOptions}
                  value={symbol}
                  onChange={setSymbol}
                  disabled={symbolsLoading || symbolSelectOptions.length === 0}
                  placeholder={
                    symbolsLoading
                      ? "正在计算共同标的排行…"
                      : symbolSelectOptions.length === 0
                        ? "两所无共同品种"
                        : "请选择共同标的（按价差排序）"
                  }
                />
                {fieldErrors.symbol && (
                  <p className="text-xs text-ds-down mt-1">{fieldErrors.symbol}</p>
                )}
              </>
            )}
          </div>
        </div>

        {/* Unified Position & Risk */}
        <div className="border-t border-ds-line pt-4 space-y-3">
          <div className="text-[13px] font-semibold text-ds-text-1">仓位与风控</div>
          <div className="grid grid-cols-2 gap-3">
            {renderNumberField("marginPerLegUsd", "每腿保证金", params.marginPerLegUsd, (v) => setParam("marginPerLegUsd", v), "USD")}
            {renderNumberField("pairs", "最大配对数", params.pairs, (v) => setParam("pairs", v), "对")}
            {renderNumberField(
              "leverageA",
              "A 腿杠杆",
              params.leverageA,
              (v) => setParam("leverageA", v),
              selectedRank?.maxLeverageA != null ? `最大 ${selectedRank.maxLeverageA}x` : "x",
              mode === "auto" ? "留空 = 自动使用最大杠杆" : undefined,
            )}
            {renderNumberField(
              "leverageB",
              "B 腿杠杆",
              params.leverageB,
              (v) => setParam("leverageB", v),
              selectedRank?.maxLeverageB != null ? `最大 ${selectedRank.maxLeverageB}x` : "x",
              mode === "auto" ? "留空 = 自动使用最大杠杆" : undefined,
            )}
            {renderNumberField("feeBpsA", "A 腿费率", params.feeBpsA, (v) => setParam("feeBpsA", v), "bps")}
            {renderNumberField("feeBpsB", "B 腿费率", params.feeBpsB, (v) => setParam("feeBpsB", v), "bps")}
            {renderNumberField("tpBps", "止盈触发", params.tpBps, (v) => setParam("tpBps", v), "bps", "0 = 关闭")}
            {renderNumberField("slBps", "止损触发", params.slBps, (v) => setParam("slBps", v), "bps", "0 = 关闭")}
            {renderNumberField("profitTargetPct", "收益目标", params.profitTargetPct, (v) => setParam("profitTargetPct", v), "%", "0 = 关闭")}
            {renderNumberField("profitClosePct", "目标平仓比例", params.profitClosePct, (v) => setParam("profitClosePct", v), "%")}
            {renderNumberField(
              "maxConsecutiveFailures",
              "连续失败自动停用",
              params.maxConsecutiveFailures ?? "3",
              (v) => setParam("maxConsecutiveFailures", v),
              "次",
              "0 = 不自动停用",
            )}
          </div>
        </div>

        {/* Strategy-specific signal fields (schema-driven with safe fallback) */}
        <div className="border-t border-ds-line pt-4 space-y-3">
          <div className="text-[13px] font-semibold text-ds-text-1">策略信号参数</div>
          <div className="grid grid-cols-2 gap-3">
            {schemaSignalFields.length > 0 ? (
              schemaSignalFields.map((f) => {
                const isInstantKey = f.key in instantParams;
                const val = isInstantKey
                  ? instantParams[f.key as keyof InstantParams] ?? ""
                  : params[f.key as keyof SpreadParams] ?? "";
                const setter = (v: string) =>
                  isInstantKey
                    ? setInstant(f.key as keyof InstantParams, v)
                    : setParam(f.key as keyof SpreadParams, v);
                return renderNumberField(f.key, f.label, val, setter, f.unit, undefined, f.hint);
              })
            ) : isInstant ? (
              <>
                {renderNumberField("enterBps", "进场门槛", instantParams.enterBps, (v) => setInstant("enterBps", v), "bps")}
                {renderNumberField("feeMakerBps", "挂单费率", instantParams.feeMakerBps, (v) => setInstant("feeMakerBps", v), "bps")}
                {renderNumberField("feeTakerBps", "市价费率", instantParams.feeTakerBps, (v) => setInstant("feeTakerBps", v), "bps")}
                {renderNumberField("fillTimeoutMs", "成交超时", instantParams.fillTimeoutMs, (v) => setInstant("fillTimeoutMs", v), "ms")}
                {renderNumberField("slippageBps", "滑点保护", instantParams.slippageBps, (v) => setInstant("slippageBps", v), "bps")}
              </>
            ) : (
              <>
                {renderNumberField("midlineBps", "中线", params.midlineBps, (v) => setParam("midlineBps", v), "bps")}
                {renderNumberField("upperBps", "上轨", params.upperBps, (v) => setParam("upperBps", v), "bps")}
                {renderNumberField("lowerBps", "下轨", params.lowerBps, (v) => setParam("lowerBps", v), "bps")}
                {renderNumberField("persistSec", "持续秒数", params.persistSec, (v) => setParam("persistSec", v), "秒")}
                {renderNumberField("takeFraction", "吃深度比例", params.takeFraction, (v) => setParam("takeFraction", v))}
              </>
            )}
          </div>
        </div>

        {/* Switches */}
        <div className="border-t border-ds-line pt-4 space-y-3">
          <div className="flex items-center justify-between">
            <div>
              <div className="text-[13px] text-ds-text-1">保存后启用</div>
              <div className="text-xs text-ds-text-3">开启后立即由后台策略引擎接管运行</div>
            </div>
            <Switch checked={enabled} onChange={setEnabled} label="保存后启用" />
          </div>
          <div className="flex items-center justify-between">
            <div>
              <div className="text-[13px] text-ds-text-1">只录不下单（试运行）</div>
              <div className="text-xs text-ds-text-3">仅采集盘口与价差，不发送真实委托</div>
            </div>
            <Switch checked={recordOnly} onChange={setRecordOnly} label="只录不下单" />
          </div>
        </div>

        {formWarning && (
          <div className="rounded-lg border border-ds-warn/50 bg-ds-panel-2 px-3 py-2 text-xs text-ds-warn">
            {formWarning}
          </div>
        )}
      </div>
    </Drawer>
  );
}
