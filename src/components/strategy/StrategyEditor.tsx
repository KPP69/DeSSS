import React, { useEffect, useMemo, useState } from "react";
import {
  Badge,
  Button,
  Icon,
  Input,
  SegmentedControl,
  SelectDropdown,
  Switch,
} from "../ui";
import { fmtBps, fmtUsd } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import { DEFAULT_PARAMS } from "../../lib/types";
import type {
  AccountView,
  CommonSymbolRank,
  InstantParams,
  SaveOutcome,
  SpreadParams,
  StrategyFormValues,
  StrategyView,
  VenueSchema,
} from "../../lib/types";
import { useLiveStore } from "../../store/useLiveStore";
import { useStrategyUiStore } from "../../store/useStrategyUiStore";

type Props = {
  instance: StrategyView | null;
  onSaved: () => void;
  onCancel: () => void;
  onAnalyze?: (v: StrategyView) => void;
  analyzing?: boolean;
  tradable: VenueSchema[];
  names: Record<string, string>;
  accounts: AccountView[];
  rankedSymbols: CommonSymbolRank[] | null;
  symbolsLoading: boolean;
  loadRankedSymbols: (exA: string, exB: string, kind: string) => Promise<void>;
  save: (form: StrategyFormValues, ranked: CommonSymbolRank[] | null) => Promise<SaveOutcome>;
  saving: boolean;
};

/**
 * In-page 2-column strategy editor. All draft state lives in `useStrategyUiStore`
 * so switching pages and returning preserves every field intact.
 */
export default function StrategyEditor({
  instance,
  onSaved,
  onCancel,
  onAnalyze,
  analyzing = false,
  tradable,
  names,
  accounts,
  rankedSymbols,
  symbolsLoading,
  loadRankedSymbols,
  save,
  saving,
}: Props) {
  const live = useLiveStore((s) => s.live);
  const kind = useStrategyUiStore((s) => s.selectedKind);
  const editingId = useStrategyUiStore((s) => s.editingId);
  const draft = useStrategyUiStore((s) => s.draft);
  const patchDraft = useStrategyUiStore((s) => s.patchDraft);
  const setParam = useStrategyUiStore((s) => s.setParam);
  const setInstantParam = useStrategyUiStore((s) => s.setInstantParam);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);
  const [showAdvanced, setShowAdvanced] = useState(false);

  const isInstant = kind === "spread_instant";
  const isEdit = editingId !== null;
  const venueName = (id: string) => names[id] ?? id;

  useEffect(() => {
    if (draft.mode !== "manual") return;
    void loadRankedSymbols(draft.exA, draft.exB, kind);
  }, [draft.mode, draft.exA, draft.exB, kind, loadRankedSymbols]);

  const selectedRank = useMemo(
    () => rankedSymbols?.find((r) => r.baseSymbol === draft.symbol) ?? null,
    [rankedSymbols, draft.symbol],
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

  const accountsA = accounts.filter((a) => a.exchangeId === draft.exA);
  const accountsB = accounts.filter((a) => a.exchangeId === draft.exB);
  const accountAObj = accounts.find((a) => a.id === draft.accA) ?? null;
  const accountBObj = accounts.find((a) => a.id === draft.accB) ?? null;
  const availA = draft.accA ? live[draft.accA]?.availableUsd : undefined;
  const availB = draft.accB ? live[draft.accB]?.availableUsd : undefined;

  const handleSave = async () => {
    if (saving) return;
    setFieldErrors({});
    setFormWarning(null);
    const lev = draft.leverage;
    const params: Record<keyof SpreadParams, string> = {
      ...draft.params,
      leverageA: lev,
      leverageB: lev,
      // Removed TP/SL & profit-target controls stay at safe backend defaults.
      tpBps: String(DEFAULT_PARAMS.tpBps),
      slBps: String(DEFAULT_PARAMS.slBps),
      profitTargetPct: String(DEFAULT_PARAMS.profitTargetPct),
      profitClosePct: String(DEFAULT_PARAMS.profitClosePct),
    };
    const out = await save(
      {
        id: editingId,
        kind,
        mode: draft.mode,
        legA: { exchangeId: draft.exA, accountId: draft.accA, symbol: draft.symbol },
        legB: { exchangeId: draft.exB, accountId: draft.accB, symbol: draft.symbol },
        params,
        instantParams: draft.instantParams,
        enabled: draft.enabled,
        recordOnly: draft.recordOnly,
      },
      rankedSymbols,
    );
    if (out === null) return;
    if (!out.ok) {
      const mapped = { ...out.errors };
      if (mapped.leverageA || mapped.leverageB) {
        mapped.leverage = mapped.leverageA ?? mapped.leverageB;
      }
      setFieldErrors(mapped);
      return;
    }
    if (out.warning) {
      setFormWarning(out.warning);
    } else {
      onSaved();
    }
  };

  const labelCls = "block text-xs text-ds-text-2 mb-1";
  const renderField = (
    key: string,
    label: string,
    value: string,
    onChange: (v: string) => void,
    unit?: string,
    placeholder?: string,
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
    </div>
  );

  return (
    <div className="rounded-ds-md border border-ds-line bg-ds-panel p-5 shadow-ds-card">
      {/* Header: strategy kind + manual/auto toggle + back to list */}
      <div className="flex flex-wrap items-center justify-between gap-3 pb-4 mb-5 border-b border-ds-line">
        <div className="flex items-center gap-3">
          <div className="text-base font-semibold text-ds-text-1">
            {isInstant ? "即时价差套利" : "价差均值回归"}
          </div>
          <SegmentedControl
            ariaLabel="选币模式"
            options={[
              { value: "manual", label: "手动" },
              { value: "auto", label: "自动" },
            ]}
            value={draft.mode}
            onChange={(v) => patchDraft({ mode: v as "manual" | "auto" })}
          />
        </div>
        <Button variant="secondary" size="sm" onClick={onCancel}>
          返回列表
        </Button>
      </div>

      {/* 2-column editor body */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        {/* Left column: Legs, Symbol, Permanent Info Box, Margin/Leverage/Pairs/Fees/FailureLimit */}
        <div className="space-y-4">
          <div className="text-[13px] font-semibold text-ds-text-1">交易腿与仓位</div>

          {/* A leg */}
          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className={labelCls}>{isInstant ? "A 腿（挂单）交易所" : "A 腿交易所"}</label>
              <SelectDropdown
                options={tradable.map((s) => ({ value: s.id, label: s.name }))}
                value={draft.exA}
                onChange={(v) => patchDraft({ exA: v, accA: "", symbol: "" })}
              />
            </div>
            <div>
              <label className={labelCls}>{isInstant ? "A 腿（挂单）账户" : "A 腿账户"}</label>
              <SelectDropdown
                options={accountsA.map((a) => ({ value: a.id, label: a.label }))}
                value={draft.accA}
                onChange={(v) => patchDraft({ accA: v })}
                placeholder={accountsA.length === 0 ? "暂无账户" : "请选择账户"}
              />
              {fieldErrors.legA && <p className="text-xs text-ds-down mt-1">{fieldErrors.legA}</p>}
            </div>
          </div>

          {/* B leg */}
          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className={labelCls}>{isInstant ? "B 腿（市价）交易所" : "B 腿交易所"}</label>
              <SelectDropdown
                options={tradable.map((s) => ({ value: s.id, label: s.name }))}
                value={draft.exB}
                onChange={(v) => patchDraft({ exB: v, accB: "", symbol: "" })}
              />
            </div>
            <div>
              <label className={labelCls}>{isInstant ? "B 腿（市价）账户" : "B 腿账户"}</label>
              <SelectDropdown
                options={accountsB.map((a) => ({ value: a.id, label: a.label }))}
                value={draft.accB}
                onChange={(v) => patchDraft({ accB: v })}
                placeholder={accountsB.length === 0 ? "暂无账户" : "请选择账户"}
              />
              {fieldErrors.legB && <p className="text-xs text-ds-down mt-1">{fieldErrors.legB}</p>}
            </div>
          </div>

          {/* Symbol */}
          <div>
            <label className={labelCls}>标的</label>
            {draft.mode === "auto" ? (
              <div className="flex items-center gap-2 h-8">
                <Badge tone="info" size="md">自动选择最优标的</Badge>
                {instance?.activeSymbol && (
                  <span className="text-xs text-ds-text-2">
                    当前锁定：<span className="num">{displaySymbol(instance.activeSymbol)}</span>
                  </span>
                )}
              </div>
            ) : (
              <>
                <SelectDropdown
                  options={symbolSelectOptions}
                  value={draft.symbol}
                  onChange={(v) => patchDraft({ symbol: v })}
                  disabled={symbolsLoading || symbolSelectOptions.length === 0}
                  placeholder={
                    symbolsLoading
                      ? "正在加载共同标的…"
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

          {/* Permanent 2-row Info Box — always rendered so layout never jumps */}
          <div className="rounded-ds-sm border-y border-ds-line bg-ds-bg-2 px-3 py-2.5 text-xs">
            <div className="grid grid-cols-4 gap-2 text-ds-text-3 pb-1.5 border-b border-ds-line/70">
              <span>交易所</span>
              <span>账户</span>
              <span className="text-right">可用资金</span>
              <span className="text-right">标的最大杠杆</span>
            </div>
            <div className="grid grid-cols-4 gap-2 pt-2 text-ds-text-1 items-center">
              <span className="truncate">{draft.exA ? venueName(draft.exA) : "—"}</span>
              <span className="truncate text-ds-text-2">{accountAObj?.label ?? "—"}</span>
              <span className="num text-right">{availA != null ? fmtUsd(availA) : "—"}</span>
              <span className="num text-right">
                {selectedRank?.maxLeverageA != null ? `${selectedRank.maxLeverageA}x` : "—"}
              </span>
            </div>
            <div className="grid grid-cols-4 gap-2 pt-1.5 text-ds-text-1 items-center">
              <span className="truncate">{draft.exB ? venueName(draft.exB) : "—"}</span>
              <span className="truncate text-ds-text-2">{accountBObj?.label ?? "—"}</span>
              <span className="num text-right">{availB != null ? fmtUsd(availB) : "—"}</span>
              <span className="num text-right">
                {selectedRank?.maxLeverageB != null ? `${selectedRank.maxLeverageB}x` : "—"}
              </span>
            </div>
          </div>

          {/* Unified margin, single leverage, pairs, fees, failure auto-disable */}
          <div className="grid grid-cols-2 gap-3">
            {renderField(
              "marginPerLegUsd",
              "每腿保证金",
              draft.params.marginPerLegUsd,
              (v) => setParam("marginPerLegUsd", v),
              "USD",
            )}
            {renderField(
              "leverage",
              "两腿杠杆",
              draft.leverage,
              (v) => patchDraft({ leverage: v }),
              "x",
              draft.mode === "auto" ? "留空 = 自动使用最大杠杆" : undefined,
            )}
            {renderField("pairs", "配对", draft.params.pairs, (v) => setParam("pairs", v), "对")}
            {renderField(
              "maxConsecutiveFailures",
              "连续失败自动停用",
              draft.params.maxConsecutiveFailures ?? "3",
              (v) => setParam("maxConsecutiveFailures", v),
              "次",
              "0 = 不自动停用",
            )}
            {renderField("feeBpsA", "A 腿费率", draft.params.feeBpsA, (v) => setParam("feeBpsA", v), "bps")}
            {renderField("feeBpsB", "B 腿费率", draft.params.feeBpsB, (v) => setParam("feeBpsB", v), "bps")}
          </div>
        </div>

        {/* Right column: Strategy-specific params + dry-run / enable switches */}
        <div className="space-y-4">
          <div className="flex items-center justify-between">
            <div className="text-[13px] font-semibold text-ds-text-1">参数</div>
            {isEdit && instance && !isInstant && onAnalyze && (
              <Button
                variant="secondary"
                size="sm"
                loading={analyzing}
                onClick={() => onAnalyze(instance)}
              >
                24h 标定分析
              </Button>
            )}
          </div>

          {isInstant ? (
            <div className="grid grid-cols-2 gap-3">
              {renderField(
                "enterBps",
                "进场门槛",
                draft.instantParams.enterBps,
                (v) => setInstantParam("enterBps", v),
                "bps",
              )}
              {renderField(
                "fillTimeoutMs",
                "成交超时",
                draft.instantParams.fillTimeoutMs,
                (v) => setInstantParam("fillTimeoutMs", v),
                "ms",
              )}
              {renderField(
                "slippageBps",
                "滑点保护",
                draft.instantParams.slippageBps,
                (v) => setInstantParam("slippageBps", v),
                "bps",
              )}
            </div>
          ) : (
            <div className="grid grid-cols-2 gap-3">
              {renderField("midlineBps", "中线", draft.params.midlineBps, (v) => setParam("midlineBps", v), "bps")}
              {renderField("upperBps", "上轨", draft.params.upperBps, (v) => setParam("upperBps", v), "bps")}
              {renderField("lowerBps", "下轨", draft.params.lowerBps, (v) => setParam("lowerBps", v), "bps")}
              {renderField("persistSec", "持续秒数", draft.params.persistSec, (v) => setParam("persistSec", v), "秒")}
              {renderField(
                "takeFraction",
                "吃深度比例",
                draft.params.takeFraction,
                (v) => setParam("takeFraction", v),
              )}
            </div>
          )}

          <div className="border-t border-ds-line pt-3">
            <Button
              variant="ghost"
              size="sm"
              aria-expanded={showAdvanced}
              onClick={() => setShowAdvanced((v) => !v)}
              className="!px-0 inline-flex items-center gap-1 text-xs text-ds-text-2 hover:text-ds-text-1"
            >
              <span>高级参数</span>
              <Icon
                name="chevron-down"
                size={14}
                className={`transition-transform duration-ds-fast ease-ds-out ${showAdvanced ? "rotate-180" : ""}`}
              />
            </Button>
            {showAdvanced && (
              <div className="mt-3 grid grid-cols-2 gap-3">
                {isInstant ? (
                  <>
                    {renderField(
                      "longThresholdBps",
                      "做多阈值",
                      draft.instantParams.longThresholdBps ?? "",
                      (v) => setInstantParam("longThresholdBps", v),
                      "bps",
                      "默认 0",
                    )}
                    {renderField(
                      "shortThresholdBps",
                      "做空阈值",
                      draft.instantParams.shortThresholdBps ?? "",
                      (v) => setInstantParam("shortThresholdBps", v),
                      "bps",
                      "默认 0",
                    )}
                    {renderField(
                      "cooldownSec",
                      "冷却时间",
                      draft.instantParams.cooldownSec ?? "",
                      (v) => setInstantParam("cooldownSec", v),
                      "秒",
                      "默认 0",
                    )}
                    {renderField(
                      "hedgeSlippageBps",
                      "对冲滑点",
                      draft.instantParams.hedgeSlippageBps ?? "",
                      (v) => setInstantParam("hedgeSlippageBps", v),
                      "bps",
                      "默认 25",
                    )}
                  </>
                ) : (
                  <>
                    {renderField(
                      "inventoryScaleBps",
                      "库存偏移",
                      draft.params.inventoryScaleBps ?? "",
                      (v) => setParam("inventoryScaleBps", v),
                      "bps",
                      "默认 0",
                    )}
                    {renderField(
                      "inventoryFloorFrac",
                      "库存底线比例",
                      draft.params.inventoryFloorFrac ?? "",
                      (v) => setParam("inventoryFloorFrac", v),
                      undefined,
                      "默认 0.25",
                    )}
                    {renderField(
                      "legSlippageBps",
                      "开仓滑点",
                      draft.params.legSlippageBps ?? "",
                      (v) => setParam("legSlippageBps", v),
                      "bps",
                      "默认 15",
                    )}
                    {renderField(
                      "hedgeSlippageBps",
                      "对冲滑点",
                      draft.params.hedgeSlippageBps ?? "",
                      (v) => setParam("hedgeSlippageBps", v),
                      "bps",
                      "默认 25",
                    )}
                    {renderField(
                      "cooldownSec",
                      "冷却时间",
                      draft.params.cooldownSec ?? "",
                      (v) => setParam("cooldownSec", v),
                      "秒",
                      "默认 0",
                    )}
                  </>
                )}
              </div>
            )}
          </div>

          <div className="border-t border-ds-line pt-4 space-y-3">
            <div className="flex items-center justify-between">
              <div>
                <div className="text-[13px] text-ds-text-1">演练开关（只录不下单）</div>
                <div className="text-xs text-ds-text-3">仅采集盘口与价差，不发送真实委托</div>
              </div>
              <Switch
                checked={draft.recordOnly}
                onChange={(v) => patchDraft({ recordOnly: v })}
                label="演练开关"
              />
            </div>
            <div className="flex items-center justify-between">
              <div>
                <div className="text-[13px] text-ds-text-1">保存后启用</div>
                <div className="text-xs text-ds-text-3">保存后立即由后台策略引擎接管运行</div>
              </div>
              <Switch
                checked={draft.enabled}
                onChange={(v) => patchDraft({ enabled: v })}
                label="保存后启用"
              />
            </div>
          </div>

          {formWarning && (
            <div className="rounded-ds-sm border border-ds-warn/50 bg-ds-panel-2 px-3 py-2 text-xs text-ds-warn">
              {formWarning}
            </div>
          )}
        </div>
      </div>

      {/* Bottom right-aligned footer: Cancel + Save */}
      <div className="mt-6 pt-4 border-t border-ds-line flex items-center justify-end gap-2">
        <Button variant="secondary" onClick={onCancel} disabled={saving}>
          取消
        </Button>
        <Button onClick={() => void handleSave()} loading={saving}>
          保存
        </Button>
      </div>
    </div>
  );
}
