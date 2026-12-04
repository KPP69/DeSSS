import React, { useEffect, useMemo, useState } from "react";
import {
  Badge,
  Button,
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
    const lev = draft.mode === "auto" ? "0" : draft.leverage;
    const params: Record<keyof SpreadParams, string> = {
      ...draft.params,
      leverageA: lev,
      leverageB: lev,
      // Removed TP/SL & profit-target controls stay at safe backend defaults.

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
    hint: string,
    value: string,
    onChange: (v: string) => void,
    unit?: string,
    placeholder?: string,
  ) => (
    <div key={key} title={hint}>
      <label className="block text-xs font-medium text-ds-text-1 truncate">
        {label}
        {unit ? <span className="text-ds-text-3 font-normal ml-1">({unit})</span> : null}
      </label>
      <p className="text-[11px] leading-tight text-ds-text-3 truncate mt-0.5 mb-1">{hint}</p>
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
    <div className="rounded-ds-md border border-ds-line bg-ds-panel p-4 shadow-ds-card">
      {/* Header: strategy kind + manual/auto toggle + back to list */}
      <div className="flex flex-wrap items-center justify-between gap-2 pb-2.5 mb-3 border-b border-ds-line">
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
            onChange={(v) => {
              const nextMode = v as "manual" | "auto";
              patchDraft({
                mode: nextMode,
                ...(nextMode === "auto" ? { leverage: "" } : {}),
              });
            }}
          />
        </div>
        <Button variant="secondary" size="sm" onClick={onCancel}>
          返回列表
        </Button>
      </div>

      {/* 2-column editor body */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        {/* Left column: Legs, Symbol, Permanent Info Box, Margin/Leverage/Pairs/Fees/FailureLimit */}
        <div className="space-y-2.5">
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
                        ? "两所无共同标的"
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
          {(() => {
            const feeA = isInstant ? (accountAObj?.makerFeePct ?? 0) : (accountAObj?.takerFeePct ?? 0);
            const feeB = accountBObj?.takerFeePct ?? 0;
            const feeTypeA = isInstant ? "Maker" : "Taker";
            return (
              <div className="rounded-ds-sm border-y border-ds-line bg-ds-bg-2 px-3 py-1.5 text-xs">
                <div className="grid grid-cols-5 gap-2 text-ds-text-3 pb-1 border-b border-ds-line/70">
                  <span>交易所</span>
                  <span>账户</span>
                  <span className="text-right" title="手续费自动取自账户设置">手续费</span>
                  <span className="text-right">可用资金</span>
                  <span className="text-right">标的最大杠杆</span>
                </div>
                <div className="grid grid-cols-5 gap-2 pt-1 text-ds-text-1 items-center">
                  <span className="truncate">{draft.exA ? venueName(draft.exA) : "—"}</span>
                  <span className="truncate text-ds-text-2">{accountAObj?.label ?? "—"}</span>
                  <span className="num text-right text-ds-text-2" title={`A 腿（${feeTypeA}）自动取自账户设置`}>
                    {feeA}%
                  </span>
                  <span className="num text-right">{availA != null ? fmtUsd(availA) : "—"}</span>
                  <span className="num text-right">
                    {selectedRank?.maxLeverageA != null ? `${selectedRank.maxLeverageA}x` : "—"}
                  </span>
                </div>
                <div className="grid grid-cols-5 gap-2 pt-1 text-ds-text-1 items-center">
                  <span className="truncate">{draft.exB ? venueName(draft.exB) : "—"}</span>
                  <span className="truncate text-ds-text-2">{accountBObj?.label ?? "—"}</span>
                  <span className="num text-right text-ds-text-2" title="B 腿（Taker）自动取自账户设置">
                    {feeB}%
                  </span>
                  <span className="num text-right">{availB != null ? fmtUsd(availB) : "—"}</span>
                  <span className="num text-right">
                    {selectedRank?.maxLeverageB != null ? `${selectedRank.maxLeverageB}x` : "—"}
                  </span>
                </div>
              </div>
            );
          })()}

          {/* Unified margin, single leverage, pairs, fees, failure auto-disable */}
          <div className="grid grid-cols-2 gap-x-3 gap-y-2">
            {renderField(
              "marginPerLegUsd",
              "每腿保证金",
              "单腿单组投入保证金，决定单笔名义上限（保证金 × 杠杆）",
              draft.params.marginPerLegUsd,
              (v) => setParam("marginPerLegUsd", v),
              "USD",
              "默认 100",
            )}
            {draft.mode === "auto" ? (
              <div>
                <label className="block text-xs font-medium text-ds-text-1">
                  两腿杠杆<span className="text-ds-text-3 font-normal ml-1">(x)</span>
                </label>
                <p className="text-[11px] leading-tight text-ds-text-3 truncate mt-0.5 mb-1" title="自动取两所共同允许的最大杠杆，开仓前自动同步">
                  自动取两所共同允许的最大杠杆，开仓前自动同步
                </p>
                <div className="flex items-center h-8">
                  <Badge tone="info" size="md">自动匹配标的最大杠杆</Badge>
                </div>
              </div>
            ) : (
              renderField(
                "leverage",
                "两腿杠杆",
                "统一同步两腿杠杆倍数，决定单笔可开名义仓位",
                draft.leverage,
                (v) => patchDraft({ leverage: v }),
                "x",
                "默认 1",
              )
            )}
            {isInstant ? (
              <>
                {renderField(
                  "pairs",
                  "配对",
                  "最大同时持仓组数，决定策略总持仓上限",
                  draft.params.pairs,
                  (v) => setParam("pairs", v),
                  "对",
                  "默认 1",
                )}
                {renderField(
                  "maxConsecutiveFailures",
                  "连续失败自动停用",
                  "任意单腿连续失败达此次数即停用策略",
                  draft.params.maxConsecutiveFailures ?? "",
                  (v) => setParam("maxConsecutiveFailures", v),
                  "次",
                  "默认3，0关闭",
                )}
              </>
            ) : (
              <>
                {renderField(
                  "autoPoolSize",
                  "自动录制池上限",
                  "自动模式同时录制的共同标的上限（1–100），超出后按迟滞轮换",
                  draft.params.autoPoolSize ?? "",
                  (v) => setParam("autoPoolSize", v),
                  "个",
                  "默认 20",
                )}
                {renderField(
                  "maxPriceDiffBps",
                  "最大价差保护",
                  "双边标的价格偏离超过该阈值时拒绝选币与开仓，防止异常标的大额误开",
                  draft.params.maxPriceDiffBps ?? "",
                  (v) => setParam("maxPriceDiffBps", v),
                  "bps",
                  "默认 500",
                )}
              </>
            )}
          </div>
        </div>

        {/* Right column: Strategy-specific params (all shown directly) + dry-run / enable switches */}
        <div className="space-y-2.5">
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
            <div className="grid grid-cols-2 gap-x-3 gap-y-2">
              {renderField(
                "enterBps",
                "进场门槛",
                "扣费后默认对称净价差门槛，超此值挂单进场",
                draft.instantParams.enterBps,
                (v) => setInstantParam("enterBps", v),
                "bps",
                "默认 10",
              )}
              {renderField(
                "fillTimeoutMs",
                "成交超时",
                "A 腿挂单等待成交的最长时间，超时撤单放弃",
                draft.instantParams.fillTimeoutMs,
                (v) => setInstantParam("fillTimeoutMs", v),
                "ms",
                "默认 1500",
              )}
              {renderField(
                "slippageBps",
                "滑点保护",
                "开仓挂单与保护价格允许的最大滑点",
                draft.instantParams.slippageBps,
                (v) => setInstantParam("slippageBps", v),
                "bps",
                "默认 50",
              )}
              {renderField(
                "hedgeSlippageBps",
                "对冲滑点",
                "B 腿 IOC 对冲及孤腿平仓的起始保护滑点",
                draft.instantParams.hedgeSlippageBps ?? "",
                (v) => setInstantParam("hedgeSlippageBps", v),
                "bps",
                "默认 20",
              )}
              {renderField(
                "longThresholdBps",
                "做多阈值",
                "开多独立净价差门槛，留空或 0 沿用进场门槛",
                draft.instantParams.longThresholdBps ?? "",
                (v) => setInstantParam("longThresholdBps", v),
                "bps",
                "默认 0",
              )}
              {renderField(
                "shortThresholdBps",
                "做空阈值",
                "开空独立净价差门槛，留空或 0 沿用进场门槛",
                draft.instantParams.shortThresholdBps ?? "",
                (v) => setInstantParam("shortThresholdBps", v),
                "bps",
                "默认 0",
              )}
              {renderField(
                "cooldownSec",
                "冷却时间",
                "每轮对冲完成后的最短等待间隔，0 不冷却",
                draft.instantParams.cooldownSec ?? "",
                (v) => setInstantParam("cooldownSec", v),
                "秒",
                "默认 0",
              )}
            </div>
          ) : (
            <div className="grid grid-cols-2 xl:grid-cols-3 lg:grid-cols-3 gap-x-2.5 gap-y-2">
              {renderField(
                "upperBps",
                "上轨",
                "价差高于中线加此值时触发卖 A 买 B，决定开空/平多门槛",
                draft.params.upperBps,
                (v) => setParam("upperBps", v),
                "bps",
                "默认 4",
              )}
              {renderField(
                "lowerBps",
                "下轨",
                "价差低于中线减此值时触发买 A 卖 B，决定开多/平空门槛",
                draft.params.lowerBps,
                (v) => setParam("lowerBps", v),
                "bps",
                "默认 4",
              )}
              {renderField(
                "midlineBps",
                "中线",
                "价差回归基准线，决定开平仓偏移起点（自动模式按 24h 滚动计算）",
                draft.params.midlineBps,
                (v) => setParam("midlineBps", v),
                "bps",
                "默认 0",
              )}
              {renderField(
                "persistSec",
                "持续秒数",
                "信号需连续达标满此时长才下单，过滤盘口瞬间毛刺",
                draft.params.persistSec,
                (v) => setParam("persistSec", v),
                "秒",
                "默认 0.3",
              )}
              {renderField(
                "legSlippageBps",
                "开仓滑点",
                "双腿 IOC 开平仓允许的限价保护滑点上限",
                draft.params.legSlippageBps ?? "",
                (v) => setParam("legSlippageBps", v),
                "bps",
                "默认 50",
              )}
              {renderField(
                "hedgeSlippageBps",
                "对冲滑点",
                "孤腿平仓起始滑点，未成交时自动阶梯加宽至 150 bps",
                draft.params.hedgeSlippageBps ?? "",
                (v) => setParam("hedgeSlippageBps", v),
                "bps",
                "默认 20",
              )}
              {renderField(
                "takeFraction",
                "吃深度比例",
                "吃取盘口可成交深度的比例 (0, 1]，决定单次下单量",
                draft.params.takeFraction,
                (v) => setParam("takeFraction", v),
                undefined,
                "默认 0.5",
              )}
              {renderField(
                "inventoryScaleBps",
                "库存偏移",
                "满仓时对加仓方向附加的最大门槛，抑制单边追高",
                draft.params.inventoryScaleBps ?? "",
                (v) => setParam("inventoryScaleBps", v),
                "bps",
                "默认 10",
              )}
              {renderField(
                "inventoryFloorFrac",
                "库存底线比例",
                "仓位利用率超过此比例 [0, 1] 后开始叠加库存偏移",
                draft.params.inventoryFloorFrac ?? "",
                (v) => setParam("inventoryFloorFrac", v),
                undefined,
                "默认 0.5",
              )}
              {renderField(
                "cooldownSec",
                "冷却时间",
                "每轮成交后的最短等待间隔，0 不冷却",
                draft.params.cooldownSec ?? "",
                (v) => setParam("cooldownSec", v),
                "秒",
                "默认 0",
              )}
              {renderField(
                "pairs",
                "配对",
                "最大同时持仓组数，决定策略总持仓上限",
                draft.params.pairs,
                (v) => setParam("pairs", v),
                "对",
                "默认 1",
              )}
              {renderField(
                "maxConsecutiveFailures",
                "连续失败自动停用",
                "任意单腿连续失败达此次数即停用策略",
                draft.params.maxConsecutiveFailures ?? "",
                (v) => setParam("maxConsecutiveFailures", v),
                "次",
                "默认3，0关闭",
              )}
            </div>
          )}

          <div className="border-t border-ds-line pt-2.5 grid grid-cols-2 gap-3">
            <div className="flex items-center justify-between gap-2 rounded-ds-sm bg-ds-bg-2/60 px-2.5 py-2">
              <div className="min-w-0">
                <div className="text-xs font-medium text-ds-text-1 truncate">演练开关（只录不下单）</div>
                <div className="text-[11px] text-ds-text-3 truncate">仅采集盘口与价差</div>
              </div>
              <Switch
                checked={draft.recordOnly}
                onChange={(v) => patchDraft({ recordOnly: v })}
                label="演练开关"
              />
            </div>
            <div className="flex items-center justify-between gap-2 rounded-ds-sm bg-ds-bg-2/60 px-2.5 py-2">
              <div className="min-w-0">
                <div className="text-xs font-medium text-ds-text-1 truncate">保存后启用</div>
                <div className="text-[11px] text-ds-text-3 truncate">保存后立即后台运行</div>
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
      <div className="mt-3 pt-3 border-t border-ds-line flex items-center justify-end gap-2">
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
