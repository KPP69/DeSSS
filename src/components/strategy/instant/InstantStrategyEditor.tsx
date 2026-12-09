import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Badge, Button, ConfirmDialog, SegmentedControl, SelectDropdown, Switch } from "../../ui";
import { pushEscape } from "../../../lib/escapeStack";
import { fmtBps } from "../../../lib/format";
import { displaySymbol } from "../../../lib/symbol";
import type { SpreadParams } from "../../../lib/types";
import { useLiveStore } from "../../../store/useLiveStore";
import { useStrategyUiStore } from "../../../store/useStrategyUiStore";
import {
  AccountMiniSummary,
  EDITOR_LABEL_CLS,
  EditorField,
  ReadonlyBadgeField,
  type StrategyEditorProps,
} from "../shared/EditorPrimitives";

const GROUP_HEADER_CLS =
  "text-xs font-medium text-ds-text-3 pb-1 mb-2 border-b border-ds-line/60";

/**
 * Independent 2-column editor for Strategy 2 (`spread_instant` — instant arbitrage).
 * Strictly isolated from `SpreadStrategyEditor`.
 */
export default function InstantStrategyEditor({
  instance,
  instances = [],
  onSaved,
  onCancel,
  tradable,
  names,
  accounts,
  rankedSymbols,
  symbolsLoading,
  loadRankedSymbols,
  save,
  saving,
}: StrategyEditorProps) {
  const live = useLiveStore((s) => s.live);
  const editingId = useStrategyUiStore((s) => s.editingId);
  const draft = useStrategyUiStore((s) => s.draft);
  const patchDraft = useStrategyUiStore((s) => s.patchDraft);
  const setParam = useStrategyUiStore((s) => s.setParam);
  const setInstantParam = useStrategyUiStore((s) => s.setInstantParam);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);
  const [confirmDiscard, setConfirmDiscard] = useState(false);
  const formBodyRef = useRef<HTMLDivElement>(null);
  const initialSnapRef = useRef<string>(JSON.stringify(draft));
  const isDirty = useMemo(() => JSON.stringify(draft) !== initialSnapRef.current, [draft]);

  const venueName = (id: string) => names[id] ?? id;

  useEffect(() => {
    if (draft.mode !== "manual") return;
    void loadRankedSymbols(draft.exA, draft.exB, "spread_instant");
  }, [draft.mode, draft.exA, draft.exB, loadRankedSymbols]);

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

  const usedAccountIds = useMemo(() => {
    const used = new Set<string>();
    for (const s of instances) {
      if (s.id === editingId) continue;
      if (s.legA.accountId) used.add(s.legA.accountId);
      if (s.legB.accountId) used.add(s.legB.accountId);
    }
    return used;
  }, [instances, editingId]);

  const allAccountsA = accounts.filter((a) => a.exchangeId === draft.exA);
  const allAccountsB = accounts.filter((a) => a.exchangeId === draft.exB);
  const accountsA = allAccountsA.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== draft.accB) || a.id === draft.accA,
  );
  const accountsB = allAccountsB.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== draft.accA) || a.id === draft.accB,
  );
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
    };
    const out = await save(
      {
        id: editingId,
        kind: "spread_instant",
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
      requestAnimationFrame(() => {
        formBodyRef.current
          ?.querySelector<HTMLElement>('[aria-invalid="true"]')
          ?.scrollIntoView({ block: "center", behavior: "smooth" });
      });
      return;
    }
    if (out.warning) {
      setFormWarning(out.warning);
    } else {
      onSaved();
    }
  };

  const handleSaveRef = useRef(handleSave);
  handleSaveRef.current = handleSave;

  const requestCancel = useCallback(() => {
    if (saving) return;
    if (isDirty) setConfirmDiscard(true);
    else onCancel();
  }, [saving, isDirty, onCancel]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && !e.altKey && !e.shiftKey && e.key.toLowerCase() === "s") {
        e.preventDefault();
        void handleSaveRef.current();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  useEffect(() => pushEscape(requestCancel), [requestCancel]);

  return (
    <div className="max-h-full flex flex-col overflow-hidden rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card">
      <div className="shrink-0 flex flex-wrap items-center justify-between gap-2 px-4 py-3 border-b border-ds-line">
        <div className="flex items-center gap-3">
          <div className="text-base font-semibold text-ds-text-1">即时价差套利</div>
          <SegmentedControl
            ariaLabel="选标的模式"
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
        <Button variant="secondary" size="sm" onClick={requestCancel}>
          返回列表
        </Button>
      </div>

      <div ref={formBodyRef} className="flex-1 min-h-0 overflow-y-auto p-4">
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        {/* Left column */}
        <div className="space-y-2.5">
          <div className="text-[13px] font-semibold text-ds-text-1">交易腿与仓位</div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className={EDITOR_LABEL_CLS}>A 腿（挂单）交易所</label>
              <SelectDropdown
                options={tradable.map((s) => ({ value: s.id, label: s.name }))}
                value={draft.exA}
                onChange={(v) => patchDraft({ exA: v, accA: "", symbol: "" })}
              />
            </div>
            <div>
              <label className={EDITOR_LABEL_CLS}>A 腿（挂单）账户</label>
              <SelectDropdown
                options={accountsA.map((a) => ({ value: a.id, label: a.label }))}
                value={draft.accA}
                onChange={(v) => patchDraft({ accA: v })}
                placeholder={
                  allAccountsA.length === 0
                    ? "暂无账户"
                    : accountsA.length === 0
                      ? "无可用账户"
                      : "请选择账户"
                }
              />
              {fieldErrors.legA && <p className="text-xs text-ds-down mt-1">{fieldErrors.legA}</p>}
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className={EDITOR_LABEL_CLS}>B 腿（市价）交易所</label>
              <SelectDropdown
                options={tradable.map((s) => ({ value: s.id, label: s.name }))}
                value={draft.exB}
                onChange={(v) => patchDraft({ exB: v, accB: "", symbol: "" })}
              />
            </div>
            <div>
              <label className={EDITOR_LABEL_CLS}>B 腿（市价）账户</label>
              <SelectDropdown
                options={accountsB.map((a) => ({ value: a.id, label: a.label }))}
                value={draft.accB}
                onChange={(v) => patchDraft({ accB: v })}
                placeholder={
                  allAccountsB.length === 0
                    ? "暂无账户"
                    : accountsB.length === 0
                      ? "无可用账户"
                      : "请选择账户"
                }
              />
              {fieldErrors.legB && <p className="text-xs text-ds-down mt-1">{fieldErrors.legB}</p>}
            </div>
          </div>

          <div>
            <label className={EDITOR_LABEL_CLS}>标的</label>
            {draft.mode === "auto" ? (
              <div className="flex items-center gap-2 h-8">
                <Badge tone="info" size="md">
                  自动选择最优标的
                </Badge>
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

          <AccountMiniSummary
            exAName={draft.exA ? venueName(draft.exA) : "—"}
            exBName={draft.exB ? venueName(draft.exB) : "—"}
            accALabel={accountAObj?.label ?? "—"}
            accBLabel={accountBObj?.label ?? "—"}
            feeTypeA="Maker"
            feeA={accountAObj?.makerFeePct ?? 0}
            feeB={accountBObj?.takerFeePct ?? 0}
            availA={availA}
            availB={availB}
            maxLevA={selectedRank?.maxLeverageA}
            maxLevB={selectedRank?.maxLeverageB}
            marginPerLegUsd={Number(draft.params.marginPerLegUsd) || null}
          />

          <div className="rounded-ds-sm bg-ds-bg-2/40 p-3 grid grid-cols-2 gap-x-3 gap-y-2">
            <EditorField
              label="每腿保证金"
              unit="USD"
              hint="单组仓位在每条腿投入的保证金本金"
              value={draft.params.marginPerLegUsd}
              onChange={(v) => setParam("marginPerLegUsd", v)}
              placeholder="默认 10"
              error={fieldErrors.marginPerLegUsd}
            />
            {draft.mode === "auto" ? (
              <ReadonlyBadgeField
                label="两腿杠杆"
                unit="x"
                hint="按两所该标的允许的较小最大杠杆执行"
                badge="双边最大杠杆"
                tone="info"
              />
            ) : (
              <EditorField
                label="两腿杠杆"
                unit="x"
                hint="手动模式下两腿共用的合约杠杆倍数"
                value={draft.leverage}
                onChange={(v) => patchDraft({ leverage: v })}
                placeholder="默认 1"
                error={fieldErrors.leverage}
              />
            )}
            <EditorField
              label="最大价差保护"
              unit="bps"
              hint="两所实时价差超过此值拒绝开仓，防极端行情"
              value={draft.params.maxPriceDiffBps ?? ""}
              onChange={(v) => setParam("maxPriceDiffBps", v)}
              placeholder="默认 500"
              error={fieldErrors.maxPriceDiffBps}
            />
            {draft.mode === "auto" && (
              <EditorField
                label="标的池上限"
                unit="个"
                hint="最多同时监控扫描的共同标的数，0 为 200"
                value={draft.params.autoPoolSize ?? ""}
                onChange={(v) => setParam("autoPoolSize", v)}
                placeholder="默认 200"
                error={fieldErrors.autoPoolSize}
                integerOnly
              />
            )}
          </div>
        </div>

        {/* Right column: 2 lightweight parameter groups */}
        <div className="space-y-3">
          <div className="flex items-center justify-between">
            <div className="text-[13px] font-semibold text-ds-text-1">参数</div>
          </div>

          <div className="rounded-ds-sm bg-ds-bg-2/40 p-3">
            <div className={GROUP_HEADER_CLS}>触发与超时</div>
            <div className="grid grid-cols-2 gap-x-3 gap-y-2">
              <EditorField
                label="进场门槛"
                unit="bps"
                hint="扣除双边手续费后触发开仓的最小净价差"
                value={draft.instantParams.enterBps}
                onChange={(v) => setInstantParam("enterBps", v)}
                placeholder="默认 10"
                error={fieldErrors.enterBps}
              />
              <EditorField
                label="成交超时"
                unit="ms"
                hint="A 腿挂单超过此时长未成交自动撤单放弃"
                value={draft.instantParams.fillTimeoutMs}
                onChange={(v) => setInstantParam("fillTimeoutMs", v)}
                placeholder="默认 1500"
                error={fieldErrors.fillTimeoutMs}
              />
              <EditorField
                label="做多阈值"
                unit="bps"
                hint="买 A 卖 B 独立进场净价差，0 沿用进场门槛"
                value={draft.instantParams.longThresholdBps ?? ""}
                onChange={(v) => setInstantParam("longThresholdBps", v)}
                placeholder="默认 0"
                error={fieldErrors.longThresholdBps}
              />
              <EditorField
                label="做空阈值"
                unit="bps"
                hint="卖 A 买 B 独立进场净价差，0 沿用进场门槛"
                value={draft.instantParams.shortThresholdBps ?? ""}
                onChange={(v) => setInstantParam("shortThresholdBps", v)}
                placeholder="默认 0"
                error={fieldErrors.shortThresholdBps}
              />
              <EditorField
                label="配对"
                unit="对"
                hint="允许同时持有的最大对冲仓位组数"
                value={draft.params.pairs}
                onChange={(v) => setParam("pairs", v)}
                placeholder="默认 1"
                error={fieldErrors.pairs}
              />
            </div>
          </div>

          <div className="rounded-ds-sm bg-ds-bg-2/40 p-3">
            <div className={GROUP_HEADER_CLS}>滑点与风控</div>
            <div className="grid grid-cols-2 gap-x-3 gap-y-2">
              <EditorField
                label="滑点保护"
                unit="bps"
                hint="B 腿市价对冲允许的最大保护滑点"
                value={draft.instantParams.slippageBps}
                onChange={(v) => setInstantParam("slippageBps", v)}
                placeholder="默认 50"
                error={fieldErrors.slippageBps}
              />
              <EditorField
                label="补平滑点"
                unit="bps"
                hint="发生单腿敞口时补平下单的起始保护滑点"
                value={draft.instantParams.hedgeSlippageBps ?? ""}
                onChange={(v) => setInstantParam("hedgeSlippageBps", v)}
                placeholder="默认 20"
                error={fieldErrors.hedgeSlippageBps}
              />
              <EditorField
                label="冷却时间"
                unit="秒"
                hint="每轮平仓后暂停开仓的冷却秒数，0 关闭"
                value={draft.instantParams.cooldownSec ?? ""}
                onChange={(v) => setInstantParam("cooldownSec", v)}
                placeholder="默认 0"
                error={fieldErrors.cooldownSec}
              />
              <EditorField
                label="连续失败停用"
                unit="次"
                hint="连续下单失败达此次数后自动停用，0 为关闭"
                value={draft.params.maxConsecutiveFailures ?? ""}
                onChange={(v) => setParam("maxConsecutiveFailures", v)}
                placeholder="默认 3"
                error={fieldErrors.maxConsecutiveFailures}
                integerOnly
              />
            </div>
          </div>

          <div className="border-t border-ds-line pt-2.5 grid grid-cols-2 gap-3">
            <div className="flex items-center justify-between gap-2 rounded-ds-sm bg-ds-bg-2/60 px-2.5 py-2">
              <div className="min-w-0">
                <div className="text-xs font-medium text-ds-text-1 truncate">演练</div>
                <div className="text-xs text-ds-text-3 truncate">只录不下单</div>
              </div>
              <Switch
                checked={draft.recordOnly}
                onChange={(v) => patchDraft({ recordOnly: v })}
                label="演练"
              />
            </div>
            <div className="flex items-center justify-between gap-2 rounded-ds-sm bg-ds-bg-2/60 px-2.5 py-2">
              <div className="min-w-0">
                <div className="text-xs font-medium text-ds-text-1 truncate">保存后启用</div>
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

      </div>

      <div className="shrink-0 px-4 py-3 border-t border-ds-line bg-ds-panel flex items-center justify-end gap-2">
        <Button variant="secondary" onClick={requestCancel} disabled={saving}>
          取消
        </Button>
        <Button onClick={() => void handleSave()} loading={saving}>
          保存
        </Button>
      </div>
      <ConfirmDialog
        open={confirmDiscard}
        title="放弃未保存的修改"
        confirmText="确认放弃"
        message="当前策略参数有未保存的改动，返回列表将丢失这些修改。"
        onCancel={() => setConfirmDiscard(false)}
        onConfirm={() => {
          setConfirmDiscard(false);
          onCancel();
        }}
      />
    </div>
  );
}
