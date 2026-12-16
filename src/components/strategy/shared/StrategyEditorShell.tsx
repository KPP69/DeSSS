import React, { useCallback, useEffect, useRef, useState } from "react";
import { Badge, Button, ConfirmDialog, Icon, Input, SelectDropdown, Tooltip } from "../../ui";
import { pushEscape } from "../../../lib/escapeStack";
import type { AccountView, VenueSchema } from "../../../lib/types";
import { AccountMiniSummary, EDITOR_LABEL_CLS } from "./EditorPrimitives";

export type LegCardConfig = {
  tag: "A" | "B";
  exchangeId: string;
  accountId: string;
  onExchangeChange: (exchangeId: string) => void;
  onAccountChange: (accountId: string) => void;
  accounts: AccountView[];
  allAccountsCount: number;
  selectedAccount: AccountView | null;
  availUsd: number | null | undefined;
  maxLeverage?: number | null;
  showMaxLeverage?: boolean;
  error?: string;
};

export type CapitalConfig = {
  marginValue: string;
  onMarginChange: (v: string) => void;
  marginPlaceholder: string;
  marginError?: string;
  /** Editable leverage (manual spread). When omitted, renders readonly badge. */
  leverageMode: "editable" | "readonly";
  leverageValue?: string;
  onLeverageChange?: (v: string) => void;
  leveragePlaceholder?: string;
  leverageError?: string;
  leverageBadge?: string;
  leverageHint?: string;
};

export type StrategyEditorShellProps = {
  title: string;
  isEdit: boolean;
  isDirty: boolean;
  saving: boolean;
  onSave: () => void | Promise<void>;
  onCancel: () => void;
  onAnalyze?: () => void;
  analyzeLabel?: string;
  analyzing?: boolean;
  analyzeDisabled?: boolean;
  tradable: VenueSchema[];
  legA: LegCardConfig;
  legB: LegCardConfig;
  symbolSlot: React.ReactNode;
  capital: CapitalConfig;
  paramsContent: React.ReactNode;
  switchesContent: React.ReactNode;
  formWarning?: string | null;
  formBodyRef?: React.RefObject<HTMLDivElement>;
};

function LegAccountCard({
  tradable,
  leg,
  marginPerLegUsd,
}: {
  tradable: VenueSchema[];
  leg: LegCardConfig;
  marginPerLegUsd: number | null;
}) {
  return (
    <div className="rounded-ds-md border border-ds-line bg-ds-panel p-4 flex flex-col gap-3 min-w-0">
      <div className="flex items-center gap-2">
        <span className="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-ds-xs border border-ds-line bg-ds-hover text-xs font-semibold num text-ds-text-1">
          {leg.tag}
        </span>
        <span className="text-[13px] font-semibold text-ds-text-1">{leg.tag} 腿账户</span>
      </div>

      <div className="space-y-2.5">
        <div>
          <label className={EDITOR_LABEL_CLS}>交易所</label>
          <SelectDropdown
            options={tradable.map((s) => ({ value: s.id, label: s.name }))}
            value={leg.exchangeId}
            onChange={leg.onExchangeChange}
          />
        </div>
        <div>
          <label className={EDITOR_LABEL_CLS}>交易账户</label>
          <SelectDropdown
            options={leg.accounts.map((a) => ({ value: a.id, label: a.label }))}
            value={leg.accountId}
            onChange={leg.onAccountChange}
            placeholder={
              leg.allAccountsCount === 0
                ? "暂无账户"
                : leg.accounts.length === 0
                  ? "无可用账户"
                  : "请选择账户"
            }
            error={leg.error}
          />
        </div>
      </div>

      <AccountMiniSummary
        availUsd={leg.availUsd}
        feePct={leg.selectedAccount?.takerFeePct}
        maxLeverage={leg.maxLeverage}
        showMaxLeverage={leg.showMaxLeverage}
        marginPerLegUsd={marginPerLegUsd}
      />
    </div>
  );
}

/**
 * Universal strategy editor shell shared by all strategies (`spread`, `rotation`, future kinds).
 *
 * Fixed architecture:
 * 1. Top action bar (left: strategy name + 新建/编辑 badge; right: 取消 / 分析 / 保存)
 * 2. Top 3 equal-height cards (`grid-cols-1 lg:grid-cols-3 gap-4`): A leg, B leg, Symbol & Capital
 * 3. Bottom single full-width「策略参数」card (no accordion, no sub-headings, locked 4-col grid, bottom switch bar)
 */
export default function StrategyEditorShell({
  title,
  isEdit,
  isDirty,
  saving,
  onSave,
  onCancel,
  onAnalyze,
  analyzeLabel = "分析",
  analyzing = false,
  analyzeDisabled = false,
  tradable,
  legA,
  legB,
  symbolSlot,
  capital,
  paramsContent,
  switchesContent,
  formWarning,
  formBodyRef,
}: StrategyEditorShellProps) {
  const [confirmDiscard, setConfirmDiscard] = useState(false);

  const onSaveRef = useRef(onSave);
  onSaveRef.current = onSave;

  const requestCancel = useCallback(() => {
    if (saving) return;
    if (isDirty) setConfirmDiscard(true);
    else onCancel();
  }, [saving, isDirty, onCancel]);

  const requestCancelRef = useRef(requestCancel);
  requestCancelRef.current = requestCancel;

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && !e.altKey && !e.shiftKey && e.key.toLowerCase() === "s") {
        e.preventDefault();
        void onSaveRef.current();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  useEffect(() => pushEscape(() => requestCancelRef.current()), []);

  const marginNum = Number(capital.marginValue);
  const marginPerLegUsd = Number.isFinite(marginNum) && marginNum > 0 ? marginNum : null;

  return (
    <div className="max-h-full h-full flex flex-col overflow-hidden">
      {/* 1. Top action bar */}
      <div className="shrink-0 flex flex-wrap items-center justify-between gap-2 pb-3 mb-3 border-b border-ds-line">
        <div className="flex items-center gap-2.5 min-w-0">
          <div className="text-base font-semibold text-ds-text-1 truncate">{title}</div>
          <Badge variant="tag" tone={isEdit ? "info" : "neutral"}>
            {isEdit ? "编辑策略" : "新建策略"}
          </Badge>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="secondary" size="sm" onClick={requestCancel} disabled={saving}>
            取消
          </Button>
          {isEdit && onAnalyze && (
            <Button
              variant="secondary"
              size="sm"
              loading={analyzing}
              disabled={analyzeDisabled || saving}
              onClick={onAnalyze}
            >
              {analyzeLabel}
            </Button>
          )}
          <Button size="sm" onClick={() => void onSave()} loading={saving}>
            保存
          </Button>
        </div>
      </div>

      {/* Scrollable body */}
      <div ref={formBodyRef} className="flex-1 min-h-0 overflow-y-auto space-y-4 pr-0.5 pb-2">
        {/* 2. Top 3 equal-height cards */}
        <div className="grid grid-cols-1 lg:grid-cols-3 gap-4 items-stretch">
          <LegAccountCard tradable={tradable} leg={legA} marginPerLegUsd={marginPerLegUsd} />
          <LegAccountCard tradable={tradable} leg={legB} marginPerLegUsd={marginPerLegUsd} />

          {/* Symbol & Capital card */}
          <div className="rounded-ds-md border border-ds-line bg-ds-panel p-4 flex flex-col gap-3 min-w-0">
            <div className="text-[13px] font-semibold text-ds-text-1">标的与本金</div>

            <div className="space-y-2">{symbolSlot}</div>

            <div className="mt-auto pt-2.5 border-t border-ds-line/70 grid grid-cols-2 gap-3">
              <div className="min-w-0">
                <div className="flex items-center gap-1 mb-1">
                  <label className="text-xs font-medium text-ds-text-2 truncate">每腿保证金</label>
                  <Tooltip content="每条腿投入的最大保证金本金，两腿各按此金额核算最大仓位。">
                    <span className="inline-flex shrink-0 text-ds-text-3 hover:text-ds-text-2 cursor-help">
                      <Icon name="info" size={14} />
                    </span>
                  </Tooltip>
                </div>
                <Input
                  type="number"
                  inputMode="decimal"
                  suffix="USD"
                  value={capital.marginValue}
                  placeholder={capital.marginPlaceholder}
                  error={capital.marginError}
                  onWheel={(e) => e.currentTarget.blur()}
                  onChange={(e) => capital.onMarginChange(e.target.value)}
                />
              </div>

              <div className="min-w-0">
                <div className="flex items-center gap-1 mb-1">
                  <label className="text-xs font-medium text-ds-text-2 truncate">两腿杠杆</label>
                  {capital.leverageHint && (
                    <Tooltip content={capital.leverageHint}>
                      <span className="inline-flex shrink-0 text-ds-text-3 hover:text-ds-text-2 cursor-help">
                        <Icon name="info" size={14} />
                      </span>
                    </Tooltip>
                  )}
                </div>
                {capital.leverageMode === "editable" ? (
                  <Input
                    type="number"
                    inputMode="decimal"
                    suffix="x"
                    value={capital.leverageValue ?? ""}
                    placeholder={capital.leveragePlaceholder ?? "默认 1"}
                    error={capital.leverageError}
                    onWheel={(e) => e.currentTarget.blur()}
                    onChange={(e) => capital.onLeverageChange?.(e.target.value)}
                  />
                ) : (
                  <div className="flex items-center min-h-[32px]">
                    <Badge tone="info" size="md">
                      {capital.leverageBadge ?? "双边最大杠杆"}
                    </Badge>
                  </div>
                )}
              </div>
            </div>
          </div>
        </div>

        {/* 3. Single full-width「策略参数」card (flat, no accordions, no sub-headings) */}
        <div className="rounded-ds-md border border-ds-line bg-ds-panel p-4">
          <div className="text-[13px] font-semibold text-ds-text-1 mb-4">策略参数</div>

          <div className="space-y-4">{paramsContent}</div>

          {/* Bottom horizontal switch bar */}
          <div className="border-t border-ds-line pt-3.5 mt-4 flex flex-wrap items-center gap-3">
            {switchesContent}
          </div>

          {formWarning && (
            <div className="mt-3 rounded-ds-sm border border-ds-warn/50 bg-ds-panel-2 px-3 py-2 text-xs text-ds-warn">
              {formWarning}
            </div>
          )}
        </div>
      </div>

      <ConfirmDialog
        open={confirmDiscard}
        title="放弃未保存的修改"
        confirmText="确认放弃"
        tone="primary"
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
