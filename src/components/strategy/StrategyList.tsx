import React, { useState } from "react";
import { Badge, Button, ConfirmDialog, DataTable, Switch, SymbolLabel, Tooltip } from "../ui";
import PageState from "../PageState";
import { displaySymbol } from "../../lib/symbol";
import { fmtClock } from "../../lib/format";
import type { AccountView, LegRef, StrategyView } from "../../lib/types";

const KIND_NAMES: Record<string, string> = {
  spread: "均值回归",
  spread_instant: "即时价差",
};
const kindName = (kind: string) => KIND_NAMES[kind] ?? kind;

function legCell(
  leg: LegRef,
  mode: "manual" | "auto" | undefined,
  names: Record<string, string>,
  accounts: { id: string; label: string }[],
) {
  const account = accounts.find((a) => a.id === leg.accountId);
  return (
    <div className="min-w-0">
      <div className="flex items-baseline gap-1.5 truncate">
        <span className="truncate">{names[leg.exchangeId] ?? leg.exchangeId}</span>
        {mode !== "auto" && <SymbolLabel symbol={leg.symbol} exchangeId={leg.exchangeId} />}
      </div>
      <div className="text-ds-text-2 text-xs truncate">{account?.label ?? leg.accountId}</div>
    </div>
  );
}

type StrategyListProps = {
  data: StrategyView[] | null;
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  togglingId: string | null;
  onToggle: (v: StrategyView, next: boolean) => void;
  onDelete: (v: StrategyView) => void;
  onEdit: (v: StrategyView) => void;
  analyzingId: string | null;
  onAnalyze: (v: StrategyView) => void;
  names: Record<string, string>;
  accounts: AccountView[];
};

function phaseMeta(v: StrategyView): { label: string; tone: "neutral" | "info" | "up" | "warn" | "down" } {
  if (!v.enabled) return { label: "已停用", tone: "neutral" };
  switch (v.statusPhase) {
    case "recording":
      return { label: "录制中", tone: "info" };
    case "monitoring":
      return { label: "监控中", tone: "info" };
    case "holding":
      return { label: "持仓中", tone: "up" };
    case "trading":
      return { label: "交易中", tone: "up" };
    case "reconciling":
      return { label: "对账中", tone: "warn" };
    case "paused":
      return { label: "暂停", tone: "warn" };
    case "rescuing":
      return { label: "风控补平", tone: "down" };
    default:
      return { label: "运行中", tone: "info" };
  }
}

export default function StrategyList({
  data,
  loading,
  error,
  onRetry,
  togglingId,
  onToggle,
  onDelete,
  onEdit,
  analyzingId,
  onAnalyze,
  names,
  accounts,
}: StrategyListProps) {
  const [pendingDisable, setPendingDisable] = useState<StrategyView | null>(null);
  const [pendingDelete, setPendingDelete] = useState<StrategyView | null>(null);
  const instances = data ?? [];

  if (loading && data === null) {
    return <PageState loading loadingText="加载策略…" />;
  }
  if (error) {
    return <PageState error={`策略列表加载失败：${error}`} onRetry={onRetry} />;
  }
  if (instances.length === 0) {
    return (
      <PageState empty>
        <div>
          <div className="text-[13px] font-semibold text-ds-text-1">当前没有策略实例</div>
          <div className="mt-1">点击上方「新建策略」创建一个套利策略。</div>
        </div>
      </PageState>
    );
  }

  return (
    <>
      <DataTable
        headers={["启用", "运行状态", "A 腿", "B 腿", "参数摘要", "最近评估", "最近错误", "累计下单", "操作"]}
        minWidth={980}
        colWidths={["5%", "13%", "13%", "13%", "20%", "8%", "10%", "6%", "12%"]}
        colAligns={["left", "left", "left", "left", "left", "right", "left", "right", "right"]}
        rows={instances.map((v) => [
          <Switch
            key="sw"
            checked={v.enabled}
            disabled={togglingId === v.id}
            label={v.enabled ? `停用策略 ${v.id}` : `启用策略 ${v.id}`}
            onChange={(next) => {
              if (next) void onToggle(v, true);
              else setPendingDisable(v);
            }}
          />,
          (() => {
            const pm = phaseMeta(v);
            const note = v.enabled ? v.statusNote : null;
            return (
              <div key="st" className="space-y-0.5 min-w-0">
                <Badge tone={pm.tone}>{pm.label}</Badge>
                {note && (
                  <Tooltip content={note}>
                    <span className="block truncate text-xs text-ds-text-2">{note}</span>
                  </Tooltip>
                )}
              </div>
            );
          })(),
          legCell(v.legA, v.mode, names, accounts),
          legCell(v.legB, v.mode, names, accounts),
          <div key="sum" className="space-y-0.5">
            <div className="flex items-center justify-start gap-1 flex-wrap">
              <Badge tone="neutral">{kindName(v.kind)}</Badge>
              {v.mode === "auto" && (
                <Badge tone="info">
                  {v.activeSymbol ? `自动 · ${displaySymbol(v.activeSymbol)}` : "自动选标的"}
                </Badge>
              )}
              {v.recordOnly && <Badge tone="warn">试运行</Badge>}
            </div>
            <div className="num text-xs text-ds-text-2 whitespace-nowrap">
              {(() => {
                const lev =
                  v.mode === "auto"
                    ? "自动杠杆"
                    : v.params.leverageA === v.params.leverageB
                      ? `${v.params.leverageA}x`
                      : `${v.params.leverageA}x/${v.params.leverageB}x`;
                return v.kind === "spread_instant" && v.instantParams
                  ? `$${v.params.marginPerLegUsd} · ${lev} · 门槛 ${v.instantParams.enterBps} bps`
                  : v.mode === "auto"
                    ? `$${v.params.marginPerLegUsd} · ${lev} · 自动 24h 中轴 / p90 轨`
                    : `$${v.params.marginPerLegUsd} · ${lev} · 中 ${v.params.midlineBps} / 上 ${v.params.upperBps} / 下 ${v.params.lowerBps}`;
              })()}
            </div>
          </div>,
          <span key="ev" className="num whitespace-nowrap">{fmtClock(v.lastEvalMs)}</span>,
          v.lastError ? (
            <Tooltip key="err" content={v.lastError}>
              <span className="block truncate text-ds-down text-xs">
                {v.lastError}
              </span>
            </Tooltip>
          ) : (
            <span className="text-ds-text-3">—</span>
          ),
          <span key="ord" className="num whitespace-nowrap">{v.ordersPlaced}</span>,
          <span key="ops" className="flex items-center justify-end gap-1 whitespace-nowrap">
            {v.kind !== "spread_instant" && (
              <Button
                size="sm"
                variant="ghost"
                onClick={() => void onAnalyze(v)}
                disabled={analyzingId === v.id}
              >
                分析
              </Button>
            )}
            <Button size="sm" variant="ghost" onClick={() => onEdit(v)}>
              编辑
            </Button>
            <Button size="sm" variant="danger" onClick={() => setPendingDelete(v)}>
              删除
            </Button>
          </span>,
        ])}
      />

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
        onConfirm={() => {
          if (pendingDisable) {
            void onToggle(pendingDisable, false);
            setPendingDisable(null);
          }
        }}
        onCancel={() => setPendingDisable(null)}
      />

      <ConfirmDialog
        open={pendingDelete !== null}
        title="确认删除策略"
        confirmText="确认删除"
        message={
          pendingDelete && (
            <>
              删除策略实例「
              {pendingDelete.mode === "auto"
                ? "自动选标的"
                : `${displaySymbol(pendingDelete.legA.symbol)} ↔ ${displaySymbol(pendingDelete.legB.symbol)}`}
              」？该操作不可撤销。
            </>
          )
        }
        onConfirm={() => {
          if (pendingDelete) {
            onDelete(pendingDelete);
            setPendingDelete(null);
          }
        }}
        onCancel={() => setPendingDelete(null)}
      />
    </>
  );
}
