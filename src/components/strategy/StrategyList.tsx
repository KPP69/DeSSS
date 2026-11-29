import { useState } from "react";
import { Button, ConfirmDialog, DataTable, Switch, Tooltip } from "../ui";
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

type StrategyListProps = {
  /** Raw list data (null until the first load lands). */
  data: StrategyView[] | null;
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  /** The empty state is only shown when no form is open. */
  formOpen: boolean;
  onNew: () => void;
  togglingId: string | null;
  onToggle: (v: StrategyView, next: boolean) => void;
  onDelete: (v: StrategyView) => void;
  onEdit: (v: StrategyView) => void;
  analyzingId: string | null;
  onAnalyze: (v: StrategyView) => void;
  names: Record<string, string>;
  accounts: AccountView[];
};

/**
 * The instance table. Columns: 启用（开关）· A 腿 · B 腿 ·
 * 参数摘要 · 最近评估 · 最近错误 · 累计下单 · 操作（编辑 ·
 * 删除）. Numbers are tabular; the order count is right-aligned.
 * Disabling asks first (it stops new opens and closes; protection
 * orders already on the exchange are unaffected). Deleting asks
 * first too (irreversible; positions and protection orders on the
 * exchange are unaffected).
 */
export default function StrategyList({
  data,
  loading,
  error,
  onRetry,
  formOpen,
  onNew,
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
  if (instances.length === 0 && !formOpen) {
    return (
      <PageState
        empty
        action={<Button onClick={onNew}>新建策略</Button>}
      >
        <div>
          <div className="text-[13px] font-semibold text-ds-text-1">当前没有可用策略</div>
          <div className="mt-1">新建一个策略开始。</div>
        </div>
      </PageState>
    );
  }
  if (instances.length === 0) {
    return null;
  }
  return (
    <>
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
    </>
  );
}
