import React from "react";
import { Badge, DataTable, EmptyState } from "../ui";
import PageState from "../PageState";
import { fmtClock, fmtPct, fmtUsd } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import type { StrategyRecord } from "../../lib/types";

const KIND_LABEL: Record<string, string> = {
  spread: "均值回归",
  spread_instant: "即时价差",
};

const REASON_LABEL: Record<string, string> = {
  reversion: "均值回归",
  mean_reversion: "均值回归",
  instant_hedge: "即时对冲",
  tp: "止盈",
  sl: "止损",
  profit_target: "收益目标",
  orphan_flatten: "孤腿平仓",
  manual: "手动平仓",
};

function fmtDuration(openedAt: number, closedAt: number): string {
  const sec = Math.max(0, Math.round((closedAt - openedAt) / 1000));
  if (sec < 60) return `${sec}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m ${sec % 60}s`;
  const hr = Math.floor(min / 60);
  return `${hr}h ${min % 60}m`;
}

export default function StrategyRecordsSection({
  records,
  loading,
  error,
  onRetry,
  venueName,
}: {
  records: StrategyRecord[];
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  venueName: (id: string) => string;
}) {
  if (loading) {
    return <PageState loading loadingText="加载策略记录…" />;
  }
  if (error) {
    return <PageState error={`策略记录加载失败：${error}`} onRetry={onRetry} />;
  }

  return records.length === 0 ? (
    <EmptyState>暂无策略记录 — 策略完成一轮开平仓后，完整收益明细会记录在这里。</EmptyState>
  ) : (
    <DataTable
      headers={["完成时间", "策略", "交易对 · 双所", "持仓时长", "成交额", "手续费", "净收益", "结束方式"]}
      minWidth={840}
      colWidths={["10%", "14%", "22%", "10%", "11%", "10%", "13%", "10%"]}
      aligns={["right", "left", "left", "right", "right", "right", "right", "center"]}
      rows={records.map((r) => {
        const pnlCls =
          r.netPnlUsd > 0 ? "text-ds-up" : r.netPnlUsd < 0 ? "text-ds-down" : "text-ds-text-1";
        return [
          <span key="t" className="num whitespace-nowrap">{fmtClock(r.closedAt)}</span>,
          <span key="st" className="block truncate">
            <span className="block">{KIND_LABEL[r.strategyKind] ?? r.strategyKind}</span>
            <span className="block text-xs text-ds-text-2 num">{r.strategyId.slice(0, 8)}</span>
          </span>,
          <span key="sym" className="block truncate">
            <span className="block num">{displaySymbol(r.symbol)}</span>
            <span className="block text-xs text-ds-text-2 truncate">
              {venueName(r.exchangeA)} ↔ {venueName(r.exchangeB)}
            </span>
          </span>,
          <span key="dur" className="num whitespace-nowrap">{fmtDuration(r.openedAt, r.closedAt)}</span>,
          <span key="not" className="num whitespace-nowrap">{fmtUsd(r.notionalUsd)}</span>,
          <span key="fee" className="num whitespace-nowrap">{fmtUsd(r.feeUsd)}</span>,
          <span key="pnl" className={`num whitespace-nowrap ${pnlCls}`}>
            <span className="block">{fmtUsd(r.netPnlUsd, true)}</span>
            <span className="block text-xs">{fmtPct(r.returnPct, 2, true)}</span>
          </span>,
          <span key="res" className="whitespace-nowrap">
            <Badge tone={r.closeReason === "orphan_flatten" ? "warn" : "neutral"}>
              {REASON_LABEL[r.closeReason] ?? r.closeReason}
            </Badge>
          </span>,
        ];
      })}
    />
  );
}
