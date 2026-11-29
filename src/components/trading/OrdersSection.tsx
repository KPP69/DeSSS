import React, { useState } from "react";
import { Badge, Button, ConfirmDialog, DataTable, EmptyState, Tooltip } from "../ui";
import PageState from "../PageState";
import { displaySymbol } from "../../lib/symbol";
import { fmtClock, fmtPrice, fmtQty } from "../../lib/format";
import type { AccountView, OrderInfo } from "../../lib/types";
import { originLabel, statusTone, STATUS_LABEL } from "../../hooks/useTradingData";

export function AccountCell({
  accountId,
  exchangeId,
  labelOf,
  venueName,
  maxW = "max-w-[160px]",
}: {
  accountId: string;
  exchangeId: string;
  labelOf: (accountId: string) => string;
  venueName: (id: string) => string;
  maxW?: string;
}) {
  const text = `${labelOf(accountId)} · ${venueName(exchangeId)}`;
  return (
    <Tooltip content={text}>
      <span className={`inline-block ${maxW} truncate align-middle`}>{text}</span>
    </Tooltip>
  );
}

export default function OrdersSection({
  mode,
  openOrders,
  records,
  tradeAccounts,
  loading,
  error,
  onRetry,
  labelOf,
  venueName,
  cancelingId,
  onCancel,
  cancelResult,
}: {
  mode: "open" | "records";
  openOrders: OrderInfo[];
  records: OrderInfo[];
  tradeAccounts: AccountView[];
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  labelOf: (accountId: string) => string;
  venueName: (id: string) => string;
  cancelingId: string | null;
  onCancel: (o: OrderInfo) => void;
  cancelResult: OrderInfo | null;
}) {
  const [pendingCancel, setPendingCancel] = useState<OrderInfo | null>(null);

  if (loading) {
    return <PageState loading loadingText={mode === "open" ? "加载委托挂单…" : "加载订单记录…"} />;
  }
  if (error) {
    return (
      <PageState
        error={`${mode === "open" ? "委托" : "订单记录"}加载失败：${error}`}
        onRetry={onRetry}
      />
    );
  }

  return (
    <div>
      {mode === "open" && (
        <>
          {tradeAccounts.length === 0 ? (
            <EmptyState>还没有可交易账户 — 先在账户中心添加并连接。</EmptyState>
          ) : openOrders.length === 0 ? (
            <EmptyState>当前无活动委托挂单。</EmptyState>
          ) : (
            <DataTable
              headers={["时间", "账户 · 交易所", "交易对", "方向", "数量", "价格", "状态", "来源", "操作"]}
              minWidth={680}
              colWidths={["11%", "18%", "10%", "6%", "10%", "11%", "9%", "13%", "12%"]}
              aligns={["right", "left", "left", "center", "right", "right", "center", "left", "center"]}
              rows={openOrders.map((o) => [
                <span key="t">{fmtClock(o.createdAt)}</span>,
                <AccountCell
                  key="a"
                  accountId={o.accountId}
                  exchangeId={o.exchangeId}
                  labelOf={labelOf}
                  venueName={venueName}
                  maxW="max-w-[90px]"
                />,
                <span key="s" className="num">{displaySymbol(o.symbol)}</span>,
                <span key="d">
                  <Badge tone={o.side === "buy" ? "up" : "down"}>{o.side === "buy" ? "买" : "卖"}</Badge>
                </span>,
                <span key="q">{fmtQty(o.quantity)}</span>,
                <span key="p">{fmtPrice(o.price)}</span>,
                <span key="st">
                  <Badge tone={statusTone(o.status)}>{STATUS_LABEL[o.status] ?? o.status}</Badge>
                </span>,
                <span key="o">{originLabel(o.origin)}</span>,
                <span key="c">
                  <Button
                    variant="ghost"
                    size="sm"
                    disabled={cancelingId === (o.orderId || o.clientOrderId)}
                    onClick={() => setPendingCancel(o)}
                  >
                    {cancelingId === (o.orderId || o.clientOrderId) ? "撤单中…" : "撤单"}
                  </Button>
                </span>,
              ])}
            />
          )}
          {cancelResult && (
            <div className="mt-3 flex flex-wrap items-center gap-3 text-[13px]">
              <Badge tone={statusTone(cancelResult.status)}>
                {STATUS_LABEL[cancelResult.status] ?? cancelResult.status}
              </Badge>
              <span className="num text-ds-text-1">
                {displaySymbol(cancelResult.symbol)} {cancelResult.side === "buy" ? "买入" : "卖出"}{" "}
                {fmtQty(cancelResult.quantity)}
                {cancelResult.price != null ? ` @ ${fmtPrice(cancelResult.price)}` : ""}
              </span>
              {cancelResult.orderId && <span className="num text-ds-text-2">oid {cancelResult.orderId}</span>}
              {cancelResult.error && <span className="text-ds-warn">{cancelResult.error}</span>}
            </div>
          )}
        </>
      )}

      {mode === "records" && (
        records.length === 0 ? (
          <EmptyState>暂无订单记录 — 下单、撤单的结果（成功 / 失败 / 未确认）会记录在这里。</EmptyState>
        ) : (
          <DataTable
            headers={["时间", "账户 · 交易所", "交易对", "方向", "数量 / 已成交", "价格", "状态", "来源", "说明"]}
            minWidth={680}
            colWidths={["9%", "19%", "8%", "6%", "14%", "10%", "8%", "11%", "15%"]}
            aligns={["right", "left", "left", "center", "right", "right", "center", "left", "left"]}
            rows={records.map((o) => [
              <span key="t">{fmtClock(o.createdAt)}</span>,
              <AccountCell
                key="a"
                accountId={o.accountId}
                exchangeId={o.exchangeId}
                labelOf={labelOf}
                venueName={venueName}
                maxW="max-w-[104px]"
              />,
              <span key="s" className="num">{displaySymbol(o.symbol)}</span>,
              <span key="d">
                <Badge tone={o.side === "buy" ? "up" : "down"}>{o.side === "buy" ? "买" : "卖"}</Badge>
              </span>,
              <span key="q">
                <span className="block">{fmtQty(o.quantity)}</span>
                <span className="block text-xs text-ds-text-2">
                  {o.filledQuantity > 0
                    ? `已成交 ${fmtQty(o.filledQuantity)}${o.averageFillPrice != null ? ` @ ${fmtPrice(o.averageFillPrice)}` : ""}`
                    : "—"}
                </span>
              </span>,
              <span key="p">{fmtPrice(o.price)}</span>,
              <span key="st">
                <Badge tone={statusTone(o.status)}>{STATUS_LABEL[o.status] ?? o.status}</Badge>
              </span>,
              <span key="o">{originLabel(o.origin)}</span>,
              <span key="e" className="text-ds-text-2">{o.error ?? ""}</span>,
            ])}
          />
        )
      )}

      <ConfirmDialog
        open={pendingCancel != null}
        title="确认撤单"
        confirmText="确认撤单"
        message={
          pendingCancel && (
            <div className="space-y-1 text-[13px]">
              <div>
                {displaySymbol(pendingCancel.symbol)} ·{" "}
                {pendingCancel.side === "buy" ? "买入" : "卖出"} {fmtQty(pendingCancel.quantity)}
                {pendingCancel.price != null ? ` @ ${fmtPrice(pendingCancel.price)}` : ""}
              </div>
              {pendingCancel.origin.startsWith("strategy:") && (
                <div className="text-ds-warn text-xs">
                  这笔单由{originLabel(pendingCancel.origin)}挂出，撤单会影响策略的持仓判断。
                </div>
              )}
            </div>
          )
        }
        onConfirm={() => {
          if (pendingCancel) {
            const o = pendingCancel;
            setPendingCancel(null);
            void onCancel(o);
          }
        }}
        onCancel={() => setPendingCancel(null)}
      />
    </div>
  );
}
