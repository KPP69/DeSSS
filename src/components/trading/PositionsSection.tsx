import React, { useState } from "react";
import { Badge, Button, ConfirmDialog, DataTable, EmptyState } from "../ui";
import { displaySymbol } from "../../lib/symbol";
import { fmtPrice, fmtQty } from "../../lib/format";
import type { OrderBook, OrderInfo, StrategyView } from "../../lib/types";
import {
  bookFresh,
  protectionFor,
  statusTone,
  tpslLabel,
  STATUS_LABEL,
  type PositionRow,
} from "../../hooks/useTradingData";

export default function PositionsSection({
  positions,
  openOrders,
  books,
  tradable,
  degraded,
  labelOf,
  venueName,
  strategyFor,
  expandedKey,
  onToggleExpand,
  onClose,
  onProtect,
  cancelingId,
  onCancelOrder,
}: {
  positions: PositionRow[];
  openOrders: OrderInfo[];
  books: Record<string, OrderBook>;
  tradable: Set<string>;
  degraded: boolean;
  labelOf: (accountId: string) => string;
  venueName: (id: string) => string;
  strategyFor: (accountId: string, symbol: string) => StrategyView | null;
  expandedKey: string | null;
  onToggleExpand: (key: string) => void;
  onClose: (p: PositionRow) => void;
  onProtect: (p: PositionRow) => void;
  cancelingId: string | null;
  onCancelOrder: (o: OrderInfo) => void;
}) {
  const [pendingCancel, setPendingCancel] = useState<OrderInfo | null>(null);

  const positionKey = (p: PositionRow) => `${p.accountId}:${p.symbol}`;
  const canTrade = (p: PositionRow) =>
    tradable.has(p.adapterId) &&
    Math.abs(p.qty) > 0 &&
    bookFresh(books[`${p.adapterId}:${p.symbol}`]);

  const expanded =
    expandedKey != null ? positions.find((x) => positionKey(x) === expandedKey) : undefined;

  return (
    <div>
      {degraded && (
        <div className="text-xs text-ds-text-3 mb-2">数据降级：REST 兜底</div>
      )}
      <DataTable
        headers={["策略 · 交易所", "交易对", "方向", "数量", "开仓价 / 标记价", "未实现盈亏", "当前保护", "操作"]}
        minWidth={680}
        colWidths={["16%", "9%", "6%", "9%", "15%", "12%", "13%", "20%"]}
        aligns={["left", "left", "center", "right", "right", "right", "right", "center"]}
        emptyText="暂无真实持仓 — 连接账户后，交易所同步到的当前持仓会显示在这里。"
        onRowClick={(i) => onToggleExpand(positionKey(positions[i]))}
        onRowKeyDown={(i, e) => {
          if (e.key === "Enter") {
            e.preventDefault();
            onToggleExpand(positionKey(positions[i]));
          }
        }}
        rows={positions.map((p) => {
          const prot = protectionFor(p.accountId, p.symbol, openOrders, p);
          const act = canTrade(p);
          const key = positionKey(p);
          const strategy = strategyFor(p.accountId, p.symbol);
          const parts: string[] = [];
          if (prot.tp != null) parts.push(`止盈 ${fmtPrice(prot.tp)}${prot.tpCount > 1 ? ` ×${prot.tpCount}` : ""}`);
          if (prot.sl != null) parts.push(`止损 ${fmtPrice(prot.sl)}${prot.slCount > 1 ? ` ×${prot.slCount}` : ""}`);
          const protectionText = parts.length > 0 ? parts.join(" / ") : "无";
          return [
            <span key="a">
              <span className="block">
                {strategy ? `策略 ${strategy.id.slice(0, 8)}` : "手动"}
              </span>
              <span className="block text-xs text-ds-text-2">
                {strategy
                  ? `${venueName(strategy.legA.exchangeId)} ↔ ${venueName(strategy.legB.exchangeId)}`
                  : venueName(p.adapterId)}
              </span>
            </span>,
            <span key="s" className="num">{displaySymbol(p.symbol)}</span>,
            <span key="d">
              <Badge tone={p.side === "long" ? "up" : "down"}>
                {p.side === "long" ? "多" : "空"}
              </Badge>
            </span>,
            <span key="q">{fmtQty(p.qty)}</span>,
            <span key="px">
              <span className="block">{fmtPrice(p.entryPrice)}</span>
              <span className="block text-xs text-ds-text-2">{fmtPrice(p.markPrice)}</span>
            </span>,
            <span
              key="p"
              className={p.unrealizedPnl > 0 ? "text-ds-up" : p.unrealizedPnl < 0 ? "text-ds-down" : ""}
            >
              {p.unrealizedPnl > 0 ? "+" : ""}
              {p.unrealizedPnl.toFixed(2)} {p.currency}
            </span>,
            <span key="prot" className="text-ds-text-2">{protectionText}</span>,
            <span key="ops" className="flex gap-1 justify-center" onClick={(e) => e.stopPropagation()}>
              <Button variant="ghost" size="sm" disabled={!act} onClick={() => onClose(p)}>
                平仓
              </Button>
              <Button variant="ghost" size="sm" disabled={!act} onClick={() => onProtect(p)}>
                保护
              </Button>
              <Button variant="ghost" size="sm" onClick={() => onToggleExpand(key)}>
                {expandedKey === key ? "收起" : "展开"}
              </Button>
            </span>,
          ];
        })}
      />
      <div className="mt-2 text-xs text-ds-text-3">
        平仓按盘口反向 2 bps 的 IOC 限价单发出（支持部分减仓、仅减仓）；保护挂止盈 / 止损触发单（仅减仓）。
      </div>

      {expanded && (
        <div className="mt-4">
          <div className="font-semibold text-[13px] text-ds-text-1 mb-2">
            保护单 · {labelOf(expanded.accountId)} {displaySymbol(expanded.symbol)}
            （{expanded.side === "long" ? "多" : "空"} {fmtQty(Math.abs(expanded.qty))}）
          </div>
          {(() => {
            const prot = protectionFor(expanded.accountId, expanded.symbol, openOrders, expanded);
            if (prot.orders.length === 0) {
              return <EmptyState>当前无保护单 — 点「保护」挂止盈 / 止损触发单。</EmptyState>;
            }
            return (
              <DataTable
                headers={["订单号", "类型", "触发价", "数量", "状态", "操作"]}
                minWidth={640}
                aligns={["left", "center", "right", "right", "center", "center"]}
                rows={prot.orders.map((o) => [
                  <span key="o" className="num">{o.orderId || o.clientOrderId}</span>,
                  <span key="t">
                    <Badge tone={tpslLabel(o, expanded) === "tp" ? "up" : "down"}>
                      {tpslLabel(o, expanded) === "tp" ? "止盈" : "止损"}
                    </Badge>
                  </span>,
                  <span key="px">{fmtPrice(o.triggerPx)}</span>,
                  <span key="q">{fmtQty(o.quantity)}</span>,
                  <span key="st">
                    <Badge tone={statusTone(o.status)}>
                      {STATUS_LABEL[o.status] ?? o.status}
                    </Badge>
                  </span>,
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
            );
          })()}
        </div>
      )}

      <ConfirmDialog
        open={pendingCancel != null}
        title="确认撤单"
        confirmText="确认撤单"
        message={
          pendingCancel && (
            <div className="space-y-1 text-[13px]">
              <div>
                {displaySymbol(pendingCancel.symbol)} · 保护单 触发价 {fmtPrice(pendingCancel.triggerPx)}
              </div>
              <div className="text-ds-warn text-xs">撤单后该仓位将失去此笔保护。</div>
            </div>
          )
        }
        onConfirm={() => {
          if (pendingCancel) {
            const o = pendingCancel;
            setPendingCancel(null);
            onCancelOrder(o);
          }
        }}
        onCancel={() => setPendingCancel(null)}
      />
    </div>
  );
}
