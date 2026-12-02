import React, { useMemo, useState } from "react";
import {
  Badge,
  Button,
  ConfirmDialog,
  DataTable,
  Icon,
  SplitPair,
  tdClsCompactLeft,
  trCls,
} from "../ui";
import { displaySymbol } from "../../lib/symbol";
import { fmtPrice, fmtQty } from "../../lib/format";
import type { OrderInfo, StrategyView } from "../../lib/types";
import { useLiveStore } from "../../store/useLiveStore";
import {
  bookFresh,
  protectionFor,
  statusTone,
  tpslLabel,
  STATUS_LABEL,
  type PositionRow,
} from "../../hooks/useTradingData";

const HEADERS = ["交易所", "标的 / 方向 / 数量", "开仓价 / 标记价", "盈亏", "保护", "操作"];
const COL_WIDTHS = ["13%", "20%", "21%", "18%", "15%", "13%"];

const KIND_LABEL: Record<string, string> = {
  spread: "价差均值回归",
  spread_instant: "即时价差套利",
};

type Group = {
  key: string;
  strategy: StrategyView | null;
  rows: PositionRow[];
};

export default function PositionsSection({
  positions,
  openOrders,
  tradable,
  degraded,
  venueName,
  strategyFor,
  expandedKey,
  onToggleExpand,
  onClose,
  onProtect,
  onCloseStrategy,
  closingStrategyId,
  cancelingId,
  onCancelOrder,
}: {
  positions: PositionRow[];
  openOrders: OrderInfo[];
  tradable: Set<string>;
  degraded: boolean;
  labelOf?: (accountId: string) => string;
  venueName: (id: string) => string;
  strategyFor: (accountId: string, symbol: string) => StrategyView | null;
  expandedKey: string | null;
  onToggleExpand: (key: string) => void;
  onClose: (p: PositionRow) => void;
  onProtect: (p: PositionRow) => void;
  onCloseStrategy: (strategyId: string) => Promise<void>;
  closingStrategyId: string | null;
  cancelingId: string | null;
  onCancelOrder: (o: OrderInfo) => void;
}) {
  const [pendingCancel, setPendingCancel] = useState<OrderInfo | null>(null);
  const [pendingStrategyClose, setPendingStrategyClose] = useState<StrategyView | null>(null);

  // Subscribe ONLY to a boolean freshness bitmap for current positions so
  // 4Hz orderbook ticks never re-render PositionsSection unless freshness flips.
  const freshnessMask = useLiveStore((s) =>
    positions.map((p) => (bookFresh(s.books[`${p.adapterId}:${p.symbol}`]) ? "1" : "0")).join(""),
  );
  const positionKey = (p: PositionRow) => `${p.accountId}:${p.symbol}`;
  const canTrade = (p: PositionRow) => {
    void freshnessMask;
    return (
      tradable.has(p.adapterId) &&
      Math.abs(p.qty) > 0 &&
      bookFresh(useLiveStore.getState().books[`${p.adapterId}:${p.symbol}`])
    );
  };

  const groups = useMemo<Group[]>(() => {
    const map = new Map<string, Group>();
    for (const p of positions) {
      const strat = strategyFor(p.accountId, p.symbol);
      const key = strat ? strat.id : "__manual__";
      const g = map.get(key);
      if (g) g.rows.push(p);
      else map.set(key, { key, strategy: strat, rows: [p] });
    }
    const list = [...map.values()];
    list.sort((a, b) => {
      if (a.strategy && !b.strategy) return -1;
      if (!a.strategy && b.strategy) return 1;
      return a.key.localeCompare(b.key);
    });
    return list;
  }, [positions, strategyFor]);

  return (
    <div>
      {degraded && (
        <div className="text-xs text-ds-text-3 mb-2">数据降级：REST 兜底</div>
      )}
      <DataTable
        headers={HEADERS}
        minWidth={800}
        colWidths={COL_WIDTHS}
        emptyText="暂无真实持仓 — 连接账户后，交易所同步到的当前持仓会显示在这里。"
      >
        {groups.length === 0
          ? undefined
          : groups.flatMap((g) => {
              const strat = g.strategy;
              const groupSymbol = g.rows[0] ? displaySymbol(g.rows[0].symbol) : "";
              const headerRow = (
                <tr key={`grp:${g.key}`} className="border-t border-ds-line bg-ds-panel-2/60">
                  <td colSpan={6} className="px-3 py-2">
                    <div className="flex items-center justify-between gap-2">
                      <span className="text-xs font-semibold text-ds-text-1">
                        {strat
                          ? `策略 : ${KIND_LABEL[strat.kind] ?? strat.kind}${groupSymbol ? ` · ${groupSymbol}` : ""}`
                          : "策略 : 手动"}
                      </span>
                      {strat && (
                        <Button
                          variant="danger"
                          size="sm"
                          loading={closingStrategyId === strat.id}
                          disabled={closingStrategyId !== null}
                          onClick={() => setPendingStrategyClose(strat)}
                        >
                          策略平仓
                        </Button>
                      )}
                    </div>
                  </td>
                </tr>
              );

              const dataRows = g.rows.map((p) => {
                const key = positionKey(p);
                const isManual = strat === null;
                const isExpanded = isManual && expandedKey === key;
                const prot = isManual ? protectionFor(p.accountId, p.symbol, openOrders, p) : null;
                const act = canTrade(p);
                const pnlCls =
                  p.unrealizedPnl > 0 ? "text-ds-up" : p.unrealizedPnl < 0 ? "text-ds-down" : "";
                const normPnl = Math.abs(p.unrealizedPnl) < 0.005 ? 0 : p.unrealizedPnl;
                const unrealizedText = `${normPnl > 0 ? "+" : ""}${normPnl.toFixed(2)}`;

                return (
                  <React.Fragment key={key}>
                    <tr
                      className={`${trCls}${isManual ? " cursor-pointer" : ""}`}
                      tabIndex={isManual ? 0 : undefined}
                      onClick={isManual ? () => onToggleExpand(key) : undefined}
                      onKeyDown={
                        isManual
                          ? (e) => {
                              if (e.key === "Enter" && e.target === e.currentTarget) {
                                e.preventDefault();
                                onToggleExpand(key);
                              }
                            }
                          : undefined
                      }
                    >
                      <td className={tdClsCompactLeft}>
                        <span className="block truncate">{venueName(p.adapterId)}</span>
                      </td>
                      <td className={`${tdClsCompactLeft} whitespace-nowrap`}>
                        <span className="inline-flex items-center gap-1.5">
                          <span className="num font-medium">{displaySymbol(p.symbol)}</span>
                          <span className="text-ds-text-3">/</span>
                          <Badge tone={p.side === "long" ? "up" : "down"}>
                            {p.side === "long" ? "多" : "空"}
                          </Badge>
                          <span className="text-ds-text-3">/</span>
                          <span className="num">{fmtQty(Math.abs(p.qty))}</span>
                        </span>
                      </td>
                      <td className="px-2.5 py-2 text-[13px] whitespace-nowrap">
                        <SplitPair
                          left={fmtPrice(p.entryPrice)}
                          right={fmtPrice(p.markPrice)}
                          rightClassName="text-ds-text-2"
                        />
                      </td>
                      <td className="px-2.5 py-2 text-[13px] whitespace-nowrap">
                        <SplitPair
                          left={unrealizedText}
                          right="--"
                          leftClassName={pnlCls}
                          rightClassName="text-ds-text-3"
                        />
                      </td>
                      <td
                        className="px-2.5 py-2 text-[13px] whitespace-nowrap"
                        onClick={
                          isManual
                            ? (e) => {
                                e.stopPropagation();
                                if (act) onProtect(p);
                              }
                            : undefined
                        }
                      >
                        {isManual && prot ? (
                          <span
                            className={`block rounded-ds-xs px-1 py-0.5 transition-colors ${
                              act ? "cursor-pointer hover:bg-ds-hover-strong" : "opacity-60"
                            }`}
                          >
                            <SplitPair
                              left={prot.tp != null ? fmtPrice(prot.tp) : "--"}
                              right={prot.sl != null ? fmtPrice(prot.sl) : "--"}
                              leftClassName={prot.tp != null ? "text-ds-up" : "text-ds-text-3"}
                              rightClassName={prot.sl != null ? "text-ds-down" : "text-ds-text-3"}
                            />
                          </span>
                        ) : null}
                      </td>
                      <td
                        className="text-left px-2.5 py-2 text-[13px] whitespace-nowrap"
                        onClick={(e) => e.stopPropagation()}
                      >
                        {isManual ? (
                          <span className="inline-flex items-center justify-start gap-1">
                            <Button variant="ghost" size="sm" disabled={!act} onClick={() => onClose(p)}>
                              平仓
                            </Button>
                            <Button
                              variant="ghost"
                              size="sm"
                              aria-label={isExpanded ? "收起保护" : "展开保护"}
                              aria-expanded={isExpanded}
                              onClick={() => onToggleExpand(key)}
                            >
                              <Icon
                                name="chevron-down"
                                size={14}
                                className={`transition-transform duration-ds-fast ease-ds-out ${isExpanded ? "rotate-180" : ""}`}
                              />
                            </Button>
                          </span>
                        ) : null}
                      </td>
                    </tr>
                    {isExpanded && prot && (
                      <tr className="border-t border-ds-line bg-ds-bg-2">
                        <td colSpan={6} className="px-4 py-3 text-left">
                          <div className="flex items-center justify-between mb-2">
                            <span className="font-semibold text-xs text-ds-text-2">保护单</span>
                            {prot.orders.length > 0 && (
                              <Button
                                variant="ghost"
                                size="sm"
                                disabled={!act}
                                onClick={() => onProtect(p)}
                              >
                                编辑保护
                              </Button>
                            )}
                          </div>
                          {prot.orders.length === 0 ? (
                            <div className="flex items-center justify-between gap-3 py-1 text-xs text-ds-text-3">
                              <span>当前无保护单</span>
                              <Button
                                variant="secondary"
                                size="sm"
                                disabled={!act}
                                onClick={() => onProtect(p)}
                              >
                                添加保护
                              </Button>
                            </div>
                          ) : (
                            <div className="overflow-x-auto">
                              <table className="w-full border-collapse text-left">
                                <thead>
                                  <tr className="border-b border-ds-line text-xs text-ds-text-3">
                                    <th className="py-1.5 pr-3 font-medium">订单号</th>
                                    <th className="py-1.5 pr-3 font-medium">类型</th>
                                    <th className="py-1.5 pr-3 font-medium">触发价</th>
                                    <th className="py-1.5 pr-3 font-medium">数量</th>
                                    <th className="py-1.5 pr-3 font-medium">状态</th>
                                    <th className="py-1.5 font-medium">操作</th>
                                  </tr>
                                </thead>
                                <tbody>
                                  {prot.orders.map((o) => {
                                    const oid = o.orderId || o.clientOrderId;
                                    const isCanceling = cancelingId === oid;
                                    return (
                                      <tr
                                        key={oid}
                                        className="border-b border-ds-line/60 last:border-b-0 text-[13px] text-ds-text-1"
                                      >
                                        <td className="py-1.5 pr-3 num whitespace-nowrap">{oid}</td>
                                        <td className="py-1.5 pr-3 whitespace-nowrap">
                                          <Badge tone={tpslLabel(o, p) === "tp" ? "up" : "down"}>
                                            {tpslLabel(o, p) === "tp" ? "止盈" : "止损"}
                                          </Badge>
                                        </td>
                                        <td className="py-1.5 pr-3 num whitespace-nowrap">{fmtPrice(o.triggerPx)}</td>
                                        <td className="py-1.5 pr-3 num whitespace-nowrap">{fmtQty(o.quantity)}</td>
                                        <td className="py-1.5 pr-3 whitespace-nowrap">
                                          <Badge tone={statusTone(o.status)}>
                                            {STATUS_LABEL[o.status] ?? o.status}
                                          </Badge>
                                        </td>
                                        <td className="py-1.5 whitespace-nowrap">
                                          <Button
                                            variant="ghost"
                                            size="sm"
                                            disabled={isCanceling}
                                            onClick={() => setPendingCancel(o)}
                                          >
                                            {isCanceling ? "撤单中…" : "撤单"}
                                          </Button>
                                        </td>
                                      </tr>
                                    );
                                  })}
                                </tbody>
                              </table>
                            </div>
                          )}
                        </td>
                      </tr>
                    )}
                  </React.Fragment>
                );
              });

              return [headerRow, ...dataRows];
            })}
      </DataTable>

      <ConfirmDialog
        open={pendingStrategyClose != null}
        title="确认策略平仓"
        confirmText="确认策略平仓"
        message={
          pendingStrategyClose && (
            <div className="text-[13px]">
              将停用策略「{KIND_LABEL[pendingStrategyClose.kind] ?? pendingStrategyClose.kind}」并按
              IOC 仅减仓平掉其两腿全部持仓。
            </div>
          )
        }
        onConfirm={async () => {
          if (!pendingStrategyClose) return;
          const id = pendingStrategyClose.id;
          setPendingStrategyClose(null);
          await onCloseStrategy(id);
        }}
        onCancel={() => setPendingStrategyClose(null)}
      />

      <ConfirmDialog
        open={pendingCancel != null}
        title="确认撤单"
        confirmText="确认撤单"
        message={
          pendingCancel && (
            <div className="text-[13px]">
              {displaySymbol(pendingCancel.symbol)} · 触发价 {fmtPrice(pendingCancel.triggerPx)}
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
