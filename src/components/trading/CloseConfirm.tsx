import React, { useEffect, useState } from "react";
import { ConfirmDialog, Input } from "../ui";
import { fmtPrice, fmtQty } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import { api } from "../../lib/tauri";
import { bookFresh, type CloseTarget } from "../../hooks/useTradingData";
import { useLiveStore } from "../../store/useLiveStore";
import { toast } from "../../store/useToastStore";

/**
 * Close / partial-reduce confirmation: supports editing quantity
 * (default = full position, must be > 0 and <= position qty) and sends
 * an IOC reduce-only order after re-checking live book freshness.
 */
export default function CloseConfirm({
  target,
  onClose,
  onSuccess,
}: {
  target: CloseTarget | null;
  onClose: () => void;
  onSuccess: () => void;
}) {
  const [qtyInput, setQtyInput] = useState("");
  const [qtyError, setQtyError] = useState<string | undefined>(undefined);
  const [closing, setClosing] = useState(false);

  useEffect(() => {
    if (!target) return;
    setQtyInput(String(target.qty));
    setQtyError(undefined);
  }, [target]);

  const confirm = async () => {
    if (!target || closing) return;
    const qty = Number(qtyInput);
    if (!Number.isFinite(qty) || qty <= 0) {
      setQtyError("平仓数量必须大于 0");
      return;
    }
    if (qty > target.qty) {
      setQtyError(`平仓数量不能超过持仓 ${fmtQty(target.qty)}`);
      return;
    }
    setQtyError(undefined);

    const freshBook = useLiveStore.getState().books[`${target.adapterId}:${target.symbol}`];
    if (!bookFresh(freshBook)) {
      toast.error("盘口已过期，请关闭后重试");
      onClose();
      return;
    }
    setClosing(true);
    try {
      const info = await api.placeOrder({
        accountId: target.accountId,
        symbol: target.symbol,
        side: target.side === "long" ? "sell" : "buy",
        orderType: "ioc",
        quantity: qty,
        price: target.price,
        reduceOnly: true,
      });
      if (info.error) toast.error(info.error);
      onClose();
      onSuccess();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      onClose();
    } finally {
      setClosing(false);
    }
  };

  return (
    <ConfirmDialog
      open={target != null}
      title="确认平仓"
      confirmText={closing ? "下单中…" : "确认平仓"}
      message={
        target && (
          <div className="space-y-3">
            <div className="space-y-1 text-[13px]">
              <div className="text-ds-text-1 font-medium">
                {displaySymbol(target.symbol)} ·{" "}
                {target.side === "long" ? "平多（卖出）" : "平空（买入）"}
              </div>
              <div className="num text-ds-text-2">
                持仓数量 {fmtQty(target.qty)} · IOC 限价 {fmtPrice(target.price)}（仅减仓）
              </div>
            </div>
            <div>
              <label className="block text-xs text-ds-text-2 mb-1">
                平仓数量（可部分减仓，默认全平）
              </label>
              <Input
                type="number"
                inputMode="decimal"
                value={qtyInput}
                disabled={closing}
                error={qtyError}
                onChange={(e) => setQtyInput(e.target.value)}
              />
            </div>
            <div className="text-xs text-ds-warn">
              仓位归零后，挂着的保护单会随之失效，请在委托表里清除。
            </div>
          </div>
        )
      }
      onConfirm={() => void confirm()}
      onCancel={() => {
        if (!closing) onClose();
      }}
    />
  );
}
