import React, { useMemo, useRef, useState } from "react";
import { Badge } from "../../ui";
import { displaySymbol } from "../../../lib/symbol";
import { useLiveStore } from "../../../store/useLiveStore";
import { useStrategyUiStore } from "../../../store/useStrategyUiStore";
import {
  EditorField,
  ParamRow,
  SwitchBarItem,
  type StrategyEditorProps,
} from "../shared/EditorPrimitives";
import StrategyEditorShell from "../shared/StrategyEditorShell";

/**
 * Funding-rate hedge rotation (`rotation`) strategy editor built on StrategyEditorShell.
 */
export default function RotationStrategyEditor({
  instance,
  instances = [],
  onSaved,
  onCancel,
  onAnalyze,
  analyzing = false,
  tradable,
  accounts,
  saveRotation,
  saving,
}: StrategyEditorProps) {
  const live = useLiveStore((s) => s.live);
  const editingId = useStrategyUiStore((s) => s.editingId);
  const draft = useStrategyUiStore((s) => s.rotationDraft);
  const initialSnap = useStrategyUiStore((s) => s.initialRotationSnap);
  const patchDraft = useStrategyUiStore((s) => s.patchRotationDraft);
  const setParam = useStrategyUiStore((s) => s.setRotationParam);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);
  const formBodyRef = useRef<HTMLDivElement>(null);

  const isEdit = editingId !== null;
  const isDirty = useMemo(
    () => JSON.stringify(draft) !== initialSnap,
    [draft, initialSnap],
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
    if (saving || !saveRotation) return;
    setFieldErrors({});
    setFormWarning(null);
    const out = await saveRotation({
      id: editingId,
      legA: { exchangeId: draft.exA, accountId: draft.accA, symbol: "" },
      legB: { exchangeId: draft.exB, accountId: draft.accB, symbol: "" },
      params: draft.params,
      autoProtectEnabled: draft.autoProtectEnabled,
      enabled: draft.enabled,
      recordOnly: draft.recordOnly,
    });
    if (out === null) return;
    if (!out.ok) {
      setFieldErrors(out.errors);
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

  const analyzeDisabled =
    !instance || !instance.legA.exchangeId || !instance.legB.exchangeId;

  return (
    <StrategyEditorShell
      title="费率对冲轮换"
      isEdit={isEdit}
      isDirty={isDirty}
      saving={saving}
      onSave={handleSave}
      onCancel={onCancel}
      onAnalyze={instance && onAnalyze ? () => onAnalyze(instance) : undefined}
      analyzeLabel="全池排行榜"
      analyzing={analyzing}
      analyzeDisabled={analyzeDisabled}
      tradable={tradable}
      formBodyRef={formBodyRef}
      formWarning={formWarning}
      legA={{
        tag: "A",
        exchangeId: draft.exA,
        accountId: draft.accA,
        onExchangeChange: (v) => patchDraft({ exA: v, accA: "" }),
        onAccountChange: (v) => patchDraft({ accA: v }),
        accounts: accountsA,
        allAccountsCount: allAccountsA.length,
        selectedAccount: accountAObj,
        availUsd: availA,
        showMaxLeverage: false,
        error: fieldErrors.legA,
      }}
      legB={{
        tag: "B",
        exchangeId: draft.exB,
        accountId: draft.accB,
        onExchangeChange: (v) => patchDraft({ exB: v, accB: "" }),
        onAccountChange: (v) => patchDraft({ accB: v }),
        accounts: accountsB,
        allAccountsCount: allAccountsB.length,
        selectedAccount: accountBObj,
        availUsd: availB,
        showMaxLeverage: false,
        error: fieldErrors.legB,
      }}
      symbolSlot={
        <div className="space-y-2">
          <div className="flex flex-wrap items-center gap-2">
            <Badge tone="info" size="md">
              全共同标的自动轮换
            </Badge>
            {instance?.activeSymbol && (
              <span className="text-xs text-ds-text-2">
                当前锁定：<span className="num font-medium">{displaySymbol(instance.activeSymbol)}</span>
              </span>
            )}
          </div>
          <p className="text-xs text-ds-text-2 leading-relaxed">
            全共同标的自动轮换（自动择优第 1 名）：实时扫描两所全部共有标的，自动评估净资金费率、多档盘口深度损耗与强平距离，空仓时选择综合排名第 1 的达标标的自动低成本开仓对冲。
          </p>
        </div>
      }
      capital={{
        marginValue: draft.params.marginPerLegUsd,
        onMarginChange: (v) => setParam("marginPerLegUsd", v),
        marginPlaceholder: "默认 100",
        marginError: fieldErrors.marginPerLegUsd,
        leverageMode: "readonly",
        leverageBadge: "双边最大杠杆 · 逐仓自动补齐",
        leverageHint: "按两所该标的允许的最大杠杆自动执行，逐仓模式开仓后自动补齐保证金以保持安全强平距离。",
      }}
      paramsContent={
        <>
          <ParamRow>
            <EditorField
              label="最低净年化费率"
              unit="%"
              hint="双边净资金费率年化低于此值不开仓"
              tooltip="按每小时净资金费率折算年化百分比，过滤收益过低、不足以覆盖进出损耗的标的。"
              value={draft.params.minFundingAprPct}
              onChange={(v) => setParam("minFundingAprPct", v)}
              placeholder="默认 15"
              error={fieldErrors.minFundingAprPct}
            />
            <EditorField
              label="最大往返损耗"
              unit="bps"
              hint="进出盘口点差加手续费超过此值跳过"
              tooltip="按两所多档盘口深度与账户手续费估算完整开平一趟的总损耗，超过上限则过滤。"
              value={draft.params.maxRoundTripCostBps}
              onChange={(v) => setParam("maxRoundTripCostBps", v)}
              placeholder="默认 4"
              error={fieldErrors.maxRoundTripCostBps}
            />
            <EditorField
              label="最小强平距离"
              unit="%"
              hint="任一腿强平距离低于此比例拒绝开仓"
              tooltip="开仓前校验双边强平价格距当前标价的安全距离，持仓跌破该值的 60%（且不低于 1.5%）触发紧急平仓。"
              value={draft.params.minLiqDistancePct}
              onChange={(v) => setParam("minLiqDistancePct", v)}
              placeholder="默认 3"
              error={fieldErrors.minLiqDistancePct}
            />
            <EditorField
              label="主动止盈阈值"
              unit="bps"
              hint="0 表示自动按往返成本动态计算止盈"
              tooltip="持仓净浮盈达到该阈值时提前锁定利润平仓；填 0 时自动按往返总损耗动态设定。"
              value={draft.params.takeProfitBps}
              onChange={(v) => setParam("takeProfitBps", v)}
              placeholder="默认 0"
              error={fieldErrors.takeProfitBps}
            />
          </ParamRow>

          <ParamRow>
            <EditorField
              label="基差择时优势"
              unit="bps"
              hint="等待基差相对均值出现该有利偏离再开"
              tooltip="有足够历史记录时，等待两所当前价差对开仓方向更有利时进场，提升开局安全垫。"
              value={draft.params.basisFavorBps}
              onChange={(v) => setParam("basisFavorBps", v)}
              placeholder="默认 2"
              error={fieldErrors.basisFavorBps}
            />
            <EditorField
              label="基差最长等待"
              unit="分钟"
              hint="记录不足 30 分钟时直接跳过择时"
              tooltip="超过该等待时长仍未出现理想基差时直接按当前最优盘口开仓；历史不足 30 分钟不等待。"
              value={draft.params.maxBasisWaitMin}
              onChange={(v) => setParam("maxBasisWaitMin", v)}
              placeholder="默认 30"
              error={fieldErrors.maxBasisWaitMin}
            />
            <EditorField
              label="负费率退出窗口"
              unit="小时"
              hint="净费率持续转负满该时长后自动平仓"
              tooltip="防止费率短时毛刺引发频繁换仓；填 0 表示净费率一旦转负立即平仓退出。"
              value={draft.params.exitNegativeFundingHours}
              onChange={(v) => setParam("exitNegativeFundingHours", v)}
              placeholder="默认 1"
              error={fieldErrors.exitNegativeFundingHours}
            />
            <EditorField
              label="轮换冷却时间"
              unit="秒"
              hint="平仓结束后等待该秒数再扫描开新仓"
              tooltip="平仓完成后短暂停顿，等待双边仓位与余额完全同步再开始下一轮择优。"
              value={draft.params.cooldownSec}
              onChange={(v) => setParam("cooldownSec", v)}
              placeholder="默认 60"
              error={fieldErrors.cooldownSec}
            />
          </ParamRow>

          <ParamRow>
            <EditorField
              label="平仓滑点保护"
              unit="bps"
              hint="主动平仓时限价单允许的最大价格滑点"
              tooltip="触发止盈、负费率退出或强平警戒平仓时，在当前盘口价外预留的最大价格缓冲。"
              value={draft.params.legSlippageBps}
              onChange={(v) => setParam("legSlippageBps", v)}
              placeholder="默认 20"
              error={fieldErrors.legSlippageBps}
            />
            <EditorField
              label="补平滑点"
              unit="bps"
              hint="单腿成交后紧急对冲补平的起始滑点"
              tooltip="若开仓或平仓出现单腿成交，系统立即按此起始滑点在另一腿补齐或回滚敞口。"
              value={draft.params.hedgeSlippageBps}
              onChange={(v) => setParam("hedgeSlippageBps", v)}
              placeholder="默认 15"
              error={fieldErrors.hedgeSlippageBps}
            />
            <EditorField
              label="连续失败停用"
              unit="次"
              hint="连续下单失败达此次数自动停用，0 关闭"
              tooltip="连续异常下单达到上限后自动停用策略保护账户，填 0 表示不自动停用。"
              value={draft.params.maxConsecutiveFailures}
              onChange={(v) => setParam("maxConsecutiveFailures", v)}
              placeholder="默认 5"
              error={fieldErrors.maxConsecutiveFailures}
              integerOnly
            />
          </ParamRow>
        </>
      }
      switchesContent={
        <>
          <SwitchBarItem
            label="离线双边保护单"
            hint="开仓后自动挂出成对止损与止盈触发单"
            checked={draft.autoProtectEnabled}
            onChange={(v) => patchDraft({ autoProtectEnabled: v })}
          />
          <SwitchBarItem
            label="演练"
            hint="只扫描排名与记录，不发送实盘委托"
            checked={draft.recordOnly}
            onChange={(v) => patchDraft({ recordOnly: v })}
          />
          <SwitchBarItem
            label="保存后启用"
            hint="保存成功后立即开始自动扫描轮换"
            checked={draft.enabled}
            onChange={(v) => patchDraft({ enabled: v })}
          />
        </>
      }
    />
  );
}
