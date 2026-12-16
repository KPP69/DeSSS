import React, { useEffect, useMemo, useRef, useState } from "react";
import { Badge, SegmentedControl, SelectDropdown } from "../../ui";
import { fmtBps } from "../../../lib/format";
import { displaySymbol } from "../../../lib/symbol";
import type { SpreadParams } from "../../../lib/types";
import { useLiveStore } from "../../../store/useLiveStore";
import { useStrategyUiStore } from "../../../store/useStrategyUiStore";
import {
  EDITOR_LABEL_CLS,
  EditorField,
  ParamRow,
  SwitchBarItem,
  type StrategyEditorProps,
} from "../shared/EditorPrimitives";
import StrategyEditorShell from "../shared/StrategyEditorShell";

/**
 * Mean-reversion spread (`spread`) strategy editor built on the universal StrategyEditorShell.
 */
export default function SpreadStrategyEditor({
  instance,
  instances = [],
  onSaved,
  onCancel,
  onAnalyze,
  analyzing = false,
  tradable,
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
  const initialDraftSnap = useStrategyUiStore((s) => s.initialDraftSnap);
  const patchDraft = useStrategyUiStore((s) => s.patchDraft);
  const setParam = useStrategyUiStore((s) => s.setParam);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);
  const formBodyRef = useRef<HTMLDivElement>(null);

  const isEdit = editingId !== null;
  const isDirty = useMemo(
    () => JSON.stringify(draft) !== initialDraftSnap,
    [draft, initialDraftSnap],
  );

  useEffect(() => {
    if (draft.mode !== "manual") return;
    void loadRankedSymbols(draft.exA, draft.exB, "spread");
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
        kind: "spread",
        mode: draft.mode,
        legA: { exchangeId: draft.exA, accountId: draft.accA, symbol: draft.symbol },
        legB: { exchangeId: draft.exB, accountId: draft.accB, symbol: draft.symbol },
        params,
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

  const analyzeDisabled =
    !instance ||
    (instance.mode === "auto"
      ? !instance.legA.exchangeId || !instance.legB.exchangeId
      : !instance.legA.symbol || !instance.legB.symbol);

  return (
    <StrategyEditorShell
      title="价差均值回归"
      isEdit={isEdit}
      isDirty={isDirty}
      saving={saving}
      onSave={handleSave}
      onCancel={onCancel}
      onAnalyze={instance && onAnalyze ? () => onAnalyze(instance) : undefined}
      analyzeLabel="24h 标定分析"
      analyzing={analyzing}
      analyzeDisabled={analyzeDisabled}
      tradable={tradable}
      formBodyRef={formBodyRef}
      formWarning={formWarning}
      legA={{
        tag: "A",
        exchangeId: draft.exA,
        accountId: draft.accA,
        onExchangeChange: (v) => patchDraft({ exA: v, accA: "", symbol: "" }),
        onAccountChange: (v) => patchDraft({ accA: v }),
        accounts: accountsA,
        allAccountsCount: allAccountsA.length,
        selectedAccount: accountAObj,
        availUsd: availA,
        maxLeverage: selectedRank?.maxLeverageA,
        showMaxLeverage: draft.mode === "manual",
        error: fieldErrors.legA,
      }}
      legB={{
        tag: "B",
        exchangeId: draft.exB,
        accountId: draft.accB,
        onExchangeChange: (v) => patchDraft({ exB: v, accB: "", symbol: "" }),
        onAccountChange: (v) => patchDraft({ accB: v }),
        accounts: accountsB,
        allAccountsCount: allAccountsB.length,
        selectedAccount: accountBObj,
        availUsd: availB,
        maxLeverage: selectedRank?.maxLeverageB,
        showMaxLeverage: draft.mode === "manual",
        error: fieldErrors.legB,
      }}
      symbolSlot={
        <>
          <div>
            <label className={EDITOR_LABEL_CLS}>运行模式</label>
            <SegmentedControl
              ariaLabel="运行模式"
              options={[
                { value: "manual", label: "手动标的" },
                { value: "auto", label: "自动标的池" },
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
          {draft.mode === "auto" ? (
            <div className="pt-1 space-y-1.5">
              <div className="flex flex-wrap items-center gap-2">
                <Badge tone="info" size="md">
                  全池录制自动择优
                </Badge>
                {instance?.activeSymbol && (
                  <span className="text-xs text-ds-text-2">
                    当前锁定：<span className="num font-medium">{displaySymbol(instance.activeSymbol)}</span>
                  </span>
                )}
              </div>
              <p className="text-xs text-ds-text-3 leading-snug">
                自动录制两所共同标的，按近 24 小时波动空间与频次排序择优开仓。
              </p>
            </div>
          ) : (
            <div>
              <label className={EDITOR_LABEL_CLS}>交易标的</label>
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
                error={fieldErrors.symbol}
              />
            </div>
          )}
        </>
      }
      capital={
        draft.mode === "auto"
          ? {
              marginValue: draft.params.marginPerLegUsd,
              onMarginChange: (v) => setParam("marginPerLegUsd", v),
              marginPlaceholder: "默认 10",
              marginError: fieldErrors.marginPerLegUsd,
              leverageMode: "readonly",
              leverageBadge: "双边最大杠杆",
              leverageHint: "按两所该标的允许的较小最大杠杆自动执行。",
            }
          : {
              marginValue: draft.params.marginPerLegUsd,
              onMarginChange: (v) => setParam("marginPerLegUsd", v),
              marginPlaceholder: "默认 10",
              marginError: fieldErrors.marginPerLegUsd,
              leverageMode: "editable",
              leverageValue: draft.leverage,
              onLeverageChange: (v) => patchDraft({ leverage: v }),
              leveragePlaceholder: "默认 1",
              leverageError: fieldErrors.leverage,
              leverageHint: "手动模式下两腿共用的合约杠杆倍数（≥ 1）。",
            }
      }
      paramsContent={
        <>
          {draft.mode === "manual" ? (
            <ParamRow>
              <EditorField
                label="中线"
                unit="bps"
                hint="价差基准中心，0 表示自动按 24 小时中线标定"
                tooltip="系统会自动根据近 24 小时录制数据计算价差中位数作为中线，无需手动填写。"
                value={draft.params.midlineBps}
                onChange={(v) => setParam("midlineBps", v)}
                placeholder="默认 0"
                error={fieldErrors.midlineBps}
              />
              <EditorField
                label="上轨"
                unit="bps"
                hint="卖 A 买 B 的价差偏离空间，0 为自动标定"
                tooltip="价差高于中线超过上轨时触发卖 A 买 B 开仓；默认按近 24 小时 90 分位自动标定。"
                value={draft.params.upperBps}
                onChange={(v) => setParam("upperBps", v)}
                placeholder="默认 10"
                error={fieldErrors.upperBps}
              />
              <EditorField
                label="下轨"
                unit="bps"
                hint="买 A 卖 B 的价差偏离空间，0 为自动标定"
                tooltip="价差低于中线超过下轨时触发买 A 卖 B 开仓；默认按近 24 小时 90 分位自动标定。"
                value={draft.params.lowerBps}
                onChange={(v) => setParam("lowerBps", v)}
                placeholder="默认 10"
                error={fieldErrors.lowerBps}
              />
              <EditorField
                label="最大价差保护"
                unit="bps"
                hint="两所实时价差超过此值拒绝开仓"
                tooltip="防止极端插针或盘口异常导致误开仓，超过该阈值本轮不开新仓。"
                value={draft.params.maxPriceDiffBps ?? ""}
                onChange={(v) => setParam("maxPriceDiffBps", v)}
                placeholder="默认 500"
                error={fieldErrors.maxPriceDiffBps}
              />
            </ParamRow>
          ) : (
            <ParamRow>
              <EditorField
                label="上轨门槛"
                unit="bps"
                hint="候选标的上轨净空间最低要求"
                tooltip="近 24 小时 90 分位上轨净空间低于该值时不会选中开仓。"
                value={draft.params.autoMinUpperBps ?? ""}
                onChange={(v) => setParam("autoMinUpperBps", v)}
                placeholder="默认 4"
                error={fieldErrors.autoMinUpperBps}
              />
              <EditorField
                label="下轨门槛"
                unit="bps"
                hint="候选标的下轨净空间最低要求"
                tooltip="近 24 小时 90 分位下轨净空间低于该值时不会选中开仓。"
                value={draft.params.autoMinLowerBps ?? ""}
                onChange={(v) => setParam("autoMinLowerBps", v)}
                placeholder="默认 4"
                error={fieldErrors.autoMinLowerBps}
              />
              <EditorField
                label="最大价差保护"
                unit="bps"
                hint="两所实时价差超过此值拒绝开仓"
                tooltip="防止极端插针或盘口异常导致误开仓，超过该阈值本轮不开新仓。"
                value={draft.params.maxPriceDiffBps ?? ""}
                onChange={(v) => setParam("maxPriceDiffBps", v)}
                placeholder="默认 500"
                error={fieldErrors.maxPriceDiffBps}
              />
              <EditorField
                label="标的池上限"
                unit="个"
                hint="最多同时录制监控的共同标的数，0 为 200"
                tooltip="填写 1–200 限制并发录制标的数，填 0 表示使用最大上限 200。"
                value={draft.params.autoPoolSize ?? ""}
                onChange={(v) => setParam("autoPoolSize", v)}
                placeholder="默认 200"
                error={fieldErrors.autoPoolSize}
                integerOnly
              />
            </ParamRow>
          )}

          <ParamRow>
            <EditorField
              label="持续秒数"
              unit="秒"
              hint="价差持续满足该时长才下单，0 为立即"
              tooltip="过滤瞬时盘口毛刺，信号连续维持达到该秒数后才发单。"
              value={draft.params.persistSec}
              onChange={(v) => setParam("persistSec", v)}
              placeholder="默认 0.3"
              error={fieldErrors.persistSec}
            />
            <EditorField
              label="吃深度比例"
              hint="按盘口可用深度比例拆单，范围 0 到 1"
              tooltip="限制单次下单只吃当前满足价差条件的盘口深度的指定比例，降低冲击成本。"
              value={draft.params.takeFraction}
              onChange={(v) => setParam("takeFraction", v)}
              placeholder="默认 0.5"
              error={fieldErrors.takeFraction}
            />
            <EditorField
              label="单笔比例"
              hint="单笔开仓占总仓上限比例，范围 0 到 1"
              tooltip="将总目标仓位拆成多笔分批进场，避免单次大单吃穿盘口。"
              value={draft.params.orderSliceFrac ?? ""}
              onChange={(v) => setParam("orderSliceFrac", v)}
              placeholder="默认 0.5"
              error={fieldErrors.orderSliceFrac}
            />
            <EditorField
              label="加仓步进"
              unit="bps"
              hint="持仓增加时额外抬高的开仓门槛，0 关闭"
              tooltip="仓位越重时要求更大的价差偏离才继续加仓，控制单边库存风险。"
              value={draft.params.inventoryScaleBps ?? ""}
              onChange={(v) => setParam("inventoryScaleBps", v)}
              placeholder="默认 5"
              error={fieldErrors.inventoryScaleBps}
            />
          </ParamRow>

          <ParamRow>
            <EditorField
              label="偏移起点"
              hint="持仓达该比例后起抬门槛，0 全程 1 关闭"
              tooltip="当已建仓比例超过该阈值后，才开始叠加加仓步进门槛。"
              value={draft.params.inventoryFloorFrac ?? ""}
              onChange={(v) => setParam("inventoryFloorFrac", v)}
              placeholder="默认 0"
              error={fieldErrors.inventoryFloorFrac}
            />
            <EditorField
              label="滑点保护"
              unit="bps"
              hint="双腿立即成交限价单允许的最大滑点"
              tooltip="下单时在盘口边际价外预留的最大价格缓冲，既保证成交又防止滑穿。"
              value={draft.params.legSlippageBps ?? ""}
              onChange={(v) => setParam("legSlippageBps", v)}
              placeholder="默认 20"
              error={fieldErrors.legSlippageBps}
            />
            <EditorField
              label="补平滑点"
              unit="bps"
              hint="单腿成交后紧急补平敞口的起始滑点"
              tooltip="遇到单腿成交另一腿未成交时，自动补平敞口的起始价格让步幅度。"
              value={draft.params.hedgeSlippageBps ?? ""}
              onChange={(v) => setParam("hedgeSlippageBps", v)}
              placeholder="默认 20"
              error={fieldErrors.hedgeSlippageBps}
            />
            <EditorField
              label="冷却时间"
              unit="秒"
              hint="连 3 次未成交或补平后暂停开仓时长"
              tooltip="连续 3 次开仓未成交或触发单腿补平后，该标的暂停开仓指定秒数；0 为关闭。"
              value={draft.params.cooldownSec ?? ""}
              onChange={(v) => setParam("cooldownSec", v)}
              placeholder="默认 10"
              error={fieldErrors.cooldownSec}
            />
          </ParamRow>

          <ParamRow>
            <EditorField
              label="连续失败停用"
              unit="次"
              hint="连续下单失败达此次数自动停用，0 关闭"
              tooltip="防止账户余额不足或接口异常时无限重试下单，达到次数后自动停用该策略。"
              value={draft.params.maxConsecutiveFailures ?? ""}
              onChange={(v) => setParam("maxConsecutiveFailures", v)}
              placeholder="默认 3"
              error={fieldErrors.maxConsecutiveFailures}
              integerOnly
            />
          </ParamRow>
        </>
      }
      switchesContent={
        <>
          <SwitchBarItem
            label="演练"
            hint="只记录行情与信号，不发送实盘委托"
            checked={draft.recordOnly}
            onChange={(v) => patchDraft({ recordOnly: v })}
          />
          <SwitchBarItem
            label="保存后启用"
            hint="保存成功后立即开始监控运行"
            checked={draft.enabled}
            onChange={(v) => patchDraft({ enabled: v })}
          />
        </>
      }
    />
  );
}
