import React, { useLayoutEffect, useState } from "react";
import { Badge, Button, ConfirmDialog, RefreshButton } from "../components/ui";
import AnalyzePanel from "../components/strategy/AnalyzePanel";
import StrategyEditor from "../components/strategy/StrategyEditor";
import StrategyList from "../components/strategy/StrategyList";
import { useStrategies } from "../hooks/useStrategies";
import { displaySymbol } from "../lib/symbol";
import type { StrategyView } from "../lib/types";
import { useShellActions } from "../store/useShellActions";
import { useStrategyUiStore } from "../store/useStrategyUiStore";

const STRATEGY_CARDS = [
  {
    kind: "spread",
    title: "价差均值回归",
    desc: "监控两所同一标的价差偏离中线时开仓、回归时平仓，支持 24h 标定分析。",
  },
  {
    kind: "spread_instant",
    title: "即时价差套利",
    desc: "A 腿挂单成交后 B 腿即时市价对冲，捕捉跨所瞬时价差机会。",
  },
] as const;

export default function StrategyPage() {
  const s = useStrategies();
  const view = useStrategyUiStore((x) => x.view);
  const editingId = useStrategyUiStore((x) => x.editingId);
  const analyzeTarget = useStrategyUiStore((x) => x.analyzeTarget);
  const openPick = useStrategyUiStore((x) => x.openPick);
  const selectKind = useStrategyUiStore((x) => x.selectKind);
  const openEdit = useStrategyUiStore((x) => x.openEdit);
  const openAnalyze = useStrategyUiStore((x) => x.openAnalyze);
  const backToList = useStrategyUiStore((x) => x.backToList);

  const [confirmDisableAll, setConfirmDisableAll] = useState(false);

  const editingInstance =
    editingId != null ? s.instances.find((x) => x.id === editingId) ?? null : null;

  const handleAnalyze = async (v: StrategyView) => {
    const result = await s.analyze(v);
    if (result) {
      const legs =
        v.mode === "auto"
          ? v.activeSymbol
            ? displaySymbol(v.activeSymbol)
            : "自动选币"
          : `${displaySymbol(v.legA.symbol)} ↔ ${displaySymbol(v.legB.symbol)}`;
      openAnalyze({ id: v.id, legs, result });
    }
  };

  const register = useShellActions((x) => x.register);
  const unregister = useShellActions((x) => x.unregister);
  const hasEnabled = s.instances.some((i) => i.enabled);

  useLayoutEffect(() => {
    register("strategy", {
      left: (
        <>
          <Button
            onClick={() => {
              s.resetSymbols();
              openPick();
            }}
          >
            新建策略
          </Button>
          <RefreshButton onClick={s.refreshList} loading={s.listLoading} />
        </>
      ),
      right: (
        <Button
          variant="danger"
          disabled={!hasEnabled || s.disablingAll}
          loading={s.disablingAll}
          onClick={() => setConfirmDisableAll(true)}
        >
          全部停止
        </Button>
      ),
    });
    return () => unregister("strategy");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [register, unregister, hasEnabled, s.disablingAll, s.listLoading, openPick]);

  return (
    <div>
      {view === "list" && (
        <StrategyList
          data={s.listData}
          loading={s.listLoading}
          error={s.listError}
          onRetry={s.refreshList}
          togglingId={s.togglingId}
          onToggle={(v, next) => void s.toggle(v, next)}
          onDelete={(v) => void s.remove(v)}
          onEdit={(v) => {
            s.resetSymbols();
            openEdit(v);
          }}
          analyzingId={s.analyzingId}
          onAnalyze={(v) => void handleAnalyze(v)}
          names={s.names}
          accounts={s.accounts}
        />
      )}

      {view === "pick" && (
        <div className="rounded-[10px] border border-ds-line bg-ds-panel p-5 shadow-card">
          <div className="flex items-center justify-between pb-4 mb-4 border-b border-ds-line">
            <div className="text-base font-semibold text-ds-text-1">选择策略类型</div>
            <Button variant="secondary" size="sm" onClick={backToList}>
              返回列表
            </Button>
          </div>
          <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
            {STRATEGY_CARDS.map((card) => (
              <div
                key={card.kind}
                role="button"
                tabIndex={0}
                onClick={() => {
                  s.resetSymbols();
                  selectKind(
                    card.kind,
                    s.tradable[0]?.id ?? "hyperliquid",
                    s.tradable[1]?.id ?? s.tradable[0]?.id ?? "entropy",
                  );
                }}
                onKeyDown={(e) => {
                  if (e.key === "Enter" || e.key === " ") {
                    e.preventDefault();
                    s.resetSymbols();
                    selectKind(
                      card.kind,
                      s.tradable[0]?.id ?? "hyperliquid",
                      s.tradable[1]?.id ?? s.tradable[0]?.id ?? "entropy",
                    );
                  }
                }}
                className="cursor-pointer rounded-[10px] border border-ds-line bg-ds-panel-2/60 p-4 transition-colors hover:border-ds-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ds-focus-ring/50"
              >
                <div className="flex items-center justify-between mb-2">
                  <div className="text-base font-semibold text-ds-text-1">{card.title}</div>
                  <Badge tone="up">可用</Badge>
                </div>
                <p className="text-[13px] text-ds-text-2 leading-relaxed">{card.desc}</p>
              </div>
            ))}
          </div>
        </div>
      )}

      {view === "edit" && (
        <StrategyEditor
          instance={editingInstance}
          onSaved={backToList}
          onCancel={backToList}
          onAnalyze={(v) => void handleAnalyze(v)}
          analyzing={editingInstance != null && s.analyzingId === editingInstance.id}
          tradable={s.tradable}
          names={s.names}
          accounts={s.accounts}
          rankedSymbols={s.rankedSymbols}
          symbolsLoading={s.symbolsLoading}
          loadRankedSymbols={s.loadRankedSymbols}
          save={s.save}
          saving={s.saving}
        />
      )}

      {view === "analyze" && analyzeTarget && (
        <AnalyzePanel
          analysis={analyzeTarget}
          onBack={backToList}
          onFillParams={() => {
            const v = s.instances.find((x) => x.id === analyzeTarget.id);
            if (v) {
              s.resetSymbols();
              openEdit(v, {
                midlineBps: String(analyzeTarget.result.midline),
                upperBps: String(analyzeTarget.result.upper),
                lowerBps: String(analyzeTarget.result.lower),
              });
            } else {
              backToList();
            }
          }}
        />
      )}

      <ConfirmDialog
        open={confirmDisableAll}
        title="确认全部停止策略"
        confirmText="确认全部停止"
        message="将停用全部策略实例并撤销策略挂出的活动委托；已有持仓不受影响，请在交易页处理。"
        onCancel={() => setConfirmDisableAll(false)}
        onConfirm={async () => {
          await s.disableAll();
          setConfirmDisableAll(false);
        }}
      />
    </div>
  );
}
