import React, { useLayoutEffect, useState } from "react";
import { Button, ConfirmDialog, RefreshButton } from "../components/ui";
import AnalyzePanel from "../components/strategy/AnalyzePanel";
import StrategyDrawer from "../components/strategy/StrategyDrawer";
import StrategyList from "../components/strategy/StrategyList";
import { useStrategies } from "../hooks/useStrategies";
import { displaySymbol } from "../lib/symbol";
import type { PremiumAnalysis, SpreadParams, StrategyView } from "../lib/types";
import { useShellActions } from "../store/useShellActions";

export default function StrategyPage() {
  const s = useStrategies();
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [editing, setEditing] = useState<StrategyView | null>(null);
  const [paramOverride, setParamOverride] = useState<
    Partial<Record<keyof SpreadParams, string>> | undefined
  >(undefined);
  const [analysis, setAnalysis] = useState<{
    id: string;
    legs: string;
    result: PremiumAnalysis;
  } | null>(null);
  const [confirmDisableAll, setConfirmDisableAll] = useState(false);

  const openNew = () => {
    setEditing(null);
    setParamOverride(undefined);
    s.resetSymbols();
    setDrawerOpen(true);
  };

  const openEdit = (
    v: StrategyView,
    override?: Partial<Record<keyof SpreadParams, string>>,
  ) => {
    setEditing(v);
    setParamOverride(override);
    s.resetSymbols();
    setDrawerOpen(true);
  };

  const closeDrawer = () => {
    setDrawerOpen(false);
    setEditing(null);
    setParamOverride(undefined);
  };

  const handleAnalyze = async (v: StrategyView) => {
    const result = await s.analyze(v);
    if (result) {
      const legs =
        v.mode === "auto"
          ? v.activeSymbol
            ? displaySymbol(v.activeSymbol)
            : "自动选币"
          : `${displaySymbol(v.legA.symbol)} ↔ ${displaySymbol(v.legB.symbol)}`;
      setAnalysis({ id: v.id, legs, result });
    }
  };

  const register = useShellActions((x) => x.register);
  const unregister = useShellActions((x) => x.unregister);
  const hasEnabled = s.instances.some((i) => i.enabled);

  useLayoutEffect(() => {
    register("strategy", {
      right: (
        <>
          <RefreshButton onClick={s.refreshList} loading={s.listLoading} />
          <Button
            variant="danger"
            disabled={!hasEnabled || s.disablingAll}
            loading={s.disablingAll}
            onClick={() => setConfirmDisableAll(true)}
          >
            全部停止
          </Button>
          <Button onClick={openNew}>新建策略</Button>
        </>
      ),
    });
    return () => unregister("strategy");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [register, unregister, hasEnabled, s.disablingAll, s.listLoading]);

  return (
    <div>
      <StrategyList
        data={s.listData}
        loading={s.listLoading}
        error={s.listError}
        onRetry={s.refreshList}
        onNew={openNew}
        togglingId={s.togglingId}
        onToggle={(v, next) => void s.toggle(v, next)}
        onDelete={(v) => void s.remove(v)}
        onEdit={openEdit}
        analyzingId={s.analyzingId}
        onAnalyze={(v) => void handleAnalyze(v)}
        names={s.names}
        accounts={s.accounts}
      />

      <StrategyDrawer
        open={drawerOpen}
        instance={editing}
        paramOverride={paramOverride}
        onSaved={closeDrawer}
        onClose={closeDrawer}
        onAnalyze={(v) => void handleAnalyze(v)}
        analyzing={editing != null && s.analyzingId === editing.id}
        strategySchemas={s.strategySchemas}
        tradable={s.tradable}
        accounts={s.accounts}
        rankedSymbols={s.rankedSymbols}
        symbolsLoading={s.symbolsLoading}
        loadRankedSymbols={s.loadRankedSymbols}
        save={s.save}
        saving={s.saving}
      />

      <AnalyzePanel
        analysis={analysis}
        onClose={() => setAnalysis(null)}
        onFillParams={() => {
          if (!analysis) return;
          const v = s.instances.find((x) => x.id === analysis.id);
          setAnalysis(null);
          if (v) {
            openEdit(v, {
              midlineBps: String(analysis.result.midline),
              upperBps: String(analysis.result.upper),
              lowerBps: String(analysis.result.lower),
            });
          }
        }}
      />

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
