import { useLayoutEffect, useState } from "react";
import { Button } from "../components/ui";
import AnalyzePanel from "../components/strategy/AnalyzePanel";
import InstantForm from "../components/strategy/InstantForm";
import KindPicker from "../components/strategy/KindPicker";
import SpreadForm from "../components/strategy/SpreadForm";
import StrategyList from "../components/strategy/StrategyList";
import { useStrategies } from "../hooks/useStrategies";
import { displaySymbol } from "../lib/symbol";
import type { PremiumAnalysis, SpreadParams, StrategyView } from "../lib/types";
import { useShellActions } from "../store/useShellActions";

/**
 * Strategy page: the spread host — mean reversion ("spread") and
 * instant cross-venue arbitrage ("spread_instant"). Orchestration
 * only: which instance is edited and whether the form is open live
 * here; data and actions in useStrategies, editing state in the
 * form components, rendering in components/strategy/*.
 */

export default function StrategyPage() {
  const s = useStrategies();
  const [formOpen, setFormOpen] = useState(false);
  const [formStep, setFormStep] = useState<"type" | "config">("type");
  const [selectedKind, setSelectedKind] = useState<string | null>(null);
  const [editing, setEditing] = useState<StrategyView | null>(null);
  // Bumps on every open so the form remounts fresh (new instance or
  // new analysis fill); the form reads its initial values on mount.
  const [formKey, setFormKey] = useState(0);
  const [paramOverride, setParamOverride] = useState<Partial<Record<keyof SpreadParams, string>> | undefined>(undefined);
  const [analysis, setAnalysis] = useState<{ id: string; legs: string; result: PremiumAnalysis } | null>(null);

  // Toolbar (F1): new-strategy action.
  const register = useShellActions((x) => x.register);
  const unregister = useShellActions((x) => x.unregister);
  useLayoutEffect(() => {
    register("strategy", { actions: <Button onClick={openNew}>新建策略</Button> });
    return () => unregister("strategy");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [register, unregister, s.tradable]);

  const openNew = () => {
    setEditing(null);
    setSelectedKind(null);
    setParamOverride(undefined);
    setFormStep("type");
    s.resetSymbols();
    setFormKey((k) => k + 1);
    setFormOpen(true);
  };

  const openEdit = (v: StrategyView, override?: Partial<Record<keyof SpreadParams, string>>) => {
    setEditing(v);
    setSelectedKind(v.kind);
    setParamOverride(override);
    setFormStep("config");
    s.resetSymbols();
    setFormKey((k) => k + 1);
    setFormOpen(true);
  };

  /** Fill the form's midline / upper / lower from an analysis (no auto-save). */
  const onFillParams = (v: StrategyView, r: PremiumAnalysis) =>
    openEdit(v, { midlineBps: String(r.midline), upperBps: String(r.upper), lowerBps: String(r.lower) });

  const handleAnalyze = async (v: StrategyView) => {
    const result = await s.analyze(v);
    if (result) {
      setAnalysis({ id: v.id, legs: `${displaySymbol(v.legA.symbol)} ↔ ${displaySymbol(v.legB.symbol)}`, result });
    }
  };

  const closeForm = () => {
    setFormOpen(false);
    setEditing(null);
  };

  const formProps = {
    tradable: s.tradable,
    accounts: s.accounts,
    symbolOptions: s.symbolOptions,
    symbolsLoading: s.symbolsLoading,
    loadSymbols: s.loadSymbols,
    maxLeverage: s.maxLeverage,
    save: s.save,
    saving: s.saving,
  };

  return (
    <div>
      {formOpen && formStep === "type" && !editing && (
        <KindPicker
          onSelect={(kind) => {
            setSelectedKind(kind);
            setFormStep("config");
          }}
          onCancel={closeForm}
        />
      )}
      {formOpen && formStep === "config" && selectedKind === "spread_instant" ? (
        <InstantForm
          key={formKey}
          instance={editing}
          onSaved={closeForm}
          onCancel={closeForm}
          {...formProps}
        />
      ) : formOpen && formStep === "config" ? (
        <SpreadForm
          key={formKey}
          instance={editing}
          paramOverride={paramOverride}
          onSaved={closeForm}
          onCancel={closeForm}
          {...formProps}
        />
      ) : null}
      <StrategyList
        data={s.listData}
        loading={s.listLoading}
        error={s.listError}
        onRetry={s.refreshList}
        formOpen={formOpen}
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
      {analysis && (
        <AnalyzePanel
          analysis={analysis}
          onClose={() => setAnalysis(null)}
          onFillParams={() => {
            const v = s.instances.find((x) => x.id === analysis.id);
            if (v) onFillParams(v, analysis.result);
          }}
        />
      )}
    </div>
  );
}
