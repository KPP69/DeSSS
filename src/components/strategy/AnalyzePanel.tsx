import React from "react";
import { Button } from "../ui";
import type { AnalyzeTarget } from "../../store/useStrategyUiStore";

type AnalyzePanelProps = {
  analysis: AnalyzeTarget;
  onBack: () => void;
};

/** In-page 24h calibration analysis view (no right-side Drawer). */
export default function AnalyzePanel({ analysis, onBack }: AnalyzePanelProps) {
  return (
    <div className="rounded-[10px] border border-ds-line bg-ds-panel p-5 shadow-card space-y-4">
      <div className="flex items-center justify-between pb-3 border-b border-ds-line">
        <div className="text-base font-semibold text-ds-text-1">
          24h 标定分析 · {analysis.legs}
        </div>
        <Button variant="secondary" size="sm" onClick={onBack}>
          返回列表
        </Button>
      </div>

      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4 text-[13px]">
        <div className="rounded-lg border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-2">建议中线</div>
          <div className="num text-base font-semibold text-ds-text-1 mt-1">
            {analysis.result.midline} bps
          </div>
        </div>
        <div className="rounded-lg border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-2">建议上轨</div>
          <div className="num text-base font-semibold text-ds-text-1 mt-1">
            {analysis.result.upper} bps
          </div>
        </div>
        <div className="rounded-lg border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-2">建议下轨</div>
          <div className="num text-base font-semibold text-ds-text-1 mt-1">
            {analysis.result.lower} bps
          </div>
        </div>
        <div className="rounded-lg border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-2">样本分钟</div>
          <div className="num text-base font-semibold text-ds-text-1 mt-1">
            {analysis.result.minutes} 分（{analysis.result.samples} 秒）
          </div>
        </div>
      </div>

      <div className="rounded-lg border border-ds-line bg-ds-panel-2 p-3">
        <div className="text-xs text-ds-text-2 mb-2">预计每天触发次数（按带宽）</div>
        <div className="flex flex-wrap gap-2 text-xs num text-ds-text-1">
          {analysis.result.triggerPerDay.map((t) => (
            <span
              key={t.bandwidth}
              className="rounded border border-ds-line bg-ds-panel px-2 py-1"
            >
              {t.bandwidth} bps → {t.perDay.toFixed(1)} 次/天
            </span>
          ))}
        </div>
      </div>

      {analysis.result.warnings.length > 0 && (
        <div className="rounded-lg border border-ds-warn/50 bg-ds-panel-2 px-3 py-2 text-xs text-ds-warn">
          {analysis.result.warnings.join("；")}
        </div>
      )}

      <div className="pt-3 border-t border-ds-line flex items-center justify-between gap-3">
        <span className="text-xs text-ds-text-3">
          价差均值回归已启用 24h 自动标定（上下轨各减 0.3 bps 且不低于单轨门槛），无需手动填入。
        </span>
        <Button variant="secondary" onClick={onBack}>
          返回列表
        </Button>
      </div>
    </div>
  );
}
