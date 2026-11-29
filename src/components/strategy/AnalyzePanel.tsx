import { Button } from "../ui";
import type { PremiumAnalysis } from "../../lib/types";

type AnalyzePanelProps = {
  analysis: { id: string; legs: string; result: PremiumAnalysis };
  onClose: () => void;
  /** Fill the form's midline / upper / lower from the analysis (no auto-save). */
  onFillParams: () => void;
};

/** Calibration analysis for one instance (24h window). */
export default function AnalyzePanel({ analysis, onClose, onFillParams }: AnalyzePanelProps) {
  return (
    <div className="mt-4 rounded-[10px] border border-ds-line bg-ds-panel p-4">
      <div className="mb-2 flex items-center justify-between">
        <div className="text-[13px] font-semibold text-ds-text-1">
          标定分析 · {analysis.legs}（24 小时）
        </div>
        <Button size="sm" variant="ghost" onClick={onClose}>
          收起
        </Button>
      </div>
      <div className="grid grid-cols-4 gap-3 text-[13px]">
        <div><div className="text-xs text-ds-text-2">中线</div><span className="num">{analysis.result.midline} bps</span></div>
        <div><div className="text-xs text-ds-text-2">上轨</div><span className="num">{analysis.result.upper} bps</span></div>
        <div><div className="text-xs text-ds-text-2">下轨</div><span className="num">{analysis.result.lower} bps</span></div>
        <div><div className="text-xs text-ds-text-2">样本分钟</div><span className="num">{analysis.result.minutes}（{analysis.result.samples} 秒）</span></div>
      </div>
      <div className="mt-3 text-xs text-ds-text-2">
        预计每天触发次数：
        {analysis.result.triggerPerDay.map((t) => (
          <span key={t.bandwidth} className="num ml-2">{t.bandwidth}→{t.perDay.toFixed(1)}</span>
        ))}
      </div>
      {analysis.result.warnings.length > 0 && (
        <div className="mt-2 text-xs text-ds-warn">{analysis.result.warnings.join("；")}</div>
      )}
      <div className="mt-3">
        <Button size="sm" onClick={onFillParams}>
          填入参数
        </Button>
        <span className="ml-2 text-xs text-ds-text-2">写入中线 / 上轨 / 下轨，需点保存才生效。</span>
      </div>
    </div>
  );
}
