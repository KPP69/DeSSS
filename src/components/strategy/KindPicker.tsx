import { Badge, Button } from "../ui";

/**
 * Strategy types (F4.1): the picker shows display names only.
 * Both kinds run in the runner ("spread" mean reversion,
 * "spread_instant" instant cross-venue arbitrage).
 */
const STRATEGY_TYPES = [
  { kind: "spread", name: "均值回归", note: "可用", desc: "在 Hyperliquid 与 Entropy 之间做均值回归价差", available: true },
  { kind: "spread_instant", name: "即时价差", note: "可用", desc: "跨所即时价差套利", available: true },
] as const;

type KindPickerProps = {
  onSelect: (kind: string) => void;
  onCancel: () => void;
};

/** First step of the two-step new-instance form: pick a kind. */
export default function KindPicker({ onSelect, onCancel }: KindPickerProps) {
  return (
    <div className="mb-5 rounded-[10px] border border-ds-line bg-ds-panel p-4">
      <div className="mb-4 text-[13px] font-semibold text-ds-text-1">选择策略类型</div>
      <div className="space-y-2">
        {STRATEGY_TYPES.map((t) => (
          <div
            key={t.kind}
            onClick={
              t.available
                ? () => {
                    onSelect(t.kind);
                  }
                : undefined
            }
            className={`flex items-center gap-3 rounded-[10px] border border-ds-line bg-ds-panel-2/50 px-4 py-3 ${
              t.available ? "cursor-pointer hover:border-ds-accent" : "opacity-60"
            }`}
          >
            <div className="min-w-0 flex-1">
              <div className="text-[13px] font-semibold text-ds-text-1">{t.name}</div>
              <div className="text-xs text-ds-text-2">{t.desc}</div>
            </div>
            <Badge tone={t.available ? "up" : "neutral"}>{t.note}</Badge>
          </div>
        ))}
      </div>
      <div className="mt-4 flex gap-2">
        <Button variant="secondary" onClick={onCancel}>
          取消
        </Button>
      </div>
    </div>
  );
}
