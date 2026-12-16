import React, { useMemo, useState } from "react";
import { Badge, Button, Icon, SegmentedControl } from "../ui";
import { fmtNum1, fmtUsd } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import type {
  AutoPoolAnalysis,
  AutoPoolEntry,
  GateCheck,
  PremiumAnalysis,
  RankedCandidate,
  RotationPoolAnalysis,
  TriggerTier,
} from "../../lib/types";
import type { AnalyzeTarget } from "../../store/useStrategyUiStore";

type AnalyzePanelProps = {
  analysis: AnalyzeTarget;
  onBack: () => void;
  onRefresh?: () => void;
  refreshing?: boolean;
};

function AnalyzeHeader({
  title = "24h 标定分析",
  legs,
  subtitle,
  onBack,
  onRefresh,
  refreshing,
}: {
  title?: string;
  legs: string;
  subtitle?: React.ReactNode;
  onBack: () => void;
  onRefresh?: () => void;
  refreshing?: boolean;
}) {
  return (
    <div className="shrink-0 flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-ds-line">
      <div className="flex flex-wrap items-center gap-2.5">
        <div className="text-base font-semibold text-ds-text-1">{title}</div>
        <span className="text-xs px-2 py-0.5 rounded-ds-xs font-medium bg-ds-panel-2 text-ds-text-2 border border-ds-line-strong">
          {legs}
        </span>
        {subtitle}
      </div>
      <div className="flex items-center gap-2">
        {onRefresh && (
          <Button variant="secondary" size="sm" onClick={onRefresh} loading={refreshing}>
            刷新分析
          </Button>
        )}
        <Button variant="secondary" size="sm" onClick={onBack}>
          返回列表
        </Button>
      </div>
    </div>
  );
}

function KpiTile({
  label,
  title,
  children,
}: {
  label: string;
  title?: string;
  children: React.ReactNode;
}) {
  return (
    <div
      className="rounded-ds-md border border-ds-line bg-ds-panel px-3 py-2 min-w-0"
      title={title}
    >
      <div className="text-xs text-ds-text-3">{label}</div>
      <div className="mt-0.5 flex items-baseline gap-1.5 min-w-0">{children}</div>
    </div>
  );
}

function StatusTag({ row }: { row: AutoPoolEntry }) {
  if (row.isWarmup) {
    return (
      <span className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs text-ds-text-3 border border-ds-line">
        预热 {row.minutes}/30m
      </span>
    );
  }
  if (row.isTopHit) {
    return (
      <span className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs font-semibold bg-ds-accent/12 text-ds-accent border border-ds-accent">
        首选命中
      </span>
    );
  }
  if (row.qualified) {
    return (
      <span className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs font-medium bg-ds-panel-2 text-ds-text-1 border border-ds-line-strong">
        合格
      </span>
    );
  }
  if (row.drifting) {
    const drift = fmtNum1(row.driftBps ?? 0);
    return (
      <span
        title={`近 2h 中枢相对 24h 偏离 ${drift} bps`}
        className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs text-ds-text-3"
      >
        漂移 {drift}
      </span>
    );
  }
  const label = !row.upperOk && !row.lowerOk ? "双轨不足" : !row.upperOk ? "上轨不足" : "下轨不足";
  return (
    <span className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs text-ds-text-3">
      {label}
    </span>
  );
}

function TierMatrix({
  tiers,
  minUpper,
  minLower,
}: {
  tiers: TriggerTier[];
  minUpper?: number;
  minLower?: number;
}) {
  const maxVal = Math.max(
    1,
    ...tiers.map((t) => Math.max(t.sellPerDay ?? 0, t.buyPerDay ?? 0)),
  );
  return (
    <div className="grid grid-cols-4 sm:grid-cols-6 lg:grid-cols-11 gap-1.5">
      {tiers.map((t, idx) => {
        const s = Math.round(t.sellPerDay ?? 0);
        const b = Math.round(t.buyPerDay ?? 0);
        const isGate =
          (minUpper != null && Math.abs(t.bandwidth - minUpper) < 1e-6) ||
          (minLower != null && Math.abs(t.bandwidth - minLower) < 1e-6);
        const sPct = Math.min(100, (s / maxVal) * 100);
        const bPct = Math.min(100, (b / maxVal) * 100);
        const bw = fmtNum1(t.bandwidth);
        return (
          <div
            key={t.bandwidth}
            title={`带宽 ${bw} bps · 卖 ${s} / 买 ${b} 分/天`}
            className={`rounded-ds-xs px-1.5 py-1.5 text-center min-w-0 ${
              isGate
                ? "ring-1 ring-inset ring-ds-accent bg-ds-accent/12"
                : "bg-ds-panel-2/70"
            }`}
          >
            <div
              className={`num text-xs font-semibold ${
                isGate ? "text-ds-accent" : "text-ds-text-2"
              }`}
            >
              {bw}
            </div>
            <div className="num text-xs mt-1 font-medium text-ds-down">
              {idx === 0 ? <span className="text-xs mr-0.5">卖</span> : null}
              {s}
            </div>
            <div className="num text-xs font-medium text-ds-up">
              {idx === 0 ? <span className="text-xs mr-0.5">买</span> : null}
              {b}
            </div>
            <div className="mt-1.5 space-y-0.5">
              <div className="h-1 rounded-full overflow-hidden bg-ds-bg-2">
                <div className="h-full bg-ds-down" style={{ width: `${sPct}%` }} />
              </div>
              <div className="h-1 rounded-full overflow-hidden bg-ds-bg-2">
                <div className="h-full bg-ds-up" style={{ width: `${bPct}%` }} />
              </div>
            </div>
          </div>
        );
      })}
    </div>
  );
}

function AutoPoolView({
  legs,
  pool,
  onBack,
  onRefresh,
  refreshing,
}: {
  legs: string;
  pool: AutoPoolAnalysis;
  onBack: () => void;
  onRefresh?: () => void;
  refreshing?: boolean;
}) {
  const [expandedSymbol, setExpandedSymbol] = useState<string | null>(null);
  const topHit = useMemo(() => pool.entries.find((e) => e.isTopHit) ?? null, [pool.entries]);
  const highestReady = useMemo(() => pool.entries.find((e) => !e.isWarmup) ?? null, [pool.entries]);

  return (
    <div className="h-full flex flex-col min-h-0 gap-2.5">
      <AnalyzeHeader
        legs={legs}
        onBack={onBack}
        onRefresh={onRefresh}
        refreshing={refreshing}
        subtitle={
          <span className="text-xs num text-ds-text-3">
            参数门槛：上轨 ≥ {fmtNum1(pool.minUpperBps)} / 下轨 ≥ {fmtNum1(pool.minLowerBps)} bps · 费率{" "}
            {fmtNum1(pool.feesBps)} bps
          </span>
        }
      />

      <div className="shrink-0 grid grid-cols-2 lg:grid-cols-4 gap-2.5">
        <KpiTile label="录制池状态">
          <span className="num text-base font-semibold text-ds-text-1 shrink-0">{pool.readyCount}</span>
          <span className="text-xs text-ds-text-3 truncate">
            已录 / 共 {pool.totalPool}（{pool.warmupCount} 预热）
          </span>
        </KpiTile>

        <KpiTile label="当前合格标的">
          <span className="num text-base font-semibold text-ds-text-1 shrink-0">{pool.qualifiedCount}</span>
          <span className="text-xs num text-ds-text-3 truncate">
            {pool.qualifiedCount > 0
              ? `上轨 ≥ ${fmtNum1(pool.minUpperBps)} · 下轨 ≥ ${fmtNum1(pool.minLowerBps)}`
              : highestReady && highestReady.upperBps != null && highestReady.lowerBps != null
                ? `榜首 #1：${fmtNum1(highestReady.upperBps)} / ${fmtNum1(highestReady.lowerBps)} bps`
                : "等待录满 30 分钟"}
          </span>
        </KpiTile>

        <KpiTile
          label="首选自动回填标的"
          title={
            topHit && topHit.midlineBps != null && topHit.upperBps != null && topHit.lowerBps != null
              ? `回填：中线 ${fmtNum1(topHit.midlineBps, true)} / 上轨 ${fmtNum1(topHit.upperBps)} / 下轨 ${fmtNum1(topHit.lowerBps)} bps`
              : "可继续录制或在策略参数中调整门槛"
          }
        >
          {topHit && topHit.midlineBps != null && topHit.upperBps != null && topHit.lowerBps != null ? (
            <>
              <span className="text-base font-semibold text-ds-accent shrink-0">
                #{topHit.rank} {topHit.symbol}
              </span>
              <span className="text-xs num text-ds-text-3 truncate">
                {fmtNum1(topHit.midlineBps, true)} / {fmtNum1(topHit.upperBps)} / {fmtNum1(topHit.lowerBps)}
              </span>
            </>
          ) : (
            <span className="text-base font-semibold text-ds-text-2 truncate">暂无命中标的</span>
          )}
        </KpiTile>

        <KpiTile
          label="排序与匹配规则"
          title="池内百分位：先全池排序，再按参数门槛从上往下匹配"
        >
          <span className="text-base font-semibold text-ds-text-1 truncate">空间 50% + 频次 50%</span>
        </KpiTile>
      </div>

      <div className="flex-1 min-h-0 flex flex-col rounded-ds-md border border-ds-line bg-ds-panel overflow-hidden">
        <div className="flex-1 min-h-0 overflow-auto">
          <table className="w-full text-left border-collapse text-xs">
            <thead className="sticky top-0 z-ds-sticky bg-ds-panel-2">
              <tr className="text-ds-text-3 border-b border-ds-line">
                <th className="py-2.5 px-3 font-medium w-12">排名</th>
                <th className="py-2.5 px-3 font-medium">标的</th>
                <th className="py-2.5 px-3 font-medium">已录</th>
                <th className="py-2.5 px-3 font-medium">中线</th>
                <th className="py-2.5 px-3 font-medium">上轨 (p90)</th>
                <th className="py-2.5 px-3 font-medium">下轨 (p90)</th>
                <th className="py-2.5 px-3 font-medium">来回空间</th>
                <th className="py-2.5 px-3 font-medium">日触发 (卖/买)</th>
                <th className="py-2.5 px-3 font-medium w-32">综合分</th>
                <th className="py-2.5 px-3 font-medium">状态</th>
              </tr>
            </thead>
            <tbody>
              {pool.entries.length === 0 ? (
                <tr>
                  <td colSpan={10} className="py-10 text-center text-xs text-ds-text-3">
                    暂无录制标的
                  </td>
                </tr>
              ) : (
                pool.entries.map((r) => {
                  if (r.isWarmup) {
                    return (
                      <tr key={r.pairKey} className="border-t border-ds-line">
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 font-medium text-ds-text-2">{r.symbol}</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">{r.minutes}/30m</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 text-ds-text-3">等待录满 30m</td>
                        <td className="py-2.5 px-3">
                          <StatusTag row={r} />
                        </td>
                      </tr>
                    );
                  }

                  const expanded = expandedSymbol === r.symbol;
                  const primaryCls = r.qualified ? "text-ds-text-1" : "text-ds-text-2";
                  const barCls = r.isTopHit
                    ? "bg-ds-accent"
                    : r.qualified
                      ? "bg-ds-text-2"
                      : "bg-ds-line-strong";
                  const minTrip = Math.min(
                    (r.upperBps ?? 0) + 0.5 * (r.lowerBps ?? 0),
                    (r.lowerBps ?? 0) + 0.5 * (r.upperBps ?? 0),
                  );
                  return (
                    <React.Fragment key={r.pairKey}>
                      <tr
                        onClick={() => setExpandedSymbol(expanded ? null : r.symbol)}
                        className={`border-t border-ds-line cursor-pointer transition-colors hover:bg-ds-hover ${
                          expanded ? "bg-ds-hover" : ""
                        } ${r.isTopHit ? "shadow-[inset_2px_0_0_rgb(var(--ds-accent))]" : ""}`}
                      >
                        <td className={`py-2.5 px-3 num font-medium ${r.isTopHit ? "text-ds-accent" : "text-ds-text-3"}`}>
                          #{r.rank}
                        </td>
                        <td className={`py-2.5 px-3 font-semibold ${primaryCls}`}>
                          <span className="inline-flex items-center gap-1.5">
                            <span>{r.symbol}</span>
                            <Icon
                              name={expanded ? "chevron-down" : "chevron-right"}
                              size={12}
                              className="text-ds-text-3"
                            />
                          </span>
                        </td>
                        <td className="py-2.5 px-3 num text-ds-text-3">{r.minutes}m</td>
                        <td className="py-2.5 px-3 num text-ds-text-2">{fmtNum1(r.midlineBps, true)}</td>
                        <td className={`py-2.5 px-3 num font-medium ${r.upperOk ? "text-ds-text-1" : "text-ds-text-3"}`}>
                          {fmtNum1(r.upperBps)}
                        </td>
                        <td className={`py-2.5 px-3 num font-medium ${r.lowerOk ? "text-ds-text-1" : "text-ds-text-3"}`}>
                          {fmtNum1(r.lowerBps)}
                        </td>
                        <td className={`py-2.5 px-3 num font-semibold ${primaryCls}`}>{fmtNum1(r.rtRoomBps)}</td>
                        <td className="py-2.5 px-3 num">
                          <span className="text-ds-down">{Math.round(r.sellMinPerDay)}</span>
                          <span className="text-ds-text-3"> / </span>
                          <span className="text-ds-up">{Math.round(r.buyMinPerDay)}</span>
                        </td>
                        <td className="py-2.5 px-3">
                          <div className="flex items-center gap-2">
                            <div className="flex-1 h-1.5 rounded-full overflow-hidden bg-ds-bg-2">
                              <div
                                className={`h-full rounded-full ${barCls}`}
                                style={{ width: `${Math.min(100, Math.max(0, r.totalScore))}%` }}
                              />
                            </div>
                            <span className={`num w-8 font-medium ${primaryCls}`}>
                              {fmtNum1(r.totalScore)}
                            </span>
                          </div>
                        </td>
                        <td className="py-2.5 px-3">
                          <StatusTag row={r} />
                        </td>
                      </tr>
                      {expanded && (
                        <tr>
                          <td colSpan={10} className="p-0">
                            <div className="px-3.5 py-2.5 space-y-2 bg-ds-bg-2 border-t border-ds-line">
                              <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                                <div className="flex flex-wrap items-center gap-x-3.5 gap-y-1 text-ds-text-3">
                                  <span>各档日触发（分/天）</span>
                                  <span className="inline-flex items-center gap-1 text-ds-text-2">
                                    <span className="w-2 h-2 rounded-full bg-ds-down inline-block" />
                                    卖 A（上轨）
                                  </span>
                                  <span className="inline-flex items-center gap-1 text-ds-text-2">
                                    <span className="w-2 h-2 rounded-full bg-ds-up inline-block" />
                                    买 A（下轨）
                                  </span>
                                  <span className="text-ds-accent">青框 = 门槛档</span>
                                </div>
                                <div className="num flex flex-wrap items-center gap-x-3 gap-y-1 text-ds-text-3">
                                  <span>
                                    空间分 <strong className="text-ds-text-1">{fmtNum1(r.spaceScore)}</strong>
                                  </span>
                                  <span>
                                    频次分 <strong className="text-ds-text-1">{fmtNum1(r.freqScore)}</strong>
                                  </span>
                                  <span>
                                    采样 <strong className="text-ds-text-2">{r.samples.toLocaleString()}s</strong>
                                  </span>
                                  <span>
                                    单趟保底净赚{" "}
                                    <strong className="text-ds-text-1">≥ {fmtNum1(minTrip)} bps（50%平仓）</strong>
                                  </span>
                                </div>
                              </div>
                              <TierMatrix
                                tiers={r.tiers}
                                minUpper={pool.minUpperBps}
                                minLower={pool.minLowerBps}
                              />
                            </div>
                          </td>
                        </tr>
                      )}
                    </React.Fragment>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>

      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-ds-text-3">
        <span>点击任意已录行展开 1.0 ~ 20.0 bps 双向日触发档位矩阵（卖红买绿）。</span>
        <span>上/下轨门槛读取自策略参数配置</span>
      </div>
    </div>
  );
}

function ManualSingleView({
  legs,
  result,
  onBack,
  onRefresh,
  refreshing,
}: {
  legs: string;
  result: PremiumAnalysis;
  onBack: () => void;
  onRefresh?: () => void;
  refreshing?: boolean;
}) {
  const minTrip = Math.min(result.upper + 0.5 * result.lower, result.lower + 0.5 * result.upper);
  return (
    <div className="max-h-full overflow-y-auto space-y-3">
      <AnalyzeHeader legs={legs} onBack={onBack} onRefresh={onRefresh} refreshing={refreshing} />

      <div className="grid grid-cols-2 gap-2.5 lg:grid-cols-4 text-[13px]">
        <KpiTile label="24h 建议中线">
          <span className="num text-base font-semibold text-ds-text-1">
            {fmtNum1(result.midline, true)} bps
          </span>
        </KpiTile>
        <KpiTile label="建议上轨 (p90 · 卖 A)">
          <span className="num text-base font-semibold text-ds-text-1">
            {fmtNum1(result.upper)} bps
          </span>
        </KpiTile>
        <KpiTile label="建议下轨 (p90 · 买 A)">
          <span className="num text-base font-semibold text-ds-text-1">
            {fmtNum1(result.lower)} bps
          </span>
        </KpiTile>
        <KpiTile label="样本规模">
          <span className="num text-base font-semibold text-ds-text-1">{result.minutes} 分</span>
          <span className="num text-xs text-ds-text-3">({result.samples.toLocaleString()}s)</span>
        </KpiTile>
      </div>

      <div className="rounded-ds-md border border-ds-line bg-ds-panel p-3.5 space-y-2.5">
        <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
          <div className="flex items-center gap-3">
            <span className="font-semibold text-ds-text-1">1.0 ~ 20.0 bps 每日触发（分/天）</span>
            <span className="inline-flex items-center gap-1 text-xs text-ds-text-2">
              <span className="w-2 h-2 rounded-full bg-ds-down inline-block" />
              卖 A
            </span>
            <span className="inline-flex items-center gap-1 text-xs text-ds-text-2">
              <span className="w-2 h-2 rounded-full bg-ds-up inline-block" />
              买 A
            </span>
          </div>
          <div className="text-xs text-ds-text-3">
            单趟保底净赚：
            <span className="num font-semibold text-ds-text-1">≥ {fmtNum1(minTrip)} bps（50%平仓）</span>
          </div>
        </div>
        <TierMatrix tiers={result.triggerPerDay} />
      </div>

      {result.warnings.length > 0 && (
        <div className="rounded-ds-md border border-ds-line-strong bg-ds-panel px-3 py-2 text-xs text-ds-text-2">
          {result.warnings.join("；")}
        </div>
      )}

      <div className="pt-2 border-t border-ds-line flex items-center justify-between gap-3">
        <span className="text-xs text-ds-text-3">
          价差均值回归按近 24h 录制数据自动标定中线与上下轨，无需手动填入。
        </span>
        <Button variant="secondary" size="sm" onClick={onBack}>
          返回列表
        </Button>
      </div>
    </div>
  );
}


function rotationDirectionLabel(dir: RankedCandidate["direction"]): string {
  if (dir === "long_a_short_b") return "多A空B";
  if (dir === "short_a_long_b") return "空A多B";
  return "—";
}

function rotationTierBadge(tier: RankedCandidate["tier"]) {
  if (tier === "tradable") {
    return (
      <Badge variant="tag" tone="up">
        可交易
      </Badge>
    );
  }
  if (tier === "watchlist") {
    return (
      <Badge variant="tag" tone="warn">
        观察中
      </Badge>
    );
  }
  return (
    <Badge variant="tag" tone="neutral">
      已过滤
    </Badge>
  );
}

function GateCheckRow({ gate }: { gate: GateCheck }) {
  const icon =
    gate.status === "pass" ? (
      <Icon name="check" size={14} className="text-ds-up" />
    ) : gate.status === "warn" ? (
      <Icon name="alert-circle" size={14} className="text-ds-warn" />
    ) : (
      <Icon name="close" size={14} className="text-ds-down" />
    );
  const statusLabel =
    gate.status === "pass" ? "通过" : gate.status === "warn" ? "提醒" : "未通过";
  const statusTone =
    gate.status === "pass"
      ? "text-ds-up"
      : gate.status === "warn"
        ? "text-ds-warn"
        : "text-ds-down";

  return (
    <div className="rounded-ds-sm border border-ds-line/80 bg-ds-panel px-2.5 py-2 flex items-start gap-2 min-w-0">
      <span className="mt-0.5">{icon}</span>
      <div className="min-w-0 flex-1">
        <div className="flex items-center justify-between gap-2">
          <span className="text-xs font-medium text-ds-text-1 truncate">{gate.label}</span>
          <span className={`text-[11px] font-medium shrink-0 ${statusTone}`}>{statusLabel}</span>
        </div>
        <div className="text-xs text-ds-text-2 mt-0.5 leading-snug break-words">{gate.detail}</div>
      </div>
    </div>
  );
}

function RotationPoolView({
  legs,
  pool,
  onBack,
  onRefresh,
  refreshing,
}: {
  legs: string;
  pool: RotationPoolAnalysis;
  onBack: () => void;
  onRefresh?: () => void;
  refreshing?: boolean;
}) {
  const [tierFilter, setTierFilter] = useState<"all" | "tradable" | "watchlist" | "filtered">("all");
  const [expandedSymbol, setExpandedSymbol] = useState<string | null>(null);

  const filtered = useMemo(() => {
    if (tierFilter === "all") return pool.candidates;
    return pool.candidates.filter((c) => c.tier === tierFilter);
  }, [pool.candidates, tierFilter]);

  const topTradable = useMemo(
    () => pool.candidates.find((c) => c.tier === "tradable") ?? null,
    [pool.candidates],
  );

  return (
    <div className="h-full flex flex-col min-h-0 gap-2.5">
      <AnalyzeHeader
        title="费率轮换全池排行"
        legs={legs}
        onBack={onBack}
        onRefresh={onRefresh}
        refreshing={refreshing}
        subtitle={
          pool.activeSymbol ? (
            <span className="text-xs text-ds-text-2">
              当前锁定：<span className="num font-semibold text-ds-accent">{displaySymbol(pool.activeSymbol)}</span>
            </span>
          ) : (
            <span className="text-xs text-ds-text-3">空仓择优待命</span>
          )
        }
      />

      {pool.periodAnomaly && (
        <div className="shrink-0 flex items-center gap-2 rounded-ds-sm border border-ds-warn/50 bg-ds-panel-2 px-3 py-2 text-xs text-ds-warn">
          <Icon name="alert-circle" size={16} />
          <span>检测到双边费率周期异常，已暂停自动开仓</span>
        </div>
      )}

      <div className="shrink-0 grid grid-cols-2 lg:grid-cols-4 gap-2.5">
        <KpiTile label="共同标的总数">
          <span className="num text-base font-semibold text-ds-text-1">{pool.totalCommon}</span>
          <span className="text-xs text-ds-text-3 truncate">两所实时扫描</span>
        </KpiTile>

        <KpiTile label="可交易 / 观察中 / 已过滤">
          <span className="num text-base font-semibold text-ds-up">{pool.tradableCount}</span>
          <span className="num text-xs text-ds-text-3">
            / <span className="text-ds-warn font-medium">{pool.watchlistCount}</span> /{" "}
            <span>{pool.filteredCount}</span>
          </span>
        </KpiTile>

        <KpiTile label="当前锁定标的">
          {pool.activeSymbol ? (
            <span className="num text-base font-semibold text-ds-accent truncate">
              {displaySymbol(pool.activeSymbol)}
            </span>
          ) : (
            <span className="text-base font-semibold text-ds-text-2 truncate">空仓待命</span>
          )}
        </KpiTile>

        <KpiTile label="当前榜首可交易">
          {topTradable ? (
            <>
              <span className="num text-base font-semibold text-ds-text-1 shrink-0">
                {topTradable.baseSymbol}
              </span>
              <span className="num text-xs text-ds-up truncate">
                {fmtNum1(topTradable.netFundingAprPct, true)}% 年化
              </span>
            </>
          ) : (
            <span className="text-base font-semibold text-ds-text-2 truncate">暂无达标标的</span>
          )}
        </KpiTile>
      </div>

      <div className="shrink-0 flex flex-wrap items-center justify-between gap-2">
        <SegmentedControl
          ariaLabel="按档位筛选"
          value={tierFilter}
          onChange={(v) => setTierFilter(v as "all" | "tradable" | "watchlist" | "filtered")}
          options={[
            { value: "all", label: `全部 (${pool.candidates.length})` },
            { value: "tradable", label: `可交易 (${pool.tradableCount})` },
            { value: "watchlist", label: `观察中 (${pool.watchlistCount})` },
            { value: "filtered", label: `已过滤 (${pool.filteredCount})` },
          ]}
        />
        <span className="text-xs text-ds-text-3">
          点击任意行展开 6 项门禁明细与 24 小时实盘回测
        </span>
      </div>

      <div className="flex-1 min-h-0 flex flex-col rounded-ds-md border border-ds-line bg-ds-panel overflow-hidden">
        <div className="flex-1 min-h-0 overflow-auto">
          <table className="w-full text-left border-collapse text-xs">
            <thead className="sticky top-0 z-ds-sticky bg-ds-panel-2">
              <tr className="text-ds-text-3 border-b border-ds-line">
                <th className="py-2.5 px-3 font-medium">标的</th>
                <th className="py-2.5 px-3 font-medium">对冲方向</th>
                <th className="py-2.5 px-3 font-medium">净年化费率</th>
                <th className="py-2.5 px-3 font-medium">往返损耗</th>
                <th className="py-2.5 px-3 font-medium">24h 净预期</th>
                <th className="py-2.5 px-3 font-medium">最小强平距离</th>
                <th className="py-2.5 px-3 font-medium">建议仓位</th>
                <th className="py-2.5 px-3 font-medium w-28">综合评分</th>
                <th className="py-2.5 px-3 font-medium">24h 回测净收益</th>
                <th className="py-2.5 px-3 font-medium">档位</th>
              </tr>
            </thead>
            <tbody>
              {filtered.length === 0 ? (
                <tr>
                  <td colSpan={10} className="py-10 text-center text-xs text-ds-text-3">
                    当前档位下暂无候选标的
                  </td>
                </tr>
              ) : (
                filtered.map((c, idx) => {
                  const expanded = expandedSymbol === c.baseSymbol;
                  const isLocked =
                    pool.activeSymbol != null &&
                    displaySymbol(pool.activeSymbol) === c.baseSymbol;
                  const bt = c.backtest24h;
                  const scorePct = Math.min(100, Math.max(0, c.score));
                  const barCls =
                    c.tier === "tradable"
                      ? idx === 0
                        ? "bg-ds-accent"
                        : "bg-ds-up"
                      : c.tier === "watchlist"
                        ? "bg-ds-warn"
                        : "bg-ds-line-strong";
                  return (
                    <React.Fragment key={c.baseSymbol}>
                      <tr
                        onClick={() => setExpandedSymbol(expanded ? null : c.baseSymbol)}
                        className={`border-t border-ds-line cursor-pointer transition-colors hover:bg-ds-hover ${
                          expanded ? "bg-ds-hover" : ""
                        } ${isLocked ? "shadow-[inset_2px_0_0_rgb(var(--ds-accent))]" : ""}`}
                      >
                        <td className="py-2.5 px-3 font-semibold text-ds-text-1 whitespace-nowrap">
                          <span className="inline-flex items-center gap-1.5">
                            <span className="num">{c.baseSymbol}</span>
                            {isLocked && (
                              <Badge variant="tag" tone="info">
                                锁定
                              </Badge>
                            )}
                            <Icon
                              name={expanded ? "chevron-down" : "chevron-right"}
                              size={12}
                              className="text-ds-text-3"
                            />
                          </span>
                        </td>
                        <td className="py-2.5 px-3 text-ds-text-2 whitespace-nowrap">
                          {rotationDirectionLabel(c.direction)}
                        </td>
                        <td
                          className={`py-2.5 px-3 num font-medium whitespace-nowrap ${
                            c.netFundingAprPct > 0 ? "text-ds-up" : "text-ds-text-2"
                          }`}
                        >
                          {fmtNum1(c.netFundingAprPct, true)}%
                        </td>
                        <td className="py-2.5 px-3 num text-ds-text-2 whitespace-nowrap">
                          {c.roundTripCostBps != null ? `${fmtNum1(c.roundTripCostBps)} bps` : "—"}
                        </td>
                        <td
                          className={`py-2.5 px-3 num font-medium whitespace-nowrap ${
                            c.net24hEdgeBps > 0
                              ? "text-ds-up"
                              : c.net24hEdgeBps < 0
                                ? "text-ds-down"
                                : "text-ds-text-2"
                          }`}
                        >
                          {fmtNum1(c.net24hEdgeBps, true)} bps
                        </td>
                        <td className="py-2.5 px-3 num text-ds-text-2 whitespace-nowrap">
                          {c.minLiqDistancePct != null ? `${fmtNum1(c.minLiqDistancePct)}%` : "—"}
                        </td>
                        <td className="py-2.5 px-3 num text-ds-text-2 whitespace-nowrap">
                          {c.sizedNotionalUsd != null ? fmtUsd(c.sizedNotionalUsd) : "—"}
                        </td>
                        <td className="py-2.5 px-3">
                          <div className="flex items-center gap-2">
                            <div className="flex-1 h-1.5 rounded-full overflow-hidden bg-ds-bg-2">
                              <div
                                className={`h-full rounded-full ${barCls}`}
                                style={{ width: `${scorePct}%` }}
                              />
                            </div>
                            <span className="num w-8 font-medium text-ds-text-1">
                              {fmtNum1(c.score)}
                            </span>
                          </div>
                        </td>
                        <td className="py-2.5 px-3 num whitespace-nowrap">
                          {bt && bt.eligible ? (
                            <span
                              className={`font-medium ${
                                bt.netPnlBps > 0
                                  ? "text-ds-up"
                                  : bt.netPnlBps < 0
                                    ? "text-ds-down"
                                    : "text-ds-text-2"
                              }`}
                            >
                              {fmtNum1(bt.netPnlBps, true)} bps
                            </span>
                          ) : (
                            <span className="text-ds-text-3">不足 30m</span>
                          )}
                        </td>
                        <td className="py-2.5 px-3 whitespace-nowrap">
                          {rotationTierBadge(c.tier)}
                        </td>
                      </tr>
                      {expanded && (
                        <tr>
                          <td colSpan={10} className="p-0">
                            <div className="px-4 py-3 space-y-3 bg-ds-bg-2 border-t border-ds-line">
                              {/* 6 gate checks */}
                              <div>
                                <div className="text-xs font-semibold text-ds-text-1 mb-2">
                                  6 项开仓门禁检查
                                </div>
                                <div className="grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 gap-2">
                                  {c.gates.map((g) => (
                                    <GateCheckRow key={g.key} gate={g} />
                                  ))}
                                </div>
                              </div>

                              {/* 24h backtest summary */}
                              <div className="rounded-ds-sm border border-ds-line bg-ds-panel px-3 py-2.5">
                                <div className="flex flex-wrap items-center justify-between gap-2 mb-2">
                                  <span className="text-xs font-semibold text-ds-text-1">
                                    24 小时实盘回测明细
                                  </span>
                                  <span className="text-xs text-ds-text-3">
                                    {bt ? bt.note : "历史采样不足 30 分钟，暂未生成回测结果"}
                                  </span>
                                </div>
                                {bt && bt.eligible ? (
                                  <div className="grid grid-cols-2 sm:grid-cols-4 lg:grid-cols-7 gap-2 text-xs">
                                    <div>
                                      <div className="text-ds-text-3">有效时长</div>
                                      <div className="num font-medium text-ds-text-1 mt-0.5">
                                        {bt.durationMinutes} 分钟
                                      </div>
                                    </div>
                                    <div>
                                      <div className="text-ds-text-3">交易次数</div>
                                      <div className="num font-medium text-ds-text-1 mt-0.5">
                                        {bt.trades} 次
                                      </div>
                                    </div>
                                    <div>
                                      <div className="text-ds-text-3">费率收益</div>
                                      <div className="num font-medium text-ds-up mt-0.5">
                                        {fmtNum1(bt.fundingPnlBps, true)} bps
                                      </div>
                                    </div>
                                    <div>
                                      <div className="text-ds-text-3">价差收益</div>
                                      <div
                                        className={`num font-medium mt-0.5 ${
                                          bt.spreadPnlBps >= 0 ? "text-ds-up" : "text-ds-down"
                                        }`}
                                      >
                                        {fmtNum1(bt.spreadPnlBps, true)} bps
                                      </div>
                                    </div>
                                    <div>
                                      <div className="text-ds-text-3">手续费</div>
                                      <div className="num font-medium text-ds-text-2 mt-0.5">
                                        {fmtNum1(bt.feeBps)} bps
                                      </div>
                                    </div>
                                    <div>
                                      <div className="text-ds-text-3">净收益</div>
                                      <div
                                        className={`num font-semibold mt-0.5 ${
                                          bt.netPnlBps > 0
                                            ? "text-ds-up"
                                            : bt.netPnlBps < 0
                                              ? "text-ds-down"
                                              : "text-ds-text-1"
                                        }`}
                                      >
                                        {fmtNum1(bt.netPnlBps, true)} bps
                                      </div>
                                    </div>
                                    <div>
                                      <div className="text-ds-text-3">最大回撤</div>
                                      <div className="num font-medium text-ds-down mt-0.5">
                                        {fmtNum1(bt.maxDrawdownBps)} bps
                                      </div>
                                    </div>
                                  </div>
                                ) : (
                                  <div className="text-xs text-ds-text-3">
                                    已记录 {bt?.durationMinutes ?? c.historyMinutes} 分钟（需满 30 分钟后才展示 24 小时回测收益与回撤；记录不足 30 分钟不影响达标标的实时开仓）。
                                  </div>
                                )}
                              </div>
                            </div>
                          </td>
                        </tr>
                      )}
                    </React.Fragment>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}

/** In-page analysis view (Auto spread pool, Manual spread calibration, Rotation ranked pool). */
export default function AnalyzePanel({ analysis, onBack, onRefresh, refreshing }: AnalyzePanelProps) {
  if (analysis.mode === "rotation") {
    return (
      <RotationPoolView
        legs={analysis.legs}
        pool={analysis.pool}
        onBack={onBack}
        onRefresh={onRefresh}
        refreshing={refreshing}
      />
    );
  }
  if (analysis.mode === "auto") {
    return (
      <AutoPoolView
        legs={analysis.legs}
        pool={analysis.pool}
        onBack={onBack}
        onRefresh={onRefresh}
        refreshing={refreshing}
      />
    );
  }
  return (
    <ManualSingleView
      legs={analysis.legs}
      result={analysis.result}
      onBack={onBack}
      onRefresh={onRefresh}
      refreshing={refreshing}
    />
  );
}
