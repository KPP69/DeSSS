import React, { useMemo } from "react";
import { Button, SegmentedControl } from "./ui";
import { fmtClock } from "../lib/format";
import { useConsoleStore, warnCount } from "../store/useConsoleStore";
import type { LogEntry } from "../lib/types";

function levelDot(level: string): string {
  if (level === "error") return "bg-ds-down";
  if (level === "warn") return "bg-ds-warn";
  return "bg-ds-text-3";
}

function Row({ log }: { log: LogEntry }) {
  return (
    <div className="flex items-baseline gap-2 px-3 py-1.5 text-xs leading-snug border-b border-ds-line/50">
      <span className="num text-ds-text-3 shrink-0">{fmtClock(log.ts)}</span>
      <span className="shrink-0 w-11 flex items-center gap-1.5 text-ds-text-2">
        <span className={`inline-block w-1.5 h-1.5 rounded-full ${levelDot(log.level)}`} />
        {log.level === "error" ? "错误" : log.level === "warn" ? "警告" : "信息"}
      </span>
      <span className="shrink-0 text-ds-text-2">{log.source}</span>
      <span className="text-ds-text-1 break-words min-w-0">{log.message}</span>
    </div>
  );
}

/** Mounted only when open so hidden drawer never subscribes to `logs`. */
function ConsoleDrawerBody({ onClose }: { onClose: () => void }) {
  const logs = useConsoleStore((s) => s.logs);
  const filter = useConsoleStore((s) => s.filter);
  const setFilter = useConsoleStore((s) => s.setFilter);
  const clear = useConsoleStore((s) => s.clear);

  const shown = useMemo(
    () => (filter === "warn" ? logs.filter((l) => l.level === "warn" || l.level === "error") : logs),
    [logs, filter],
  );
  const warnings = warnCount(logs);

  return (
    <div
      className="fixed inset-x-0 bottom-0 z-ds-drawer flex flex-col bg-ds-panel border-t border-ds-line shadow-ds-popover"
      style={{ height: 300 }}
    >
      <div className="shrink-0 flex items-center gap-2 px-4 py-2 border-b border-ds-line">
        <span className="text-[13px] font-semibold text-ds-text-1">控制台</span>
        <div className="ml-2">
          <SegmentedControl
            ariaLabel="日志过滤"
            options={[
              { value: "all", label: "全部" },
              { value: "warn", label: warnings > 0 ? `警告 (${warnings})` : "警告" },
            ]}
            value={filter}
            onChange={(v) => setFilter(v as "all" | "warn")}
          />
        </div>
        <div className="flex-1" />
        <Button variant="ghost" size="sm" onClick={clear}>
          清空
        </Button>
        <Button variant="ghost" size="sm" onClick={onClose}>
          关闭
        </Button>
      </div>
      <div className="flex-1 overflow-y-auto">
        {shown.length === 0 ? (
          <div className="px-4 py-4 text-xs text-ds-text-3">
            {filter === "warn" ? "暂无警告日志" : "暂无日志 — 连接账户后这里会显示后台运行日志"}
          </div>
        ) : (
          shown.map((l, i) => <Row key={`${l.ts}-${i}`} log={l} />)
        )}
      </div>
    </div>
  );
}

export default function ConsoleDrawer({
  open,
  onClose,
}: {
  open: boolean;
  onClose: () => void;
}) {
  if (!open) return null;
  return <ConsoleDrawerBody onClose={onClose} />;
}
