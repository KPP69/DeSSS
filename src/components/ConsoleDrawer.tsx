import React, { useEffect, useMemo, useRef, useState } from "react";
import { Button, Icon, SegmentedControl } from "./ui";
import { fmtClock } from "../lib/format";
import { useConsoleStore, warnCount } from "../store/useConsoleStore";
import type { LogEntry } from "../lib/types";

const HEIGHT_KEY = "desss:console-height";
const DEFAULT_HEIGHT = 260;
const MIN_HEIGHT = 160;
const MAX_HEIGHT = 520;

function levelDot(level: string): string {
  if (level === "error") return "bg-ds-down";
  if (level === "warn") return "bg-ds-warn";
  return "bg-ds-text-3";
}

function formatLine(log: LogEntry): string {
  const tag = log.level === "error" ? "错误" : log.level === "warn" ? "警告" : "信息";
  return `${fmtClock(log.ts)} [${tag}] ${log.source}: ${log.message}`;
}

function Row({ log }: { log: LogEntry }) {
  const [copied, setCopied] = useState(false);

  const copyRow = async () => {
    try {
      await navigator.clipboard.writeText(formatLine(log));
      setCopied(true);
      setTimeout(() => setCopied(false), 1200);
    } catch {
      // ignore clipboard errors
    }
  };

  return (
    <div className="group flex items-baseline gap-2 px-3 py-1.5 text-xs leading-snug border-b border-ds-line/50 hover:bg-ds-hover/60">
      <span className="num text-[11px] text-ds-text-3 shrink-0">{fmtClock(log.ts)}</span>
      <span className="shrink-0 w-11 flex items-center gap-1.5 text-ds-text-2">
        <span className={`inline-block w-1.5 h-1.5 rounded-full ${levelDot(log.level)}`} />
        {log.level === "error" ? "错误" : log.level === "warn" ? "警告" : "信息"}
      </span>
      <span className="shrink-0 text-ds-text-2">{log.source}</span>
      <span className="text-ds-text-1 break-words min-w-0 flex-1">{log.message}</span>
      <button
        type="button"
        onClick={() => void copyRow()}
        title="复制此行"
        className="opacity-0 group-hover:opacity-100 focus:opacity-100 shrink-0 px-1.5 py-0.5 rounded-ds-xs text-[11px] text-ds-text-3 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-opacity ds-focus-ring"
      >
        {copied ? "已复制" : "复制"}
      </button>
    </div>
  );
}

/** Mounted only when open so hidden drawer never subscribes to `logs`. */
function ConsoleDrawerBody({ onClose }: { onClose: () => void }) {
  const logs = useConsoleStore((s) => s.logs);
  const filter = useConsoleStore((s) => s.filter);
  const setFilter = useConsoleStore((s) => s.setFilter);
  const clear = useConsoleStore((s) => s.clear);

  const [keyword, setKeyword] = useState("");
  const [copiedAll, setCopiedAll] = useState(false);
  const [height, setHeight] = useState<number>(() => {
    try {
      const saved = Number(localStorage.getItem(HEIGHT_KEY));
      if (Number.isFinite(saved) && saved >= MIN_HEIGHT && saved <= MAX_HEIGHT) return saved;
    } catch {
      // ignore
    }
    return DEFAULT_HEIGHT;
  });

  const dragRef = useRef<{ startY: number; startH: number } | null>(null);
  const dragCleanupRef = useRef<(() => void) | null>(null);

  useEffect(() => () => {
    dragCleanupRef.current?.();
  }, []);

  const onDragStart = (e: React.MouseEvent<HTMLDivElement>) => {
    e.preventDefault();
    dragCleanupRef.current?.();
    dragRef.current = { startY: e.clientY, startH: height };
    let latestH = height;

    const onMove = (ev: MouseEvent) => {
      if (!dragRef.current) return;
      const delta = dragRef.current.startY - ev.clientY;
      latestH = Math.min(MAX_HEIGHT, Math.max(MIN_HEIGHT, dragRef.current.startH + delta));
      setHeight(latestH);
    };
    const cleanup = () => {
      dragRef.current = null;
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
      dragCleanupRef.current = null;
    };
    const onUp = () => {
      cleanup();
      try {
        localStorage.setItem(HEIGHT_KEY, String(latestH));
      } catch {
        // ignore
      }
    };
    dragCleanupRef.current = cleanup;
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
  };

  const shown = useMemo(() => {
    const base =
      filter === "warn" ? logs.filter((l) => l.level === "warn" || l.level === "error") : logs;
    const q = keyword.trim().toLowerCase();
    if (!q) return base;
    return base.filter(
      (l) => l.message.toLowerCase().includes(q) || l.source.toLowerCase().includes(q),
    );
  }, [logs, filter, keyword]);

  const warnings = warnCount(logs);

  const copyAll = async () => {
    if (shown.length === 0) return;
    try {
      await navigator.clipboard.writeText(shown.map(formatLine).join("\n"));
      setCopiedAll(true);
      setTimeout(() => setCopiedAll(false), 1200);
    } catch {
      // ignore
    }
  };

  return (
    <div
      className="shrink-0 flex flex-col bg-ds-panel border-t border-ds-line"
      style={{ height }}
    >
      <div
        role="separator"
        aria-orientation="horizontal"
        title="上下拖拽调整控制台高度"
        onMouseDown={onDragStart}
        className="h-1.5 shrink-0 cursor-ns-resize bg-transparent hover:bg-ds-accent/30 transition-colors"
      />
      <div className="shrink-0 flex flex-wrap items-center gap-2 px-4 py-1.5 border-b border-ds-line">
        <span className="text-[13px] font-semibold text-ds-text-1">控制台</span>
        <div className="ml-1">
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
        <input
          type="text"
          value={keyword}
          onChange={(e) => setKeyword(e.target.value)}
          placeholder="筛选关键词..."
          className="h-7 w-40 rounded-ds-sm border border-ds-control-line bg-ds-panel-2 px-2.5 text-xs text-ds-text-1 placeholder:text-ds-text-3 outline-none focus:border-ds-accent ds-focus-ring"
        />
        <div className="flex-1" />
        <Button variant="ghost" size="sm" onClick={() => void copyAll()} disabled={shown.length === 0}>
          <span className="inline-flex items-center gap-1">
            <Icon name="copy" size={12} />
            <span>{copiedAll ? "已复制" : "复制"}</span>
          </span>
        </Button>
        <Button variant="ghost" size="sm" onClick={clear}>
          清空
        </Button>
        <Button variant="ghost" size="sm" onClick={onClose}>
          收起
        </Button>
      </div>
      <div className="flex-1 overflow-y-auto bg-ds-bg-2/40">
        {shown.length === 0 ? (
          <div className="px-4 py-4 text-xs text-ds-text-3">
            {keyword.trim()
              ? "无匹配日志"
              : filter === "warn"
                ? "暂无警告日志"
                : "暂无日志 — 连接账户后这里会显示后台运行日志"}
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
