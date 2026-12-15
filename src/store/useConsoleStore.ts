import { create } from "zustand";
import type { LogEntry } from "../lib/types";

/** Runtime log console: newest first, capped at 500 entries. */
export const MAX_CONSOLE_LOGS = 500;

export const CONSOLE_HEIGHT_KEY = "deun:console-height";
export const DEFAULT_CONSOLE_HEIGHT = 260;
export const MIN_CONSOLE_HEIGHT = 160;
export const MAX_CONSOLE_HEIGHT = 520;

export type ConsoleLogItem = LogEntry & { seq: number };

let nextLogSeq = 1;
function stampSeq(entry: LogEntry): ConsoleLogItem {
  return { ...entry, seq: nextLogSeq++ };
}

function readInitialConsoleHeight(): number {
  try {
    const saved = Number(localStorage.getItem(CONSOLE_HEIGHT_KEY));
    if (Number.isFinite(saved) && saved >= MIN_CONSOLE_HEIGHT && saved <= MAX_CONSOLE_HEIGHT) {
      return saved;
    }
  } catch {
    // ignore storage errors in restricted environments
  }
  return DEFAULT_CONSOLE_HEIGHT;
}

export type ConsoleLevelFilter = "all" | "warn" | "error";

export type ConsoleFilterOptions = {
  filter: ConsoleLevelFilter;
  sourceFilter: string;
  showDebug: boolean;
};

/**
 * Trim newest-first logs to `max` entries, evicting the oldest `"debug"` entries
 * first so low-level telemetry never crowds out business/error logs.
 */
export function trimLogsPreservingBusiness<T extends LogEntry>(
  logs: T[],
  max: number = MAX_CONSOLE_LOGS,
): T[] {
  if (logs.length <= max) return logs;
  const out = [...logs];
  while (out.length > max) {
    // Newest-first: scan from the tail (oldest) for a debug entry first.
    let debugIdx = -1;
    for (let i = out.length - 1; i >= 0; i--) {
      if (out[i].level === "debug") {
        debugIdx = i;
        break;
      }
    }
    if (debugIdx >= 0) {
      out.splice(debugIdx, 1);
    } else {
      out.pop();
    }
  }
  return out;
}

/** Pure filter helper for ConsoleDrawer and unit tests. */
export function filterConsoleLogs<T extends LogEntry>(
  logs: T[],
  opts: ConsoleFilterOptions,
): T[] {
  const { filter, sourceFilter, showDebug } = opts;
  return logs.filter((l) => {
    if (l.level === "debug" && !showDebug) return false;
    if (filter === "warn" && l.level !== "warn" && l.level !== "error") return false;
    if (filter === "error" && l.level !== "error") return false;
    if (sourceFilter !== "all" && l.source !== sourceFilter) return false;
    return true;
  });
}

/** Count of warn- and error-level log lines (the drawer's 异常 tab total). */
export function warnCount(logs: readonly LogEntry[]): number {
  return logs.reduce((n, l) => (l.level === "warn" || l.level === "error" ? n + 1 : n), 0);
}

/** Count of error-level log lines (the drawer's 错误 tab total). */
export function errorCount(logs: readonly LogEntry[]): number {
  return logs.reduce((n, l) => (l.level === "error" ? n + 1 : n), 0);
}

type S = {
  logs: ConsoleLogItem[];
  filter: ConsoleLevelFilter;
  sourceFilter: string;
  showDebug: boolean;
  /** Error logs that arrived while the drawer was closed. */
  unreadErrorCount: number;
  /** Whether the drawer is open; opening it marks errors read. */
  consoleOpen: boolean;
  /** Current drawer height in pixels (shared so overlays like Toast avoid covering it). */
  consoleHeight: number;
  addLog: (l: LogEntry) => void;
  /** Merge snapshot logs (newest first), deduping lines already present. */
  addLogs: (ls: LogEntry[]) => void;
  setFilter: (f: ConsoleLevelFilter) => void;
  setSourceFilter: (src: string) => void;
  setShowDebug: (show: boolean) => void;
  setConsoleOpen: (open: boolean) => void;
  setConsoleHeight: (height: number) => void;
  clear: () => void;
};

export const useConsoleStore = create<S>((set, get) => ({
  logs: [],
  filter: "all",
  sourceFilter: "all",
  showDebug: false,
  unreadErrorCount: 0,
  consoleOpen: false,
  consoleHeight: readInitialConsoleHeight(),
  addLog: (l) =>
    set((s) => ({
      logs: trimLogsPreservingBusiness([stampSeq(l), ...s.logs], MAX_CONSOLE_LOGS),
      unreadErrorCount:
        l.level === "error" && !s.consoleOpen
          ? s.unreadErrorCount + 1
          : s.unreadErrorCount,
    })),
  addLogs: (ls) =>
    set((s) => {
      const seen = new Set(s.logs.map((l) => `${l.ts}|${l.level}|${l.source}|${l.message}`));
      const fresh = ls
        .filter((l) => !seen.has(`${l.ts}|${l.level}|${l.source}|${l.message}`))
        .map(stampSeq);
      return { logs: trimLogsPreservingBusiness([...fresh, ...s.logs], MAX_CONSOLE_LOGS) };
    }),
  setFilter: (filter) => set({ filter }),
  setSourceFilter: (sourceFilter) => set({ sourceFilter }),
  setShowDebug: (showDebug) => set({ showDebug }),
  setConsoleOpen: (open) =>
    set({ consoleOpen: open, unreadErrorCount: open ? 0 : get().unreadErrorCount }),
  setConsoleHeight: (height) =>
    set({
      consoleHeight: Math.min(MAX_CONSOLE_HEIGHT, Math.max(MIN_CONSOLE_HEIGHT, height)),
    }),
  clear: () => set({ logs: [], unreadErrorCount: 0 }),
}));
