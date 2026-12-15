import { create } from "zustand";
import type { LogEntry } from "../lib/types";

/** Runtime log console: newest first, capped at 300 entries. */
const MAX_LOGS = 300;

export const CONSOLE_HEIGHT_KEY = "deun:console-height";
export const DEFAULT_CONSOLE_HEIGHT = 260;
export const MIN_CONSOLE_HEIGHT = 160;
export const MAX_CONSOLE_HEIGHT = 520;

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

type Filter = "all" | "warn";

type S = {
  logs: LogEntry[];
  filter: Filter;
  /** Error logs that arrived while the drawer was closed. */
  unreadErrorCount: number;
  /** Whether the drawer is open; opening it marks errors read. */
  consoleOpen: boolean;
  /** Current drawer height in pixels (shared so overlays like Toast avoid covering it). */
  consoleHeight: number;
  addLog: (l: LogEntry) => void;
  /** Merge snapshot logs (newest first), deduping lines already present. */
  addLogs: (ls: LogEntry[]) => void;
  setFilter: (f: Filter) => void;
  setConsoleOpen: (open: boolean) => void;
  setConsoleHeight: (height: number) => void;
  clear: () => void;
};

export const useConsoleStore = create<S>((set, get) => ({
  logs: [],
  filter: "all",
  unreadErrorCount: 0,
  consoleOpen: false,
  consoleHeight: readInitialConsoleHeight(),
  addLog: (l) =>
    set((s) => ({
      logs: [l, ...s.logs].slice(0, MAX_LOGS),
      unreadErrorCount:
        l.level === "error" && !s.consoleOpen
          ? s.unreadErrorCount + 1
          : s.unreadErrorCount,
    })),
  addLogs: (ls) =>
    set((s) => {
      const seen = new Set(s.logs.map((l) => `${l.ts}|${l.source}|${l.message}`));
      const fresh = ls.filter((l) => !seen.has(`${l.ts}|${l.source}|${l.message}`));
      return { logs: [...fresh, ...s.logs].slice(0, MAX_LOGS) };
    }),
  setFilter: (filter) => set({ filter }),
  setConsoleOpen: (open) =>
    set({ consoleOpen: open, unreadErrorCount: open ? 0 : get().unreadErrorCount }),
  setConsoleHeight: (height) =>
    set({
      consoleHeight: Math.min(MAX_CONSOLE_HEIGHT, Math.max(MIN_CONSOLE_HEIGHT, height)),
    }),
  clear: () => set({ logs: [], unreadErrorCount: 0 }),
}));

/** Count of warn- and error-level log lines (the drawer's 警告 tab total). */
export function warnCount(logs: LogEntry[]): number {
  return logs.reduce((n, l) => (l.level === "warn" || l.level === "error" ? n + 1 : n), 0);
}
