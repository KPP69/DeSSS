import React, { useEffect, useState } from "react";
import { Icon, Tooltip, UnstyledButton, type IconName } from "./ui";
import { api } from "../lib/tauri";
import type { StrategyView } from "../lib/types";
import { useAppStore, type PageKey } from "../store/useAppStore";
import { useLiveStore } from "../store/useLiveStore";
import { useThemeStore } from "../store/useThemeStore";

export function hasStrategyAlert(
  rows: Pick<StrategyView, "enabled" | "statusPhase" | "lastError">[],
): boolean {
  return rows.some(
    (r) =>
      r.enabled &&
      (r.statusPhase === "paused" || r.statusPhase === "rescuing" || Boolean(r.lastError)),
  );
}

const COLLAPSE_KEY = "desss:sidebar-collapsed";

function BrandIcon({ compact }: { compact?: boolean }) {
  return (
    <svg
      viewBox="0 0 112 112"
      width={26}
      height={26}
      className="block shrink-0"
      role={compact ? "img" : undefined}
      aria-label={compact ? "DeSSS" : undefined}
      aria-hidden={compact ? undefined : true}
    >
      <rect
        x={2}
        y={2}
        width={108}
        height={108}
        rx={26}
        fill="rgb(var(--ds-panel-2))"
        stroke="rgb(var(--ds-line-strong))"
        strokeWidth={3.5}
      />
      <path
        d="M24 27 H38 C50 27 57 34.5 57 47.5 C57 60.5 50 68 38 68 H24 Z M33.5 36 V59 H37.8 C44 59 47 54.8 47 47.5 C47 40.2 44 36 37.8 36 Z"
        fill="rgb(var(--ds-text-1))"
      />
      <path
        d="M84.5 53.5 H68.2 C69 57.8 72.3 60.4 77.2 60.4 C80.4 60.4 82.8 59.3 84.6 57.6 L88.8 62.6 C85.8 66 81.6 68 76.2 68 C66.2 68 60 61.3 60 51.4 C60 41.7 66.2 35 75.5 35 C84.5 35 89.8 41.4 89.8 50.6 C89.8 51.7 89.7 52.7 89.5 53.5 Z M68.3 47.2 H81.4 C81.1 43.2 78.7 41 75.2 41 C71.6 41 69 43.2 68.3 47.2 Z"
        fill="rgb(var(--ds-text-1))"
      />
      <rect x={24} y={79} width={22} height={7} rx={3.5} fill="#4B5B6E" />
      <rect x={50} y={79} width={16} height={7} rx={3.5} fill="#E2A864" />
      <rect x={70} y={79} width={19} height={7} rx={3.5} fill="#2EC4B6" />
    </svg>
  );
}

function BrandWordmark() {
  return (
    <svg
      viewBox="0 0 138 30"
      width={69}
      height={15}
      fill="none"
      role="img"
      aria-label="DeSSS"
      className="block shrink-0"
    >
      <path
        d="M1 3 H10.5 C18.5 3 23.2 8 23.2 15.5 C23.2 23 18.5 28 10.5 28 H1 Z M6.6 8.2 V22.8 H10.2 C14.6 22.8 17.2 20.1 17.2 15.5 C17.2 10.9 14.6 8.2 10.2 8.2 Z"
        fill="rgb(var(--ds-accent))"
      />
      <path
        d="M43.8 19.6 H32.2 C32.7 22.5 35 24.3 38.4 24.3 C40.6 24.3 42.3 23.5 43.6 22.3 L46.4 25.6 C44.3 27.8 41.5 29 37.9 29 C31.2 29 26.8 24.6 26.8 18 C26.8 11.4 31.2 7 37.5 7 C43.6 7 47.3 11.2 47.3 17.4 C47.3 18.2 47.2 19 47.1 19.6 Z M32.3 15.4 H41.7 C41.4 12.6 39.8 11.1 37.3 11.1 C34.8 11.1 33 12.6 32.3 15.4 Z"
        fill="rgb(var(--ds-accent))"
      />
      <path
        d="M72.8 9.2 C70.8 7.5 68.1 6.7 65.1 6.7 C61.5 6.7 59.3 8.1 59.3 10.2 C59.3 12.3 61.3 13.1 65.5 13.9 L67.8 14.4 C73.2 15.4 76.2 17.6 76.2 21.7 C76.2 26.2 72.1 29 65.8 29 C61.1 29 57.1 27.6 54.4 25.1 L57.5 21.2 C59.7 23.2 62.6 24.3 65.9 24.3 C69.1 24.3 70.9 23.2 70.9 21.5 C70.9 19.7 69.3 18.8 65.3 18 L63 17.5 C57.3 16.4 54.1 14.3 54.1 10.4 C54.1 5.9 58.3 2.5 65.2 2.5 C69.4 2.5 73 3.7 75.5 5.8 Z"
        fill="rgb(var(--ds-text-1))"
      />
      <path
        d="M101.8 9.2 C99.8 7.5 97.1 6.7 94.1 6.7 C90.5 6.7 88.3 8.1 88.3 10.2 C88.3 12.3 90.3 13.1 94.5 13.9 L96.8 14.4 C102.2 15.4 105.2 17.6 105.2 21.7 C105.2 26.2 101.1 29 94.8 29 C90.1 29 86.1 27.6 83.4 25.1 L86.5 21.2 C88.7 23.2 91.6 24.3 94.9 24.3 C98.1 24.3 99.9 23.2 99.9 21.5 C99.9 19.7 98.3 18.8 94.3 18 L92 17.5 C86.3 16.4 83.1 14.3 83.1 10.4 C83.1 5.9 87.3 2.5 94.2 2.5 C98.4 2.5 102 3.7 104.5 5.8 Z"
        fill="rgb(var(--ds-text-1))"
      />
      <path
        d="M130.8 9.2 C128.8 7.5 126.1 6.7 123.1 6.7 C119.5 6.7 117.3 8.1 117.3 10.2 C117.3 12.3 119.3 13.1 123.5 13.9 L125.8 14.4 C131.2 15.4 134.2 17.6 134.2 21.7 C134.2 26.2 130.1 29 123.8 29 C119.1 29 115.1 27.6 112.4 25.1 L115.5 21.2 C117.7 23.2 120.6 24.3 123.9 24.3 C127.1 24.3 128.9 23.2 128.9 21.5 C128.9 19.7 127.3 18.8 123.3 18 L121 17.5 C115.3 16.4 112.1 14.3 112.1 10.4 C112.1 5.9 116.3 2.5 123.2 2.5 C127.4 2.5 131 3.7 133.5 5.8 Z"
        fill="rgb(var(--ds-text-1))"
      />
    </svg>
  );
}

const items: { key: PageKey; label: string; icon: IconName; shortcut: string }[] = [
  { key: "account", label: "账户", icon: "wallet", shortcut: "1" },
  { key: "strategy", label: "策略", icon: "layers", shortcut: "2" },
  { key: "trading", label: "交易", icon: "activity", shortcut: "3" },
  { key: "data", label: "数据", icon: "database", shortcut: "4" },
  { key: "system", label: "系统", icon: "settings", shortcut: "5" },
];

export default function Sidebar() {
  const page = useAppStore((s) => s.page);
  const setPage = useAppStore((s) => s.setPage);
  const appInfo = useAppStore((s) => s.appInfo);
  const loadAppInfo = useAppStore((s) => s.loadAppInfo);
  const theme = useThemeStore((s) => s.theme);
  const setTheme = useThemeStore((s) => s.setTheme);
  const accountAlert = useLiveStore((s) =>
    Object.values(s.live).some(
      (lv) => lv.status === "error" || lv.status === "disconnected" || lv.degraded,
    ),
  );
  const tradingCount = useLiveStore((s) => {
    let count = 0;
    for (const lv of Object.values(s.live)) {
      if (lv.positions?.length) {
        for (const p of lv.positions) {
          if (Math.abs(p.qty) > 0) count += 1;
        }
      }
    }
    return count;
  });
  const [strategyAlert, setStrategyAlert] = useState(false);

  useEffect(() => {
    let cancelled = false;
    const poll = () => {
      api
        .listStrategies()
        .then((rows) => {
          if (cancelled) return;
          setStrategyAlert(hasStrategyAlert(rows));
        })
        .catch(() => {});
    };
    poll();
    const t = setInterval(poll, 15_000);
    return () => {
      cancelled = true;
      clearInterval(t);
    };
  }, []);

  const [collapsed, setCollapsed] = useState<boolean>(() => {
    try {
      return localStorage.getItem(COLLAPSE_KEY) === "1";
    } catch {
      return false;
    }
  });

  useEffect(() => {
    void loadAppInfo();
  }, [loadAppInfo]);

  const toggleCollapsed = () => {
    const next = !collapsed;
    setCollapsed(next);
    try {
      localStorage.setItem(COLLAPSE_KEY, next ? "1" : "0");
    } catch {
      // ignore storage failure
    }
  };

  const nextTheme = theme === "dark" ? "warm" : "dark";

  return (
    <aside
      className={`${
        collapsed ? "w-14" : "w-40"
      } shrink-0 h-full bg-ds-panel border-r border-ds-line flex flex-col transition-[width] duration-ds-fast ease-ds-out`}
    >
      <div
        className={`shrink-0 h-[52px] flex items-center border-b border-ds-line/60 ${
          collapsed ? "justify-center px-2" : "pl-[18px] pr-3.5 gap-[9px]"
        }`}
        title="DeSSS"
      >
        <BrandIcon compact={collapsed} />
        {!collapsed && <BrandWordmark />}
      </div>

      <nav className="flex flex-col gap-1 px-2 py-2.5">
        {items.map((i) => {
          const active = page === i.key;
          const btn = (
            <UnstyledButton
              key={i.key}
              onClick={() => setPage(i.key)}
              aria-current={active ? "page" : undefined}
              className={`relative w-full h-9 flex items-center ${
                collapsed ? "justify-center px-0" : "gap-2.5 px-2.5"
              } rounded-ds-sm text-[13px] transition-colors duration-ds-press ds-focus-ring ${
                active
                  ? "bg-ds-accent-soft/12 text-ds-text-1 font-medium"
                  : "text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover"
              }`}
            >
              {active && (
                <span
                  aria-hidden="true"
                  className="absolute left-0 top-1.5 bottom-1.5 w-0.5 rounded-r bg-ds-accent"
                />
              )}
              <Icon
                name={i.icon}
                size={16}
                className={active ? "text-ds-accent shrink-0" : "text-ds-text-3 shrink-0"}
              />
              {!collapsed && <span className="truncate">{i.label}</span>}
              {i.key === "account" && accountAlert && (
                <span
                  aria-label="存在异常或断开的账户"
                  className={
                    collapsed
                      ? "absolute top-1.5 right-2 w-1.5 h-1.5 rounded-full bg-ds-down"
                      : "ml-auto w-1.5 h-1.5 rounded-full bg-ds-down shrink-0"
                  }
                />
              )}
              {i.key === "strategy" && strategyAlert && (
                <span
                  aria-label="存在暂停或异常的策略"
                  className={
                    collapsed
                      ? "absolute top-1.5 right-2 w-1.5 h-1.5 rounded-full bg-ds-warn"
                      : "ml-auto w-1.5 h-1.5 rounded-full bg-ds-warn shrink-0"
                  }
                />
              )}
              {i.key === "trading" && tradingCount > 0 && (
                collapsed ? (
                  <span
                    aria-label={`${tradingCount} 个活跃持仓`}
                    className="absolute top-1.5 right-2 w-1.5 h-1.5 rounded-full bg-ds-accent"
                  />
                ) : (
                  <span className="ml-auto text-[11px] num text-ds-text-3 bg-ds-bg-2 px-1.5 py-0.5 rounded-ds-pill leading-none shrink-0">
                    {tradingCount}
                  </span>
                )
              )}
            </UnstyledButton>
          );
          return collapsed ? (
            <Tooltip key={i.key} content={`${i.label} (Ctrl/Cmd+${i.shortcut})`}>
              {btn}
            </Tooltip>
          ) : (
            btn
          );
        })}
      </nav>

      <div
        className={`mt-auto border-t border-ds-line/70 flex ${
          collapsed
            ? "flex-col items-center gap-1.5 px-1.5 py-2.5"
            : "items-center justify-between gap-1.5 px-2.5 py-2.5"
        } text-xs text-ds-text-3`}
      >
        {!collapsed && (
          <div className="min-w-0 truncate text-xs text-ds-text-3">
            {appInfo ? `v${appInfo.version}` : "DeSSS"}
          </div>
        )}
        <div className={`flex items-center ${collapsed ? "flex-col gap-1.5" : "gap-1"}`}>
          <UnstyledButton
            onClick={() => setTheme(nextTheme)}
            title={theme === "dark" ? "切换到暖纸主题" : "切换到深色主题"}
            aria-label={theme === "dark" ? "切换到暖纸主题" : "切换到深色主题"}
            className="h-6 px-2 rounded-ds-xs border border-ds-control-line bg-ds-panel-2 text-xs text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-colors ds-focus-ring inline-flex items-center gap-1"
          >
            <span>{collapsed ? (theme === "dark" ? "暗" : "暖") : theme === "dark" ? "深色" : "暖纸"}</span>
          </UnstyledButton>
          <UnstyledButton
            onClick={toggleCollapsed}
            title={collapsed ? "展开侧栏" : "收起侧栏"}
            aria-label={collapsed ? "展开侧栏" : "收起侧栏"}
            className="h-6 w-6 rounded-ds-xs border border-ds-line bg-ds-bg-2 text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-colors ds-focus-ring inline-flex items-center justify-center"
          >
            <Icon name={collapsed ? "chevron-right" : "chevron-left"} size={12} />
          </UnstyledButton>
        </div>
      </div>
    </aside>
  );
}
