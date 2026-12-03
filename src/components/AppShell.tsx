import React from "react";
import Sidebar from "./Sidebar";
import ConsoleDrawer from "./ConsoleDrawer";
import Toast from "./Toast";
import { Button, Icon } from "./ui";
import { useAppStore } from "../store/useAppStore";
import { useConsoleStore } from "../store/useConsoleStore";
import { useShellActions } from "../store/useShellActions";

/**
 * Fixed three-zone shell shared by all 5 pages:
 * - Title bar (48px): page title left, Console button right
 * - Toolbar (44px): page-registered left/right controls (always aligned)
 * - Main: independently scrolling content area
 */
export default function AppShell({
  title,
  children,
}: {
  title: string;
  children: React.ReactNode;
}) {
  const page = useAppStore((s) => s.page);
  const shell = useShellActions((s) => s.byPage[page]);
  const unreadErrors = useConsoleStore((s) => s.unreadErrorCount);
  const consoleOpen = useConsoleStore((s) => s.consoleOpen);
  const setConsoleOpen = useConsoleStore((s) => s.setConsoleOpen);

  const left = shell?.left ?? null;
  const right = shell?.right ?? null;
  const hasToolbar = left != null || right != null;

  return (
    <div className="flex h-screen bg-ds-bg overflow-hidden">
      <Sidebar />
      <div className="flex-1 min-w-0 flex flex-col">
        <header className="shrink-0 h-12 flex items-center justify-between px-5 border-b border-ds-line bg-ds-panel">
          <h1 className="text-base font-semibold tracking-[-0.015em] text-ds-text-1">{title}</h1>
          <div className="flex items-center gap-2">
            <Button
              variant="secondary"
              size="md"
              onClick={() => setConsoleOpen(!consoleOpen)}
              className="relative"
            >
              <span className="inline-flex items-center gap-1.5">
                <Icon name="terminal" size={14} />
                <span>控制台</span>
              </span>
              {unreadErrors > 0 && (
                <span className="ml-1.5 min-w-[18px] h-[18px] px-1 rounded-ds-pill bg-ds-down text-ds-down-contrast text-[11px] leading-none num inline-flex items-center justify-center">
                  {unreadErrors}
                </span>
              )}
            </Button>
          </div>
        </header>
        {hasToolbar && (
          <div className="shrink-0 h-11 flex items-center justify-between gap-3 px-5 border-b border-ds-line bg-ds-bg">
            <div className="flex items-center gap-2 min-w-0">{left}</div>
            <div className="flex items-center gap-2 shrink-0">{right}</div>
          </div>
        )}
        <main className="flex-1 min-w-0 overflow-y-auto px-5 py-4">{children}</main>
      </div>
      <ConsoleDrawer open={consoleOpen} onClose={() => setConsoleOpen(false)} />
      <Toast />
    </div>
  );
}
