import React, { useEffect } from "react";
import { Button, Icon, type IconName } from "./ui";
import { useAppStore, type PageKey } from "../store/useAppStore";
import { useThemeStore } from "../store/useThemeStore";

const items: { key: PageKey; label: string; icon: IconName }[] = [
  { key: "account", label: "账户", icon: "wallet" },
  { key: "strategy", label: "策略", icon: "layers" },
  { key: "trading", label: "交易", icon: "activity" },
  { key: "data", label: "数据", icon: "database" },
  { key: "system", label: "系统", icon: "settings" },
];

export default function Sidebar() {
  const page = useAppStore((s) => s.page);
  const setPage = useAppStore((s) => s.setPage);
  const appInfo = useAppStore((s) => s.appInfo);
  const loadAppInfo = useAppStore((s) => s.loadAppInfo);
  const theme = useThemeStore((s) => s.theme);
  const setTheme = useThemeStore((s) => s.setTheme);

  useEffect(() => {
    void loadAppInfo();
  }, [loadAppInfo]);

  const nextTheme = theme === "dark" ? "warm" : "dark";

  return (
    <aside className="w-48 shrink-0 h-full bg-ds-panel border-r border-ds-line flex flex-col">
      <div className="shrink-0 h-12 flex items-center px-4 text-base font-semibold tracking-[-0.015em] text-ds-text-1">
        DeSSS
      </div>
      <nav className="flex flex-col gap-1 px-2.5">
        {items.map((i) => {
          const active = page === i.key;
          return (
            <Button
              key={i.key}
              variant="ghost"
              onClick={() => setPage(i.key)}
              aria-current={active ? "page" : undefined}
              className={
                "!justify-start h-9 px-3 rounded-ds-sm text-[13px] " +
                (active
                  ? "!bg-ds-accent-soft/15 !text-ds-text-1 font-medium"
                  : "!text-ds-text-2 hover:!text-ds-text-1")
              }
            >
              <span className="inline-flex items-center gap-2.5">
                <Icon
                  name={i.icon}
                  size={16}
                  className={active ? "text-ds-accent" : "text-ds-text-3"}
                />
                <span>{i.label}</span>
              </span>
            </Button>
          );
        })}
      </nav>
      <div className="mt-auto px-3 pb-3 pt-2.5 border-t border-ds-line/70 flex items-center justify-between gap-2 text-xs text-ds-text-3">
        <div className="min-w-0 truncate">
          <div className="truncate">
            {appInfo ? `${appInfo.name} v${appInfo.version}` : "DeSSS"}
          </div>
          {appInfo?.portable && <div className="text-[11px]">Portable</div>}
        </div>
        <button
          type="button"
          onClick={() => setTheme(nextTheme)}
          title={theme === "dark" ? "切换到暖纸主题" : "切换到深色主题"}
          aria-label={theme === "dark" ? "切换到暖纸主题" : "切换到深色主题"}
          className="shrink-0 px-2 py-1 rounded-ds-xs border border-ds-line bg-ds-panel-2 text-[11px] text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover transition-colors ds-focus-ring"
        >
          {theme === "dark" ? "深色 ⇄" : "暖纸 ⇄"}
        </button>
      </div>
    </aside>
  );
}
