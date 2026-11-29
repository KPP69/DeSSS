import React from "react";
import { Button } from "./ui";
import { useInvoke } from "../hooks/useInvoke";
import { api } from "../lib/tauri";
import { useAppStore, type PageKey } from "../store/useAppStore";

const items: { key: PageKey; label: string }[] = [
  { key: "account", label: "账户" },
  { key: "strategy", label: "策略" },
  { key: "trading", label: "交易" },
  { key: "data", label: "数据" },
  { key: "system", label: "系统" },
];

export default function Sidebar() {
  const { page, setPage } = useAppStore();
  const info = useInvoke(() => api.getAppInfo(), []);

  return (
    <aside className="w-56 shrink-0 h-full bg-ds-panel border-r border-ds-line flex flex-col">
      <div className="shrink-0 h-14 flex items-center px-4 text-lg font-semibold text-ds-text-1">
        DeSSS
      </div>
      <nav className="flex flex-col gap-1.5 px-3">
        {items.map((i) => {
          const active = page === i.key;
          return (
            <Button
              key={i.key}
              variant="ghost"
              onClick={() => setPage(i.key)}
              className={
                "!justify-start relative h-10 px-3 text-[13px] " +
                (active
                  ? "!bg-ds-accent-soft/15 !text-ds-text-1 font-medium"
                  : "!text-ds-text-2 hover:!text-ds-text-1")
              }
            >
              {active && (
                <span className="absolute left-0 top-1.5 bottom-1.5 w-0.5 rounded-full bg-ds-accent" />
              )}
              {i.label}
            </Button>
          );
        })}
      </nav>
      <div className="mt-auto px-4 pb-3 text-xs text-ds-text-3 space-y-0.5">
        <div>
          {info.data ? `${info.data.name} v${info.data.version}` : "DeSSS"}
        </div>
        {info.data?.portable && <div>Portable</div>}
      </div>
    </aside>
  );
}
