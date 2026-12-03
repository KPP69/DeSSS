import React from "react";
import { Button } from "./ui";
import { useThemeStore, type ThemeName } from "../store/useThemeStore";

const OPTIONS: { value: ThemeName; label: string }[] = [
  { value: "dark", label: "深色（默认）" },
  { value: "warm", label: "暖纸" },
];

function Swatch({ theme }: { theme: ThemeName }) {
  return (
    <span className="w-5 h-4 shrink-0 rounded-[4px] overflow-hidden border border-ds-line flex flex-col">
      <span className={theme === "warm" ? "flex-1 sw-warm-panel" : "flex-1 sw-dark-panel"} />
      <span className={theme === "warm" ? "flex-1 sw-warm-bg" : "flex-1 sw-dark-bg"} />
    </span>
  );
}

export default function ThemeSwitcher() {
  const theme = useThemeStore((s) => s.theme);
  const setTheme = useThemeStore((s) => s.setTheme);
  return (
    <div className="flex flex-col gap-1.5" role="group" aria-label="外观主题">
      {OPTIONS.map((o) => {
        const active = theme === o.value;
        return (
          <Button
            key={o.value}
            variant="ghost"
            onClick={() => setTheme(o.value)}
            aria-pressed={active}
            className={`!justify-start h-9 gap-2 px-2.5 ${
              active
                ? "!bg-ds-accent-soft/15 !text-ds-accent font-medium"
                : "!text-ds-text-2 hover:!text-ds-text-1"
            }`}
          >
            <Swatch theme={o.value} />
            {o.label}
          </Button>
        );
      })}
    </div>
  );
}
