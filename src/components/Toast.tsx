import React from "react";
import { Button } from "./ui";
import { useToastStore } from "../store/useToastStore";

/** Toast stack below the title bar (56px + 8px). Click to dismiss. */
export default function Toast() {
  const toasts = useToastStore((s) => s.toasts);
  const dismiss = useToastStore((s) => s.dismiss);
  if (toasts.length === 0) return null;
  return (
    <div className="fixed top-[64px] right-5 z-[60] flex flex-col gap-2 w-80 pointer-events-none">
      {toasts.map((t) => (
        <Button
          key={t.id}
          variant="ghost"
          onClick={() => dismiss(t.id)}
          className={`pointer-events-auto !h-auto !justify-start text-left rounded-lg border px-3 py-2 text-[13px] !text-ds-text-1 shadow-card ${
            t.kind === "error"
              ? "border-ds-down/60 !bg-ds-panel hover:!bg-ds-panel-2"
              : "border-ds-up/60 !bg-ds-panel hover:!bg-ds-panel-2"
          }`}
        >
          {t.message}
        </Button>
      ))}
    </div>
  );
}
