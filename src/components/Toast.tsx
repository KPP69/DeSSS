import React from "react";
import { Button, Icon } from "./ui";
import { useToastStore } from "../store/useToastStore";

/** Toast stack below the title bar (`z-ds-toast`). Click to dismiss. */
export default function Toast() {
  const toasts = useToastStore((s) => s.toasts);
  const dismiss = useToastStore((s) => s.dismiss);
  if (toasts.length === 0) return null;
  return (
    <div className="fixed top-[56px] right-5 z-ds-toast flex flex-col gap-2 w-80 pointer-events-none">
      {toasts.map((t) => (
        <Button
          key={t.id}
          variant="ghost"
          onClick={() => dismiss(t.id)}
          className={`pointer-events-auto !h-auto !justify-start text-left rounded-ds-sm border px-3 py-2 text-[13px] !text-ds-text-1 shadow-ds-popover ${
            t.kind === "error"
              ? "border-ds-down/60 !bg-ds-panel-2 hover:!bg-ds-hover"
              : "border-ds-up/60 !bg-ds-panel-2 hover:!bg-ds-hover"
          }`}
        >
          <span className="flex items-start gap-2">
            <Icon
              name={t.kind === "error" ? "alert-circle" : "info"}
              size={14}
              className={`mt-0.5 ${t.kind === "error" ? "text-ds-down" : "text-ds-up"}`}
            />
            <span className="min-w-0 break-words">{t.message}</span>
          </span>
        </Button>
      ))}
    </div>
  );
}
