import React, { useEffect, useRef } from "react";
import Button from "./Button";

/**
 * Right-side slide-over drawer (480px default) for Account / Strategy
 * creation, editing, and analysis. Shares Modal's Escape + focus
 * discipline (onClose stored in ref so typing never steals focus).
 * Footer actions are right-aligned: secondary cancel left, primary right.
 */
export default function Drawer({
  open,
  title,
  onClose,
  children,
  footer,
  widthClass = "w-[480px]",
}: {
  open: boolean;
  title: string;
  onClose: () => void;
  children: React.ReactNode;
  footer?: React.ReactNode;
  widthClass?: string;
}) {
  const panelRef = useRef<HTMLDivElement>(null);
  const prevFocus = useRef<Element | null>(null);
  const onCloseRef = useRef(onClose);
  onCloseRef.current = onClose;

  useEffect(() => {
    if (!open) return;
    prevFocus.current = document.activeElement;
    panelRef.current?.focus();
    const prevOverflow = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onCloseRef.current();
    };
    window.addEventListener("keydown", onKey);
    return () => {
      window.removeEventListener("keydown", onKey);
      document.body.style.overflow = prevOverflow;
      (prevFocus.current as HTMLElement | null)?.focus?.();
    };
  }, [open]);

  if (!open) return null;

  return (
    <div
      className="fixed inset-0 z-40 flex justify-end bg-ds-overlay/50"
      onClick={onClose}
    >
      <div
        ref={panelRef}
        tabIndex={-1}
        role="dialog"
        aria-modal="true"
        aria-label={title}
        onClick={(e) => e.stopPropagation()}
        className={`h-full ${widthClass} max-w-[94vw] bg-ds-panel border-l border-ds-line flex flex-col shadow-2xl focus:outline-none`}
      >
        <div className="shrink-0 h-14 px-5 border-b border-ds-line flex items-center justify-between">
          <h2 className="text-base font-semibold text-ds-text-1">{title}</h2>
          <Button variant="ghost" size="sm" onClick={onClose} aria-label="关闭">
            ×
          </Button>
        </div>
        <div className="flex-1 min-h-0 overflow-y-auto px-5 py-4">{children}</div>
        {footer && (
          <div className="shrink-0 px-5 py-3 border-t border-ds-line bg-ds-panel flex items-center justify-end gap-2">
            {footer}
          </div>
        )}
      </div>
    </div>
  );
}
