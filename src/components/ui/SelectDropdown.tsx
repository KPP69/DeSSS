import React, { useCallback, useEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";

export type SelectOption = { value: string; label: string };

type Pos = { top: number; left: number; width: number };

/**
 * Dropdown rendered through a React Portal on document.body, positioned
 * with position:fixed from the trigger's bounding rect. The option list
 * scrolls independently (max-h-56 + overflow-y-auto) and can never stretch
 * or be clipped by an ancestor's overflow. Supports mouse, outside-click
 * close, Esc, and ArrowUp/ArrowDown + Enter keyboard selection. While
 * open, its position tracks window scroll/resize. Highlight uses the
 * hover token; the selected option uses accent-soft/10. Options are
 * arrow-key navigated (tabIndex -1); the trigger holds the tab stop.
 *
 * When `disabled`, the trigger is greyed out and cannot open (used for the
 * locked exchange selector in edit mode).
 */
export default function SelectDropdown({
  options,
  value,
  onChange,
  disabled = false,
  placeholder = "请选择",
}: {
  options: SelectOption[];
  value: string;
  onChange: (value: string) => void;
  disabled?: boolean;
  placeholder?: string;
}) {
  const btnRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [pos, setPos] = useState<Pos>({ top: 0, left: 0, width: 0 });
  const [highlight, setHighlight] = useState(0);

  const selected = options.find((o) => o.value === value);

  const updatePos = useCallback(() => {
    const rect = btnRef.current?.getBoundingClientRect();
    if (rect) setPos({ top: rect.bottom + 4, left: rect.left, width: rect.width });
  }, []);

  const openMenu = useCallback(() => {
    if (disabled) return;
    updatePos();
    const idx = options.findIndex((o) => o.value === value);
    setHighlight(idx >= 0 ? idx : 0);
    setOpen(true);
  }, [disabled, options, value, updatePos]);

  const close = useCallback(() => setOpen(false), []);

  useEffect(() => {
    if (!open) return;
    const onPointerDown = (e: PointerEvent) => {
      const t = e.target as Node;
      if (!btnRef.current?.contains(t) && !menuRef.current?.contains(t)) close();
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") close();
    };
    window.addEventListener("pointerdown", onPointerDown, true);
    window.addEventListener("keydown", onKey);
    window.addEventListener("resize", updatePos);
    window.addEventListener("scroll", updatePos, true);
    return () => {
      window.removeEventListener("pointerdown", onPointerDown, true);
      window.removeEventListener("keydown", onKey);
      window.removeEventListener("resize", updatePos);
      window.removeEventListener("scroll", updatePos, true);
    };
  }, [open, close, updatePos]);

  const onTriggerKey = (e: React.KeyboardEvent) => {
    if (disabled) return;
    if (!open && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
      e.preventDefault();
      openMenu();
      return;
    }
    if (!open) return;
    if (e.key === "ArrowDown") {
      e.preventDefault();
      setHighlight((h) => Math.min(h + 1, options.length - 1));
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setHighlight((h) => Math.max(h - 1, 0));
    } else if (e.key === "Enter") {
      e.preventDefault();
      const opt = options[highlight];
      if (opt) {
        onChange(opt.value);
        close();
      }
    }
  };

  return (
    <>
      <button
        ref={btnRef}
        type="button"
        disabled={disabled}
        onClick={() => (open ? close() : openMenu())}
        onKeyDown={onTriggerKey}
        aria-haspopup="listbox"
        aria-expanded={open}
        className={`w-full h-8 px-3 rounded-lg border flex items-center justify-between gap-2 text-[13px] transition-colors focus:outline-none focus-visible:ring-2 focus-visible:ring-ds-focus-ring/50 ${
          disabled
            ? "bg-ds-panel/50 border-ds-control-line text-ds-text-3 cursor-not-allowed"
            : "bg-ds-panel border-ds-control-line text-ds-text-1 hover:border-ds-text-3"
        }`}
      >
        <span className="truncate">{selected?.label ?? placeholder}</span>
        {!disabled && <span className="shrink-0 text-ds-text-3">▾</span>}
      </button>
      {open &&
        !disabled &&
        createPortal(
          <div
            ref={menuRef}
            role="listbox"
            className="fixed z-[9999] max-h-56 overflow-y-auto bg-ds-panel-2 border border-ds-line rounded shadow-2xl py-1"
            style={{ top: pos.top, left: pos.left, width: pos.width }}
          >
            {options.map((o, i) => (
              <button
                key={o.value}
                type="button"
                role="option"
                tabIndex={-1}
                aria-selected={o.value === value}
                onMouseEnter={() => setHighlight(i)}
                onClick={() => {
                  onChange(o.value);
                  close();
                }}
                className={`block w-full text-left px-3 py-2 text-ds-text-1 ${
                  i === highlight
                    ? "bg-ds-hover"
                    : o.value === value
                      ? "bg-ds-accent-soft/10"
                      : ""
                } ${o.value === value ? "font-medium" : ""}`}
              >
                {o.label}
              </button>
            ))}
          </div>,
          document.body
        )}
    </>
  );
}
