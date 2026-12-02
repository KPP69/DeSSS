import React, { useCallback, useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import Icon from "./Icon";
import { useFloatingPosition } from "./useFloatingPosition";

export type SelectOption = { value: string; label: string };

/**
 * Portal-mounted SelectDropdown with automatic viewport collision flip,
 * `z-ds-popover`, rotating `chevron-down` Icon, `error` state, and disabled tokens.
 */
export default function SelectDropdown({
  options,
  value,
  onChange,
  disabled = false,
  placeholder = "请选择",
  error,
}: {
  options: SelectOption[];
  value: string;
  onChange: (value: string) => void;
  disabled?: boolean;
  placeholder?: string;
  error?: string;
}) {
  const errId = useId();
  const btnRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [highlight, setHighlight] = useState(0);

  const selected = options.find((o) => o.value === value);

  const openMenu = useCallback(() => {
    if (disabled) return;
    const idx = options.findIndex((o) => o.value === value);
    setHighlight(idx >= 0 ? idx : 0);
    setOpen(true);
  }, [disabled, options, value]);

  const close = useCallback(() => setOpen(false), []);

  const { style } = useFloatingPosition({
    open,
    triggerRef: btnRef,
    floatingRef: menuRef,
    placement: "bottom-start",
    offset: 4,
    matchWidth: true,
  });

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
    return () => {
      window.removeEventListener("pointerdown", onPointerDown, true);
      window.removeEventListener("keydown", onKey);
    };
  }, [open, close]);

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
    <span className="block">
      <button
        ref={btnRef}
        type="button"
        disabled={disabled}
        onClick={() => (open ? close() : openMenu())}
        onKeyDown={onTriggerKey}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-invalid={error ? true : undefined}
        aria-describedby={error ? errId : undefined}
        className={`w-full h-8 px-3 rounded-ds-sm border flex items-center justify-between gap-2 text-[13px] transition-colors duration-ds-fast ease-ds-out ds-focus-ring ${
          disabled
            ? "bg-ds-bg-disabled border-ds-line text-ds-text-disabled cursor-not-allowed"
            : error
              ? "bg-ds-panel-2 border-ds-down text-ds-text-1 active:bg-ds-active"
              : "bg-ds-panel-2 border-ds-control-line text-ds-text-1 hover:border-ds-text-3 active:bg-ds-active"
        }`}
      >
        <span className={`truncate ${selected ? "" : "text-ds-text-3"}`}>
          {selected?.label ?? placeholder}
        </span>
        {!disabled && (
          <Icon
            name="chevron-down"
            size={14}
            className={`text-ds-text-3 transition-transform duration-ds-fast ease-ds-out ${
              open ? "rotate-180" : ""
            }`}
          />
        )}
      </button>
      {error && (
        <span id={errId} className="mt-1 block text-xs text-ds-down">
          {error}
        </span>
      )}
      {open &&
        !disabled &&
        typeof document !== "undefined" &&
        createPortal(
          <div
            ref={menuRef}
            role="listbox"
            style={style}
            className="fixed z-ds-popover max-h-56 overflow-y-auto bg-ds-panel-2 border border-ds-line-strong rounded-ds-md shadow-ds-popover py-1"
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
                className={`block w-full text-left px-3 py-1.5 text-[13px] text-ds-text-1 transition-colors duration-ds-fast ${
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
          document.body,
        )}
    </span>
  );
}
