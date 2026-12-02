import React, { useCallback, useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import Badge from "./Badge";
import Checkbox from "./Checkbox";
import Icon from "./Icon";
import type { SelectOption } from "./SelectDropdown";
import { useFloatingPosition } from "./useFloatingPosition";

/**
 * Portal-mounted MultiSelectDropdown with viewport collision flip,
 * `z-ds-popover`, rotating `chevron-down` Icon, `error` state, and disabled tokens.
 */
export default function MultiSelectDropdown({
  options,
  values,
  onChange,
  label = "选择",
  disabled = false,
  error,
}: {
  options: SelectOption[];
  values: string[];
  onChange: (values: string[]) => void;
  label?: string;
  disabled?: boolean;
  error?: string;
}) {
  const errId = useId();
  const btnRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [highlight, setHighlight] = useState(0);

  const selected = new Set(values);
  const allSelected = options.length > 0 && values.length === options.length;

  const openMenu = useCallback(() => {
    if (disabled) return;
    setHighlight(0);
    setOpen(true);
  }, [disabled]);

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

  const toggle = (value: string) => {
    onChange(
      selected.has(value)
        ? values.filter((v) => v !== value)
        : [...values, value],
    );
  };

  const selectAll = () => onChange(options.map((o) => o.value));
  const clearAll = () => onChange([]);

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
    } else if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      const opt = options[highlight];
      if (opt) toggle(opt.value);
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
        <span className="truncate whitespace-nowrap">
          {label} ({values.length}/{options.length})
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
            aria-multiselectable
            style={style}
            className="fixed z-ds-popover max-h-56 overflow-y-auto bg-ds-panel-2 border border-ds-line-strong rounded-ds-md shadow-ds-popover py-1"
          >
            <div className="flex items-center justify-between px-3 py-1.5 border-b border-ds-line">
              <button
                type="button"
                onClick={selectAll}
                disabled={allSelected}
                className="text-xs text-ds-accent hover:underline disabled:text-ds-text-disabled disabled:no-underline rounded-ds-xs ds-focus-ring"
              >
                全选
              </button>
              <button
                type="button"
                onClick={clearAll}
                disabled={values.length === 0}
                className="text-xs text-ds-text-2 hover:text-ds-text-1 disabled:text-ds-text-disabled rounded-ds-xs ds-focus-ring"
              >
                清空
              </button>
            </div>
            {options.map((o, i) => (
              <div
                key={o.value}
                role="option"
                aria-selected={selected.has(o.value)}
                onMouseEnter={() => setHighlight(i)}
                onClick={() => toggle(o.value)}
                className={`flex items-center gap-2 px-3 py-1.5 cursor-pointer text-[13px] text-ds-text-1 transition-colors duration-ds-fast ${
                  i === highlight
                    ? "bg-ds-hover"
                    : selected.has(o.value)
                      ? "bg-ds-accent-soft/10"
                      : ""
                }`}
              >
                <Checkbox
                  checked={selected.has(o.value)}
                  onChange={() => toggle(o.value)}
                  onClick={(e) => e.stopPropagation()}
                  className="min-w-0 flex-1"
                  label={
                    <span className={`flex-1 truncate ${selected.has(o.value) ? "font-medium" : ""}`}>
                      {o.label}
                    </span>
                  }
                />
                {selected.has(o.value) && (
                  <span className="shrink-0 ml-2">
                    <Badge tone="up">已选</Badge>
                  </span>
                )}
              </div>
            ))}
          </div>,
          document.body,
        )}
    </span>
  );
}
