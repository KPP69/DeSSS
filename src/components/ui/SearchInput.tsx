import React from "react";
import Button from "./Button";

/**
 * Manual-submit search input: search icon inside, explicit `×` clear
 * button when non-empty (plus Esc to clear), Enter to submit, and a
 * right-side `搜索` button. Never fires requests on keystroke.
 */
export default function SearchInput({
  value,
  onChange,
  onSubmit,
  onClear,
  placeholder = "输入标的名称…",
  disabled = false,
}: {
  value: string;
  onChange: (value: string) => void;
  onSubmit: () => void;
  onClear: () => void;
  placeholder?: string;
  disabled?: boolean;
}) {
  return (
    <div className="flex items-center gap-2">
      <div className="relative flex-1 min-w-0">
        <svg
          className="pointer-events-none absolute left-3 top-1/2 -translate-y-1/2 h-4 w-4 text-ds-text-3"
          viewBox="0 0 16 16"
          fill="none"
          aria-hidden="true"
        >
          <circle cx="7" cy="7" r="4.5" stroke="currentColor" strokeWidth="1.5" />
          <path d="M10.5 10.5 14 14" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
        </svg>
        <input
          type="text"
          value={value}
          disabled={disabled}
          placeholder={placeholder}
          onChange={(e) => onChange(e.target.value)}
          onKeyDown={(e) => {
            if (e.key === "Enter") {
              e.preventDefault();
              if (value.trim()) onSubmit();
              else onClear();
            } else if (e.key === "Escape") {
              e.preventDefault();
              onClear();
            }
          }}
          className="w-full h-9 pl-9 pr-8 rounded-lg border border-ds-control-line bg-ds-panel-2 text-[13px] text-ds-text-1 outline-none transition-colors placeholder:text-ds-text-3 hover:border-ds-text-3 focus:border-ds-accent focus-visible:ring-2 focus-visible:ring-ds-focus-ring/50 disabled:bg-ds-bg-disabled disabled:text-ds-text-disabled disabled:cursor-not-allowed"
        />
        {value.length > 0 && !disabled && (
          <Button
            type="button"
            variant="ghost"
            size="sm"
            aria-label="清空搜索"
            onClick={onClear}
            className="absolute right-1 top-1/2 -translate-y-1/2 h-6 w-6 !px-0 !py-0 text-ds-text-3 hover:text-ds-text-1"
          >
            ×
          </Button>
        )}
      </div>
      <Button
        type="button"
        onClick={onSubmit}
        disabled={disabled || !value.trim()}
        className="h-9 shrink-0"
      >
        搜索
      </Button>
    </div>
  );
}
