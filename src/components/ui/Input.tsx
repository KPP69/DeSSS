import React, { useId } from "react";

export type InputProps = Omit<React.InputHTMLAttributes<HTMLInputElement>, "size"> & {
  /** Error text: down border + a text-xs hint below the field. */
  error?: string;
  /** Optional right-aligned unit suffix rendered inside the field (e.g. "USD", "bps", "%"). */
  suffix?: string;
};

/**
 * Single-line text / number / password input. Border is the
 * control-line token (error: down); focus deepens to accent + ring.
 * Number inputs are left-aligned with tabular numerals for easy editing.
 * Placeholder uses text-3; disabled uses the disabled tokens.
 */
export default function Input({
  error,
  suffix,
  type = "text",
  className = "",
  "aria-describedby": ariaDescribedBy,
  ...rest
}: InputProps) {
  const errorId = useId();
  const describedBy = error
    ? ariaDescribedBy
      ? `${ariaDescribedBy} ${errorId}`
      : errorId
    : ariaDescribedBy;

  const padRight = suffix ? (suffix.length <= 2 ? "pr-8" : "pr-12") : "";

  return (
    <span className="block">
      <span className="relative block">
        <input
          type={type}
          aria-invalid={error ? true : undefined}
          aria-describedby={describedBy}
          className={`w-full h-8 px-3 rounded-ds-sm border bg-ds-panel-2 text-[13px] text-ds-text-1 outline-none transition-colors duration-ds-fast placeholder:text-ds-text-3 hover:border-ds-text-3 focus:border-ds-accent ds-focus-ring disabled:bg-ds-bg-disabled disabled:text-ds-text-disabled disabled:border-ds-line disabled:cursor-not-allowed disabled:hover:border-ds-line ${
            error ? "border-ds-down" : "border-ds-control-line"
          } ${type === "number" ? "text-left num" : ""} ${padRight} ${className}`}
          {...rest}
        />
        {suffix && (
          <span className="pointer-events-none absolute inset-y-0 right-2.5 flex items-center text-[11px] font-medium text-ds-text-3 select-none">
            {suffix}
          </span>
        )}
      </span>
      {error && (
        <span id={errorId} className="mt-1 block text-xs text-ds-down">
          {error}
        </span>
      )}
    </span>
  );
}
