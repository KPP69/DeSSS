import React from "react";

/**
 * Fixed 3-column paired value display (`left / right`):
 * left is right-aligned, `/` is centered and never shifts horizontally,
 * right is left-aligned. Uses tabular monospace numerals (`.num`).
 */
export default function SplitPair({
  left,
  right,
  leftClassName = "",
  rightClassName = "",
  separator = "/",
  className = "",
}: {
  left: React.ReactNode;
  right: React.ReactNode;
  leftClassName?: string;
  rightClassName?: string;
  separator?: string;
  className?: string;
}) {
  return (
    <span
      className={`inline-grid grid-cols-[1fr_auto_1fr] items-center gap-1 num w-full whitespace-nowrap ${className}`}
    >
      <span className={`text-right truncate ${leftClassName}`}>{left}</span>
      <span className="text-ds-text-3 select-none">{separator}</span>
      <span className={`text-left truncate ${rightClassName}`}>{right}</span>
    </span>
  );
}
