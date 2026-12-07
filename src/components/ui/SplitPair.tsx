import React from "react";

/**
 * Compact left-aligned paired value display (`left / right`) using a fixed
 * left-slot grid + centered `/` + tabular monospace numerals (`.num`).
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
      className={`inline-grid grid-cols-[minmax(4.75rem,max-content)_auto_minmax(0,1fr)] items-baseline gap-x-1.5 num whitespace-nowrap text-left ${className}`}
    >
      <span className={`text-left ${leftClassName}`}>{left}</span>
      <span className="text-center text-ds-text-3 select-none">{separator}</span>
      <span className={`text-left ${rightClassName}`}>{right}</span>
    </span>
  );
}
