import React from "react";

/**
 * Compact paired value display (`left / right`) using tabular monospace numerals (`.num`).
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
    <span className={`inline-flex items-center justify-end gap-1.5 num whitespace-nowrap ${className}`}>
      <span className={leftClassName}>{left}</span>
      <span className="text-ds-text-3 select-none">{separator}</span>
      <span className={rightClassName}>{right}</span>
    </span>
  );
}
