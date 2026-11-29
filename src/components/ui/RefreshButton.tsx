import React from "react";
import Button from "./Button";

/** Plain secondary sm refresh button with visible text `刷新` and no hover tooltip. */
export default function RefreshButton({
  onClick,
  loading = false,
  disabled = false,
  size = "sm",
}: {
  onClick: () => void;
  loading?: boolean;
  disabled?: boolean;
  size?: "sm" | "md";
}) {
  return (
    <Button
      variant="secondary"
      size={size}
      onClick={onClick}
      disabled={disabled || loading}
      aria-busy={loading || undefined}
    >
      <span className="inline-flex items-center gap-1.5">
        <svg
          className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`}
          viewBox="0 0 24 24"
          fill="none"
          stroke="currentColor"
          strokeWidth="2"
          strokeLinecap="round"
          strokeLinejoin="round"
          aria-hidden="true"
        >
          <path d="M21 12a9 9 0 1 1-2.64-6.36" />
          <polyline points="21 3 21 9 15 9" />
        </svg>
        刷新
      </span>
    </Button>
  );
}
