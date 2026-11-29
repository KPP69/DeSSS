/**
 * Unified number & time formatting — single source of truth across all pages.
 * Missing/invalid inputs always return `—`, never `0` or blank.
 */

function trimZeros(s: string): string {
  if (!s.includes(".")) return s;
  return s.replace(/0+$/, "").replace(/\.$/, "");
}

function tickDecimals(tick?: number | null): number | null {
  if (!tick || tick <= 0 || !Number.isFinite(tick)) return null;
  return Math.max(0, Math.min(8, -Math.floor(Math.log10(tick))));
}

/** Price: uses tick decimals when provided, otherwise adaptive 2–8 decimals. */
export function fmtPrice(px: number | null | undefined, tick?: number | null): string {
  if (px == null || !Number.isFinite(px)) return "—";
  const abs = Math.abs(px);
  if (abs === 0) return "0";
  const dec = tickDecimals(tick) ?? (abs >= 1000 ? 2 : abs >= 1 ? 4 : abs >= 0.01 ? 5 : 8);
  return trimZeros(px.toFixed(dec));
}

/** Quantity / step size without scientific notation. */
export function fmtQty(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return "—";
  if (n === 0) return "0";
  return trimZeros(n.toFixed(8));
}

/** USD amount: `$12,345.67` (with optional explicit `+`/`-` sign). */
export function fmtUsd(n: number | null | undefined, signed = false): string {
  if (n == null || !Number.isFinite(n)) return "—";
  const abs = Math.abs(n).toLocaleString("en-US", {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  });
  if (n < 0) return `-$${abs}`;
  if (signed && n > 0) return `+$${abs}`;
  return `$${abs}`;
}

/** Compact USD amount: `$3.41B` / `$913.79M` / `$12.5K` / `$480`. */
export function fmtUsdCompact(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return "—";
  const abs = Math.abs(v);
  if (abs >= 1e9) return `$${(v / 1e9).toFixed(2)}B`;
  if (abs >= 1e6) return `$${(v / 1e6).toFixed(2)}M`;
  if (abs >= 1e3) return `$${(v / 1e3).toFixed(1)}K`;
  return `$${v.toFixed(0)}`;
}

/** Percentage (input already in %, e.g. 12.34 -> "+12.34%"). */
export function fmtPct(n: number | null | undefined, decimals = 2, signed = true): string {
  if (n == null || !Number.isFinite(n)) return "—";
  const prefix = signed && n >= 0 ? "+" : "";
  return `${prefix}${trimZeros(n.toFixed(decimals))}%`;
}

/** Basis points (e.g. 12.3 -> "+12.3 bps"). */
export function fmtBps(n: number | null | undefined, decimals = 1, signed = false): string {
  if (n == null || !Number.isFinite(n)) return "—";
  const prefix = signed && n > 0 ? "+" : "";
  return `${prefix}${trimZeros(n.toFixed(decimals))} bps`;
}

/** `HH:MM:SS` (zh-CN, 24h); null -> `—`. */
export function fmtClock(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "—";
  return new Date(ms).toLocaleTimeString("zh-CN", { hour12: false });
}

/** Full local date-time (`YYYY/MM/DD HH:MM:SS`, 24h); null -> `—`. */
export function fmtTime(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "—";
  return new Date(ms).toLocaleString("zh-CN", { hour12: false });
}
