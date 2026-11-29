/**
 * Shared number / time formatting (F5.0): one place for the formats
 * the pages used to duplicate. Clock times are `HH:MM:SS`; a null
 * input is the empty value `—`, never a zero or a blank.
 */

/** `HH:MM:SS` (zh-CN, 24h); null → `—`. */
export function fmtClock(ms: number | null): string {
  if (ms == null) return "—";
  return new Date(ms).toLocaleTimeString("zh-CN", { hour12: false });
}

/** Format a price without truncating sub-cent tokens to 0.00. */
export function fmtPrice(px: number | null | undefined): string {
  if (px == null || !Number.isFinite(px)) return "—";
  const abs = Math.abs(px);
  if (abs === 0) return "0";
  const decimals = abs >= 1000 ? 2 : abs >= 1 ? 4 : abs >= 0.01 ? 5 : 8;
  return px.toFixed(decimals).replace(/(\.\d*?[1-9])0+$|\.0+$/, "$1");
}
