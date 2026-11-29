import React, { useEffect, useLayoutEffect, useRef, useState } from "react";
import PageState from "../PageState";
import { computeWindow } from "../../lib/virtualWindow";

export type ColumnAlign = "left" | "center" | "right";

const alignCls: Record<ColumnAlign, string> = {
  left: "text-left",
  center: "text-center",
  right: "text-right",
};

const VIRTUAL_THRESHOLD = 200;
const OVERSCAN = 5;
const VIEWPORT_MAX_H = 560;
const ROW_ESTIMATE = 36;

function tagGroup(node: React.ReactNode, i: number): React.ReactNode {
  if (!React.isValidElement(node)) return node;
  const el = node as React.ReactElement<Record<string, unknown>>;
  if (el.type === React.Fragment) {
    const kids = React.Children.toArray(el.props.children as React.ReactNode);
    if (kids.length === 0) return node;
    const first = kids[0];
    if (!React.isValidElement(first)) return node;
    const tagged = React.cloneElement(first as React.ReactElement, {
      "data-vgroup": i,
    } as Record<string, unknown>);
    return React.cloneElement(el, {}, [tagged, ...kids.slice(1)]);
  }
  return React.cloneElement(el, { "data-vgroup": i } as Record<string, unknown>);
}

/**
 * Unified DataTable: single comfortable density (36px rows, px-3, 13px body),
 * tabular monospace ONLY on numeric (right-aligned) columns, virtualized
 * above 200 rows without resetting scrollTop when row count changes.
 */
export default function DataTable({
  headers,
  rows,
  emptyText,
  minWidth = 680,
  children,
  colWidths,
  aligns,
  onRowClick,
  onRowKeyDown,
}: {
  headers: React.ReactNode[];
  rows?: React.ReactNode[][];
  emptyText?: string;
  minWidth?: number;
  children?: React.ReactNode;
  /** Kept optional for backwards compatibility; table uses one unified density. */
  compact?: boolean;
  dense?: boolean;
  colWidths?: (number | string)[];
  aligns?: ColumnAlign[];
  onRowClick?: (index: number) => void;
  onRowKeyDown?: (index: number, e: React.KeyboardEvent<HTMLTableRowElement>) => void;
}) {
  const isEmpty = !children && (!rows || rows.length === 0);

  const rowElements: React.ReactNode[] = rows
    ? rows.map((cells, i) => (
        <tr
          key={i}
          tabIndex={0}
          onClick={onRowClick ? () => onRowClick(i) : undefined}
          onKeyDown={onRowKeyDown ? (e) => onRowKeyDown(i, e) : undefined}
          className="h-9 border-t border-ds-line hover:bg-ds-hover active:bg-ds-active focus-visible:bg-ds-hover focus-visible:outline-none transition-colors"
        >
          {cells.map((cell, j) => {
            const align = aligns?.[j] ?? "center";
            return (
              <td
                key={j}
                className={`${align === "right" ? "num " : ""}${alignCls[align]} px-3 py-2 text-[13px] text-ds-text-1`}
              >
                {cell}
              </td>
            );
          })}
        </tr>
      ))
    : React.Children.toArray(children);

  const count = rowElements.length;
  const virtualized = count > VIRTUAL_THRESHOLD;
  const scrollRef = useRef<HTMLDivElement | null>(null);
  const tbodyRef = useRef<HTMLTableSectionElement | null>(null);
  const heightsRef = useRef(new Map<number, number>());
  const [scrollTop, setScrollTop] = useState(0);
  const [viewportH, setViewportH] = useState(VIEWPORT_MAX_H);
  const [, setMeasureTick] = useState(0);

  const heightAt = (i: number) => heightsRef.current.get(i) ?? ROW_ESTIMATE;

  // Prune stale height entries beyond the new count without resetting scrollTop.
  useEffect(() => {
    for (const k of [...heightsRef.current.keys()]) {
      if (k >= count) heightsRef.current.delete(k);
    }
  }, [count]);

  const win = virtualized
    ? computeWindow(count, heightAt, scrollTop, viewportH, OVERSCAN)
    : null;
  const visibleGroups = win ? rowElements.slice(win.start, win.end) : rowElements;
  const renderedGroups = win
    ? visibleGroups.map((g, k) => tagGroup(g, win.start + k))
    : visibleGroups;

  useLayoutEffect(() => {
    if (!virtualized || !tbodyRef.current) return;
    const next = new Map(heightsRef.current);
    let current: number | null = null;
    let acc = 0;
    const flush = () => {
      if (current != null) next.set(current, acc);
    };
    tbodyRef.current.querySelectorAll("tr").forEach((tr) => {
      const g = tr.getAttribute("data-vgroup");
      if (g != null) {
        flush();
        current = Number(g);
        acc = tr.offsetHeight;
        return;
      }
      if (tr.hasAttribute("data-vspacer")) return;
      if (current != null) acc += tr.offsetHeight;
    });
    flush();
    let changed = next.size !== heightsRef.current.size;
    if (!changed) {
      next.forEach((h, i) => {
        if (heightsRef.current.get(i) !== h) changed = true;
      });
    }
    if (changed) {
      heightsRef.current = next;
      setMeasureTick((t) => t + 1);
    }
  }, [virtualized, count, win?.start, win?.end]);

  const rafRef = useRef(0);
  const onScroll = () => {
    const el = scrollRef.current;
    if (!el) return;
    cancelAnimationFrame(rafRef.current);
    rafRef.current = requestAnimationFrame(() => {
      setScrollTop(el.scrollTop);
      setViewportH(el.clientHeight);
    });
  };
  useEffect(() => () => cancelAnimationFrame(rafRef.current), []);

  return (
    <div
      ref={virtualized ? scrollRef : undefined}
      onScroll={virtualized ? onScroll : undefined}
      className={`bg-ds-panel border border-ds-line rounded-[10px] shadow-card overflow-x-auto ${
        virtualized ? "max-h-[560px] overflow-y-auto" : ""
      }`}
    >
      <table className={`w-full ${colWidths ? "table-fixed" : ""}`} style={{ minWidth }}>
        {colWidths && (
          <colgroup>
            {colWidths.map((w, i) => (
              <col key={i} style={{ width: w }} />
            ))}
          </colgroup>
        )}
        <thead>
          <tr className="border-b border-ds-line-strong">
            {headers.map((h, i) => (
              <th
                key={i}
                className={`${alignCls[aligns?.[i] ?? "center"]} font-medium text-ds-text-2 whitespace-nowrap px-3 py-2 text-xs ${
                  virtualized ? "sticky top-0 bg-ds-panel z-10" : ""
                }`}
              >
                {h}
              </th>
            ))}
          </tr>
        </thead>
        <tbody ref={virtualized ? tbodyRef : undefined}>
          {win && (
            <tr aria-hidden="true" data-vspacer>
              <td colSpan={headers.length} style={{ height: win.offsetBefore, padding: 0, border: 0 }} />
            </tr>
          )}
          {renderedGroups}
          {win && (
            <tr aria-hidden="true" data-vspacer>
              <td colSpan={headers.length} style={{ height: win.offsetAfter, padding: 0, border: 0 }} />
            </tr>
          )}
          {isEmpty && (
            <tr className="border-t border-ds-line">
              <td colSpan={headers.length} className="px-4 py-4">
                <PageState empty>{emptyText ?? "暂无数据"}</PageState>
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}

export const tdCls = "text-center px-3 py-2 text-[13px] text-ds-text-1";
export const tdClsRight = "num text-right px-3 py-2 text-[13px] text-ds-text-1";
export const trCls =
  "h-9 border-t border-ds-line hover:bg-ds-hover active:bg-ds-active focus-visible:bg-ds-hover focus-visible:outline-none transition-colors";
export const tdClsCompact = "text-center px-3 py-2 text-[13px] text-ds-text-1";
export const tdClsCompactRight = "num text-right px-3 py-2 text-[13px] text-ds-text-1";
export const tdClsCompactLeft = "text-left px-3 py-2 text-[13px] text-ds-text-1";
