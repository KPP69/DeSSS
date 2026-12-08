import React from "react";
import { useStrategyUiStore } from "../../store/useStrategyUiStore";
import InstantStrategyEditor from "./instant/InstantStrategyEditor";
import type { StrategyEditorProps } from "./shared/EditorPrimitives";
import SpreadStrategyEditor from "./spread/SpreadStrategyEditor";

/**
 * Thin strategy editor router: dispatches strictly by `selectedKind` to the
 * completely isolated Strategy 1 (`SpreadStrategyEditor`) or Strategy 2
 * (`InstantStrategyEditor`) component.
 */
export default function StrategyEditor(props: StrategyEditorProps) {
  const kind = useStrategyUiStore((s) => s.selectedKind);
  if (kind === "spread_instant") {
    return <InstantStrategyEditor {...props} />;
  }
  return <SpreadStrategyEditor {...props} />;
}
