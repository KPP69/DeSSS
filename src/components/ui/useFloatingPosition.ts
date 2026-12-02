import { useCallback, useLayoutEffect, useState, type CSSProperties, type RefObject } from "react";

export type FloatingPlacement = "bottom-start" | "top";

export type FloatingPositionOptions = {
  open: boolean;
  triggerRef: RefObject<HTMLElement | null>;
  floatingRef: RefObject<HTMLElement | null>;
  placement?: FloatingPlacement;
  offset?: number;
  matchWidth?: boolean;
};

export type FloatingPositionResult = {
  style: CSSProperties;
  side: "top" | "bottom";
};

const VIEWPORT_PAD = 8;

/**
 * Shared fixed-position portal placement with automatic viewport collision
 * flip/clamp and dynamic `transformOrigin`.
 */
export function useFloatingPosition({
  open,
  triggerRef,
  floatingRef,
  placement = "bottom-start",
  offset = 4,
  matchWidth = false,
}: FloatingPositionOptions): FloatingPositionResult {
  const [result, setResult] = useState<FloatingPositionResult>({
    style: { top: -9999, left: -9999 },
    side: placement === "top" ? "top" : "bottom",
  });

  const update = useCallback(() => {
    const trigger = triggerRef.current;
    if (!trigger) return;
    const rect = trigger.getBoundingClientRect();
    const floatEl = floatingRef.current;
    const floatW = matchWidth ? rect.width : floatEl?.offsetWidth ?? 200;
    const floatH = floatEl?.offsetHeight ?? (placement === "top" ? 32 : 224);
    const vw = window.innerWidth;
    const vh = window.innerHeight;

    if (placement === "top") {
      const fitsTop = rect.top >= floatH + offset + VIEWPORT_PAD;
      const side: "top" | "bottom" = fitsTop ? "top" : "bottom";
      const top = side === "top" ? rect.top - floatH - offset : rect.bottom + offset;
      const centeredLeft = rect.left + rect.width / 2 - floatW / 2;
      const left = Math.max(VIEWPORT_PAD, Math.min(vw - floatW - VIEWPORT_PAD, centeredLeft));
      setResult({
        side,
        style: {
          top,
          left,
          transformOrigin: side === "top" ? "bottom center" : "top center",
        },
      });
      return;
    }

    // "bottom-start": flip upward if bottom overflows and top has more room.
    const spaceBelow = vh - rect.bottom;
    const spaceAbove = rect.top;
    const shouldFlip = spaceBelow < floatH + offset + VIEWPORT_PAD && spaceAbove > spaceBelow;
    const side: "top" | "bottom" = shouldFlip ? "top" : "bottom";
    const top =
      side === "top"
        ? Math.max(VIEWPORT_PAD, rect.top - floatH - offset)
        : Math.min(vh - floatH - VIEWPORT_PAD, rect.bottom + offset);
    const left = Math.max(VIEWPORT_PAD, Math.min(vw - floatW - VIEWPORT_PAD, rect.left));
    setResult({
      side,
      style: {
        top,
        left,
        ...(matchWidth ? { width: rect.width } : {}),
        transformOrigin: side === "top" ? "bottom left" : "top left",
      },
    });
  }, [triggerRef, floatingRef, placement, offset, matchWidth]);

  useLayoutEffect(() => {
    if (!open) return;
    update();
    const raf = requestAnimationFrame(update);
    window.addEventListener("resize", update);
    window.addEventListener("scroll", update, true);
    return () => {
      cancelAnimationFrame(raf);
      window.removeEventListener("resize", update);
      window.removeEventListener("scroll", update, true);
    };
  }, [open, update]);

  return result;
}
