import { useEffect, useRef, type RefObject } from "react";

const FOCUSABLE = "button:not(:disabled), input:not(:disabled)";

/**
 * The keys of a modal dialog, whatever has the focus. Escape calls `onEscape`, Tab and Shift+Tab go round the dialog's own controls, and any other key
 * pressed while the focus is outside the dialog (a control that was just removed or disabled drops it to the page body) goes no further, so the arrows
 * never step the talk behind the modal. Listens on the document in the capture phase, so the page's own key handler never sees these keys.
 * Returns the `onKeyDown` for the dialog's box: a key pressed inside it stays inside it (its own handlers run, the page's do not).
 */
export function useModalKeys(box: RefObject<HTMLElement | null>, onEscape: () => void): { onKeyDown: (e: { stopPropagation(): void }) => void } {
  const escape = useRef(onEscape);
  escape.current = onEscape;
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const el = box.current;
      if (!el) return;
      if (e.key === "Escape") {
        e.preventDefault();
        e.stopPropagation();
        escape.current();
        return;
      }
      if (e.key === "Tab") {
        const items = [...el.querySelectorAll<HTMLElement>(FOCUSABLE)];
        e.stopPropagation();
        if (items.length === 0) return;
        const at = items.indexOf(document.activeElement as HTMLElement);
        const next = e.shiftKey ? (at <= 0 ? items.length - 1 : at - 1) : at === items.length - 1 ? 0 : at + 1;
        e.preventDefault();
        items[next].focus();
        return;
      }
      if (!el.contains(e.target as Node)) e.stopPropagation();
    };
    document.addEventListener("keydown", onKey, true);
    return () => document.removeEventListener("keydown", onKey, true);
  }, [box]);
  return { onKeyDown: (e) => e.stopPropagation() };
}
