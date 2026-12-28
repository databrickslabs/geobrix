import { useEffect, useRef, useState } from "react";

// Tooltips for the app's own controls. One tooltip for the whole page, driven by `data-tip` (or, failing that, `title`) on the element
// under the mouse or the one that has the focus: the same words for both, and `aria-describedby` points at them while they show.
// The first line is the label; each further line is a value. A title is taken over on first use (the native one would show twice).
//
// It never takes the mouse: it is out of the way of what it describes. It sits in the top layer (a popover), so it shows over the
// under-the-hood sheet too.

export const TIP_ID = "strata-tip";
const SHOW_DELAY_MS = 350;
/** The lines under the label a tooltip shows; the rest are dropped. Four: the Data in play chip says what it reads, where it is held, its copies and when it was processed. */
const MAX_VALUES = 4;

const SELECTOR = "[data-tip], [title]";

/** The tip text of an element, taking its title over; null for an element with none, or inside the SVG title of a drawing. */
export function tipOf(el: Element): string | null {
  const own = el.getAttribute("data-tip");
  if (own && own.trim()) return own.trim();
  const title = el.getAttribute("title");
  if (title && title.trim() && !(el instanceof SVGElement)) {
    el.setAttribute("data-tip", title.trim());
    el.removeAttribute("title");
    return title.trim();
  }
  return null;
}

const FOCUSABLE = "button, a[href], select, input, textarea, [tabindex]";

/** The element a screen reader should hear the tooltip on: the control itself, or the one inside a label that carries the words. */
function describer(el: Element): Element {
  return el.matches(FOCUSABLE) ? el : (el.querySelector(FOCUSABLE) ?? el);
}

/** `aria-describedby` is a list of ids: the tooltip is added to what the control already says, and only it is taken away. */
export function addDescribed(el: Element, id: string): void {
  const have = (el.getAttribute("aria-describedby") ?? "").split(/\s+/).filter(Boolean);
  if (!have.includes(id)) el.setAttribute("aria-describedby", [...have, id].join(" "));
}
export function removeDescribed(el: Element, id: string): void {
  const left = (el.getAttribute("aria-describedby") ?? "").split(/\s+/).filter((x) => x && x !== id);
  if (left.length) el.setAttribute("aria-describedby", left.join(" "));
  else el.removeAttribute("aria-describedby");
}

/** The nearest element at or above `target` that has something to say. */
export function tipTarget(target: EventTarget | null): { el: Element; text: string } | null {
  let el = target instanceof Element ? target.closest(SELECTOR) : null;
  while (el) {
    const text = tipOf(el);
    if (text) return { el, text };
    el = el.parentElement?.closest(SELECTOR) ?? null;
  }
  return null;
}

interface Shown {
  text: string;
  left: number;
  top: number;
}

export function TipLayer() {
  const [shown, setShown] = useState<Shown | null>(null);
  const box = useRef<HTMLDivElement>(null);
  const current = useRef<Element | null>(null);
  const described = useRef<Element | null>(null);
  const timer = useRef(0);

  useEffect(() => {
    const hide = () => {
      window.clearTimeout(timer.current);
      if (described.current) removeDescribed(described.current, TIP_ID);
      described.current = null;
      current.current = null;
      setShown(null);
    };
    const show = (el: Element, text: string) => {
      const r = el.getBoundingClientRect();
      if (described.current) removeDescribed(described.current, TIP_ID);
      current.current = el;
      described.current = describer(el);
      addDescribed(described.current, TIP_ID);
      // Below the element; above it when there is no room. The width is the tooltip's own (see tip.css), 260 at most.
      const below = r.bottom + 8 + 90 < window.innerHeight;
      // Beside the map's legend, not over it: under an entry the tooltip would cover the entries below, which the presenter is reading and switching.
      const legend = el.closest(".map-legend")?.getBoundingClientRect();
      if (legend && legend.width > 0) {
        const right = legend.right + 8;
        const left = right + 260 <= window.innerWidth ? right : Math.max(8, legend.left - 8 - 260);
        setShown({ text, left, top: Math.min(Math.max(8, r.top - 4), Math.max(8, window.innerHeight - 100)) });
        return;
      }
      setShown({ text, left: Math.min(Math.max(8, r.left + r.width / 2 - 130), window.innerWidth - 268), top: below ? r.bottom + 8 : Math.max(8, r.top - 8 - 70) });
    };
    const onOver = (e: PointerEvent) => {
      if (e.pointerType && e.pointerType !== "mouse") return;
      const t = tipTarget(e.target);
      if (!t) {
        if (current.current) hide();
        return;
      }
      if (t.el === current.current) return;
      hide();
      timer.current = window.setTimeout(() => show(t.el, t.text), SHOW_DELAY_MS);
    };
    const onOut = (e: PointerEvent) => {
      const to = e.relatedTarget as Element | null;
      if (current.current && to && current.current.contains(to)) return;
      hide();
    };
    const onFocusIn = (e: FocusEvent) => {
      const t = tipTarget(e.target);
      hide();
      // Only for a keyboard user: a click that focuses a button must not leave its tooltip up.
      if (t && (e.target as Element).matches(":focus-visible")) show(t.el, t.text);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") hide();
    };
    // A scroll takes away a tooltip that is up (it would hang where its control was). One that is still waiting for its delay stays: the scroll event of a list that moved
    // the control under the pointer arrives after the pointer, and clearing the wait then loses the tooltip for good (no further pointerover comes while the pointer rests).
    const onScroll = () => {
      if (described.current) hide();
    };
    document.addEventListener("pointerover", onOver);
    document.addEventListener("pointerout", onOut);
    document.addEventListener("pointerdown", hide, true);
    document.addEventListener("focusin", onFocusIn);
    document.addEventListener("focusout", hide);
    document.addEventListener("keydown", onKey, true);
    window.addEventListener("scroll", onScroll, true);
    return () => {
      hide();
      document.removeEventListener("pointerover", onOver);
      document.removeEventListener("pointerout", onOut);
      document.removeEventListener("pointerdown", hide, true);
      document.removeEventListener("focusin", onFocusIn);
      document.removeEventListener("focusout", hide);
      document.removeEventListener("keydown", onKey, true);
      window.removeEventListener("scroll", onScroll, true);
    };
  }, []);

  // The top layer, so the tooltip shows over the modal sheet as well.
  useEffect(() => {
    const el = box.current as (HTMLDivElement & { showPopover?: () => void; hidePopover?: () => void }) | null;
    if (!el) return;
    try {
      if (shown) el.showPopover?.();
      else el.hidePopover?.();
    } catch {
      // Already in that state.
    }
  }, [shown]);

  const [label, ...values] = shown ? shown.text.split("\n") : [""];
  return (
    <div ref={box} id={TIP_ID} role="tooltip" {...({ popover: "manual" } as object)} className="tip" style={shown ? { left: shown.left, top: shown.top } : undefined} data-open={shown ? "1" : undefined}>
      <span className="tip-label">{label}</span>
      {values.slice(0, MAX_VALUES).map((v) => (
        <span key={v} className="tip-value">
          {v}
        </span>
      ))}
    </div>
  );
}
