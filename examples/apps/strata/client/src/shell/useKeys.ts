import { useEffect, useRef } from "react";

export type KeyAction = "prev" | "next" | "explain" | "under" | "timer" | "live" | "presenter" | "ask";

export interface KeyLike {
  key: string;
  ctrlKey?: boolean;
  metaKey?: boolean;
  altKey?: boolean;
  shiftKey?: boolean;
  repeat?: boolean;
  target?: unknown;
  preventDefault?: () => void;
}

const MAP: Record<string, KeyAction> = {
  ArrowLeft: "prev",
  ArrowRight: "next",
  PageUp: "prev",
  PageDown: "next",
  e: "explain",
  u: "under",
  t: "timer",
  r: "live",
  p: "presenter",
  // The Genie Agent: opens its dock and puts the cursor in the box, on any step with the map in view.
  "/": "ask",
};

function isTyping(target: unknown): boolean {
  const t = target as { tagName?: string; isContentEditable?: boolean; getAttribute?: (n: string) => string | null } | null | undefined;
  if (!t) return false;
  const tag = (t.tagName ?? "").toUpperCase();
  // A slider (the swipe handle) takes the arrow keys while it has the focus.
  return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || t.isContentEditable === true || t.getAttribute?.("role") === "slider";
}

/** A tab of a tab list takes the left and right arrows, to move between the tabs (WAI-ARIA); anywhere else they step the talk. */
function isTab(target: unknown): boolean {
  return (target as { getAttribute?: (n: string) => string | null } | null | undefined)?.getAttribute?.("role") === "tab";
}

export function keyAction(e: KeyLike): KeyAction | null {
  if (e.ctrlKey || e.metaKey || e.altKey || isTyping(e.target)) return null;
  if ((e.key === "ArrowLeft" || e.key === "ArrowRight") && isTab(e.target)) return null;
  const k = e.key.length === 1 ? e.key.toLowerCase() : e.key;
  const action = MAP[k] ?? null;
  // The presenter menu is for the presenter: it takes Shift+P, so a stray P cannot open it.
  if (action === "presenter" && !e.shiftKey) return null;
  return action;
}

export type KeyHandlers = Partial<Record<KeyAction, () => void>>;

interface ListenerTarget {
  addEventListener(type: string, fn: (e: KeyLike) => void): void;
  removeEventListener(type: string, fn: (e: KeyLike) => void): void;
}

export function attachKeys(target: ListenerTarget, handlers: KeyHandlers | (() => KeyHandlers)): () => void {
  const onKey = (e: KeyLike) => {
    const action = keyAction(e);
    const fn = action && (typeof handlers === "function" ? handlers() : handlers)[action];
    if (!fn) return;
    e.preventDefault?.();
    // A held key fires once: a held toggle must not flicker, and a stuck arrow must not race the steps.
    if (e.repeat) return;
    fn();
  };
  target.addEventListener("keydown", onKey);
  return () => target.removeEventListener("keydown", onKey);
}

export function useKeys(handlers: KeyHandlers): void {
  const ref = useRef(handlers);
  ref.current = handlers;
  useEffect(() => attachKeys(window as unknown as ListenerTarget, () => ref.current), []);
}
