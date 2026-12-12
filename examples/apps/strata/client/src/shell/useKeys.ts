import { useEffect, useRef } from "react";

export type KeyAction = "prev" | "next" | "explain" | "under" | "timer" | "live";

export interface KeyLike {
  key: string;
  ctrlKey?: boolean;
  metaKey?: boolean;
  altKey?: boolean;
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
};

function isTyping(target: unknown): boolean {
  const t = target as { tagName?: string; isContentEditable?: boolean } | null | undefined;
  if (!t) return false;
  const tag = (t.tagName ?? "").toUpperCase();
  return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || t.isContentEditable === true;
}

export function keyAction(e: KeyLike): KeyAction | null {
  if (e.ctrlKey || e.metaKey || e.altKey || isTyping(e.target)) return null;
  const k = e.key.length === 1 ? e.key.toLowerCase() : e.key;
  return MAP[k] ?? null;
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
    // Holding a toggle key must not flicker it; the step keys may repeat.
    if (e.repeat && action !== "prev" && action !== "next") return;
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
