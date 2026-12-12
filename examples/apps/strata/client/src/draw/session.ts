// The one drawing in progress, shared by the map (which feeds it mouse events) and the panels (which show it).
import { drawnAoi } from "../aoi";
import { IDLE, step, type DrawEvent, type DrawnOutline, type DrawState } from "./machine";

export class DrawSession {
  private state: DrawState = IDLE;
  private listeners = new Set<() => void>();

  constructor(private readonly onDone: (outline: DrawnOutline) => void) {}

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): DrawState => this.state;

  isDrawing = (): boolean => this.state.status === "drawing";

  dispatch(event: DrawEvent): void {
    const out = step(this.state, event);
    if (out.state === this.state && !out.done) return;
    this.state = out.state;
    if (out.done) this.onDone(out.done);
    this.listeners.forEach((l) => l());
  }

  reset(): void {
    this.state = IDLE;
    this.listeners.forEach((l) => l());
  }
}

export const drawSession = new DrawSession((o) => drawnAoi.set(o));

export interface DrawKeyLike {
  key: string;
  ctrlKey?: boolean;
  metaKey?: boolean;
  altKey?: boolean;
  repeat?: boolean;
  target?: unknown;
  preventDefault?: () => void;
}

type Target = { tagName?: string; isContentEditable?: boolean } | null | undefined;

/** A field: it keeps Backspace, Enter and Space. */
function inField(target: unknown): boolean {
  const t = target as Target;
  const tag = (t?.tagName ?? "").toUpperCase();
  return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || t?.isContentEditable === true;
}

/** A button or link: it keeps Enter and Space, so a focused button stays pressable. */
function onControl(target: unknown): boolean {
  const tag = ((target as Target)?.tagName ?? "").toUpperCase();
  return inField(target) || tag === "BUTTON" || tag === "A";
}

/**
 * What a key does to the drawing while it is on, or null when the key is not the tool's. Escape, Backspace and Enter are not
 * presenter keys. Nothing happens with a modifier held, on a key repeat, while the drawer or the presenter menu is open (they
 * handle their own Escape), or, for Enter, with focus on a button, link or field (Backspace is left alone in a field).
 */
export function drawKeyEvent(e: DrawKeyLike, overlayOpen = false): DrawEvent | null {
  if (e.ctrlKey || e.metaKey || e.altKey || e.repeat || overlayOpen) return null;
  switch (e.key) {
    case "Escape":
      return { type: "cancel" };
    case "Backspace":
      return inField(e.target) ? null : { type: "undo" };
    case "Enter":
      return onControl(e.target) ? null : { type: "finish" };
    default:
      return null;
  }
}

interface KeyTarget {
  addEventListener(type: "keydown", fn: (e: DrawKeyLike) => void): void;
  removeEventListener(type: "keydown", fn: (e: DrawKeyLike) => void): void;
}

/** Feeds the keys of the page to a drawing while it is on. `overlayOpen` says whether the drawer or the presenter menu is up. */
export function attachDrawKeys(target: KeyTarget, session: Pick<DrawSession, "isDrawing" | "dispatch"> = drawSession, overlayOpen: () => boolean = () => false): () => void {
  const onKey = (e: DrawKeyLike) => {
    if (!session.isDrawing()) return;
    const ev = drawKeyEvent(e, overlayOpen());
    if (!ev) return;
    e.preventDefault?.();
    session.dispatch(ev);
  };
  target.addEventListener("keydown", onKey);
  return () => target.removeEventListener("keydown", onKey);
}

/** Whether the under-the-hood drawer or the presenter menu is open. */
export function pageOverlayOpen(doc: Document = document): boolean {
  return doc.querySelector('dialog[open], [role="dialog"]') !== null;
}
