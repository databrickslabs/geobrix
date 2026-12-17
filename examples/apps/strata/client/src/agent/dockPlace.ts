// Where the open Genie dock is once the presenter has moved it. The place is a fraction of the stage (the dock's top-left over the stage's width and height), so
// 1280 and 1920 wide put it at the same spot; it is clamped again to the stage whenever the dock or the stage changes size, and kept for the session (it survives
// a step change and a reload). No place means the default slot (dockSlot.ts). The things that must keep clear of the dock read its real rectangle: `avoidDock`.
import type { Padding } from "../map/controller";
import { clientCaches } from "../cache/registry";

/** A dock's box in pixels of the stage. */
export interface DockRect {
  left: number;
  top: number;
  width: number;
  height: number;
}

/** The dock's top-left as a fraction of the stage's width and height. */
export interface Place {
  fx: number;
  fy: number;
}

/** The move of an arrow key, and of Shift with it. */
export const STEP = 16;
export const BIG_STEP = 64;
/** The session's storage key for the place. */
export const PLACE_STORAGE = "strata-dock-place";

/** The top-left that keeps the whole dock inside the stage (a dock larger than the stage sits at its corner): the header can always be reached. */
export function clampRect(r: DockRect, stage: { width: number; height: number }): { left: number; top: number } {
  const left = Math.min(Math.max(r.left, 0), Math.max(0, stage.width - r.width));
  const top = Math.min(Math.max(r.top, 0), Math.max(0, stage.height - r.height));
  return { left: Math.round(left), top: Math.round(top) };
}

export function toPlace(at: { left: number; top: number }, stage: { width: number; height: number }): Place {
  return { fx: at.left / stage.width, fy: at.top / stage.height };
}

export function fromPlace(p: Place, stage: { width: number; height: number }): { left: number; top: number } {
  return { left: Math.round(p.fx * stage.width), top: Math.round(p.fy * stage.height) };
}

/**
 * What a key does to a dock at `r`: the new top-left for an arrow (16 px, 64 with Shift), clamped to the stage; null for Home (back to the default slot);
 * undefined for any other key.
 */
export function nudge(r: DockRect, key: string, shift: boolean, stage: { width: number; height: number }): { left: number; top: number } | null | undefined {
  if (key === "Home") return null;
  const d = shift ? BIG_STEP : STEP;
  const by = key === "ArrowLeft" ? [-d, 0] : key === "ArrowRight" ? [d, 0] : key === "ArrowUp" ? [0, -d] : key === "ArrowDown" ? [0, d] : null;
  return by ? clampRect({ ...r, left: r.left + by[0], top: r.top + by[1] }, stage) : undefined;
}

const area = (p: Padding, s: { width: number; height: number }): number => Math.max(0, s.width - p.left - p.right) * Math.max(0, s.height - p.top - p.bottom);

/** The bottom is where the dock sits by default: it keeps the side unless another leaves half as much room again. */
const BOTTOM_PREFERENCE = 1.5;

/**
 * The room (a padding of the stage) left once the dock at `dock` is kept clear of, on whichever side it is: the side whose padding leaves the largest room, the bottom
 * counted half as much again (the default slot is there, and it is not always centred). `margin` is the gap kept beside it. No dock leaves `base` as it is.
 */
export function avoidDock(stage: { width: number; height: number }, base: Padding, dock: DockRect | null, margin: number): Padding {
  if (!dock) return base;
  const options: Padding[] = [
    { ...base, bottom: Math.max(base.bottom, stage.height - dock.top + margin) },
    { ...base, top: Math.max(base.top, dock.top + dock.height + margin) },
    { ...base, left: Math.max(base.left, dock.left + dock.width + margin) },
    { ...base, right: Math.max(base.right, stage.width - dock.left + margin) },
  ];
  const weight = (o: Padding) => area(o, stage) * (o === options[0] ? BOTTOM_PREFERENCE : 1);
  return options.reduce((best, o) => (weight(o) > weight(best) ? o : best));
}

function safeSession(): Storage | undefined {
  try {
    return window.sessionStorage;
  } catch {
    return undefined;
  }
}

const valid = (p: unknown): p is Place => !!p && typeof p === "object" && ["fx", "fy"].every((k) => typeof (p as Record<string, unknown>)[k] === "number" && (p as Record<string, number>)[k] >= 0 && (p as Record<string, number>)[k] <= 1);

class DockPlaceStore {
  private value: Place | null = null;
  private listeners = new Set<() => void>();

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): Place | null => this.value;

  private emit(): void {
    this.listeners.forEach((l) => l());
  }

  /** The place of the session so far, if the storage holds a good one. */
  load(): void {
    try {
      const raw = safeSession()?.getItem(PLACE_STORAGE);
      const p: unknown = raw ? JSON.parse(raw) : null;
      this.value = valid(p) ? p : null;
    } catch {
      this.value = null;
    }
    this.emit();
  }

  set(p: Place): void {
    this.value = p;
    try {
      safeSession()?.setItem(PLACE_STORAGE, JSON.stringify(p));
    } catch {
      // storage blocked: the place lasts until the page does
    }
    this.emit();
  }

  /** Back to the default slot. */
  reset(): void {
    if (this.value === null && !safeSession()?.getItem(PLACE_STORAGE)) return;
    this.value = null;
    try {
      safeSession()?.removeItem(PLACE_STORAGE);
    } catch {
      // storage blocked
    }
    this.emit();
  }
}

export const dockPlace = new DockPlaceStore();
dockPlace.load();
clientCaches.register("agent.dock-place", "where the presenter moved the Genie dock (a fraction of the stage), kept for the session: Clear cache puts it back in its default slot", () => {
  const moved = dockPlace.get() !== null;
  dockPlace.reset();
  return moved ? 1 : 0;
}, { fixed: true });
