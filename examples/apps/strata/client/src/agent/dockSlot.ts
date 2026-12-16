// Where the Genie Agent's dock goes, read from the boxes drawn now (the caption and cards of a map step, a panel's column over the map, the legend, the
// map's switch), never from a list of steps. It is bottom centre when it can be; otherwise it takes the free stretch of its band nearest the centre.
// Pure: GenieDock.tsx measures the boxes.

/** A box in pixels of the stage (`.stage-host`): left and right from its left edge, top and bottom from its top. */
export interface Box {
  left: number;
  top: number;
  right: number;
  bottom: number;
}

/** What the dock asks for: its width (and the least it will take), its height, and how far above the stage's bottom it sits. */
export interface Want {
  want: number;
  min: number;
  height: number;
  bottom: number;
}

export interface Slot {
  left: number;
  width: number;
}

/** The room kept to the stage's edges, and between the dock and anything beside it. */
export const DOCK_MARGIN = 24;
export const DOCK_GAP = 16;
/** The dock's bottom: the map switch's (map.css `.map-controls`), above the provider's credit line. */
export const DOCK_BOTTOM = 46;
/** The minimized pill: 380 wide, and as narrow as 240 beside a switch. */
export const PILL: Want = { want: 380, min: 240, height: 44, bottom: DOCK_BOTTOM };
/** The narrowest the open dock takes before it falls back to the centre. */
export const OPEN_MIN = 360;

/** The open dock's width: 640, or 560 on a stage under 1280 wide. */
export function dockWidth(stageWidth: number): number {
  return stageWidth < 1280 ? 560 : 640;
}

/** What the open dock asks for: its width by the stage, and at most 55% of the stage's height. */
export function openWant(stage: { width: number; height: number }): Want {
  return { want: dockWidth(stage.width), min: OPEN_MIN, height: Math.round(0.55 * stage.height), bottom: DOCK_BOTTOM };
}

export function dockSlot(stage: { width: number; height: number }, w: Want, obstacles: readonly Box[]): Slot {
  const bandBottom = stage.height - w.bottom;
  const bandTop = bandBottom - w.height;
  const lo = DOCK_MARGIN;
  const hi = stage.width - DOCK_MARGIN;
  // What is in the band, widened by the gap, left to right; the stretches between them are free.
  const blocks = obstacles
    .filter((b) => b.top < bandBottom && b.bottom > bandTop)
    .map((b) => [b.left - DOCK_GAP, b.right + DOCK_GAP] as const)
    .sort((a, b) => a[0] - b[0]);
  const free: [number, number][] = [];
  let at = lo;
  for (const [l, r] of blocks) {
    if (l > at) free.push([at, Math.min(l, hi)]);
    at = Math.max(at, r);
    if (at >= hi) break;
  }
  if (at < hi) free.push([at, hi]);
  const c = stage.width / 2;
  let best: { left: number; width: number; off: number } | null = null;
  for (const [a, b] of free) {
    const width = Math.min(w.want, b - a);
    if (width < w.min) continue;
    const left = Math.min(Math.max(c - width / 2, a), b - width);
    const off = Math.abs(left + width / 2 - c);
    if (!best || off < best.off || (off === best.off && width > best.width)) best = { left, width, off };
  }
  if (best) return { left: Math.round(best.left), width: Math.round(best.width) };
  const width = Math.min(w.want, hi - lo);
  return { left: Math.round(c - width / 2), width: Math.round(width) };
}
