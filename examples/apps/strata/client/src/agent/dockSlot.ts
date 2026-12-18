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

/** What the dock asks for: its width (and the least it will take), its height (and the least a lift may leave it), and how far above the stage's bottom it sits. */
export interface Want {
  want: number;
  min: number;
  height: number;
  minHeight: number;
  bottom: number;
}

/** Where the dock goes: its left and width, how far above the stage's bottom it sits, and the tallest it may be there. `top` is set only where the presenter has moved it (dockPlace.ts): it is then placed by its top. */
export interface Slot {
  left: number;
  width: number;
  bottom: number;
  height: number;
  top?: number;
}

/** The room kept to the stage's edges, and between the dock and anything beside it. */
export const DOCK_MARGIN = 24;
export const DOCK_GAP = 16;
/** The dock's bottom: the map switch's (map.css `.map-controls`), above the provider's credit line. */
export const DOCK_BOTTOM = 46;
/** The minimized pill: 380 wide, and as narrow as 240 beside a switch. */
export const PILL: Want = { want: 380, min: 240, height: 44, minHeight: 44, bottom: DOCK_BOTTOM };
/** The pill that says what Genie is doing (answering, an answer ready) and has the Clear button beside it: wider, to hold the words. */
export const PILL_STATE: Want = { ...PILL, want: 460, min: 300 };
/** The narrowest the open dock takes before it falls back to the centre. */
export const OPEN_MIN = 360;
/** The shortest a lift may leave the open dock: its header, a row of questions and the box. */
export const OPEN_MIN_HEIGHT = 240;

/** The open dock's width: 640, or 560 on a stage under 1280 wide. */
export function dockWidth(stageWidth: number): number {
  return stageWidth < 1280 ? 560 : 640;
}

/** What the open dock asks for: its width by the stage, and at most 55% of the stage's height. */
export function openWant(stage: { width: number; height: number }): Want {
  return { want: dockWidth(stage.width), min: OPEN_MIN, height: Math.round(0.55 * stage.height), minHeight: OPEN_MIN_HEIGHT, bottom: DOCK_BOTTOM };
}

/** The free stretch of the band `want` names (its `bottom` and `height`) nearest the stage's centre that is `want.min` wide or more, or null when none is. */
function fit(stage: { width: number; height: number }, want: Want, obstacles: readonly Box[]): Slot | null {
  const bandBottom = stage.height - want.bottom;
  const bandTop = bandBottom - want.height;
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
    const width = Math.min(want.want, b - a);
    if (width < want.min) continue;
    const left = Math.min(Math.max(c - width / 2, a), b - width);
    const off = Math.abs(left + width / 2 - c);
    if (!best || off < best.off || (off === best.off && width > best.width)) best = { left, width, off };
  }
  return best ? { left: Math.round(best.left), width: Math.round(best.width), bottom: want.bottom, height: want.height } : null;
}

/**
 * Where the dock goes on a stage: the free stretch of its band nearest the centre that reaches `w.min`. When no stretch does (a caption and the map's switch
 * that together span the band), the dock is lifted above each obstacle whose top is in the band, the lowest first, to the height the stage leaves it, and
 * the first lift that leaves a stretch (and leaves the dock `w.minHeight` tall) is taken. Only when none does it falls back to the centre at its own width,
 * in its own band, over whatever is there: the fallback ignores the obstacles.
 */
export function dockSlot(stage: { width: number; height: number }, w: Want, obstacles: readonly Box[]): Slot {
  const home = fit(stage, w, obstacles);
  if (home) return home;
  const bandBottom = stage.height - w.bottom;
  const bandTop = bandBottom - w.height;
  const lowestFirst = obstacles.filter((o) => o.top >= bandTop && o.top < bandBottom).sort((a, b) => b.top - a.top);
  for (const o of lowestFirst) {
    const bottom = stage.height - o.top + DOCK_GAP;
    const height = Math.min(w.height, stage.height - bottom - DOCK_MARGIN);
    if (height < w.minHeight) continue;
    const lifted = fit(stage, { ...w, bottom, height }, obstacles);
    if (lifted) return lifted;
  }
  const width = Math.min(w.want, stage.width - 2 * DOCK_MARGIN);
  return { left: Math.round(stage.width / 2 - width / 2), width: Math.round(width), bottom: w.bottom, height: w.height };
}
