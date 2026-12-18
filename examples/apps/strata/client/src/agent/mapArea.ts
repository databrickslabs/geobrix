// "This map area": what the Genie Agent is asked about when its dock's switch is on. The visible box of the map (less the strip the open dock covers) goes to
// Genie as a polygon in a short note after the question, so the answer is about what the presenter sees. The note is made here and joined to the question by
// `askGenie`; the server's genie plugin reads the question alone, so nothing on the server changes.
import type { Bounds } from "../map/answerPlaces";
import type { Padding } from "../map/controller";
import { LAYER_LABELS } from "../map/layers";
import { avoidDock } from "./dockPlace";

/** The note holds about this many words, the polygon and the layer titles included. */
export const NOTE_WORDS = 60;

/** What an answer is held with: the step and the box it was asked on; `here` is set only where the note was sent (an ask across all data has no area to leave). */
export interface AskedOn {
  stepId: string;
  bounds?: Bounds;
  here?: true;
}

const wordCount = (s: string): number => s.trim().split(/\s+/).length;

/** The box as a WGS 84 polygon in WKT, counter-clockwise, each number to 4 decimals (about 10 m). */
export function boundsWkt([west, south, east, north]: Bounds): string {
  const [w, s, e, n] = [west, south, east, north].map((v) => v.toFixed(4));
  return `POLYGON((${w} ${s}, ${e} ${s}, ${e} ${n}, ${w} ${n}, ${w} ${s}))`;
}

/** The legend's title of a layer; the answer's own layer is the answer, not a map layer, and has none. */
const titleOf = (layer: string): string => LAYER_LABELS[layer] ?? layer;

/**
 * The note sent after a typed question: the area as a polygon, how to use it, and the titles of the layers on the map. The polygon is written once and the
 * query is told to use it, so the note stays near NOTE_WORDS: the layer titles that would pass the budget are counted ("and 3 more"), not listed.
 */
export function mapAreaNote({ bounds, layers }: { bounds: Bounds; layers: readonly string[] }): string {
  const head = `Answer for this map area only: ${boundsWkt(bounds)}, WGS 84 lon/lat. Use ST_Intersects with ST_GeomFromText of that polygon, 4326, on the geometry columns.`;
  const titles = [...new Set(layers.filter((l) => l !== "answer").map(titleOf))];
  if (titles.length === 0) return head;
  const prefix = `${head} The map shows:`;
  const shown: string[] = [];
  for (const t of titles) {
    // Leave room for "and N more" when some are left out.
    const more = titles.length - shown.length - 1;
    const tail = more > 0 ? ` and ${more} more` : "";
    if (wordCount(`${prefix} ${[...shown, t].join(", ")},${tail}.`) > NOTE_WORDS) break;
    shown.push(t);
  }
  if (shown.length === 0) return head;
  const left = titles.length - shown.length;
  return `${prefix} ${shown.join(", ")}${left > 0 ? `, and ${left} more` : ""}.`;
}

const area = ([w, s, e, n]: Bounds): number => Math.max(0, e - w) * Math.max(0, n - s);

/** How much of the view now (0 to 1) the box the question was asked on still covers: 1 for the same view or a closer one, 0 for a view apart. */
export function overlapShare(asked: Bounds, now: Bounds): number {
  const w = Math.max(asked[0], now[0]);
  const s = Math.max(asked[1], now[1]);
  const e = Math.min(asked[2], now[2]);
  const n = Math.min(asked[3], now[3]);
  const view = area(now);
  return view > 0 ? area([w, s, e, n]) / view : 0;
}

/** An answer held for the map area it was asked on is for an earlier one when the step has changed, or the view is more than half away from that box. */
export function askedElsewhere(on: AskedOn | null, stepId: string, now: Bounds | null): boolean {
  if (!on?.here) return false;
  if (on.stepId !== stepId) return true;
  return !!on.bounds && !!now && overlapShare(on.bounds, now) < 0.5;
}

/**
 * The part of the map the open dock covers, as a padding for `viewBounds`: the strip on whichever side the dock is (its real rectangle, wherever the presenter has moved
 * it). The box the question is asked about is what is left. No open dock (or no stage) covers nothing.
 */
export function dockStrip(el: Element | null): Padding {
  const none: Padding = { top: 0, right: 0, bottom: 0, left: 0 };
  const stage = el?.closest(".stage-host");
  if (!stage) return none;
  const box = stage.getBoundingClientRect();
  let pad = none;
  for (const d of stage.querySelectorAll('.genie-dock[data-state="open"]')) {
    const r = d.getBoundingClientRect();
    if (r.height > 0) pad = avoidDock({ width: box.width, height: box.height }, pad, { left: r.left - box.left, top: r.top - box.top, width: r.width, height: r.height }, 0);
  }
  return pad;
}
