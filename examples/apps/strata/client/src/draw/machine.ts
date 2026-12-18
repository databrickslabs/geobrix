// The draw tool's state machine: click to add corners, double-click or click the first corner to finish, Escape to cancel.
// Pure: the map turns its mouse events into these events, and the panel shows the state. Nothing here knows about the map.
import { checkCorners, cornersToWkt, type Corner } from "../../../server/aoiGeometry";

export type { Corner };

export interface DrawState {
  status: "idle" | "drawing";
  /** The corners clicked so far. */
  corners: Corner[];
  /** Where the pointer is while drawing: the next side follows it. */
  hover: Corner | null;
  /** Why the last outline was not kept, or what to do next; null when there is nothing to say. */
  message: string | null;
}

export type DrawEvent =
  | { type: "start" }
  /** `nearFirst`: the click is on the first corner (the map says so in pixels). */
  | { type: "click"; point: Corner; nearFirst?: boolean }
  | { type: "move"; point: Corner }
  /** A double-click, or Enter: finish with the corners so far. */
  | { type: "finish" }
  /** Backspace: take back the last corner. */
  | { type: "undo" }
  /** Escape: stop, keeping nothing. */
  | { type: "cancel" }
  /** Forget a message left by an outline that was refused (a lease was picked, or the area cleared). */
  | { type: "dismiss" };

export interface DrawnOutline {
  corners: Corner[];
  wkt: string;
  areaKm2: number;
}

export const IDLE: DrawState = { status: "idle", corners: [], hover: null, message: null };
export const HINT = "Click corners. Double-click to finish. Esc cancels.";
const NEEDS_THREE = "Click at least three corners, then double-click to finish.";

/** How close, in screen pixels, a click must be to the first corner to close the outline. */
export const CLOSE_RADIUS_PX = 12;

/** Whether a click at `at` is on the first corner `first` (both in screen pixels). */
export function isNearFirst(first: { x: number; y: number } | null | undefined, at: { x: number; y: number }): boolean {
  return !!first && Math.hypot(first.x - at.x, first.y - at.y) <= CLOSE_RADIUS_PX;
}

const same = (a: Corner, b: Corner): boolean => a[0] === b[0] && a[1] === b[1];

/** One step of the machine. `done` is set when the outline was closed and passed the checks: the caller keeps it. */
export function step(state: DrawState, event: DrawEvent): { state: DrawState; done?: DrawnOutline } {
  if (event.type === "start") return { state: { status: "drawing", corners: [], hover: null, message: HINT } };
  if (event.type === "dismiss") return { state: state.status === "idle" && state.message ? IDLE : state };
  if (state.status !== "drawing") return { state };
  switch (event.type) {
    case "move":
      return { state: { ...state, hover: event.point } };
    case "cancel":
      return { state: IDLE };
    case "undo":
      return { state: { ...state, corners: state.corners.slice(0, -1), message: HINT } };
    case "click": {
      if (event.nearFirst && state.corners.length >= 3) return close(state.corners);
      // The second click of a double-click lands on the corner the first one made.
      const last = state.corners[state.corners.length - 1];
      if (last && same(last, event.point)) return { state };
      return { state: { ...state, corners: [...state.corners, event.point], message: HINT } };
    }
    case "finish":
      if (state.corners.length < 3) return { state: { ...state, message: NEEDS_THREE } };
      return close(state.corners);
  }
}

function close(corners: Corner[]): { state: DrawState; done?: DrawnOutline } {
  const check = checkCorners(corners);
  // An outline that fails ends the drawing and says why: the next try starts clean.
  if (!check.ok) return { state: { ...IDLE, message: check.error } };
  return { state: IDLE, done: { corners, wkt: cornersToWkt(corners), areaKm2: check.areaKm2 } };
}

/** An area as shown: `12.4 km²`, or whole km² from 100. */
export function showKm2(n: number): string {
  return `${n >= 100 ? Math.round(n) : n.toFixed(1)} km²`;
}
