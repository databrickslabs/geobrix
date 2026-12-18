import type { View } from "../shell/types";

/** How the camera gets from one view to the next. */
export interface CameraPlan {
  method: "none" | "jumpTo" | "flyTo";
  options: { center: [number, number]; zoom: number; pitch?: number; bearing?: number; duration?: number; essential?: boolean; curve?: number };
}

const MIN_MS = 700;
const MAX_MS = 3200;

/**
 * A flight takes longer the more zoom levels it crosses: 900 ms, 200 ms per level, and a little for the pan.
 * Basin (z7) to pad (z15) comes to about 2.5 s.
 */
export function flightDuration(from: View, to: View): number {
  const dz = Math.abs(to.zoom - from.zoom);
  const pan = Math.hypot(to.center[0] - from.center[0], to.center[1] - from.center[1]);
  const ms = 900 + 200 * dz + Math.min(1000, pan * 400);
  return Math.round(Math.min(MAX_MS, Math.max(MIN_MS, ms)));
}

function same(a: View, b: View): boolean {
  return (
    Math.abs(a.center[0] - b.center[0]) < 1e-6 &&
    Math.abs(a.center[1] - b.center[1]) < 1e-6 &&
    Math.abs(a.zoom - b.zoom) < 1e-6 &&
    (a.pitch ?? 0) === (b.pitch ?? 0) &&
    (a.bearing ?? 0) === (b.bearing ?? 0)
  );
}

/** What to do to move the camera. With reduced motion the camera jumps instead of flying. */
export function planCamera(from: View, to: View, reducedMotion: boolean): CameraPlan {
  const target = { center: to.center, zoom: to.zoom, pitch: to.pitch ?? 0, bearing: to.bearing ?? 0 };
  if (same(from, to)) return { method: "none", options: target };
  if (reducedMotion) return { method: "jumpTo", options: target };
  return { method: "flyTo", options: { ...target, duration: to.ease?.ms ?? flightDuration(from, to), essential: true, curve: 1.5 } };
}

export function prefersReducedMotion(): boolean {
  return typeof window !== "undefined" && typeof window.matchMedia === "function" && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
}
