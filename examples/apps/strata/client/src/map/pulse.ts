// The pulse an answer makes when it lands on the map: its features flash twice in the highlight colour over about 1.2 s, then rest in the focus style. Pure: the
// intensity at a moment, and the width a flashing line or ring takes. The controller drives it with requestAnimationFrame (controller.ts `startPulse`).

/** How long the pulse runs, and how many times it beats. */
export const PULSE_MS = 1200;
export const PULSE_BEATS = 2;

/** The intensity (0 at rest, 1 at the top of a beat) `elapsed` ms into a pulse: two beats of a raised sine; 0 once it is over. */
export function pulseAt(elapsed: number, ms: number = PULSE_MS, beats: number = PULSE_BEATS): number {
  if (elapsed <= 0 || elapsed >= ms) return 0;
  const s = Math.sin((Math.PI * beats * elapsed) / ms);
  return s * s;
}

/** The factor a width or a radius takes at an intensity: 1 at rest, `1 + gain` at the top. */
export const pulseScale = (p: number, gain = 1.2): number => 1 + gain * p;

/** Whether a pulse is wanted: not with reduced motion, which keeps only the steady highlight. */
export const pulseWanted = (reducedMotion: boolean): boolean => !reducedMotion;
