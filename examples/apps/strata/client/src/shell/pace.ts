import { formatDuration } from "../../../server/timing";

/**
 * Where the talk is against its critical path: the plan says `critical - left` seconds should be spent by the step in view, and
 * `used` have been. Over the plan is behind, under it is ahead.
 */
export function paceStatus(used: number, critical: number, left: number): { kind: "ahead" | "behind" | "on"; seconds: number } {
  const planned = critical - left;
  if (used > planned) return { kind: "behind", seconds: used - planned };
  if (used < planned) return { kind: "ahead", seconds: planned - used };
  return { kind: "on", seconds: 0 };
}

/** The presenter menu's words for it: "2:05 behind", "4:10 ahead" or "on pace". */
export function paceWords(used: number, critical: number, left: number): string {
  const s = paceStatus(used, critical, left);
  return s.kind === "on" ? "on pace" : `${formatDuration(s.seconds)} ${s.kind}`;
}
