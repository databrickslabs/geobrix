// The talk's time: the seconds each step takes, and the two totals the presenter plans by.
//
// The critical path is every step that is not marked `skim`: the major points, in the time they take. The full run adds the
// skim steps, which are extra depth. An act's minutes are derived from its steps, never written by hand. This file is shared
// by the client (the presenter menu, the timer), the loader check, and `pnpm timing` (the rehearsal's dwell, against the plan).

export interface TimedStep {
  id: string;
  title?: string;
  kind?: string;
  /** The honest time to land the step, in seconds. */
  seconds?: number;
  skim?: boolean;
}

export interface TimedAct {
  id: string;
  title?: string;
  /** Not written in the act script any more: derived. A script that still has it must agree with the steps. */
  minutes?: number;
  steps: TimedStep[];
}

export interface Seconds {
  critical: number;
  full: number;
}

export const stepSeconds = (s: TimedStep): number => (typeof s.seconds === "number" && Number.isFinite(s.seconds) ? s.seconds : 0);

/** The critical path and the full run of a list of steps. */
export function sumSteps(steps: TimedStep[]): Seconds {
  let critical = 0;
  let full = 0;
  for (const s of steps) {
    full += stepSeconds(s);
    if (!s.skim) critical += stepSeconds(s);
  }
  return { critical, full };
}

export function actSeconds(act: TimedAct): Seconds {
  return sumSteps(act.steps);
}

export function totalSeconds(acts: TimedAct[]): Seconds {
  return acts.reduce<Seconds>((t, a) => {
    const s = actSeconds(a);
    return { critical: t.critical + s.critical, full: t.full + s.full };
  }, { critical: 0, full: 0 });
}

/** The act's minutes, derived from its steps (the full run, to the nearest minute). */
export const derivedMinutes = (act: TimedAct): number => Math.round(actSeconds(act).full / 60);

/**
 * The critical-path time still to come, from the step in view: this step (if it is on the path) and every step on the path after
 * it, across the acts. A step passed is spent, whatever the clock says.
 */
export function criticalLeft(acts: TimedAct[], actId: string, stepIdx: number): number {
  let left = 0;
  let seen = false;
  for (const a of acts) {
    for (let i = 0; i < a.steps.length; i++) {
      if (a.id === actId && i === stepIdx) seen = true;
      if (seen && !a.steps[i].skim) left += stepSeconds(a.steps[i]);
    }
  }
  return left;
}

/** `m:ss`, or `h:mm:ss` from an hour. */
export function formatDuration(totalSeconds: number): string {
  const t = Math.max(0, Math.round(totalSeconds));
  const h = Math.floor(t / 3600);
  const m = Math.floor((t % 3600) / 60);
  const s = t % 60;
  const ss = String(s).padStart(2, "0");
  return h > 0 ? `${h}:${String(m).padStart(2, "0")}:${ss}` : `${m}:${ss}`;
}

/** What is wrong with the timing of an act script, in plain sentences: a step with no honest time, or a total written by hand that disagrees. */
export function checkTiming(acts: TimedAct[]): string[] {
  const problems: string[] = [];
  for (const a of acts) {
    for (const s of a.steps ?? []) {
      const sec = s.seconds;
      if (sec === undefined) problems.push(`step ${s.id ?? "?"}: needs seconds, the time it takes to land the step`);
      else if (!(typeof sec === "number" && Number.isInteger(sec) && sec > 0 && sec <= 900)) problems.push(`step ${s.id ?? "?"}: seconds must be a whole number from 1 to 900`);
    }
    if (a.minutes !== undefined && a.steps.every((s) => typeof s.seconds === "number")) {
      const want = derivedMinutes(a);
      if (a.minutes !== want) problems.push(`act ${a.id}: minutes is ${a.minutes}, but its steps add up to ${formatDuration(actSeconds(a).full)} (${want} min). Remove minutes: it is derived from the steps`);
    }
  }
  return problems;
}

// ---- The rehearsal's dwell, against the plan ----

/** One step's time on screen in a rehearsal, as the recording keeps it. */
export interface Dwell {
  act: string;
  step: string;
  /** Epoch ms. */
  entered: number;
  left: number;
}

/** The file route a dwell is kept under in a recording. */
export const DWELL_ROUTE = "/api/rehearse/dwell";

export interface TimingRow {
  act: string;
  step: string;
  title: string;
  skim: boolean;
  planned: number;
  /** Seconds on screen in the rehearsal, all visits added; null when the rehearsal never showed it. */
  rehearsed: number | null;
  visits: number;
}

export interface TimingReport {
  rows: TimingRow[];
  acts: { act: string; title: string; plannedCritical: number; plannedFull: number; rehearsedCritical: number; rehearsedFull: number; missing: number }[];
  plannedCritical: number;
  plannedFull: number;
  rehearsedCritical: number;
  rehearsedFull: number;
  /** Steps of the script the rehearsal never showed. */
  missing: string[];
  /** Dwell entries for a step the script does not have. */
  unknown: string[];
}

/** Planned against rehearsed seconds, step by step, and the critical-path total. A step visited twice counts both visits. */
export function timingReport(acts: TimedAct[], dwell: Dwell[]): TimingReport {
  const known = new Set(acts.flatMap((a) => a.steps.map((s) => `${a.id}/${s.id}`)));
  const spent = new Map<string, { ms: number; visits: number }>();
  const unknown = new Set<string>();
  for (const d of dwell) {
    const key = `${d.act}/${d.step}`;
    if (!known.has(key)) {
      unknown.add(key);
      continue;
    }
    const cur = spent.get(key) ?? { ms: 0, visits: 0 };
    cur.ms += Math.max(0, d.left - d.entered);
    cur.visits += 1;
    spent.set(key, cur);
  }
  const rows: TimingRow[] = [];
  for (const a of acts) {
    for (const s of a.steps) {
      const got = spent.get(`${a.id}/${s.id}`);
      rows.push({ act: a.id, step: s.id, title: s.title ?? s.id, skim: !!s.skim, planned: stepSeconds(s), rehearsed: got ? Math.round(got.ms / 1000) : null, visits: got?.visits ?? 0 });
    }
  }
  const sum = (rs: TimingRow[], f: (r: TimingRow) => number) => rs.reduce((n, r) => n + f(r), 0);
  const onPath = (r: TimingRow) => !r.skim;
  const acts2 = acts.map((a) => {
    const mine = rows.filter((r) => r.act === a.id);
    return {
      act: a.id,
      title: a.title ?? a.id,
      plannedCritical: sum(mine.filter(onPath), (r) => r.planned),
      plannedFull: sum(mine, (r) => r.planned),
      rehearsedCritical: sum(mine.filter(onPath), (r) => r.rehearsed ?? 0),
      rehearsedFull: sum(mine, (r) => r.rehearsed ?? 0),
      missing: mine.filter((r) => r.rehearsed === null && onPath(r)).length,
    };
  });
  return {
    rows,
    acts: acts2,
    plannedCritical: sum(rows.filter(onPath), (r) => r.planned),
    plannedFull: sum(rows, (r) => r.planned),
    rehearsedCritical: sum(rows.filter(onPath), (r) => r.rehearsed ?? 0),
    rehearsedFull: sum(rows, (r) => r.rehearsed ?? 0),
    missing: rows.filter((r) => r.rehearsed === null).map((r) => `${r.act}/${r.step}`),
    unknown: [...unknown],
  };
}

const pad = (s: string, n: number) => (s.length >= n ? s : s + " ".repeat(n - s.length));
const padL = (s: string, n: number) => (s.length >= n ? s : " ".repeat(n - s.length) + s);
const delta = (planned: number, got: number | null) => (got === null ? "" : `${got - planned >= 0 ? "+" : "-"}${formatDuration(Math.abs(got - planned))}`);

/** The report as the text `pnpm timing` prints. */
export function formatReport(r: TimingReport, name: string): string {
  const lines: string[] = [];
  lines.push(`Timing of the recording ${name}: planned against rehearsed, per step (m:ss). Skim steps are marked * and are not on the critical path.`);
  lines.push("");
  lines.push(`${pad("step", 24)}${padL("planned", 9)}${padL("rehearsed", 11)}${padL("diff", 8)}  visits`);
  let act = "";
  for (const row of r.rows) {
    if (row.act !== act) {
      act = row.act;
      const a = r.acts.find((x) => x.act === act)!;
      lines.push(`${a.title}  (critical path planned ${formatDuration(a.plannedCritical)}, rehearsed ${formatDuration(a.rehearsedCritical)})`);
    }
    const name2 = `  ${row.step}${row.skim ? " *" : ""}`;
    lines.push(`${pad(name2, 24)}${padL(formatDuration(row.planned), 9)}${padL(row.rehearsed === null ? "-" : formatDuration(row.rehearsed), 11)}${padL(delta(row.planned, row.rehearsed), 8)}  ${row.visits || ""}`);
  }
  lines.push("");
  lines.push(`Critical path: planned ${formatDuration(r.plannedCritical)}, rehearsed ${formatDuration(r.rehearsedCritical)} (${delta(r.plannedCritical, r.rehearsedCritical)})`);
  lines.push(`Full run:      planned ${formatDuration(r.plannedFull)}, rehearsed ${formatDuration(r.rehearsedFull)} (${delta(r.plannedFull, r.rehearsedFull)})`);
  const missing = r.missing.filter((m) => !r.rows.find((x) => `${x.act}/${x.step}` === m)?.skim);
  if (missing.length) lines.push(`Not shown in the rehearsal, so counted as 0: ${missing.join(", ")}`);
  if (r.unknown.length) lines.push(`Dwell for steps that are not in the script (ignored): ${r.unknown.join(", ")}`);
  return lines.join("\n");
}

/** The dwell entries of a recording, from the text of its `.d.json` files (each a capture: the dwell is its body, base64). Anything unreadable is skipped. */
export function dwellFromFiles(texts: string[]): Dwell[] {
  const out: Dwell[] = [];
  for (const t of texts) {
    try {
      const cap = JSON.parse(t) as { route?: string; body?: string };
      if (cap.route !== DWELL_ROUTE || typeof cap.body !== "string") continue;
      const d = JSON.parse(Buffer.from(cap.body, "base64").toString("utf8")) as Partial<Dwell>;
      if (typeof d.act === "string" && typeof d.step === "string" && Number.isFinite(d.entered) && Number.isFinite(d.left)) out.push({ act: d.act, step: d.step, entered: d.entered as number, left: d.left as number });
    } catch {
      // not a dwell: skip it
    }
  }
  return out.sort((a, b) => a.entered - b.entered);
}
