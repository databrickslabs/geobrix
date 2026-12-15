// The cut of the talk: which steps the presenter hides for this audience or time slot. Hiding is presentation only (the steps, the data and what each
// step does stay as they are), so the model is a set of hidden step ids and the talk shown is the script less those. A topic is hidden when all its
// steps are. Ids are what is kept (the cut, the presets); a link carries the names the viewer reads (?cut=raster/micro-relief,telemetry).
import { derivedMinutes, formatDuration, totalSeconds, type Seconds } from "../../../server/timing";
import { slug } from "./slug";
import { labelOf, type Act } from "./types";

export interface Cut {
  readonly hidden: ReadonlySet<string>;
}

export const NO_CUT: Cut = { hidden: new Set() };

/** A cut kept by name in the Tailor dialog. */
export interface Preset {
  name: string;
  hidden: string[];
}

export type TopicState = "on" | "off" | "mixed";

/** A step's place in a list of topics: the topic's id and the step's index in it. */
export interface Position {
  act: string;
  step: number;
}

const cutOf = (ids: Iterable<string>): Cut => ({ hidden: new Set(ids) });

/** Every step id of the talk, in its running order. */
export const stepIds = (acts: Act[]): string[] => acts.flatMap((a) => a.steps.map((s) => s.id));

/** Whether the cut hides every step: such a cut is never applied, so the stage always has a step. */
export function hidesAll(acts: Act[], cut: Cut): boolean {
  return acts.every((a) => a.steps.every((s) => cut.hidden.has(s.id)));
}

/** A cut from kept or linked ids: an id the talk does not have (a removed step) is dropped, and a cut that would hide everything is no cut. */
export function normalizeCut(acts: Act[], ids: Iterable<string>): Cut {
  const known = new Set(stepIds(acts));
  const cut = cutOf([...ids].filter((id) => known.has(id)));
  return cut.hidden.size === 0 || hidesAll(acts, cut) ? NO_CUT : cut;
}

/** The talk as it is shown: hidden steps out, empty topics out, the order kept. A topic that lost no step is the same object. */
export function applyCut(acts: Act[], cut: Cut): Act[] {
  if (cut.hidden.size === 0 || hidesAll(acts, cut)) return acts;
  const out: Act[] = [];
  for (const a of acts) {
    const steps = a.steps.filter((s) => !cut.hidden.has(s.id));
    if (steps.length === a.steps.length) out.push(a);
    else if (steps.length > 0) out.push({ ...a, steps, minutes: derivedMinutes({ ...a, steps }) });
  }
  return out;
}

export function topicState(act: Act, cut: Cut): TopicState {
  const hidden = act.steps.filter((s) => cut.hidden.has(s.id)).length;
  return hidden === 0 ? "on" : hidden === act.steps.length ? "off" : "mixed";
}

export function setStep(cut: Cut, id: string, shown: boolean): Cut {
  const next = new Set(cut.hidden);
  if (shown) next.delete(id);
  else next.add(id);
  return { hidden: next };
}

export function setTopic(act: Act, cut: Cut, shown: boolean): Cut {
  const next = new Set(cut.hidden);
  for (const s of act.steps) {
    if (shown) next.delete(s.id);
    else next.add(s.id);
  }
  return { hidden: next };
}

/** "Only": this topic alone is shown. */
export function onlyTopic(acts: Act[], actId: string): Cut {
  return cutOf(acts.filter((a) => a.id !== actId).flatMap((a) => a.steps.map((s) => s.id)));
}

export function positionOf(acts: Act[], stepId: string): Position | null {
  for (const a of acts) {
    const i = a.steps.findIndex((s) => s.id === stepId);
    if (i >= 0) return { act: a.id, step: i };
  }
  return null;
}

/**
 * Where the talk goes for a step that is not shown: the first shown step after it in the running order of the whole script (or the step itself, with
 * `inclusive`), else the last shown one before it; for a step the script does not have, the first shown step.
 */
export function nearestShown(all: Act[], shown: Act[], stepId: string, inclusive = false): Position {
  const order = stepIds(all);
  const at = order.indexOf(stepId);
  if (at >= 0) {
    for (let i = inclusive ? at : at + 1; i < order.length; i++) {
      const p = positionOf(shown, order[i]);
      if (p) return p;
    }
    for (let i = at - 1; i >= 0; i--) {
      const p = positionOf(shown, order[i]);
      if (p) return p;
    }
  }
  return { act: shown[0].id, step: 0 };
}

/** The cut in the words of a link: a hidden topic as `<topic>`, a hidden step as `<topic>/<label>`, in the running order, comma-joined. */
export function encodeCut(acts: Act[], cut: Cut): string {
  const items: string[] = [];
  for (const a of acts) {
    const st = topicState(a, cut);
    if (st === "off") items.push(a.id);
    else if (st === "mixed") for (const s of a.steps) if (cut.hidden.has(s.id)) items.push(`${a.id}/${slug(labelOf(s))}`);
  }
  return items.join(",");
}

/** A link's `?cut=` read back: the cut, the items the talk does not have (as they were written), and whether it asked to hide everything. */
export function decodeCut(acts: Act[], param: string): { cut: Cut; unknown: string[]; everything: boolean } {
  const ids: string[] = [];
  const unknown: string[] = [];
  for (const raw of param.split(",")) {
    const item = raw.trim();
    if (!item) continue;
    const [t, l, extra] = item.split("/");
    const topic = acts.find((a) => a.id === slug(t));
    if (topic && l === undefined) {
      ids.push(...topic.steps.map((s) => s.id));
      continue;
    }
    const step = topic && extra === undefined && l ? topic.steps.find((s) => slug(labelOf(s)) === slug(l)) : undefined;
    if (step) ids.push(step.id);
    else unknown.push(item);
  }
  const cut = cutOf(ids);
  const everything = cut.hidden.size > 0 && hidesAll(acts, cut);
  return { cut: everything || cut.hidden.size === 0 ? NO_CUT : cut, unknown, everything };
}

/** Copy link: the page's address without its hash, its other params as they are, and the cut as `cut=` (none when nothing is hidden). */
export function cutLink(acts: Act[], cut: Cut, href: string): string {
  const u = new URL(href);
  u.searchParams.delete("cut");
  const rest = u.searchParams.toString();
  const items = encodeCut(acts, cut);
  const query = [rest, items ? `cut=${items}` : ""].filter(Boolean).join("&");
  return `${u.origin}${u.pathname}${query ? `?${query}` : ""}`;
}

/** The critical path and the full run of what the cut shows, and of the whole talk. */
export function cutTotals(acts: Act[], cut: Cut): { shown: Seconds; all: Seconds } {
  return { shown: totalSeconds(applyCut(acts, cut)), all: totalSeconds(acts) };
}

/** The dialog's quiet line: "28:05 critical · 34:05 full of 31:35 · 37:35". */
export function totalsLine(acts: Act[], cut: Cut): string {
  const t = cutTotals(acts, cut);
  return `${formatDuration(t.shown.critical)} critical · ${formatDuration(t.shown.full)} full of ${formatDuration(t.all.critical)} · ${formatDuration(t.all.full)}`;
}
