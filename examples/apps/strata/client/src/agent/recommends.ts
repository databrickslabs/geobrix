// What Genie recommends for a map: the questions the pre-show asked the Genie space and checked (`GET /api/genie/recommends?step=<id>`), kept for the session so
// the dock shows them at once; and the words a fresh ask for ideas uses (the same the pre-show used).
import { useEffect, useState, useSyncExternalStore } from "react";
import { clientCaches } from "../cache/registry";
import { LAYER_LABELS } from "../map/layers";
import { recording } from "../recording";
import type { AgentQuestion } from "../shell/types";
import { namesAsk } from "./aliases";
import { PLACE_TAGS, shownTags, SUBJECTS } from "./fit";
import { andList, chipQuestions, tagOf } from "./questions";

/** One vetted question, as the server sends it. */
export interface VettedQuestion {
  question: string;
  /** How long Genie took to answer it when it was checked. */
  seconds: number;
  rows: number;
  /** Its rows have a place the map knows. */
  draws: boolean;
  role: string | null;
}

export interface Recommends {
  step: string;
  generatedAt: string | null;
  prompt: string | null;
  titles: string[];
  area: string | null;
  vetted: VettedQuestion[];
}

/** The map's area in the words of a fresh ask when the pre-show did not name one for the step. */
export const DEFAULT_AREA = "the Permian Basin";

/** What the prompt tells Genie about a map besides what it shows: what the questions must be about, the chips the app already asks, and the figures its card shows. */
export interface Steer {
  /** What the questions must be about (none on the Genie step, which offers everything). */
  subjects: string[];
  /** The name of the step's lease, where it has one. */
  lease: string | null;
  /** The short labels of the chips that fit the map: Genie is asked not to suggest them. */
  asked: string[];
  /** The figures the step's card shows, in words. */
  shown: string[];
  /** An example of a question whose answer lists places the map can draw, for a subject the step shows; null when it shows none of them. */
  draws: string | null;
}

/** The most chips named to Genie as questions the app already asks. */
export const STEER_ASKED = 4;
/** Genie answers a question that says `near` with a question back: it is not said to it, even in the name of a chip. */
const noNear = (text: string): string => text.replace(/\bnear\b/gi, (m) => (m[0] === "n" ? "close to" : "Close to"));

/** The steer for a step: its figures (`answers`), its lease (an id of the data, or `both` where the presenter switches it), the layers it draws and the curated questions. */
export function steerOf(step: { answers?: readonly string[]; lease?: string }, layers: readonly string[], all: AgentQuestion[], full = false): Steer {
  const shown = shownTags({ layers, lease: step.lease, full });
  const leaseTag = step.lease ? SUBJECTS.leases[step.lease] : undefined;
  return {
    subjects: full ? [] : Object.keys(SUBJECTS.words).filter((t) => shown.has(t) && !PLACE_TAGS.includes(t)).map((t) => SUBJECTS.names[t]),
    lease: leaseTag ? SUBJECTS.names[leaseTag] : null,
    asked: chipQuestions(all, true, full ? undefined : layers, step.answers).map((q) => noNear(q.label)).slice(0, STEER_ASKED),
    shown: (step.answers ?? []).map((k) => k.replace(/_/g, " ")),
    draws: Object.entries(SUBJECTS.draws).find(([tag]) => shown.has(tag))?.[1] ?? null,
  };
}

/** The sentences that steer Genie to questions the app does not already ask, and to answers the map can draw (the pre-show's vetting says the same words). */
export function steerText(steer?: Steer): string {
  if (!steer) return "";
  let out = "";
  if (steer.subjects.length > 0) out += ` Every question must be about ${andList(steer.subjects)}${steer.lease ? `, on ${steer.lease}` : ""}.`;
  if (steer.asked.length > 0) out += ` Don't suggest these, the app already asks them: ${steer.asked.join("; ")}.`;
  if (steer.shown.length > 0) out += ` Don't ask for these, the map shows them: ${steer.shown.join("; ")}.`;
  // The answers the map can draw are those that list places (a name with a location, a pad, a cell), so the ask says to prefer them.
  out += ` Prefer answers listing mappable places${steer.draws ? `, like "${steer.draws}"` : ""}.`;
  return out;
}

/** The most words an ask for ideas has: Genie answers a short ask better, so the chips named as questions to leave out give way before the rest. */
export const MAX_PROMPT_WORDS = 120;

/** `build(steer)` with the last of the chips it names left out, one at a time, until it is within MAX_PROMPT_WORDS (at least one chip stays). */
function within(build: (steer?: Steer) => string, steer?: Steer): string {
  let s = steer;
  let text = build(s);
  while (s && s.asked.length > 1 && text.split(/\s+/).length > MAX_PROMPT_WORDS) {
    s = { ...s, asked: s.asked.slice(0, -1) };
    text = build(s);
  }
  return text;
}

/** The ask for ideas: the layers of the map, its area, and what is wanted, with the steer. The pre-show's vetting uses the same words (lakeflow `verify/genie_recommends.py`). */
export function recommendPrompt(titles: readonly string[], area: string = DEFAULT_AREA, steer?: Steer): string {
  return within((s) => `This map shows ${andList([...titles])} over ${area}. Suggest three specific questions, naming places or numbers, each answerable with one query.${steerText(s)}${namesAsk(titles, area)}`, steer);
}

/** The legend titles of some layers, one for each kind of layer (the photo of the two counties is the photo; the shaded relief of the basin and of the counties are one relief). */
export function titlesOf(layers: readonly string[]): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const l of layers) {
    const kind = tagOf(l);
    if (seen.has(kind)) continue;
    seen.add(kind);
    out.push(LAYER_LABELS[l] ?? l);
  }
  return out;
}

/** The same ask in other words: Genie suggests nothing to some wordings of it on a map of rasters, and something to this one. */
export function recommendAltPrompt(titles: readonly string[], area: string = DEFAULT_AREA, steer?: Steer): string {
  return within((s) => `This map shows ${andList([...titles])} over ${area}. What are three specific data questions I could ask about it, naming places or numbers, that you can each answer with one query?${steerText(s)}${namesAsk(titles, area)}`, steer);
}

/**
 * The asks for fresh ideas, in turn, the second only when no idea of the first fits the map: the step's own words (the pre-show's, steered, where it asked) and the same
 * in other words. Genie's suggestions vary from ask to ask, and it gives none to some maps of rasters in the first wording, so a single ask is not enough; no more than two.
 * `changed`: the layers on the map are not the step's own, so the words are made from them.
 */
export function freshPrompts(layers: readonly string[], d: Pick<Recommends, "prompt" | "titles" | "area"> | null, steer?: Steer, changed = false): string[] {
  // With the layers on the map not the step's own, the pre-show's prompt and titles are about another map: the ask is made of the layers now, in the step's area.
  if (changed) d = d ? { prompt: null, titles: [], area: d.area } : null;
  const titles = d && d.titles.length > 0 ? d.titles : titlesOf(layers.filter((l) => l !== "answer"));
  const area = d?.area ?? DEFAULT_AREA;
  const primary = d?.prompt ?? recommendPrompt(titles, area, steer);
  return [primary, recommendAltPrompt(titles, area, steer)];
}

const isVetted = (v: unknown): v is VettedQuestion => {
  const o = v as Partial<VettedQuestion> | null;
  return !!o && typeof o.question === "string" && o.question.trim() !== "" && typeof o.seconds === "number" && typeof o.rows === "number" && typeof o.draws === "boolean";
};

export const noRecommends = (step: string): Recommends => ({ step, generatedAt: null, prompt: null, titles: [], area: null, vetted: [] });

/** The vetted set of a step, or the empty set when the server has none or cannot say. */
export async function fetchRecommends(step: string, doFetch: typeof fetch = (...a) => fetch(...a), signal?: AbortSignal): Promise<Recommends> {
  try {
    const res = await doFetch(`/api/genie/recommends?step=${encodeURIComponent(step)}`, { signal });
    if (!res.ok) return noRecommends(step);
    const j = (await res.json()) as Partial<Recommends>;
    return {
      step,
      generatedAt: typeof j.generatedAt === "string" ? j.generatedAt : null,
      prompt: typeof j.prompt === "string" ? j.prompt : null,
      titles: Array.isArray(j.titles) ? j.titles.filter((t): t is string => typeof t === "string") : [],
      area: typeof j.area === "string" ? j.area : null,
      vetted: Array.isArray(j.vetted) ? j.vetted.filter(isVetted).slice(0, 3) : [],
    };
  } catch {
    return noRecommends(step);
  }
}

// One read for each step, live or recorded and whichever recording: the dock asks when a step with a map comes into view, and the panel reads the same answer.
const kept = new Map<string, Promise<Recommends>>();
clientCaches.register("genie.recommends", "what Genie recommends for each step, read once for the session (the dock's Genie recommends list)", () => {
  const n = kept.size;
  kept.clear();
  return n;
}, { fixed: true });
const keyOf = (step: string): string => {
  const r = recording.get();
  return `${r.mode}:${r.name ?? ""}:${step}`;
};

/** Starts the read for a step (a no-op when it is under way or done) and returns it. */
export function prefetchRecommends(step: string, doFetch?: typeof fetch): Promise<Recommends> {
  const k = keyOf(step);
  let p = kept.get(k);
  if (!p) {
    p = fetchRecommends(step, doFetch);
    kept.set(k, p);
  }
  return p;
}

/** For tests: forget what was read. */
export function forgetRecommends(): void {
  kept.clear();
}

export type RecommendsState = { status: "loading"; data: null } | { status: "ready"; data: Recommends };

/** The vetted set of the step in view: loading until the read ends, then ready (an empty set when there is none). */
export function useRecommends(step: string): RecommendsState {
  const [state, setState] = useState<{ key: string; data: Recommends } | null>(null);
  // Live or recorded changes what the server answers: the read is made again.
  useSyncExternalStore(recording.subscribe, recording.get);
  const key = keyOf(step);
  useEffect(() => {
    let live = true;
    void prefetchRecommends(step).then((data) => {
      if (live) setState({ key, data });
    });
    return () => {
      live = false;
    };
  }, [step, key]);
  return state && state.key === key ? { status: "ready", data: state.data } : { status: "loading", data: null };
}
