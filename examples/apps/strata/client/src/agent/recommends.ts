// What Genie recommends for a map: the questions the pre-show asked the Genie space and checked (`GET /api/genie/recommends?step=<id>`), kept for the session so
// the dock shows them at once; and the words a fresh ask for ideas uses (the same the pre-show used).
import { useEffect, useState, useSyncExternalStore } from "react";
import { clientCaches } from "../cache/registry";
import { LAYER_LABELS } from "../map/layers";
import { recording } from "../recording";
import { namesAsk } from "./aliases";
import { andList, tagOf } from "./questions";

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

/** The ask for ideas: the layers of the map, its area, and what is wanted. The pre-show's vetting uses the same words (lakeflow `verify/genie_recommends.py`). */
export function recommendPrompt(titles: readonly string[], area: string = DEFAULT_AREA): string {
  return `This map shows ${andList([...titles])} over ${area}. Suggest three specific questions, naming places or numbers, each answerable with one query.${namesAsk(titles, area)}`;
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
export function recommendAltPrompt(titles: readonly string[], area: string = DEFAULT_AREA): string {
  return `This map shows ${andList([...titles])} over ${area}. What are three specific data questions I could ask about it, naming places or numbers, that you can each answer with one query?${namesAsk(titles, area)}`;
}

/**
 * The asks for fresh ideas, in turn, each only when Genie suggested nothing to the one before: the step's own words (the pre-show's, where it asked), the same in other
 * words, and that again. Genie's suggestions vary from ask to ask, and it gives none to some maps of rasters in the first wording, so a single ask is not enough.
 */
export function freshPrompts(layers: readonly string[], d: Pick<Recommends, "prompt" | "titles" | "area"> | null): string[] {
  const titles = d && d.titles.length > 0 ? d.titles : titlesOf(layers.filter((l) => l !== "answer"));
  const area = d?.area ?? DEFAULT_AREA;
  const primary = d?.prompt ?? recommendPrompt(titles, area);
  const alt = recommendAltPrompt(titles, area);
  return [primary, alt, alt];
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
