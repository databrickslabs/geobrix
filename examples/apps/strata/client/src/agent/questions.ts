// The questions of the Genie Agent and the words around them: the statuses Genie reports, the start question, the chips, the follow-up for a lease,
// the count line under the table. Pure; the dock's conversation (GenieConversation.tsx) uses them.
import { LAYER_LABELS } from "../map/layers";
import { SUBJECTS } from "./fit";
import type { GenieAnswer } from "../queries/genie";
import type { AgentQuestion } from "../shell/types";
import { alreadyShown } from "./shown";

export const STATUS_TEXT: Record<string, string> = {
  FETCHING_METADATA: "Reading the table descriptions",
  FILTERING_CONTEXT: "Picking the tables that matter",
  ASKING_AI: "Writing the SQL",
  PENDING_WAREHOUSE: "Waiting for the warehouse",
  EXECUTING_QUERY: "Running the query",
};

export function statusText(s: string): string {
  return STATUS_TEXT[s] ?? s.toLowerCase().replace(/_/g, " ");
}

/** The follow-up question for a lease: the template's `{lease}` is the name the switch shows, such as "Lease B: Pecos breaks". */
export function leaseQuestion(template: string, leaseName: string): string {
  return template.replace("{lease}", leaseName);
}

/** The follow-up's note, told with the answer of the follow-up question itself (the prompt for any lease) and with no other: never beside its button, a chip's answer, or a typed question's. */
export function followupNoteFor(followup: { prompt: string; note: string } | undefined, question: string | null, leaseLabels: readonly string[]): string | undefined {
  if (!followup || question === null) return undefined;
  return leaseLabels.some((l) => leaseQuestion(followup.prompt, l) === question.trim()) ? followup.note : undefined;
}

/** The questions the panel offers as chips, in the talk's order; those of the scale tier only where it is built. With `layers`, only those whose layers the step draws (the Genie step passes none, and offers all). */
export function chipQuestions(all: AgentQuestion[], scale: boolean, layers?: readonly string[], answers?: readonly string[]): AgentQuestion[] {
  return all.filter((q) => (q.tier !== "scale" || scale) && (layers === undefined || (fits(q, layers) && !alreadyShown(q, answers))));
}

/** What a gauge chip says when it is off. */
export const NEEDS_GAUGES_TIP = "Needs gauge readings: run the telemetry replay first";

/** Whether the workspace has gauge readings: the rows of the serving table of the gauges, or null while they are not known (a chip is not held off for that). */
export function haveGauges(s: { status: string; rows: unknown[] }): boolean | null {
  return s.status === "ready" ? s.rows.length > 0 : null;
}

/** Whether a chip is off for want of gauge readings: its question reads the gauges' telemetry, and the workspace has none. */
export function lacksGauges(q: Pick<AgentQuestion, "needs">, have: boolean | null): boolean {
  return q.needs === "gauges" && have === false;
}

/**
 * The text the box starts with: the first of the questions the content names as the start whose chip shows, and whose gauge readings are there where it reads them
 * (a list is a fallback order, `[q1, q12, q3]`: the gauge question, the scale tier's, a question of the static tables).
 * Readings not known yet (`null`, while the serving table of the gauges loads, minutes on a cold warehouse) count as there, as they do for the chips: the box starts with the gauge
 * question from the first paint, and falls back only where the readings are known to be absent (`false`; left out, they are taken as absent).
 */
export function startQuestion(all: AgentQuestion[], start: string | string[] | undefined, scale = false, gauges: boolean | null = false): string {
  const shown = chipQuestions(all, scale);
  for (const id of Array.isArray(start) ? start : start === undefined ? [] : [start]) {
    const q = shown.find((x) => x.id === id);
    if (q && (q.needs !== "gauges" || gauges !== false)) return q.text;
  }
  return "";
}

/** The count line under the table: the rows shown, and of how many when Genie cut the answer. */
export function rowsNote(a: Pick<GenieAnswer, "rows" | "totalRows" | "truncated">): string {
  const shown = a.rows.length === 1 ? "1 row" : `${a.rows.length} rows`;
  return a.truncated && a.totalRows ? `First ${shown} of ${a.totalRows}` : shown;
}

/** The line for an answer that has no query to show: Genie's own words where it sent any, else this. */
export const NO_QUERY = "Genie did not write a query for this question.";

/** An answer that came back with no query: only words, suggested questions, or nothing. (A query that returned no rows has its SQL and columns.) */
export function hasNoQuery(a: GenieAnswer | null): boolean {
  return a !== null && !a.error && !a.sql && a.columns.length === 0 && (a.results?.length ?? 0) === 0;
}

/** The question a text is, when it is one of the chips' (typed or filled: the words decide). */
export function questionOf(all: AgentQuestion[], text: string): AgentQuestion | undefined {
  return all.find((q) => q.text === text.trim());
}

// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// Suggestions: the validated questions ranked by the map in view

/** The Suggestions list shows at least this many questions (the general ones fill what the map does not name) and at most this many. */
export const SUGGEST_MIN = 3;
export const SUGGEST_MAX = 5;

/** A layer of a step that stands for another in the questions' tags: the basin's relief is the relief, a lease's wells are the wells. */
const FAMILY: Record<string, string> = SUBJECTS.families;
export const tagOf = (layer: string): string => FAMILY[layer] ?? layer;

/** A question with no tags is about the basin as a whole: it fits where the step draws the basin's own ground, the counties or the relief. */
const BASIN_CONTEXT = ["counties", "relief"];

/** The layers on a map as one name, in the order the layers do not matter: sorted and each once, the Genie answer's temporary layer left out (it is not a layer of the map). */
export const layerSetKey = (layers: readonly string[]): string => [...new Set(layers.filter((l) => l !== "answer"))].sort().join(",");

/** The layers of a step as the questions' tags name them: the layers it draws and shows, each by its family. */
export const tagsDrawn = (layers: readonly string[]): Set<string> => new Set(layers.map(tagOf));

/** Whether the step draws what the question is about: every layer it requires (all its layers when it names none), or, with no tags, the basin's own ground. */
export function fits(q: Pick<AgentQuestion, "layers" | "requires">, layers: readonly string[]): boolean {
  const drawn = tagsDrawn(layers);
  const need = q.requires ?? q.layers ?? [];
  return need.length === 0 ? BASIN_CONTEXT.some((t) => drawn.has(t)) : need.every((t) => drawn.has(t));
}

export interface SuggestOptions {
  /** The layers the step in view draws and shows. */
  layers: readonly string[];
  /** Off the Genie step: only the questions whose layers the step draws are offered, and no general question fills the list. On the Genie step every question is offered. */
  restrict?: boolean;
  /** The figures the step's card already shows (acts.yaml `answers`): off the Genie step, a question that asks only for them is not offered. */
  answers?: readonly string[];
  /** The scale tier is built here. */
  scale: boolean;
  /** Whether the workspace has gauge readings; null while it is not known (a question is not held off for that). */
  gauges: boolean | null;
  /** The question whose conversation is open (the last opener) and whether a conversation is open: a follow-up needs its parent's. */
  opener: string | null;
  conversation: boolean;
  /** The texts of the questions the recording holds, in recorded mode with a recording that says; null otherwise. */
  recorded: ReadonlySet<string> | null;
  /** The ids that fill the list, strongest first (`general` of the agent's content). */
  general?: readonly string[];
}

export interface Suggested {
  question: AgentQuestion;
  /** The layers of the step that this question is about. */
  matched: string[];
}

export interface Suggestions {
  items: Suggested[];
  /** The step's layers the shown questions are about, the one most of them are about first. Empty for a list of general questions only. */
  layers: string[];
}

/** Whether a question can be asked now: the chips' gates (the follow-up's parent, the gauge readings, the scale tier) and, in a recording, the recording's questions. */
export function askable(q: AgentQuestion, o: Pick<SuggestOptions, "scale" | "gauges" | "opener" | "conversation" | "recorded">, all: AgentQuestion[] = []): boolean {
  if (q.tier === "scale" && !o.scale) return false;
  if (lacksGauges(q, o.gauges)) return false;
  if (q.follows !== undefined && !(o.opener === q.follows && o.conversation)) return false;
  if (o.recorded === null) return true;
  // A follow-up is asked inside its parent's conversation, whose id is the recording's own: the recording holds it when it holds the parent.
  const asked = q.follows !== undefined ? (all.find((p) => p.id === q.follows) ?? q) : q;
  return o.recorded.has(asked.text);
}

/**
 * Three to five of the questions: those that are about the layers the step draws first, the one with most of them on top (then the one whose tags the map covers
 * most, then the talk's order), and the general questions to fill what is free up to three.
 */
export function suggestQuestions(all: AgentQuestion[], o: SuggestOptions): Suggestions {
  const drawn = o.layers.map((l) => ({ layer: l, tag: tagOf(l) }));
  const tags = new Set(drawn.map((d) => d.tag));
  const open = all.filter((q) => askable(q, o, all) && (!o.restrict || (fits(q, o.layers) && !alreadyShown(q, o.answers))));
  const ranked = open
    .map((q, order) => {
      const t = q.layers ?? [];
      const hit = t.filter((x) => tags.has(x));
      return { q, hit, share: t.length ? hit.length / t.length : 0, order };
    })
    .filter((r) => r.hit.length > 0)
    .sort((a, b) => b.hit.length - a.hit.length || b.share - a.share || a.order - b.order)
    .slice(0, SUGGEST_MAX);
  const items: Suggested[] = ranked.map((r) => ({ question: r.q, matched: drawn.filter((d) => r.hit.includes(d.tag)).map((d) => d.layer) }));
  if (items.length < SUGGEST_MIN && !o.restrict) {
    const have = new Set(items.map((i) => i.question.id));
    for (const id of o.general ?? []) {
      const q = open.find((x) => x.id === id);
      if (q && !have.has(q.id)) {
        items.push({ question: q, matched: [] });
        have.add(q.id);
        if (items.length >= SUGGEST_MIN) break;
      }
    }
  }
  // The layers the header names: how many of the shown questions are about each, most first, in the step's own order among equals.
  const weight = new Map<string, number>();
  for (const i of items) for (const l of new Set(i.matched)) weight.set(l, (weight.get(l) ?? 0) + 1);
  const layers = [...weight.keys()].sort((a, b) => weight.get(b)! - weight.get(a)! || o.layers.indexOf(a) - o.layers.indexOf(b));
  return { items, layers };
}

/** A legend title as it reads inside a sentence: its first letter in lower case, unless the title carries a name or an acronym of its own. */
export function inSentence(label: string): string {
  return /^[A-Z][a-z]/.test(label) && !/[A-Z]/.test(label.slice(1)) ? label[0].toLowerCase() + label.slice(1) : label;
}

/** "a", "a and b", "a, b and c". */
export function andList(words: string[]): string {
  return words.length <= 1 ? (words[0] ?? "") : `${words.slice(0, -1).join(", ")} and ${words[words.length - 1]}`;
}

/** The line the lists say when no question fits the map. */
export const NONE_FIT = "No checked question fits this map yet.";

/** The line over the list: the layers the questions are about, in the legend's words, "For wells, pipelines and new ground on this map". */
export function suggestHeader(s: Suggestions): string {
  if (s.layers.length === 0) return "General questions about the data";
  return `For ${andList(s.layers.slice(0, 3).map((l) => inSentence(LAYER_LABELS[l] ?? l)))} on this map`;
}
