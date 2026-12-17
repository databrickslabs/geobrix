// Whether a suggested question fits the map it is offered on: it must name something the step shows (a subject of a layer it draws, or its lease), and must not name a
// place or a kind of object the map does not draw (the cells of the screening, a lease that is not in view). A time phrase that means nothing on the map ("since the last
// flight") is made `since 2012` where the question is about new ground, and drops the question otherwise. The words are content/subjects.json; the pre-show vetting keeps a
// copy (lakeflow `verify/genie_recommends.py`, SUBJECTS) that a test holds equal, and applies the same rules before it asks a suggestion.
import subjects from "../../../content/subjects.json";

export interface Subjects {
  /** A layer that stands for another in the questions' tags. */
  families: Record<string, string>;
  /** The words a question uses for the subject of each layer family (lower case, as substrings). */
  words: Record<string, string[]>;
  /** How a prompt calls each subject. */
  names: Record<string, string>;
  /** How a prompt asks for a question that lists the places of a subject the map can draw, in the order it prefers them. */
  draws: Record<string, string>;
  /** The subjects a map either draws or does not: a question that names one the map does not draw is off the map. */
  only_where_shown: string[];
  /** The id of a lease in the data -> its tag. */
  leases: Record<string, string>;
  time: { vague: string; to: string };
}

export const SUBJECTS: Subjects = subjects;

/** What a lease holds, drawn with a step about it (LEASE_CONTENTS of map/layers.ts: its wells, the pipelines, the new ground). */
const LEASE_CONTENTS = ["lease_wells", "pipelines", "change"];
/** What a question names where it is, not what it is about: a lease or the counties. */
export const PLACE_TAGS = ["lease_a", "lease_b", "counties"];
const LABELS: Record<string, string> = { screening: "cells", lease_a: "Lease A", lease_b: "Lease B" };

const familyOf = (layer: string): string => SUBJECTS.families[layer] ?? layer;

/** The tags of the layers a question is about: those with a word in it. */
export function subjectsIn(text: string): Set<string> {
  const t = text.toLowerCase();
  return new Set(Object.entries(SUBJECTS.words).filter(([, ws]) => ws.some((w) => t.includes(w))).map(([tag]) => tag));
}

export interface MapShows {
  /** The layers the step draws. */
  layers: readonly string[];
  /** The step's lease (an id of the data: `hero`, `escarpment`), or both where the presenter switches it (`both`). */
  lease?: string;
  /** The Genie step offers every question: it shows everything. */
  full?: boolean;
}

/** What a step shows: the families of its layers, the lease's contents and the lease itself for a step about a lease, both leases where it draws them. */
export function shownTags(m: MapShows): Set<string> {
  if (m.full) return new Set(Object.keys(SUBJECTS.words));
  const layers = m.lease ? [...m.layers, ...LEASE_CONTENTS.filter((c) => !m.layers.includes(c))] : [...m.layers];
  const tags = new Set(layers.map(familyOf));
  if (layers.includes("leases") || m.lease === "both") {
    tags.add("lease_a");
    tags.add("lease_b");
  } else if (m.lease) {
    const t = SUBJECTS.leases[m.lease];
    if (t) tags.add(t);
  }
  return tags;
}

/** Why a question is not about this map, or null: it names a place or a kind of object the map does not draw, or nothing the map shows. */
export function offMap(question: string, shown: ReadonlySet<string>): string | null {
  const mentioned = subjectsIn(question);
  const off = [...mentioned].filter((t) => SUBJECTS.only_where_shown.includes(t) && !shown.has(t)).sort();
  if (off.length > 0) return `names ${LABELS[off[0]] ?? off[0]}, which this map does not show`;
  return [...mentioned].some((t) => shown.has(t)) ? null : "names nothing this map shows";
}

/** The question with a time phrase that means nothing on the map made `since 2012` when it is about new ground (the change is 2012 to 2024), or null when it is not. */
export function anchorTime(question: string): string | null {
  const vague = new RegExp(SUBJECTS.time.vague, "gi");
  if (!vague.test(question)) return question;
  return subjectsIn(question).has("change") ? question.replace(new RegExp(SUBJECTS.time.vague, "gi"), SUBJECTS.time.to) : null;
}

/** A suggested question for this map: its time phrase fixed, then kept only when it fits; null when it is dropped. */
export function fitQuestion(question: string, m: MapShows): string | null {
  const fixed = anchorTime(question);
  return fixed !== null && offMap(fixed, shownTags(m)) === null ? fixed : null;
}
