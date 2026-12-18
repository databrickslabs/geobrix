// Whether a suggested question repeats one the dock already offers on a step: a curated chip, a vetted Genie recommend, or the follow-up. It does when its words are the
// same, when the words that carry its meaning are mostly the same (content/similarity.json), or when it asks for a figure of a chip or names the whole table family of a
// chip (the chip's `figures` and `layers`, the subjects of fit.ts). The pre-show vetting holds the same rules for a suggestion (lakeflow `verify/genie_recommends.py`:
// repeat_of and meaning_repeat); a test keeps the word tables equal.
import similarity_ from "../../../content/similarity.json";
import type { AgentQuestion } from "../shell/types";
import { PLACE_TAGS, subjectsIn } from "./fit";
import { figuresIn, type FigureTable } from "./shown";

const SIMILAR = similarity_ as { stop: string[]; synonyms: Record<string, string>; containment: number; jaccard: number; min_shared: number };
const STOP = new Set(SIMILAR.stop);
const SYNONYM_TARGETS = new Set(Object.values(SIMILAR.synonyms));

/** The words of a text as a plain sentence: lower case, runs of anything else one space. */
export const normalised = (text: string): string => text.toLowerCase().replace(/[^a-z0-9]+/g, " ").trim();

/** A word with its plural and its `ing` or `ed` taken off (a light stem), and the words the table joins made one. */
function stem(word: string): string {
  let w = SIMILAR.synonyms[word] ?? word;
  if (SYNONYM_TARGETS.has(w)) return w;
  if (w.endsWith("ies") && w.length > 4) w = `${w.slice(0, -3)}y`;
  else if (/(ches|shes|xes|sses)$/.test(w)) w = w.slice(0, -2);
  else if (w.endsWith("s") && !/(ss|us)$/.test(w) && w.length > 3) w = w.slice(0, -1);
  for (const suffix of ["ing", "ed"]) {
    if (w.endsWith(suffix) && w.length - suffix.length >= 4) {
      w = w.slice(0, -suffix.length);
      break;
    }
  }
  return SIMILAR.synonyms[w] ?? w;
}

/** The words of a question that carry its meaning: lower case, stop words and places out, a light stem, synonyms joined (pad, patch, new ground). */
export function contentWords(text: string): Set<string> {
  const t = text.toLowerCase().replace(/huc[\s-]*\d*/g, "huc").replace(/new mexico/g, " ");
  const out = new Set<string>();
  for (const w of t.match(/[a-z0-9]+/g) ?? []) {
    if (STOP.has(w) || (w.length <= 1 && !/\d/.test(w))) continue;
    const s = stem(w);
    if (s) out.add(s);
  }
  return out;
}

/** `[shared, containment, jaccard]` of the content words of `a` against `b`: containment is the share of `a`'s words that `b` has. */
export function similarity(a: string, b: string): [number, number, number] {
  const wa = contentWords(a);
  const wb = contentWords(b);
  const shared = [...wa].filter((w) => wb.has(w)).length;
  return [shared, shared / Math.max(1, wa.size), shared / Math.max(1, new Set([...wa, ...wb]).size)];
}

/** The offered question this one repeats by its text or by its words, or null; of several the closest wins. */
export function repeatedOffer(question: string, offered: readonly string[]): string | null {
  const q = normalised(question);
  let best: string | null = null;
  let score: [number, number] = [0, 0];
  for (const text of offered) {
    if (q === normalised(text)) return text;
    const [shared, containment, jaccard] = similarity(question, text);
    const close = shared >= SIMILAR.min_shared && (containment >= SIMILAR.containment || jaccard >= SIMILAR.jaccard);
    if (close && (containment > score[0] || (containment === score[0] && jaccard > score[1]))) {
      best = text;
      score = [containment, jaccard];
    }
  }
  return best;
}

/** The text of the chip this question repeats by what it asks for, or null: a figure the chip asks for (`figures`), or exactly the table family of the chip (at least two subjects, its `layers`, with all its `requires`). Places are not subjects. */
export function meaningRepeat(question: string, chips: readonly AgentQuestion[], table: FigureTable): string | null {
  const asked = new Set(figuresIn(question, table));
  const byFigure = chips.find((c) => (c.figures ?? []).some((f) => asked.has(f)));
  if (byFigure) return byFigure.text;
  const about = new Set([...subjectsIn(question)].filter((t) => !PLACE_TAGS.includes(t)));
  const family = chips.find((c) => {
    const layers = c.layers ?? [];
    return about.size >= 2 && about.size === layers.length && layers.every((l) => about.has(l)) && (c.requires ?? layers).every((r) => about.has(r));
  });
  return family ? family.text : null;
}

export interface Offered {
  /** The texts the dock offers on the step: the chips', the vetted questions and the follow-up. */
  texts: readonly string[];
  /** The curated chips of the step (their tags say what a question repeats by meaning). */
  chips: readonly AgentQuestion[];
  figures: FigureTable;
}

/** The offered text a suggested question repeats (by its words, then by what it asks for), or null when it is new. */
export function repeatsOffered(question: string, o: Offered): string | null {
  return repeatedOffer(question, o.texts) ?? meaningRepeat(question, o.chips, o.figures);
}
