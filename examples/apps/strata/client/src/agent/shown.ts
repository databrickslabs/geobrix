// Figures a step already shows. A map step's card or panel answers some questions outright (the acres of new disturbance, the new pads, the slope statistics); a suggestion
// that asks for exactly those adds nothing, so it is not offered there. The steps name their figures in acts.yaml (`answers`), the curated questions name theirs in
// explainers.yaml (`figures`), and a question typed or suggested by Genie is matched by its words against the table of content/answers.yaml.
import type { AgentQuestion } from "../shell/types";

/** Figure key -> groups of words: a question asks for the figure when all the words of one group are in it. */
export type FigureTable = Record<string, string[][]>;

/** The keys of the figures a question's text asks for. */
export function figuresIn(text: string, table: FigureTable): string[] {
  const t = text.toLowerCase();
  return Object.entries(table)
    .filter(([, groups]) => groups.some((g) => g.every((w) => t.includes(w))))
    .map(([k]) => k);
}

/** Words that make a question more than the figure it names: it compares, ranks, explains or breaks the figure down, which the card does not. */
export const BEYOND = /\b(rank\w*|compar\w*|farthest|furthest|nearest|closest|distances?|highest|lowest|largest|smallest|biggest|most|least|each|per|top|why|explain\w*|average|ratio|percent\w*|share|breakdown|trend\w*|which|where|who|what are|list|order\w*|between|versus|vs)\b/i;

export type Shown = "keep" | "demote" | "drop";

/**
 * What to do with a question for a step that shows these figures: dropped when it asks for a figure the step shows and for nothing beyond it, demoted (shown last)
 * when it asks for one and goes beyond it, kept otherwise.
 */
export function shownVerdict(text: string, answers: readonly string[] | undefined, table: FigureTable): Shown {
  if (!answers || answers.length === 0) return "keep";
  const asked = figuresIn(text, table);
  if (!asked.some((k) => answers.includes(k))) return "keep";
  return BEYOND.test(text) ? "demote" : "drop";
}

/** The items without those the step already answers, and those that go beyond a shown figure after the rest (the order is otherwise kept). */
export function applyShown<T>(items: readonly T[], textOf: (t: T) => string, answers: readonly string[] | undefined, table: FigureTable): { kept: T[]; dropped: T[] } {
  const keep: T[] = [];
  const demote: T[] = [];
  const dropped: T[] = [];
  for (const i of items) {
    const v = shownVerdict(textOf(i), answers, table);
    (v === "drop" ? dropped : v === "demote" ? demote : keep).push(i);
  }
  return { kept: [...keep, ...demote], dropped };
}

/** Whether a curated question asks only for figures the step shows: it names its figures, and every one is among the step's. */
export function alreadyShown(q: Pick<AgentQuestion, "figures">, answers: readonly string[] | undefined): boolean {
  return !!answers && answers.length > 0 && !!q.figures && q.figures.length > 0 && q.figures.every((f) => answers.includes(f));
}
