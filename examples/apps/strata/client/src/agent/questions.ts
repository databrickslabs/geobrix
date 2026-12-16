// The questions of the Genie Agent and the words around them: the statuses Genie reports, the start question, the chips, the follow-up for a lease,
// the count line under the table. Pure; the dock's conversation (GenieConversation.tsx) uses them.
import type { GenieAnswer } from "../queries/genie";
import type { AgentQuestion } from "../shell/types";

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

/** The questions the panel offers as chips, in the talk's order; those of the scale tier only where it is built. */
export function chipQuestions(all: AgentQuestion[], scale: boolean): AgentQuestion[] {
  return all.filter((q) => q.tier !== "scale" || scale);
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

/** The text the box starts with: the first of the questions the content names as the start whose chip shows (a list is a fallback order, `[q12, q3]`). */
export function startQuestion(all: AgentQuestion[], start: string | string[] | undefined, scale = false): string {
  const shown = chipQuestions(all, scale);
  for (const id of Array.isArray(start) ? start : start === undefined ? [] : [start]) {
    const q = shown.find((x) => x.id === id);
    if (q) return q.text;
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
