import { useEffect, useMemo, useState, useSyncExternalStore, type ReactNode } from "react";
import { AOIS, aoiChoice, currentDrawn, drawnAoi } from "../aoi";
import { explainers } from "../data";
import type { PanelProps } from "../registry";
import { answerStore } from "../map/answerStore";
import { placesNote, placesOf } from "../map/answerPlaces";
import { sortAnswer } from "../agent/answerOnMap";
import { askGenie, failureNote, waitingNote, type GenieAnswer } from "../queries/genie";
import { hasScaleTier } from "../scale/model";
import { useScale } from "../scale/context";
import { useStrata } from "../context";
import { useQuery } from "../queries/useQuery";
import { setLiveNote } from "../shell/liveNotes";
import type { AgentQuestion } from "../shell/types";

const STEP = "agent-genie";
const PLACES_NOTE_ID = "agent-places-note";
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

/** The milliseconds since `since` while it is set, counted each second (the seconds a question has waited); 0 when it is not. */
export function useWaited(since: number | null): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (since === null) return;
    setNow(Date.now());
    const id = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(id);
  }, [since]);
  return since === null ? 0 : Math.max(0, now - since);
}

/** The last question and its answer, kept while the app runs: stepping away and back shows the same answer, and the drawer's SQL still belongs to it. */
const held: { question: string | null; answer: GenieAnswer | null; error: string | null; conversationId: string | null; opener: string | null; onMap: boolean; cued: boolean } = { question: null, answer: null, error: null, conversationId: null, opener: null, onMap: false, cued: false };

/** For tests: forget the last answer. */
export function resetAgent(): void {
  held.question = held.answer = held.error = held.conversationId = held.opener = null;
  held.onMap = false;
  held.cued = false;
  answerStore.hide();
  setLiveNote(STEP, "genie-sql", null);
}

/** Genie writes markdown: `**word**` is drawn bold, and no raw asterisks reach the screen. */
export function boldParts(text: string): ReactNode[] {
  return text.split(/\*\*(.+?)\*\*/gs).map((part, i) => (i % 2 ? <strong key={i}>{part}</strong> : part.replace(/\*\*/g, "")));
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

/** The agent: one question across every asset class, through the AppKit Genie plugin. Its SQL is in the drawer. */
export function Agent({ ask = askGenie }: PanelProps & { ask?: typeof askGenie }) {
  const followup = explainers["agent-genie"]?.followup;
  const all = explainers["agent-genie"]?.questions ?? [];
  const scaleTier = hasScaleTier(useScale());
  const chips = chipQuestions(all, scaleTier);
  // The workspace has gauge readings when its serving table of the gauges has rows; the recording answers the same query in recorded mode.
  const strata = useStrata();
  const gauges = haveGauges(useQuery(strata.queries, "gauges_latest_dots", undefined, strata.guard));
  // The follow-up names the lease on the switch. A drawn area is not a lease the agent's tables know, so it has no button.
  const lease = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  const drawn = currentDrawn(useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get));
  const followupPrompt = followup ? leaseQuestion(followup.prompt, AOIS[lease].label) : "";
  const start = explainers["agent-genie"]?.start;
  const first = startQuestion(all, start, scaleTier);
  const [question, setQuestion] = useState(held.question ?? first);
  // The scale tier is known a moment after the panel opens at times: a box nobody has touched moves to the start it should have (q12 over q3), and a typed or asked question stays.
  useEffect(() => {
    const starts = (Array.isArray(start) ? start : start ? [start] : []).map((id) => all.find((q) => q.id === id)?.text);
    setQuestion((q) => (held.question === null && starts.includes(q) ? first : q));
  }, [first]); // eslint-disable-line react-hooks/exhaustive-deps
  const [phase, setPhase] = useState<"idle" | "asking" | "done" | "error">(held.answer ? "done" : held.error ? "error" : "idle");
  const [status, setStatus] = useState<string | null>(null);
  // When the question went out: the note under the box counts the seconds from here, for the presenter to narrate over a slow answer.
  const [askedAt, setAskedAt] = useState<number | null>(null);
  const waited = useWaited(phase === "asking" ? askedAt : null);
  const [answer, setAnswer] = useState<GenieAnswer | null>(held.answer);
  const [error, setError] = useState<string | null>(held.error);
  // Where the answer is seen: the table (the panel is wide), or the map (the panel is a column over it). The presenter chooses; an answer never flips the view by itself.
  const [onMap, setOnMap] = useState(held.onMap);
  const sorted = useMemo(() => (answer && !answer.error ? sortAnswer(answer) : null), [answer]);
  const places = sorted?.places ?? null;
  const mapped = onMap && places !== null;
  // The cue: an answer with places is waiting to be put on the map, and the button pulses until it is clicked or a new question goes out.
  const [cued, setCued] = useState(held.cued);
  const cue = cued && places !== null && !mapped;
  const noQuery = hasNoQuery(answer);
  // The note under the table that says how many places the answer has: the cue's accessible hint is that note, so nothing is said twice.
  const placesShown = !!answer && !answer.error && answer.columns.length > 0 && answer.rows.length > 0;
  const failed = answer?.error !== undefined && answer.error !== "";
  useEffect(() => {
    if (!mapped || !sorted) return;
    answerStore.show(sorted);
    return () => answerStore.hide();
  }, [mapped, sorted]);
  const choose = (on: boolean) => {
    held.onMap = on;
    held.cued = false;
    setOnMap(on);
    setCued(false);
  };

  // The Ask button and the chips are off while a question is out, so there is only ever one. A follow-up continues the conversation of the
  // question before it; any other question opens a new one.
  async function submit(text = question, follows?: string) {
    const conversationId = follows && held.opener === follows ? held.conversationId ?? undefined : undefined;
    setAskedAt(Date.now());
    setPhase("asking");
    setStatus(null);
    setError(null);
    setAnswer(null);
    choose(false);
    held.question = text;
    held.answer = held.error = null;
    setLiveNote(STEP, "genie-sql", null);
    try {
      const a = await ask(text, conversationId ? { onStatus: setStatus, conversationId } : { onStatus: setStatus });
      // A failed answer is told by its code alone, never by the error's own words.
      const failure = a.error ? (a.errorCode ? failureNote(a) : a.error) : null;
      held.answer = a.error ? null : a;
      held.error = failure;
      if (!a.error && !conversationId) {
        held.conversationId = a.conversationId ?? null;
        held.opener = questionOf(all, text)?.id ?? null;
      }
      setAnswer(a);
      held.cued = !a.error && placesOf(a) !== null;
      setCued(held.cued);
      if (failure) {
        setError(failure);
        setPhase("error");
        return;
      }
      if (a.sql) setLiveNote(STEP, "genie-sql", { title: "The SQL Genie wrote", code: a.sql, lang: "sql" });
      setPhase("done");
    } catch (e) {
      held.error = e instanceof Error ? e.message : String(e);
      setError(held.error);
      setPhase("error");
    }
  }

  const ask1 = (q: AgentQuestion) => {
    setQuestion(q.text);
    void submit(q.text, q.follows);
  };

  // A question Genie suggested is asked as one typed in the box: a new conversation, with no chip behind it.
  const ask1Text = (text: string) => {
    setQuestion(text);
    void submit(text);
  };

  return (
    <div className={`agent${mapped ? " is-on-map" : ""}`} data-state={phase}>
      {chips.length > 0 && (
        <div className="agent-questions" role="group" aria-label="Questions to ask the Agent">
          <span className="field-label">Ask one of these</span>
          {chips.map((q) => {
            const noGauges = lacksGauges(q, gauges);
            const off = phase === "asking" || noGauges || (q.follows !== undefined && !(held.opener === q.follows && held.conversationId));
            const parent = q.follows ? all.find((p) => p.id === q.follows) : undefined;
            const needs = q.follows && off && phase !== "asking" ? `Ask "${parent?.label}" first: this continues its conversation. ` : "";
            const time = q.slow ? ` · ${q.typical.replace(/^about /, "~")}` : "";
            const live = q.needs === "gauges" ? " live gauges" : "";
            const tip = `${q.text}\n${needs}${noGauges ? `${NEEDS_GAUGES_TIP}. ` : ""}About ${q.typical.replace(/^about /, "")}.`;
            return (
              <button key={q.id} type="button" className={`chip agent-q${q.follows ? " is-followup" : ""}`} data-question={q.id} data-slow={q.slow ? "1" : undefined} data-tip={tip} aria-label={`${q.label}${time}${live}: ${q.text}`} disabled={off} onClick={() => ask1(q)}>
                {q.label}
                {q.slow && <span className="agent-q-time">{time}</span>}
                {q.needs === "gauges" && (
                  <>
                    {" "}
                    <span className="agent-q-live">live gauges</span>
                  </>
                )}
              </button>
            );
          })}
        </div>
      )}
      <div className="card agent-ask">
        <label className="field">
          <span className="field-label">Ask Genie</span>
          <textarea rows={4} value={question} onChange={(e) => setQuestion(e.target.value)} />
        </label>
        <div className="btn-row">
          <button type="button" className="btn btn-primary" disabled={phase === "asking" || !question.trim()} onClick={() => void submit()}>
            {phase === "asking" ? "Asking…" : "Ask"}
          </button>
          {answer && ((!answer.error && answer.columns.length > 0) || noQuery || failed) && (
            <button
              type="button"
              className={`btn agent-view${cue ? " is-cue" : ""}`}
              data-view={mapped ? "map" : "table"}
              data-cue={cue ? "1" : undefined}
              aria-pressed={mapped}
              aria-describedby={cue && placesShown ? PLACES_NOTE_ID : undefined}
              disabled={!places}
              data-tip={places ? (mapped ? "Show table\nThe answer as rows, in the wide layout" : `Show on map\n${placesNote(places)}`) : noQuery || failed ? "No places in this answer\nGenie sent no query result" : "No places in this answer\nIts rows carry no coordinates, shape, cell or id the map knows"}
              onClick={() => choose(!mapped)}
            >
              {mapped ? "Show table" : "Show on map"}
            </button>
          )}
          {answer?.sql && <span className="chip" title="Press U for under the hood">SQL in the drawer (U)</span>}
        </div>
        {followup && !drawn && (
          <div className="agent-followup">
            <button type="button" className="btn" disabled={phase === "asking"} onClick={() => setQuestion(followupPrompt)}>
              {followup.label}
            </button>
            <p className="engine-note">{followup.note}</p>
          </div>
        )}
        {phase === "asking" && (
          <p className="engine-note" role="status" aria-live="off">
            {waitingNote(status ? statusText(status) : null, waited)}
          </p>
        )}
        {error && (
          <p className="engine-error" role="alert">
            {error}
          </p>
        )}
        {answer && !answer.error && !noQuery && answer.text && <p className="agent-text">{boldParts(answer.text)}</p>}
      </div>
      <div className="card agent-result" aria-live="polite">
        {answer && !answer.error && answer.columns.length > 0 ? (
          <>
            <div className="table-wrap" role="region" aria-label="Genie&apos;s answer" tabIndex={0}>
              <table className="data-table agent-table">
                <caption className="visually-hidden">Genie's answer</caption>
                <thead>
                  <tr>
                    {answer.columns.map((c) => (
                      <th key={c} scope="col">
                        {c.replace(/_/g, " ")}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {answer.rows.map((r, i) => (
                    <tr key={i}>
                      {r.map((v, j) => (
                        <td key={j}>{v ?? "–"}</td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <p className="panel-note">{answer.rows.length === 0 ? "No rows: nothing matches." : rowsNote(answer)}</p>
            {answer.rows.length > 0 && (
              <p id={PLACES_NOTE_ID} className="panel-note agent-places" data-places={places ? places.placed : 0}>
                {places ? placesNote(places) : "No places in this answer: its rows carry no coordinates, shape, cell or id the map knows."}
              </p>
            )}
          </>
        ) : noQuery ? (
          <>
            <p className="agent-text agent-noquery">{answer?.text ? boldParts(answer.text) : NO_QUERY}</p>
            {answer?.suggestedQuestions && (
              <div className="agent-suggested" role="group" aria-label="Questions Genie suggests">
                <span className="field-label">Genie suggests</span>
                {answer.suggestedQuestions.map((sq) => (
                  <button key={sq} type="button" className="chip agent-q" data-suggested="1" disabled={phase === "asking"} onClick={() => ask1Text(sq)}>
                    {sq}
                  </button>
                ))}
              </div>
            )}
          </>
        ) : (
          <p className="agent-empty">{phase === "asking" ? "Waiting for the answer…" : phase === "done" ? "No rows: nothing matches." : "The answer table appears here."}</p>
        )}
      </div>
    </div>
  );
}
