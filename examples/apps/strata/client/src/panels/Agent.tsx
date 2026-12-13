import { useState, useSyncExternalStore, type ReactNode } from "react";
import { AOIS, aoiChoice, currentDrawn, drawnAoi } from "../aoi";
import { explainers } from "../data";
import type { PanelProps } from "../registry";
import { askGenie, type GenieAnswer } from "../queries/genie";
import { setLiveNote } from "../shell/liveNotes";

const STEP = "agent-genie";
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

/** The last question and its answer, kept while the app runs: stepping away and back shows the same answer, and the drawer's SQL still belongs to it. */
const held: { question: string | null; answer: GenieAnswer | null; error: string | null } = { question: null, answer: null, error: null };

/** For tests: forget the last answer. */
export function resetAgent(): void {
  held.question = held.answer = held.error = null;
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

/** The agent: one question across every asset class, through the AppKit Genie plugin. Its SQL is in the drawer. */
export function Agent({ ask = askGenie }: PanelProps & { ask?: typeof askGenie }) {
  const followup = explainers["agent-genie"]?.followup;
  // The follow-up names the lease on the switch. A drawn area is not a lease the agent's tables know, so it has no button.
  const lease = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  const drawn = currentDrawn(useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get));
  const followupPrompt = followup ? leaseQuestion(followup.prompt, AOIS[lease].label) : "";
  const [question, setQuestion] = useState(held.question ?? explainers["agent-genie"]?.prompt ?? "");
  const [phase, setPhase] = useState<"idle" | "asking" | "done" | "error">(held.answer ? "done" : held.error ? "error" : "idle");
  const [status, setStatus] = useState<string | null>(null);
  const [answer, setAnswer] = useState<GenieAnswer | null>(held.answer);
  const [error, setError] = useState<string | null>(held.error);

  // The Ask button is off while a question is out, so there is only ever one.
  async function submit() {
    setPhase("asking");
    setStatus(null);
    setError(null);
    setAnswer(null);
    held.question = question;
    held.answer = held.error = null;
    setLiveNote(STEP, "genie-sql", null);
    try {
      const a = await ask(question, { onStatus: setStatus });
      held.answer = a.error ? null : a;
      held.error = a.error ?? null;
      setAnswer(a);
      if (a.error) {
        setError(a.error);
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

  return (
    <div className="agent" data-state={phase}>
      <div className="card agent-ask">
        <label className="field">
          <span className="field-label">Ask Genie</span>
          <textarea rows={4} value={question} onChange={(e) => setQuestion(e.target.value)} />
        </label>
        <div className="btn-row">
          <button type="button" className="btn btn-primary" disabled={phase === "asking" || !question.trim()} onClick={() => void submit()}>
            {phase === "asking" ? "Asking…" : "Ask"}
          </button>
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
          <p className="engine-note" role="status">
            {status ? statusText(status) : "Sending the question"}…
          </p>
        )}
        {error && (
          <p className="engine-error" role="alert">
            {error}
          </p>
        )}
        {answer && !answer.error && answer.text && <p className="agent-text">{boldParts(answer.text)}</p>}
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
            <p className="panel-note">{answer.rows.length === 0 ? "No rows: nothing matches." : `${answer.rows.length} rows`}</p>
          </>
        ) : (
          <p className="agent-empty">{phase === "asking" ? "Waiting for the answer…" : phase === "done" ? "No rows: nothing matches." : "The answer table appears here."}</p>
        )}
      </div>
    </div>
  );
}
