// The lists of ideas the dock opens over its chips: the Suggestions (the validated questions the map in view is about), and Genie recommends (the questions
// the pre-show asked the Genie space and checked, and fresh ideas asked now).
import { fmtElapsed } from "../panels/format";
import type { AgentQuestion } from "../shell/types";
import type { FreshIdeas } from "./genieDockStore";
import { suggestHeader, type Suggestions } from "./questions";
import type { RecommendsState, VettedQuestion } from "./recommends";

export interface SuggestionsPanelProps {
  list: Suggestions;
  /** A question is out: none can be asked. */
  busy: boolean;
  onAsk: (q: AgentQuestion) => void;
}

/** The items of a Suggestions list, without its frame: the panel of the Suggestions and the fallback of Genie recommends both show them. */
function SuggestionItems({ list, busy, onAsk }: SuggestionsPanelProps) {
  return list.items.length === 0 ? (
    <p className="engine-note">None of the questions can be asked here now. Ask one of the chips, or type your own.</p>
  ) : (
    <ul className="agent-ideas">
      {list.items.map(({ question: q }) => (
        <li key={q.id}>
          <button type="button" className="agent-idea" data-suggest={q.id} disabled={busy} data-tip={`${q.text}\nAbout ${q.typical.replace(/^about /, "")}.`} aria-label={`${q.label}: ${q.text}`} onClick={() => onAsk(q)}>
            <span className="agent-idea-label">{q.label}</span>
            <span className="agent-idea-text">{q.text}</span>
          </button>
        </li>
      ))}
    </ul>
  );
}

export function SuggestionsPanel(p: SuggestionsPanelProps) {
  return (
    <div className="agent-ideas-panel" role="group" aria-label="Suggested questions" data-ideas="suggest">
      <p className="field-label agent-ideas-head">{p.list.items.length > 0 ? suggestHeader(p.list) : "No suggestion fits this map"}</p>
      <SuggestionItems {...p} />
    </div>
  );
}

/** What a vetted question says of itself: how long Genie took, its rows, and whether they are on the map. */
export function vettedMeta(v: Pick<VettedQuestion, "seconds" | "rows" | "draws">): string {
  const rows = v.rows === 1 ? "1 row" : `${v.rows.toLocaleString("en-US")} rows`;
  return `${fmtElapsed(v.seconds * 1000)} · ${rows}${v.draws ? " · draws on the map" : ""}`;
}

export interface RecommendsPanelProps {
  recommends: RecommendsState;
  fresh: FreshIdeas;
  /** The step in view: fresh ideas are shown on the step they were asked on. */
  stepId: string;
  /** The milliseconds a fresh ask has waited. */
  waited: number;
  /** A question is out (or an ask for ideas): none can be asked. */
  busy: boolean;
  /** The curated Suggestions, which stand in while Genie has nothing to recommend. */
  fallback: Suggestions;
  onAsk: (text: string) => void;
  onAskQuestion: (q: AgentQuestion) => void;
  onFresh: () => void;
}

export function RecommendsPanel({ recommends, fresh, stepId, waited, busy, fallback, onAsk, onAskQuestion, onFresh }: RecommendsPanelProps) {
  const vetted = recommends.data?.vetted ?? [];
  const mine = fresh.stepId === stepId;
  const asking = mine && fresh.phase === "asking";
  const freshQuestions = mine ? fresh.questions : [];
  // Nothing checked and nothing fresh: the curated Suggestions stand in, once the read has ended and no ask for ideas is out.
  const standIn = recommends.status === "ready" && vetted.length === 0 && freshQuestions.length === 0 && !asking;
  return (
    <div className="agent-ideas-panel" role="group" aria-label="Genie recommends" data-ideas="genie">
      <p className="field-label agent-ideas-head">Recommended by Genie Agent for this map</p>
      {recommends.status === "loading" ? (
        <p className="engine-note" role="status">
          Reading the recommendations…
        </p>
      ) : (
        vetted.length > 0 && (
          <ul className="agent-ideas" aria-label="Checked by the pre-show">
            {vetted.map((v) => (
              <li key={v.question}>
                <button type="button" className="agent-idea" data-recommended="1" data-draws={v.draws ? "1" : "0"} disabled={busy} data-tip={`${v.question}\nChecked before the show: ${vettedMeta(v)}`} aria-label={`${v.question} (${vettedMeta(v)})`} onClick={() => onAsk(v.question)}>
                  <span className="agent-idea-text agent-idea-question">{v.question}</span>
                  <span className="agent-idea-meta">{vettedMeta(v)}</span>
                </button>
              </li>
            ))}
          </ul>
        )
      )}
      <div className="agent-fresh">
        <button type="button" className="btn agent-fresh-btn" data-fresh="1" disabled={busy} data-tip={"Fresh ideas\nAsks Genie now; it takes about ten seconds"} onClick={onFresh}>
          <span aria-hidden="true">✦</span> Fresh ideas
        </button>
        {asking && (
          <span className="engine-note" role="status" aria-live="off" data-fresh-wait="1">
            Genie is thinking… {fmtElapsed(waited)}
          </span>
        )}
        {mine && fresh.phase === "error" && <span className="engine-note">Genie could not suggest questions now.</span>}
      </div>
      {freshQuestions.length > 0 && (
        <ul className="agent-ideas" aria-label="Fresh ideas">
          {freshQuestions.map((q) => (
            <li key={q}>
              <button type="button" className="agent-idea" data-fresh-idea="1" disabled={busy} aria-label={`${q} (not checked yet)`} onClick={() => onAsk(q)}>
                <span className="agent-idea-text agent-idea-question">{q}</span>
                <span className="agent-idea-meta agent-idea-unchecked">not checked yet</span>
              </button>
            </li>
          ))}
        </ul>
      )}
      {standIn && (
        <div className="agent-ideas-fallback" data-fallback="1">
          <p className="engine-note">Genie has no checked questions for this map yet. These are the curated suggestions.</p>
          <p className="field-label agent-ideas-head">{fallback.items.length > 0 ? suggestHeader(fallback) : "No suggestion fits this map"}</p>
          <SuggestionItems list={fallback} busy={busy} onAsk={onAskQuestion} />
        </div>
      )}
    </div>
  );
}
