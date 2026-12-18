// The lists of ideas the dock opens over its chips: the Suggestions (the validated questions the map in view is about), and Genie recommends (the questions
// the pre-show asked the Genie space and checked, and fresh ideas asked now).
import { fmtElapsed } from "../panels/format";
import type { AgentQuestion } from "../shell/types";
import type { FreshIdeas } from "./genieDockStore";
import { NONE_FIT, suggestHeader, type Suggestions } from "./questions";
import type { RecommendsState, VettedQuestion } from "./recommends";
import { AllDataTag, ALL_DATA_TIP } from "./ScopeSwitch";

export interface SuggestionsPanelProps {
  list: Suggestions;
  /** A question is out: none can be asked. */
  busy: boolean;
  /** The map-area switch is on: the checked questions say they are asked across all data. */
  allData?: boolean;
  onAsk: (q: AgentQuestion) => void;
  /** Where no question fits the map: the ways on, Genie recommends and a fresh ask. */
  onRecommends?: () => void;
  onFresh?: () => void;
}

/** The items of a Suggestions list, without its frame: the panel of the Suggestions and the fallback of Genie recommends both show them. */
function SuggestionItems({ list, busy, allData = false, onAsk }: SuggestionsPanelProps) {
  return list.items.length === 0 ? (
    <p className="engine-note" data-none-fit="1">
      {NONE_FIT}
    </p>
  ) : (
    <ul className="agent-ideas">
      {list.items.map(({ question: q }) => (
        <li key={q.id}>
          <button type="button" className="agent-idea" data-suggest={q.id} disabled={busy} data-tip={`${q.text}\nAbout ${q.typical.replace(/^about /, "")}.${allData ? ` ${ALL_DATA_TIP}` : ""}`} onClick={() => onAsk(q)}>
            <span className="agent-idea-label">{q.label}</span>
            <span className="agent-idea-text">{q.text}</span>
            {allData && <AllDataTag />}
          </button>
        </li>
      ))}
    </ul>
  );
}

export function SuggestionsPanel(p: SuggestionsPanelProps) {
  return (
    <div className="agent-ideas-panel" role="group" aria-label="Suggested questions" data-ideas="suggest">
      <p className="field-label agent-ideas-head">{p.list.items.length > 0 ? suggestHeader(p.list) : "Suggestions"}</p>
      <SuggestionItems {...p} />
      {p.list.items.length === 0 && (p.onRecommends || p.onFresh) && (
        <div className="agent-fresh">
          {p.onRecommends && (
            <button type="button" className="btn agent-fresh-btn" data-to-recommends="1" disabled={p.busy} onClick={p.onRecommends}>
              <span aria-hidden="true">✦</span> Genie recommends
            </button>
          )}
          {p.onFresh && (
            <button type="button" className="btn agent-fresh-btn" data-to-fresh="1" disabled={p.busy} onClick={p.onFresh}>
              <span aria-hidden="true">✦</span> Fresh ideas
            </button>
          )}
        </div>
      )}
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
  /** The map-area switch is on: the checked questions say they are asked across all data. */
  allData?: boolean;
  fresh: FreshIdeas;
  /** How many questions Genie suggested to the last ask for ideas on this step, before the shown figures were taken out. */
  rawFresh: number;
  /** The words of the ask for ideas, to ask Genie about the map as a plain question when nothing else is offered. */
  askAbout: string;
  /** The step in view: fresh ideas are shown on the step they were asked on. */
  stepId: string;
  /** The milliseconds a fresh ask has waited. */
  waited: number;
  /** A question is out (or an ask for ideas): none can be asked. */
  busy: boolean;
  /** The curated Suggestions, which stand in while Genie has nothing to recommend. */
  fallback: Suggestions;
  /** The layers on the map are not the step's own (the legend or + Layers changed them). */
  changed?: boolean;
  /** The layers on the map as one name (`layerSetKey`): fresh ideas asked for another set are marked as for the earlier map. */
  mapKey?: string;
  onAsk: (text: string) => void;
  onAskQuestion: (q: AgentQuestion) => void;
  onFresh: () => void;
}

/** What the panel says over its list when the map is not the step's own. */
export const MAP_CHANGED = "The map has changed — ";
export const STALE_WORDS = "for the earlier map";

export function RecommendsPanel({ recommends, allData = false, fresh, rawFresh, askAbout, stepId, waited, busy, fallback, changed = false, mapKey, onAsk, onAskQuestion, onFresh }: RecommendsPanelProps) {
  const vetted = recommends.data?.vetted ?? [];
  const mine = fresh.stepId === stepId;
  const asking = mine && fresh.phase === "asking";
  const freshQuestions = mine ? fresh.questions : [];
  // Ideas asked for another set of layers are shown as they were, marked; asking again is the Refresh, and an ask is never made as the layers change.
  const forThisMap = mine && (mapKey === undefined || fresh.key === mapKey);
  const stale = mine && fresh.phase === "done" && freshQuestions.length > 0 && !forThisMap;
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
                <button type="button" className="agent-idea" data-recommended="1" data-draws={v.draws ? "1" : "0"} disabled={busy} data-tip={`${v.question}\nChecked before the show: ${vettedMeta(v)}${allData ? `. ${ALL_DATA_TIP}` : ""}`} onClick={() => onAsk(v.question)}>
                  <span className="agent-idea-text agent-idea-question">{v.question}</span>
                  <span className="agent-idea-meta">{vettedMeta(v)}</span>
                  {allData && <AllDataTag />}
                </button>
              </li>
            ))}
          </ul>
        )
      )}
      {changed && !(forThisMap && fresh.phase === "done") && (
        <p className="engine-note agent-map-changed" data-map-changed="1">
          {MAP_CHANGED}
          <button type="button" className="btn agent-fresh-btn" disabled={busy} data-tip={"Fresh ideas for this map\nAsks Genie about the layers on the map now; it takes about ten seconds"} onClick={onFresh}>
            <span aria-hidden="true">✦</span> Fresh ideas for this map
          </button>
        </p>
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
        {mine && fresh.phase === "done" && freshQuestions.length === 0 && (
          <span className="engine-note" data-fresh-none="1">
            {rawFresh > 0 ? "Genie's new questions ask for what this map already shows." : "Genie had no new questions for this map."}
          </span>
        )}
      </div>
      {stale && (
        <p className="engine-note agent-fresh-stale" data-fresh-stale="1">
          Fresh ideas {STALE_WORDS}{" "}
          <button type="button" className="btn agent-fresh-btn" disabled={busy} data-tip={"Refresh\nAsks Genie about the layers on the map now"} onClick={onFresh}>
            <span aria-hidden="true">↻</span> Refresh
          </button>
        </p>
      )}
      {freshQuestions.length > 0 && (
        <ul className="agent-ideas" aria-label={stale ? `Fresh ideas ${STALE_WORDS}` : "Fresh ideas"} data-stale={stale ? "1" : undefined}>
          {freshQuestions.map((q) => (
            <li key={q}>
              <button type="button" className="agent-idea" data-fresh-idea="1" disabled={busy} onClick={() => onAsk(q)}>
                <span className="agent-idea-text agent-idea-question">{q}</span>
                <span className="agent-idea-meta agent-idea-unchecked">not checked yet</span>
              </button>
            </li>
          ))}
        </ul>
      )}
      {standIn && (
        <div className="agent-ideas-fallback" data-fallback="1">
          <p className="engine-note">Genie has no checked questions for this map yet.{fallback.items.length > 0 ? " These are the curated suggestions." : ""}</p>
          {fallback.items.length > 0 && <p className="field-label agent-ideas-head">{suggestHeader(fallback)}</p>}
          <SuggestionItems list={fallback} busy={busy} allData={allData} onAsk={onAskQuestion} />
          {fallback.items.length === 0 && (
            <button type="button" className="chip agent-q agent-ask-about" data-ask-about="1" disabled={busy} data-tip={"Ask Genie about this map\nSends the request for ideas as a question: Genie's own words show as the answer"} onClick={() => onAsk(askAbout)}>
              Ask Genie about this map
            </button>
          )}
        </div>
      )}
    </div>
  );
}
