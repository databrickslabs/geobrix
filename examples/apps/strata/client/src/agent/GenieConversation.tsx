// The conversation of the Genie Agent: the question chips, the box, Ask, the answer's words and its table, and what the answer is on the map now. Its state
// is the dock's store (genieDockStore.ts), so it is the same on every step and survives a minimize. Answers go on the map as they come: there is no button for it.
import { useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from "react";
import { AOIS, aoiChoice, currentDrawn, drawnAoi } from "../aoi";
import { useStrata } from "../context";
import { acts, explainers, figureTable } from "../data";
import { placesNote, type Bounds } from "../map/answerPlaces";
import { answerStore } from "../map/answerStore";
import { LAYER_LABELS } from "../map/layers";
import { askGenie, waitingNote } from "../queries/genie";
import { recording } from "../recording";
import { useQuery } from "../queries/useQuery";
import { useScale } from "../scale/context";
import { hasScaleTier } from "../scale/model";
import type { AgentQuestion } from "../shell/types";
import type { OnMap, SortedAnswer } from "./answerOnMap";
import { genieDock, OPEN_ON } from "./genieDockStore";
import { askedElsewhere, mapAreaNote } from "./mapArea";
import { AllDataTag, ALL_DATA_TIP, ScopeSwitch } from "./ScopeSwitch";
import { RESET_TIP } from "../map/mapReset";
import { RecommendsPanel, SuggestionsPanel } from "./Ideas";
import { freshPrompts, steerOf, useRecommends, type RecommendsState } from "./recommends";
import { fitQuestion } from "./fit";
import { repeatsOffered, type Offered } from "./repeats";
import { applyShown } from "./shown";
import { chipQuestions, followupNoteFor, hasNoQuery, haveGauges, lacksGauges, layerSetKey, leaseQuestion, NEEDS_GAUGES_TIP, NO_QUERY, questionOf, rowsNote, startQuestion, statusText, suggestQuestions } from "./questions";
import { useRecordedQuestions } from "./useRecordedQuestions";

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

/** Genie writes markdown: `**word**` is drawn bold, and no raw asterisks reach the screen. */
export function boldParts(text: string): ReactNode[] {
  return text.split(/\*\*(.+?)\*\*/gs).map((part, i) => (i % 2 ? <strong key={i}>{part}</strong> : part.replace(/\*\*/g, "")));
}

/** The line for an answer whose rows carry no place the map knows. */
export const NO_PLACES = "No places in this answer: its rows carry no coordinates, shape, cell or id the map knows.";

const labelOf = (layer: string): string => LAYER_LABELS[layer] ?? layer;

/** What the line under the table says of the answer on the map now: focused on a layer, a layer of its own, not on this map, or no places. */
export function mapNote(sorted: SortedAnswer | null, on: OnMap | null): string {
  if (!sorted) return NO_PLACES;
  if (!on) return "Not on the map now.";
  if (on.kind === "focus" && on.focus) return `Focused on the map: ${labelOf(on.focus.layer)}, ${on.focus.ids.length} of ${on.focus.of} rows.`;
  if (on.kind === "temporary" && on.temporary) return placesNote(on.temporary);
  return `Its rows name ${labelOf(sorted.focus[0]?.layer ?? "")}, which this map does not draw.`;
}

export interface GenieConversationProps {
  stepId: string;
  /** What the map's answer is now (the map stage resolves it); null where no map is in view. */
  onMap?: OnMap | null;
  /** The places of the temporary layer outside the view, and the flight to them. */
  outside?: number;
  onFly?: () => void;
  /** The box the camera shows, kept with a question as where it was asked. */
  viewBounds?: () => Bounds | null;
  /** The layers on the map: the Suggestions rank the questions by them. */
  layers?: readonly string[];
  /** The layers the step opens with: where `layers` differ, the map has changed. */
  defaultLayers?: readonly string[];
  /** The figures the step's card already shows: a question that asks only for them is not suggested. */
  answers?: readonly string[];
  /** A seam for tests. */
  ask?: typeof askGenie;
}

export function GenieConversation({ stepId, onMap = null, outside = 0, onFly, viewBounds, layers, defaultLayers, answers, ask = askGenie }: GenieConversationProps) {
  const followup = explainers["agent-genie"]?.followup;
  const all = explainers["agent-genie"]?.questions ?? [];
  const scaleTier = hasScaleTier(useScale());
  // Off the Genie step the chips and the Suggestions are the questions whose layers the map in view draws; the Genie step is the full menu.
  const restrict = layers !== undefined && stepId !== OPEN_ON;
  const chips = chipQuestions(all, scaleTier, restrict ? layers : undefined, answers);
  // The workspace has gauge readings when its serving table of the gauges has rows; the recording answers the same query in recorded mode.
  const strata = useStrata();
  const gauges = haveGauges(useQuery(strata.queries, "gauges_latest_dots", undefined, strata.guard));
  const recorded = useRecordedQuestions(all.map((q) => q.text));
  const recommends = useRecommends(stepId);
  // The follow-up names the lease on the switch. A drawn area is not a lease the agent's tables know, so it has no button.
  const lease = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  const drawn = currentDrawn(useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get));
  const followupPrompt = followup ? leaseQuestion(followup.prompt, AOIS[lease].label) : "";
  const s = useSyncExternalStore(genieDock.subscribe, genieDock.get);
  const shown = useSyncExternalStore(answerStore.subscribe, answerStore.get);
  const { phase, answer, error } = s;
  // The follow-up's note belongs to the answer of that question (the answer in view, whichever lease it names), and to no other.
  const followupNote = phase === "done" && answer && !answer.error ? followupNoteFor(followup, s.question, Object.values(AOIS).map((a) => a.label)) : undefined;
  // Recorded mode asks across all data (a recording is matched on the question alone), so the switch is held off there.
  const recordedMode = useSyncExternalStore(recording.subscribe, recording.get).mode === "recorded";
  const here = s.scope === "here" && !recordedMode;
  const waited = useWaited(phase === "asking" ? s.askedAt : null);
  const freshWaited = useWaited(s.fresh.phase === "asking" ? s.fresh.askedAt : null);
  // One ask at a time: a question and an ask for ideas are not out together.
  const busy = phase === "asking" || s.fresh.phase === "asking";
  const noQuery = hasNoQuery(answer);
  const table = !!answer && !answer.error && answer.columns.length > 0;
  const [tableShown, setTableShown] = useState(true);
  // The map shows this answer while the map's store holds it (a newer one, an earlier one shown again, or a Clear, and it does not).
  const mine = s.sorted !== null && shown?.sorted === s.sorted;
  const box = useRef<HTMLTextAreaElement>(null);
  // A list of ideas opens over the chips at the top of the dock: the dock's body is brought back to its top, where the box's focus may have scrolled it away from.
  const ideasAt = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const body = ideasAt.current?.closest<HTMLElement>(".genie-body");
    if (s.ideas && body) body.scrollTop = 0;
  }, [s.ideas]);
  useEffect(() => {
    if (!s.wantFocus) return;
    box.current?.focus();
    genieDock.focusTaken();
  }, [s.wantFocus]);
  // One question at a time. A follow-up continues the conversation of the question before it; any other question opens a new one.
  // With the switch on, a question that is not a checked one carries the note on the map area in view (the box less the open dock, and the layers on the map).
  // A checked question (a chip, a vetted recommend, or a box left as one of them) goes as it was checked, across all data.
  const checkedTexts = new Set([...all.map((q) => q.text), ...(recommends.data?.vetted ?? []).map((v) => v.question)]);
  const noteFor = (text: string, box: Bounds | null): string | undefined => (here && box && !checkedTexts.has(text.trim()) ? mapAreaNote({ bounds: box, layers: layers ?? [] }) : undefined);
  const submit = (text = question, follows?: string) => {
    const bounds = viewBounds?.() ?? undefined;
    void genieDock.ask(text, { follows, all, stepId, bounds, note: noteFor(text, bounds ?? null), ask });
  };
  const ask1 = (q: AgentQuestion) => submit(q.text, q.follows);
  // Fresh ideas are asked with the words the pre-show used for this step where it did, else the legend's titles of the layers drawn; see freshPrompts for the asks that follow.
  const step = acts.flatMap((a) => a.steps).find((x) => x.id === stepId);
  const stepLease = step?.aoi_switch ? "both" : step?.lease;
  const steer = steerOf({ answers: step?.answers, lease: stepLease }, layers ?? [], all, stepId === OPEN_ON);
  // The layers on the map are the step's own, or they are not: then the ask for ideas and the vetted questions go by the layers now, not by the step's defaults.
  const mapKey = layerSetKey(layers ?? []);
  const changed = defaultLayers !== undefined && layers !== undefined && layerSetKey(defaultLayers) !== mapKey;
  const prompts = freshPrompts(layers ?? [], recommends.data, steer, changed);
  // A fresh idea must be about what the map shows: its layers, its lease (both where the presenter switches it), the full menu on the Genie step.
  // What the step's card already shows is not suggested: a vetted or fresh question that asks only for it is dropped, one that goes beyond it comes last.
  const shownOnly = <T,>(items: readonly T[], textOf: (t: T) => string): T[] => applyShown(items, textOf, restrict ? answers : undefined, figureTable).kept;
  // The vetted questions were checked for the step's own layers: with others on the map, those that still fit the layers on it (the Suggestions' rule) are kept.
  const fitsMap = (question: string) => !changed || fitQuestion(question, { layers: layers ?? [], lease: stepLease, full: stepId === OPEN_ON }) !== null;
  const recommendsShown: RecommendsState = recommends.status === "ready" ? { status: "ready", data: { ...recommends.data, vetted: shownOnly(recommends.data.vetted, (v) => v.question).filter((v) => fitsMap(v.question)) } } : recommends;
  // What the dock offers on this step: a fresh idea that repeats a chip, a vetted recommend or the follow-up is not shown (same words and tags as the vetting).
  const offered: Offered = { texts: [...chips.map((q) => q.text), ...(recommendsShown.data?.vetted ?? []).map((v) => v.question), ...(followup ? [followupPrompt] : [])], chips, figures: figureTable };
  const askFresh = () => {
    const box = viewBounds?.() ?? null;
    void genieDock.askFresh(stepId, prompts, ask, (q) => {
      const fitted = fitQuestion(q, { layers: layers ?? [], lease: stepLease, full: stepId === OPEN_ON });
      return fitted !== null && repeatsOffered(fitted, offered) === null ? fitted : null;
    }, mapKey, here && box ? mapAreaNote({ bounds: box, layers: layers ?? [] }) : undefined);
  };
  const freshShown = { ...s.fresh, questions: s.fresh.stepId === stepId ? shownOnly(s.fresh.questions, (q) => q) : [] };
  const suggestions = suggestQuestions(all, { layers: layers ?? [], restrict, answers, scale: scaleTier, gauges, opener: s.opener, conversation: !!s.conversationId, recorded, general: explainers["agent-genie"]?.general });
  // A box nobody has touched (no draft: nothing typed, no question asked or recalled) shows the start as it is known now: on the Genie step Q1 where there are gauge readings or they are not known yet (the table loads for minutes on a cold warehouse, and the box must not start with another question and switch), else q12 once the scale tier is known, else q3,
  // on any other map the top of the Suggestions (nothing, where none fits). A draft is the presenter's or the conversation's, and no step change replaces it.
  const question = s.draft ?? (stepId === OPEN_ON ? startQuestion(all, explainers["agent-genie"]?.start, scaleTier, gauges !== false) : (suggestions.items[0]?.question.text ?? ""));
  // The answers before the one in view, newest first: a click shows one again from memory. The one in view is offered too once it has places the map no longer shows (a Clear, the layer's x).
  // An answer asked for a map area is for an earlier one once the step has changed or the view has moved well away (the box is read each render; the camera re-renders the dock).
  const earlierArea = phase === "done" && !!s.question && askedElsewhere(s.askedOn, stepId, viewBounds?.() ?? null);
  const earlier = s.history.map((h, i) => ({ h, i })).filter(({ h }) => h.answer !== s.answer || (s.sorted !== null && !mine));

  return (
    <div className="agent" data-state={phase}>
      {(chips.length > 0 || restrict) && (
        <div ref={ideasAt} className="agent-questions" role="group" aria-label="Questions to ask the Genie Agent">
          <span className="field-label">{chips.length > 0 ? "Ask one of these" : "Ideas for this map"}</span>
          <button type="button" className="btn agent-ideas-btn" data-ideas-btn="suggest" aria-pressed={s.ideas === "suggest"} data-tip={"Suggestions\nQuestions this map is about"} onClick={() => genieDock.toggleIdeas("suggest")}>
            <span aria-hidden="true">✦</span> Suggestions
          </button>
          <button type="button" className="btn agent-ideas-btn" data-ideas-btn="genie" aria-pressed={s.ideas === "genie"} data-tip={"Genie recommends\nQuestions the Genie Agent suggests for this map"} onClick={() => genieDock.toggleIdeas("genie")}>
            <span aria-hidden="true">✦</span> Genie recommends
          </button>
          {s.ideas === "suggest" && <SuggestionsPanel list={suggestions} busy={busy} allData={here} onAsk={ask1} onRecommends={() => genieDock.showIdeas("genie")} onFresh={() => (genieDock.showIdeas("genie"), askFresh())} />}
          {s.ideas === "genie" && <RecommendsPanel recommends={recommendsShown} allData={here} fresh={freshShown} rawFresh={s.fresh.stepId === stepId ? s.fresh.questions.length : 0} askAbout={prompts[0]} stepId={stepId} waited={freshWaited} busy={busy} fallback={suggestions} changed={changed} mapKey={mapKey} onAsk={(text) => submit(text)} onAskQuestion={ask1} onFresh={askFresh} />}
          {chips.map((q) => {
            const noGauges = lacksGauges(q, gauges);
            const off = busy || noGauges || (q.follows !== undefined && !(s.opener === q.follows && s.conversationId));
            const parent = q.follows ? all.find((p) => p.id === q.follows) : undefined;
            const needs = q.follows && off && phase !== "asking" ? `Ask "${parent?.label}" first: this continues its conversation. ` : "";
            const time = q.slow ? ` · ${q.typical.replace(/^about /, "~")}` : "";
            const live = q.needs === "gauges" ? " live gauges" : "";
            const tip = `${q.text}\n${needs}${noGauges ? `${NEEDS_GAUGES_TIP}. ` : ""}About ${q.typical.replace(/^about /, "")}.${here ? ` ${ALL_DATA_TIP}` : ""}`;
            return (
              <button key={q.id} type="button" className={`chip agent-q${q.follows ? " is-followup" : ""}`} data-question={q.id} data-slow={q.slow ? "1" : undefined} data-tip={tip} aria-label={`${q.label}${time}${live}${here ? " all data" : ""}: ${q.text}`} disabled={off} onClick={() => ask1(q)}>
                {q.label}
                {q.slow && <span className="agent-q-time">{time}</span>}
                {q.needs === "gauges" && (
                  <>
                    {" "}
                    <span className="agent-q-live">live gauges</span>
                  </>
                )}
                {here && (
                  <>
                    {" "}
                    <AllDataTag />
                  </>
                )}
              </button>
            );
          })}
        </div>
      )}
      <div className="card agent-ask">
        <label className="field">
          <span className="field-label">Ask Genie Agent</span>
          <textarea ref={box} rows={3} value={question} placeholder="Ask about this map…" onChange={(e) => genieDock.setDraft(e.target.value)} />
        </label>
        <div className="btn-row">
          <button type="button" className="btn btn-primary" disabled={busy || !question.trim()} onClick={() => submit()}>
            {phase === "asking" ? "Asking…" : "Ask"}
          </button>
          <ScopeSwitch scope={s.scope} recorded={recordedMode} onChange={(scope) => genieDock.setScope(scope)} />
          {table && (
            <button type="button" className="btn agent-table-toggle" aria-pressed={tableShown} data-tip={tableShown ? "Hide table\nThe map gets the room" : "Show table\nThe rows of the answer"} onClick={() => setTableShown((t) => !t)}>
              {tableShown ? "Hide table" : "Show table"}
            </button>
          )}
          {answer?.sql && <span className="chip" title="Press U for under the hood">SQL in the drawer (U)</span>}
          {mine && onMap && onMap.kind !== "table" && (
            <button type="button" className="btn agent-reset" data-reset-map="1" data-tip={RESET_TIP} onClick={() => genieDock.resetMap()}>
              Reset map
            </button>
          )}
        </div>
        {followup && !drawn && (
          <div className="agent-followup">
            <button type="button" className="btn" disabled={phase === "asking"} onClick={() => genieDock.setDraft(followupPrompt)}>
              {followup.label}
            </button>
          </div>
        )}
        {phase === "asking" && (
          <p className="engine-note" role="status" aria-live="off">
            {waitingNote(s.status ? statusText(s.status) : null, waited)}
          </p>
        )}
        {error && (
          <p className="engine-error" role="alert">
            {error}
          </p>
        )}
        {answer && !answer.error && !noQuery && answer.text && <p className="agent-text">{boldParts(answer.text)}</p>}
        {followupNote && <p className="engine-note agent-followup-note">{followupNote}</p>}
        {earlierArea && (
          <p className="engine-note agent-earlier-area" data-earlier-area="1">
            Asked for an earlier map area ·{" "}
            <button type="button" className="btn agent-fresh-btn" disabled={busy} data-tip={"Ask again here\nAsks the same question for the map area in view"} onClick={() => submit(s.question ?? "", undefined)}>
              Ask again here
            </button>
          </p>
        )}
      </div>
      <div className="card agent-result" aria-live="polite">
        {table ? (
          <>
            {tableShown && (
              <div className="table-wrap agent-table-wrap" role="region" aria-label="The Genie Agent's answer" tabIndex={0}>
                <table className="data-table agent-table">
                  <caption className="visually-hidden">The Genie Agent's answer</caption>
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
            )}
            <p className="panel-note">{answer.rows.length === 0 ? "No rows: nothing matches." : rowsNote(answer)}</p>
            {answer.rows.length > 0 && (
              <p className="panel-note agent-places" data-places={s.sorted?.places?.placed ?? 0} data-on-map={mine && onMap ? onMap.kind : "none"}>
                {mapNote(s.sorted, mine ? onMap : null)}
              </p>
            )}
            {mine && onMap?.kind === "temporary" && outside > 0 && onFly && (
              <p className="panel-note agent-outside">
                {outside === 1 ? "1 place" : `${outside} places`} outside this view ·{" "}
                <button type="button" className="btn agent-fly" onClick={onFly}>
                  Fly to them
                </button>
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
                  <button key={sq} type="button" className="chip agent-q" data-suggested="1" disabled={phase === "asking"} onClick={() => submit(sq)}>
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
      {earlier.length > 0 && (
        <div className="agent-history" role="group" aria-label="Earlier questions">
          <span className="field-label">Earlier questions</span>
          {earlier.map(({ h, i }) => (
            <button key={i} type="button" className="chip agent-q agent-earlier" data-history={i} disabled={phase === "asking"} data-tip={`${h.question}\nShows this answer again; nothing is sent`} onClick={() => genieDock.recall(i)}>
              {questionOf(all, h.question)?.label ?? (h.question.length > 48 ? `${h.question.slice(0, 47)}…` : h.question)}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}
