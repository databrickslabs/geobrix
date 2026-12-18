// The Genie Agent's state across the talk: whether its dock is open on the step in view, and its one conversation (the draft in the box, the question
// out, the answer held, the five before it). It lives outside React, so a question still out when the presenter changes step lands where the presenter
// is, and a minimize, a step with no map, or a remount loses nothing. The map's one answer is published to answerStore.
import type { Bounds } from "../map/answerPlaces";
import { answerStore } from "../map/answerStore";
import { layerNeeds } from "../map/layerChoices";
import { mapReset } from "../map/mapReset";
import { askGenie, failureNote, type GenieAnswer } from "../queries/genie";
import { GENIE_NOTES, setLiveNote } from "../shell/liveNotes";
import type { AgentQuestion } from "../shell/types";
import { cleanQuestion } from "./aliases";
import { answerLayers, sortAnswer, type SortedAnswer } from "./answerOnMap";
import { subjectsIn } from "./fit";
import type { AskedOn } from "./mapArea";

/** The step that opens the dock: the Agent topic's Genie step. Every other step opens it minimized. */
export const OPEN_ON = "agent-genie";
/** How many earlier answers the dock keeps. */
export const HISTORY_MAX = 5;

export type DockPhase = "idle" | "asking" | "done" | "error";

/** The list of ideas the dock has open over its chips: the curated Suggestions, or null for none. */
export type IdeasPanel = "suggest" | "genie";

/** The most questions a fresh ask for ideas keeps. */
export const FRESH_MAX = 3;

/** An ask for fresh ideas (Genie asked what to ask, on the map in view): it is not a question of the conversation and leaves the answer and the map as they are. */
export interface FreshIdeas {
  /** The step it was asked on: the ideas are shown there only. */
  stepId: string | null;
  /** The layers on the map when it was asked (`layerSetKey`): ideas for another set are marked as for the earlier map. Null where none was named. */
  key: string | null;
  phase: "idle" | "asking" | "done" | "error";
  askedAt: number | null;
  status: string | null;
  questions: string[];
}

const NO_FRESH: FreshIdeas = { stepId: null, key: null, phase: "idle", askedAt: null, status: null, questions: [] };

export type { AskedOn };

/** What a typed question is asked about: the map area in view (the default), or all data. */
export type AskScope = "here" | "all";

export interface HeldAnswer {
  question: string;
  answer: GenieAnswer;
  sorted: SortedAnswer | null;
  askedOn: AskedOn;
  /** The conversation the answer sits in and the chip that opened it, so a recall puts a follow-up on this thread, not the latest one's. */
  conversationId: string | null;
  opener: string | null;
}

export interface DockState {
  /** The presenter's open or minimize, for the step change (request) it was made on. */
  override: { request: number; open: boolean } | null;
  /** `/` asked for the box's focus; the open dock takes it once. */
  wantFocus: boolean;
  /** The box's words; null while nobody has touched it (it shows the start question). */
  draft: string | null;
  phase: DockPhase;
  status: string | null;
  askedAt: number | null;
  question: string | null;
  answer: GenieAnswer | null;
  /** The answer in view, sorted for the map; the map shows it while answerStore holds this same object. */
  sorted: SortedAnswer | null;
  error: string | null;
  conversationId: string | null;
  opener: string | null;
  /** The switch beside Ask: a typed question is asked for the map area in view, or across all data. */
  scope: AskScope;
  /** Where the answer in view was asked (a recall shows where that one was): the dock says so when the view has moved away from it. */
  askedOn: AskedOn | null;
  /** The last answers, newest first, at most HISTORY_MAX. */
  history: HeldAnswer[];
  /** The list of ideas open over the chips (it closes when a question is asked). */
  ideas: IdeasPanel | null;
  fresh: FreshIdeas;
}

const START: DockState = { override: null, wantFocus: false, draft: null, phase: "idle", status: null, askedAt: null, question: null, answer: null, sorted: null, error: null, conversationId: null, opener: null, scope: "here", askedOn: null, history: [], ideas: null, fresh: NO_FRESH };

/** Whether the dock is open on this step: the presenter's choice for this step change, else open on the Genie step only. */
export function isOpen(s: Pick<DockState, "override">, stepId: string, request: number): boolean {
  return s.override && s.override.request === request ? s.override.open : stepId === OPEN_ON;
}

export interface DockAskOptions {
  /** The question it follows: it continues that conversation when the last opener was that question. */
  follows?: string;
  all: AgentQuestion[];
  stepId: string;
  bounds?: Bounds;
  /** The note on the map area (`mapAreaNote`), sent after the question; left out for a checked question and for an ask across all data. */
  note?: string;
  /** A seam for tests. */
  ask?: typeof askGenie;
}

const sqlNote = (a: GenieAnswer) => (a.sql ? { title: "The SQL Genie wrote", code: a.sql, lang: "sql" } : null);

class GenieDockStore {
  private state: DockState = START;
  private listeners = new Set<() => void>();
  /** A number for each question, so an answer that comes after a reset is dropped. */
  private seq = 0;
  private freshSeq = 0;
  /** What came back from an ask for ideas, by step and set of layers: asking again for the same map shows it, and asks Genie nothing. */
  private freshKept = new Map<string, string[]>();

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): DockState => this.state;

  private set(patch: Partial<DockState>): void {
    this.state = { ...this.state, ...patch };
    this.listeners.forEach((l) => l());
  }

  setOpen(request: number, open: boolean): void {
    this.set({ override: { request, open } });
  }

  focusAsk(request: number): void {
    this.set({ override: { request, open: true }, wantFocus: true });
  }

  /** Opens the dock on this step with a list of ideas over its chips (the pill's ✦). */
  openIdeas(request: number, which: IdeasPanel): void {
    this.set({ override: { request, open: true }, ideas: which });
  }

  /** Reset map: the answer leaves the map, the step's layers go back to how it opens, and the camera eases to its view. The conversation, the answer in the dock and the history stay. */
  resetMap(): void {
    mapReset.request(true);
  }

  /** Opens a list of ideas, whichever is open (the empty Suggestions send the presenter to Genie recommends). */
  showIdeas(which: IdeasPanel): void {
    this.set({ ideas: which });
  }

  /** The ✦ button: the list opens, or closes when it is the one open. */
  toggleIdeas(which: IdeasPanel): void {
    this.set({ ideas: this.state.ideas === which ? null : which });
  }

  setScope(scope: AskScope): void {
    this.set({ scope });
  }

  focusTaken(): void {
    if (this.state.wantFocus) this.set({ wantFocus: false });
  }

  setDraft(text: string): void {
    this.set({ draft: text });
  }

  /** Sends a question; one at a time (another while one is out is not sent). A new answer replaces the last on the map; a failed one leaves the map as it was. */
  async ask(text: string, o: DockAskOptions): Promise<void> {
    if (this.state.phase === "asking" || this.state.fresh.phase === "asking") return;
    const s = this.state;
    const conversationId = o.follows && s.opener === o.follows ? (s.conversationId ?? undefined) : undefined;
    const n = ++this.seq;
    this.set({ draft: text, question: text, phase: "asking", status: null, askedAt: Date.now(), answer: null, askedOn: null, error: null, ideas: null });
    // The layers the question names go on the map now, so they are drawing while Genie thinks.
    layerNeeds.request({ tags: [...subjectsIn(text)] });
    // The SQL note stays with the answer on the map until a new answer replaces it: a refusal or a failure leaves both as they were.
    const onStatus = (status: string) => {
      if (n === this.seq) this.set({ status });
    };
    try {
      const a = await (o.ask ?? askGenie)(text, { onStatus, ...(conversationId ? { conversationId } : {}), ...(o.note ? { note: o.note } : {}) });
      if (n !== this.seq) return;
      // A failed answer is told by its code alone, never by the error's own words.
      const failure = a.error ? (a.errorCode ? failureNote(a) : a.error) : null;
      if (failure) return this.set({ answer: a, error: failure, phase: "error" });
      const sorted = sortAnswer(a, text);
      const thread = conversationId
        ? { conversationId, opener: s.opener }
        : { conversationId: a.conversationId ?? null, opener: o.all.find((q) => q.text === text.trim())?.id ?? null };
      const askedOn: AskedOn = { stepId: o.stepId, ...(o.bounds ? { bounds: o.bounds } : {}), ...(o.note ? { here: true as const } : {}) };
      const held: HeldAnswer = { question: text, answer: a, sorted, askedOn, ...thread };
      this.set({
        answer: a,
        sorted,
        askedOn,
        phase: "done",
        ...thread,
        history: [held, ...this.state.history].slice(0, HISTORY_MAX),
      });
      setLiveNote(GENIE_NOTES, "genie-sql", sqlNote(a));
      // An answer whose ids belong to a layer that is not on the map brings the layer, and the focus follows it (the map stage resolves it against the layers drawn).
      layerNeeds.request({ layers: answerLayers(sorted) });
      if (sorted) answerStore.show(sorted);
      else answerStore.hide();
    } catch (e) {
      if (n !== this.seq) return;
      this.set({ error: e instanceof Error ? e.message : String(e), phase: "error" });
    }
  }

  /** Asks Genie for ideas on the map in view: `prompts` are the asks in turn (the next only when Genie suggests nothing to the one before), and the suggested questions it sends back are kept for the step, in the app's names (`Lease A`, not `Lease A (hero)`). `fit` keeps one that fits the map (its time phrase fixed) and drops the rest, before the first FRESH_MAX are kept. One at a time, and not while a question is out. */
  async askFresh(stepId: string, prompts: string | string[], ask?: typeof askGenie, fit?: (question: string) => string | null, key: string | null = null, note?: string): Promise<void> {
    if (this.state.fresh.phase === "asking" || this.state.phase === "asking") return;
    const kept = key === null ? undefined : this.freshKept.get(`${stepId}|${key}`);
    if (kept) return this.set({ fresh: { stepId, key, phase: "done", askedAt: null, status: null, questions: kept } });
    const n = ++this.freshSeq;
    this.set({ fresh: { stepId, key, phase: "asking", askedAt: Date.now(), status: null, questions: [] } });
    const onStatus = (status: string) => {
      if (n === this.freshSeq) this.set({ fresh: { ...this.state.fresh, status } });
    };
    let failed = false;
    try {
      for (const prompt of Array.isArray(prompts) ? prompts : [prompts]) {
        const a = await (ask ?? askGenie)(prompt, { onStatus, ...(note ? { note } : {}) });
        if (n !== this.freshSeq) return;
        // Genie's own words are always a refusal to suggest; only the suggested questions count. A failed ask is no ideas.
        failed = !!a.error;
        const questions = a.error ? [] : (a.suggestedQuestions ?? []).filter((q) => q.trim() !== "").map(cleanQuestion).flatMap((q) => (fit ? (fit(q) ?? []) : [q])).slice(0, FRESH_MAX);
        if (questions.length > 0) {
          if (key !== null) this.freshKept.set(`${stepId}|${key}`, questions);
          return this.set({ fresh: { stepId, key, phase: "done", askedAt: null, status: null, questions } });
        }
        if (a.error) break;
      }
      this.set({ fresh: { stepId, key, phase: failed ? "error" : "done", askedAt: null, status: null, questions: [] } });
    } catch {
      if (n === this.freshSeq) this.set({ fresh: { stepId, key, phase: "error", askedAt: null, status: null, questions: [] } });
    }
  }

  /** Shows an earlier answer again, from memory: the dock's answer, its SQL, and the map's one answer, and the conversation it sits in. No question is sent. */
  recall(index: number): void {
    const h = this.state.history[index];
    if (!h || this.state.phase === "asking") return;
    this.set({ draft: h.question, question: h.question, answer: h.answer, sorted: h.sorted, askedOn: h.askedOn, error: null, status: null, phase: "done", conversationId: h.conversationId, opener: h.opener });
    setLiveNote(GENIE_NOTES, "genie-sql", sqlNote(h.answer));
    if (h.sorted) answerStore.show(h.sorted);
    else answerStore.hide();
  }

  /** For tests: forget the conversation, the map's answer and the SQL note. */
  reset(): void {
    this.seq++;
    this.freshSeq++;
    this.freshKept.clear();
    this.state = START;
    answerStore.hide();
    setLiveNote(GENIE_NOTES, "genie-sql", null);
    this.listeners.forEach((l) => l());
  }
}

export const genieDock = new GenieDockStore();

/** For tests: forget the last answer (the name the old Agent panel's tests knew). */
export function resetAgent(): void {
  genieDock.reset();
}
