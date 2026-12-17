// The Genie Agent's state across the talk: whether its dock is open on the step in view, and its one conversation (the draft in the box, the question
// out, the answer held, the five before it). It lives outside React, so a question still out when the presenter changes step lands where the presenter
// is, and a minimize, a step with no map, or a remount loses nothing. The map's one answer is published to answerStore.
import type { Bounds } from "../map/answerPlaces";
import { answerStore } from "../map/answerStore";
import { askGenie, failureNote, type GenieAnswer } from "../queries/genie";
import { GENIE_NOTES, setLiveNote } from "../shell/liveNotes";
import type { AgentQuestion } from "../shell/types";
import { sortAnswer, type SortedAnswer } from "./answerOnMap";

/** The step that opens the dock: the Agent topic's Genie step. Every other step opens it minimized. */
export const OPEN_ON = "agent-genie";
/** How many earlier answers the dock keeps. */
export const HISTORY_MAX = 5;

export type DockPhase = "idle" | "asking" | "done" | "error";

/** The list of ideas the dock has open over its chips: the curated Suggestions, or null for none. */
export type IdeasPanel = "suggest";

/** Where a question was asked: the step and the view's bounds (room for "Asked on <step> · Ask again here"). */
export interface AskedOn {
  stepId: string;
  bounds?: Bounds;
}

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
  /** The last answers, newest first, at most HISTORY_MAX. */
  history: HeldAnswer[];
  /** The list of ideas open over the chips (it closes when a question is asked). */
  ideas: IdeasPanel | null;
}

const START: DockState = { override: null, wantFocus: false, draft: null, phase: "idle", status: null, askedAt: null, question: null, answer: null, sorted: null, error: null, conversationId: null, opener: null, history: [], ideas: null };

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
  /** A seam for tests. */
  ask?: typeof askGenie;
}

const sqlNote = (a: GenieAnswer) => (a.sql ? { title: "The SQL Genie wrote", code: a.sql, lang: "sql" } : null);

class GenieDockStore {
  private state: DockState = START;
  private listeners = new Set<() => void>();
  /** A number for each question, so an answer that comes after a reset is dropped. */
  private seq = 0;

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

  /** The ✦ button: the list opens, or closes when it is the one open. */
  toggleIdeas(which: IdeasPanel): void {
    this.set({ ideas: this.state.ideas === which ? null : which });
  }

  focusTaken(): void {
    if (this.state.wantFocus) this.set({ wantFocus: false });
  }

  setDraft(text: string): void {
    this.set({ draft: text });
  }

  /** Sends a question; one at a time (another while one is out is not sent). A new answer replaces the last on the map; a failed one leaves the map as it was. */
  async ask(text: string, o: DockAskOptions): Promise<void> {
    if (this.state.phase === "asking") return;
    const s = this.state;
    const conversationId = o.follows && s.opener === o.follows ? (s.conversationId ?? undefined) : undefined;
    const n = ++this.seq;
    this.set({ draft: text, question: text, phase: "asking", status: null, askedAt: Date.now(), answer: null, error: null, ideas: null });
    // The SQL note stays with the answer on the map until a new answer replaces it: a refusal or a failure leaves both as they were.
    const onStatus = (status: string) => {
      if (n === this.seq) this.set({ status });
    };
    try {
      const a = await (o.ask ?? askGenie)(text, conversationId ? { onStatus, conversationId } : { onStatus });
      if (n !== this.seq) return;
      // A failed answer is told by its code alone, never by the error's own words.
      const failure = a.error ? (a.errorCode ? failureNote(a) : a.error) : null;
      if (failure) return this.set({ answer: a, error: failure, phase: "error" });
      const sorted = sortAnswer(a);
      const thread = conversationId
        ? { conversationId, opener: s.opener }
        : { conversationId: a.conversationId ?? null, opener: o.all.find((q) => q.text === text.trim())?.id ?? null };
      const held: HeldAnswer = { question: text, answer: a, sorted, askedOn: { stepId: o.stepId, ...(o.bounds ? { bounds: o.bounds } : {}) }, ...thread };
      this.set({
        answer: a,
        sorted,
        phase: "done",
        ...thread,
        history: [held, ...this.state.history].slice(0, HISTORY_MAX),
      });
      setLiveNote(GENIE_NOTES, "genie-sql", sqlNote(a));
      if (sorted) answerStore.show(sorted);
      else answerStore.hide();
    } catch (e) {
      if (n !== this.seq) return;
      this.set({ error: e instanceof Error ? e.message : String(e), phase: "error" });
    }
  }

  /** Shows an earlier answer again, from memory: the dock's answer, its SQL, and the map's one answer, and the conversation it sits in. No question is sent. */
  recall(index: number): void {
    const h = this.state.history[index];
    if (!h || this.state.phase === "asking") return;
    this.set({ draft: h.question, question: h.question, answer: h.answer, sorted: h.sorted, error: null, status: null, phase: "done", conversationId: h.conversationId, opener: h.opener });
    setLiveNote(GENIE_NOTES, "genie-sql", sqlNote(h.answer));
    if (h.sorted) answerStore.show(h.sorted);
    else answerStore.hide();
  }

  /** For tests: forget the conversation, the map's answer and the SQL note. */
  reset(): void {
    this.seq++;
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
