// The answer of the Genie Agent on the map: one at a time, on every step. The dock's store publishes it when an answer comes (or one is shown again from
// the earlier questions), and the legend's Clear and × take it off. The map stage resolves it against the layers drawn (agent/answerOnMap.ts).
import type { SortedAnswer } from "../agent/answerOnMap";

/** The step the answer belonged to before the dock: kept until the page stops reading it (App.tsx). */
export const ANSWER_STEP = "agent-genie";

/** The layers the map holds: the Agent step's own only while the answer is on it (until the Genie step becomes a map step). */
export function mapLayersFor(stepId: string, own: string[] | undefined, held: string[], answerShown: boolean): string[] {
  return stepId === ANSWER_STEP && answerShown && own ? own : held;
}

export interface AnswerOnMap {
  sorted: SortedAnswer;
  /** A new show has a new number, so showing the same answer again frames it again. */
  n: number;
}

class AnswerStore {
  private value: AnswerOnMap | null = null;
  private listeners = new Set<() => void>();
  private n = 0;

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  get = (): AnswerOnMap | null => this.value;

  show(sorted: SortedAnswer): void {
    this.value = { sorted, n: ++this.n };
    this.listeners.forEach((l) => l());
  }

  hide(): void {
    if (!this.value) return;
    this.value = null;
    this.listeners.forEach((l) => l());
  }
}

export const answerStore = new AnswerStore();
