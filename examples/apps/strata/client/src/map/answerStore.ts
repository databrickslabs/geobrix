// The answer the Agent panel has put on the map, while it is there. The panel publishes it when the presenter chooses "Show on map" and takes it back
// with "Show table" or on leaving the step; the page hands it to the map stage only for the Agent step, so no other step ever draws it.
import type { Places } from "./answerPlaces";

/** The step the answer belongs to: the map shows it only there. */
export const ANSWER_STEP = "agent-genie";

/**
 * The layers the map holds. The Agent step names the ground its answer stands on (acts.yaml `layers`), but its wide layout keeps the map out of sight until the answer
 * is on it: until then the map keeps what the steps before it drew (and the step after it inherits those, never the ground), so the ground is asked for only for an answer
 * that is shown. Every other step has its own layers, or holds the last ones.
 */
export function mapLayersFor(stepId: string, own: string[] | undefined, held: string[], answerShown: boolean): string[] {
  return stepId === ANSWER_STEP && answerShown && own ? own : held;
}

export interface AnswerOnMap {
  places: Places;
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

  show(places: Places): void {
    this.value = { places, n: ++this.n };
    this.listeners.forEach((l) => l());
  }

  hide(): void {
    if (!this.value) return;
    this.value = null;
    this.listeners.forEach((l) => l());
  }
}

export const answerStore = new AnswerStore();
