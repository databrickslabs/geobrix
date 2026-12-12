import type { Act, RunnerState, Step } from "./types";

type Listener = (state: RunnerState) => void;

/** How many stages a step builds in: an architecture step reveals its diagram in `reveals` parts; any other step is one. */
export function revealsOf(step: Step): number {
  return step.kind === "architecture" ? Math.max(1, step.reveals ?? 1) : 1;
}

export class StepRunner {
  state: RunnerState;
  private listeners = new Set<Listener>();

  constructor(private acts: Act[], start?: { act: string; step: number }) {
    const first = acts[0]?.id ?? "";
    this.state = { act: first, step: 0, reveal: 0, requestId: 0 };
    if (start && this.valid(start.act, start.step)) {
      this.state = { act: start.act, step: start.step, reveal: 0, requestId: 0 };
    }
  }

  private actIndex(id: string): number {
    return this.acts.findIndex((a) => a.id === id);
  }

  private valid(actId: string, step: number): boolean {
    const a = this.acts[this.actIndex(actId)];
    return !!a && Number.isInteger(step) && step >= 0 && step < a.steps.length;
  }

  private set(act: string, step: number, reveal: number): void {
    this.state = { act, step, reveal, requestId: this.state.requestId + 1 };
    for (const cb of this.listeners) cb(this.state);
  }

  current(): { act: Act; step: Step } {
    const act = this.acts[this.actIndex(this.state.act)];
    return { act, step: act.steps[this.state.step] };
  }

  /** Whether → and ← pass over the steps the act script marks `skim`. Off by default; the presenter menu turns it on. */
  skim = false;

  setSkim(on: boolean): void {
    this.skim = on;
  }

  private passes(step: Step): boolean {
    return !(this.skim && step.skim);
  }

  /** The step after this one that the arrows stop at, in this act or the first act after it that has one. */
  private after(actIdx: number, stepIdx: number): { act: number; step: number } | null {
    for (let ai = actIdx; ai < this.acts.length; ai++) {
      const steps = this.acts[ai].steps;
      for (let si = ai === actIdx ? stepIdx + 1 : 0; si < steps.length; si++) if (this.passes(steps[si])) return { act: ai, step: si };
    }
    return null;
  }

  /** The step before this one that the arrows stop at, in this act or the last act before it that has one. */
  private before(actIdx: number, stepIdx: number): { act: number; step: number } | null {
    for (let ai = actIdx; ai >= 0; ai--) {
      const steps = this.acts[ai].steps;
      for (let si = ai === actIdx ? stepIdx - 1 : steps.length - 1; si >= 0; si--) if (this.passes(steps[si])) return { act: ai, step: si };
    }
    return null;
  }

  next(): void {
    const { act, step } = this.current();
    if (this.state.reveal < revealsOf(step) - 1) {
      this.set(act.id, this.state.step, this.state.reveal + 1);
      return;
    }
    const to = this.after(this.actIndex(act.id), this.state.step);
    if (to) this.set(this.acts[to.act].id, to.step, 0);
  }

  prev(): void {
    const { act } = this.current();
    if (this.state.reveal > 0) {
      this.set(act.id, this.state.step, this.state.reveal - 1);
      return;
    }
    const to = this.before(this.actIndex(act.id), this.state.step);
    if (to) {
      const target = this.acts[to.act];
      this.set(target.id, to.step, revealsOf(target.steps[to.step]) - 1);
    }
  }

  /** Goes to a step, at the stage of it that is asked for (the first by default; a stage past the last is the last). */
  goto(actId: string, stepIdx: number, reveal = 0): void {
    if (!this.valid(actId, stepIdx)) return;
    const last = revealsOf(this.acts[this.actIndex(actId)].steps[stepIdx]) - 1;
    const r = Number.isInteger(reveal) ? Math.min(Math.max(reveal, 0), last) : 0;
    this.set(actId, stepIdx, r);
  }

  toggleExplainLive(): void {
    const { act, step } = this.current();
    const wantArchitecture = step.kind !== "architecture";
    const target = act.steps.findIndex((s) => (s.kind === "architecture") === wantArchitecture);
    if (target >= 0) this.set(act.id, target, 0);
  }

  isCurrent(requestId: number): boolean {
    return requestId === this.state.requestId;
  }

  onChange = (cb: Listener): (() => void) => {
    this.listeners.add(cb);
    return () => {
      this.listeners.delete(cb);
    };
  };
}
