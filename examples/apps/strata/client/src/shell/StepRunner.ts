import type { Act, RunnerState, Step } from "./types";

type Listener = (state: RunnerState) => void;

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

  private static revealsOf(step: Step): number {
    return step.kind === "architecture" ? Math.max(1, step.reveals ?? 1) : 1;
  }

  private set(act: string, step: number, reveal: number): void {
    this.state = { act, step, reveal, requestId: this.state.requestId + 1 };
    for (const cb of this.listeners) cb(this.state);
  }

  current(): { act: Act; step: Step } {
    const act = this.acts[this.actIndex(this.state.act)];
    return { act, step: act.steps[this.state.step] };
  }

  next(): void {
    const { act, step } = this.current();
    if (this.state.reveal < StepRunner.revealsOf(step) - 1) {
      this.set(act.id, this.state.step, this.state.reveal + 1);
    } else if (this.state.step < act.steps.length - 1) {
      this.set(act.id, this.state.step + 1, 0);
    } else {
      const ai = this.actIndex(act.id);
      if (ai < this.acts.length - 1) this.set(this.acts[ai + 1].id, 0, 0);
    }
  }

  prev(): void {
    const { act } = this.current();
    if (this.state.reveal > 0) {
      this.set(act.id, this.state.step, this.state.reveal - 1);
    } else if (this.state.step > 0) {
      const s = this.state.step - 1;
      this.set(act.id, s, StepRunner.revealsOf(act.steps[s]) - 1);
    } else {
      const ai = this.actIndex(act.id);
      if (ai > 0) {
        const pa = this.acts[ai - 1];
        const s = pa.steps.length - 1;
        this.set(pa.id, s, StepRunner.revealsOf(pa.steps[s]) - 1);
      }
    }
  }

  goto(actId: string, stepIdx: number): void {
    if (!this.valid(actId, stepIdx)) return;
    this.set(actId, stepIdx, 0);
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
