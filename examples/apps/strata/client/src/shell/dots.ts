import { revealsOf } from "./StepRunner";
import { labelOf, type Step } from "./types";

/** One step of the footer: its major dot, and a smaller dot for each stage after the first that it builds in. */
export interface StepDots {
  /** How many stages the step builds in (1 when it does not build). */
  parts: number;
  /** The stages on show: all of them for a step passed, `reveal + 1` for the current one, none for one to come. */
  shown: number;
  /** One flag per minor dot (`parts - 1` of them): true when the stage it stands for is on show. */
  minors: boolean[];
  /** The act script marks the step as one to pass over quickly: its dots are lighter. */
  skim: boolean;
  /** The step is on and has stages left: its major dot says "press next to build". */
  pulse: boolean;
}

/**
 * The dots of an act's steps, given the step in view and how far it is built. A step that is not built step by step is one stage: it has no minor dots and
 * never pulses.
 */
export function dotModel(steps: Pick<Step, "kind" | "reveals" | "skim">[], current: number, reveal: number, stepByStep = true): StepDots[] {
  return steps.map((s, i) => {
    const parts = stepByStep ? revealsOf(s as Step) : 1;
    const shown = i < current ? parts : i === current ? Math.min(parts, Math.max(0, reveal) + 1) : 0;
    // The first stage is the major dot itself; minor dot k (from 1) is filled once stage k + 1 is on show.
    const minors = Array.from({ length: parts - 1 }, (_, k) => shown >= k + 2);
    return { parts, shown, minors, skim: s.skim === true, pulse: i === current && parts > 1 && shown < parts };
  });
}

/** The major dot's label: the step, and for one that builds in stages how many parts it has and how many are on show. */
export function dotLabel(step: Pick<Step, "title" | "kind" | "label">, d: StepDots): string {
  const base = `${labelOf(step)} (${step.kind}${d.skim ? ", skim" : ""})`;
  return d.parts > 1 ? `${base}, builds in ${d.parts} parts, ${d.shown} shown` : base;
}

/** A minor dot's label: the step, and which of its parts the dot shows (the first part is the major dot). */
export function minorLabel(step: Pick<Step, "title" | "label">, d: StepDots, k: number): string {
  return `${labelOf(step)}, part ${k + 2} of ${d.parts}`;
}
