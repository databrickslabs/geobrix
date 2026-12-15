import { expect, test } from "vitest";
import { dotLabel, dotModel, minorLabel } from "../shell/dots";
import { StepRunner } from "../shell/StepRunner";
import type { Act, Step } from "../shell/types";

const steps = [
  { id: "a", kind: "architecture", title: "A", reveals: 3 },
  { id: "m", kind: "map", title: "M" },
  { id: "b", kind: "architecture", title: "B", reveals: 2 },
  { id: "c", kind: "architecture", title: "C", reveals: 1 },
  { id: "p", kind: "panel", title: "P", reveals: 5 },
] as Step[];

test("a step that builds in N stages gets N - 1 minor dots; one that does not gets none", () => {
  expect(dotModel(steps, 0, 0).map((d) => d.minors.length)).toEqual([2, 0, 1, 0, 0]);
});

test("reveals on a step that is not an architecture step are ignored", () => {
  expect(dotModel(steps, 4, 0)[4].parts).toBe(1);
});

test("the current step fills its minor dots up to the reveal; the steps before are full and the steps after are empty", () => {
  expect(dotModel(steps, 2, 0).map((d) => d.minors)).toEqual([[true, true], [], [false], [], []]);
  expect(dotModel(steps, 2, 1).map((d) => d.minors)).toEqual([[true, true], [], [true], [], []]);
  expect(dotModel(steps, 0, 1).map((d) => d.minors)).toEqual([[true, false], [], [false], [], []]);
  expect(dotModel(steps, 0, 2).map((d) => d.minors)).toEqual([[true, true], [], [false], [], []]);
});

test("a step to come is empty even when the reveal is high", () => {
  expect(dotModel(steps, 0, 0)[2].minors).toEqual([false]);
  expect(dotModel(steps, 0, 0)[2].shown).toBe(0);
});

test("the major dot pulses while the current step has stages left, and never otherwise", () => {
  const pulse = (cur: number, reveal: number) => dotModel(steps, cur, reveal).map((d) => d.pulse);
  expect(pulse(0, 0)).toEqual([true, false, false, false, false]);
  expect(pulse(0, 1)).toEqual([true, false, false, false, false]);
  expect(pulse(0, 2)).toEqual([false, false, false, false, false]);
  expect(pulse(1, 0)).toEqual([false, false, false, false, false]);
  // A step with one stage never pulses, nor does a step that is not current.
  expect(pulse(3, 0)).toEqual([false, false, false, false, false]);
  expect(pulse(2, 0)[0]).toBe(false);
});

test("the pulse and the fill follow the runner across next and prev, boundary to boundary", () => {
  const act: Act = { id: "x", title: "X", minutes: 1, steps };
  const r = new StepRunner([act], undefined, { stepByStep: true });
  const seen: string[] = [];
  const snap = () => {
    const d = dotModel(steps, r.state.step, r.state.reveal);
    seen.push(`${r.state.step}.${r.state.reveal}:${d[r.state.step].pulse ? "pulse" : "still"}:${d[0].minors.map((m) => (m ? 1 : 0)).join("")}`);
  };
  snap();
  r.next(); snap(); // 0.1
  r.next(); snap(); // 0.2, fully built
  r.next(); snap(); // 1.0
  r.prev(); snap(); // back to 0.2 (prev lands on the last stage)
  r.prev(); snap(); // 0.1
  r.prev(); snap(); // 0.0
  expect(seen).toEqual(["0.0:pulse:00", "0.1:pulse:10", "0.2:still:11", "1.0:still:11", "0.2:still:11", "0.1:pulse:10", "0.0:pulse:00"]);
});

test("a skim step is marked in the model and its label, and others are not", () => {
  const withSkim = [{ id: "s", kind: "architecture", title: "S", reveals: 2, skim: true }, { id: "t", kind: "map", title: "T" }] as Step[];
  const d = dotModel(withSkim, 1, 0);
  expect(d.map((x) => x.skim)).toEqual([true, false]);
  expect(dotLabel(withSkim[0], d[0])).toBe("S (architecture, skim), builds in 2 parts, 2 shown");
  expect(dotLabel(withSkim[1], d[1])).toBe("T (map)");
});

test("the labels say how many parts a step has and how many are on show", () => {
  const d = dotModel(steps, 0, 1);
  expect(dotLabel(steps[0], d[0])).toBe("A (architecture), builds in 3 parts, 2 shown");
  expect(dotLabel(steps[2], d[2])).toBe("B (architecture), builds in 2 parts, 0 shown");
  expect(dotLabel(steps[1], d[1])).toBe("M (map)");
  expect(minorLabel(steps[0], d[0], 0)).toBe("A, part 2 of 3");
  expect(minorLabel(steps[0], d[0], 1)).toBe("A, part 3 of 3");
});

test("a step that is not built step by step is one dot: no minor dots, no pulse, no parts in its label", () => {
  const d = dotModel(steps, 0, 2, false);
  expect(d.map((x) => x.minors)).toEqual([[], [], [], [], []]);
  expect(d.map((x) => x.pulse)).toEqual([false, false, false, false, false]);
  expect(d.map((x) => x.parts)).toEqual([1, 1, 1, 1, 1]);
  expect(dotLabel(steps[0], d[0])).toBe("A (architecture)");
  // built, the step in view is full and the ones to come are empty
  expect(d.map((x) => x.shown)).toEqual([1, 0, 0, 0, 0]);
});

test("a label names the dot where the step has one; the title stands in where it has none", () => {
  const two = [{ id: "s", kind: "map", title: "The heading", label: "Short" }, { id: "t", kind: "map", title: "T" }] as Step[];
  const d = dotModel(two, 0, 0);
  expect(dotLabel(two[0], d[0])).toBe("Short (map)");
  expect(dotLabel(two[1], d[1])).toBe("T (map)");
});
