import { describe, expect, test } from "vitest";
import { StepRunner } from "../shell/StepRunner";

const acts = [
  { id: "a1", steps: [{ id: "s1", kind: "architecture", reveals: 2 }, { id: "s2", kind: "map" }] },
  { id: "a2", steps: [{ id: "t1", kind: "panel" }] },
];

test("reveals count as steps before the next step", () => {
  const r = new StepRunner(acts as any);
  r.next(); expect([r.state.step, r.state.reveal]).toEqual([0, 1]);
  r.next(); expect([r.state.step, r.state.reveal]).toEqual([1, 0]);
});

test("next at the end of an act moves to the next act", () => {
  const r = new StepRunner(acts as any); r.goto("a1", 1); r.next();
  expect(r.state.act).toBe("a2");
});

test("rapid transitions leave only the latest request current", () => {
  const r = new StepRunner(acts as any); const id0 = r.state.requestId;
  r.next(); r.next(); r.prev();
  expect(r.isCurrent(id0)).toBe(false); expect(r.isCurrent(r.state.requestId)).toBe(true);
});

test("toggleExplainLive jumps between the first architecture step and first live step", () => {
  const r = new StepRunner(acts as any); r.toggleExplainLive();
  expect(r.state.step).toBe(1); r.toggleExplainLive(); expect(r.state.step).toBe(0);
});

describe("edges", () => {
  test("prev at the start and next at the end do nothing and keep the request current", () => {
    const r = new StepRunner(acts as any);
    const id = r.state.requestId;
    r.prev();
    expect(r.state.requestId).toBe(id);
    r.goto("a2", 0);
    const id2 = r.state.requestId;
    r.next();
    expect(r.state.requestId).toBe(id2);
    expect([r.state.act, r.state.step]).toEqual(["a2", 0]);
  });

  test("prev from a step lands on the last reveal of an architecture step", () => {
    const r = new StepRunner(acts as any); r.goto("a1", 1); r.prev();
    expect([r.state.step, r.state.reveal]).toEqual([0, 1]);
    r.prev();
    expect([r.state.step, r.state.reveal]).toEqual([0, 0]);
  });

  test("prev from the first step of an act lands on the last step of the previous act", () => {
    const r = new StepRunner(acts as any); r.goto("a2", 0); r.prev();
    expect([r.state.act, r.state.step]).toEqual(["a1", 1]);
  });

  test("goto ignores an unknown act or step", () => {
    const r = new StepRunner(acts as any); const id = r.state.requestId;
    r.goto("nope", 0); r.goto("a1", 9);
    expect(r.state.requestId).toBe(id);
  });

  test("toggleExplainLive does nothing in an act with only one kind", () => {
    const r = new StepRunner(acts as any); r.goto("a2", 0); const id = r.state.requestId;
    r.toggleExplainLive();
    expect(r.state.requestId).toBe(id);
  });

  test("onChange fires on every transition and stops after unsubscribe", () => {
    const r = new StepRunner(acts as any); const seen: number[] = [];
    const off = r.onChange((s) => seen.push(s.requestId));
    r.next(); r.next(); off(); r.next();
    expect(seen).toEqual([1, 2]);
  });

  test("current returns the act and step objects", () => {
    const r = new StepRunner(acts as any); r.goto("a1", 1);
    expect(r.current().step.id).toBe("s2");
    expect(r.current().act.id).toBe("a1");
  });
});
