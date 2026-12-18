import { describe, expect, test } from "vitest";
import { applyCut } from "../shell/cut";
import { StepRunner } from "../shell/StepRunner";

/** The stepping of a presenter who turned "Build diagrams step by step" on; the tests below that are not about the setting walk it. */
const ON = { stepByStep: true };

const acts = [
  { id: "a1", steps: [{ id: "s1", kind: "architecture", reveals: 2 }, { id: "s2", kind: "map" }] },
  { id: "a2", steps: [{ id: "t1", kind: "panel" }] },
];

test("reveals count as steps before the next step", () => {
  const r = new StepRunner(acts as any, undefined, ON);
  r.next(); expect([r.state.step, r.state.reveal]).toEqual([0, 1]);
  r.next(); expect([r.state.step, r.state.reveal]).toEqual([1, 0]);
});

test("next at the end of an act moves to the next act", () => {
  const r = new StepRunner(acts as any, undefined, ON); r.goto("a1", 1); r.next();
  expect(r.state.act).toBe("a2");
});

test("rapid transitions leave only the latest request current", () => {
  const r = new StepRunner(acts as any, undefined, ON); const id0 = r.state.requestId;
  r.next(); r.next(); r.prev();
  expect(r.isCurrent(id0)).toBe(false); expect(r.isCurrent(r.state.requestId)).toBe(true);
});

test("toggleExplainLive jumps between the first architecture step and first live step", () => {
  const r = new StepRunner(acts as any, undefined, ON); r.toggleExplainLive();
  expect(r.state.step).toBe(1); r.toggleExplainLive(); expect(r.state.step).toBe(0);
});

describe("edges", () => {
  test("prev at the start and next at the end do nothing and keep the request current", () => {
    const r = new StepRunner(acts as any, undefined, ON);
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
    const r = new StepRunner(acts as any, undefined, ON); r.goto("a1", 1); r.prev();
    expect([r.state.step, r.state.reveal]).toEqual([0, 1]);
    r.prev();
    expect([r.state.step, r.state.reveal]).toEqual([0, 0]);
  });

  test("prev from the first step of an act lands on the last step of the previous act", () => {
    const r = new StepRunner(acts as any, undefined, ON); r.goto("a2", 0); r.prev();
    expect([r.state.act, r.state.step]).toEqual(["a1", 1]);
  });

  test("goto ignores an unknown act or step", () => {
    const r = new StepRunner(acts as any, undefined, ON); const id = r.state.requestId;
    r.goto("nope", 0); r.goto("a1", 9);
    expect(r.state.requestId).toBe(id);
  });

  test("toggleExplainLive does nothing in an act with only one kind", () => {
    const r = new StepRunner(acts as any, undefined, ON); r.goto("a2", 0); const id = r.state.requestId;
    r.toggleExplainLive();
    expect(r.state.requestId).toBe(id);
  });

  test("onChange fires on every transition and stops after unsubscribe", () => {
    const r = new StepRunner(acts as any, undefined, ON); const seen: number[] = [];
    const off = r.onChange((s) => seen.push(s.requestId));
    r.next(); r.next(); off(); r.next();
    expect(seen).toEqual([1, 2]);
  });

  test("current returns the act and step objects", () => {
    const r = new StepRunner(acts as any, undefined, ON); r.goto("a1", 1);
    expect(r.current().step.id).toBe("s2");
    expect(r.current().act.id).toBe("a1");
  });
});

describe("goto with a stage", () => {
  const r = () => new StepRunner(acts as any, undefined, ON);
  test("lands on the stage asked for and counts as a new request", () => {
    const runner = r();
    const id = runner.state.requestId;
    runner.goto("a1", 0, 1);
    expect([runner.state.step, runner.state.reveal]).toEqual([0, 1]);
    expect(runner.state.requestId).toBe(id + 1);
    expect(runner.isCurrent(id)).toBe(false);
  });
  test("with no stage it goes to the first, as before", () => {
    const runner = r();
    runner.goto("a1", 0, 1);
    runner.goto("a1", 0);
    expect(runner.state.reveal).toBe(0);
  });
  test("a stage past the last is the last; a negative or odd one is the first; a step with one stage has only the first", () => {
    const runner = r();
    runner.goto("a1", 0, 9);
    expect(runner.state.reveal).toBe(1);
    runner.goto("a1", 0, -2);
    expect(runner.state.reveal).toBe(0);
    runner.goto("a1", 0, 0.5);
    expect(runner.state.reveal).toBe(0);
    runner.goto("a1", 1, 3);
    expect([runner.state.step, runner.state.reveal]).toEqual([1, 0]);
  });
  test("an act or step that is not there is ignored, with the stage or without", () => {
    const runner = r();
    const id = runner.state.requestId;
    runner.goto("nope", 0, 1);
    runner.goto("a1", 7, 1);
    runner.goto("a1", -1, 0);
    expect(runner.state.requestId).toBe(id);
  });
});

describe("skim", () => {
  const S = (id: string, skim = false, extra: object = {}) => ({ id, kind: "map", skim, ...extra });
  const where = (r: StepRunner) => `${r.state.act}.${r.state.step}.${r.state.reveal}`;
  const script = [
    { id: "a", steps: [S("a0"), S("a1", true), { id: "a2", kind: "architecture", reveals: 2 }, S("a3", true)] },
    { id: "b", steps: [S("b0", true), S("b1", true)] },
    { id: "c", steps: [S("c0", true), S("c1"), S("c2", true)] },
    { id: "d", steps: [S("d0")] },
  ] as any;
  const walk = (r: StepRunner, n: number, dir: "next" | "prev") => {
    const out: string[] = [where(r)];
    for (let i = 0; i < n; i++) {
      r[dir]();
      out.push(where(r));
    }
    return out;
  };

  test("with skim off every step is visited, as before", () => {
    const r = new StepRunner(script, undefined, ON);
    expect(walk(r, 12, "next")).toEqual(["a.0.0", "a.1.0", "a.2.0", "a.2.1", "a.3.0", "b.0.0", "b.1.0", "c.0.0", "c.1.0", "c.2.0", "d.0.0", "d.0.0", "d.0.0"]);
  });

  test("with skim on the arrows pass the skim steps, build through the stages of the others, and pass an act that is all skim", () => {
    const r = new StepRunner(script, undefined, ON);
    r.setSkim(true);
    expect(walk(r, 8, "next")).toEqual(["a.0.0", "a.2.0", "a.2.1", "c.1.0", "d.0.0", "d.0.0", "d.0.0", "d.0.0", "d.0.0"]);
  });

  test("going back is the same path in reverse, landing on the last stage of a step that builds", () => {
    const r = new StepRunner(script, undefined, ON);
    r.setSkim(true);
    r.goto("d", 0);
    expect(walk(r, 6, "prev")).toEqual(["d.0.0", "c.1.0", "a.2.1", "a.2.0", "a.0.0", "a.0.0", "a.0.0"]);
  });

  test("a skim step that is the last of an act moves on to the next act's first step that is not skim", () => {
    const r = new StepRunner(script, undefined, ON);
    r.setSkim(true);
    r.goto("a", 3);
    r.next();
    expect(where(r)).toBe("c.1.0");
    r.goto("c", 2);
    r.next();
    expect(where(r)).toBe("d.0.0");
    r.goto("c", 0);
    r.prev();
    expect(where(r)).toBe("a.2.1");
  });

  test("a dot click, E and U still reach a skim step, and the arrows go on from it", () => {
    const r = new StepRunner(script, undefined, ON);
    r.setSkim(true);
    r.goto("a", 1);
    expect(where(r)).toBe("a.1.0");
    r.next();
    expect(where(r)).toBe("a.2.0");
    r.goto("a", 1);
    r.prev();
    expect(where(r)).toBe("a.0.0");
    r.goto("c", 0);
    r.toggleExplainLive();
    expect(r.current().step.id).toBe("c0");
  });

  test("a skim step that builds in stages is built through when you are on it", () => {
    const own = [{ id: "x", steps: [S("x0"), { id: "x1", kind: "architecture", reveals: 3, skim: true }, S("x2")] }] as any;
    const r = new StepRunner(own, undefined, ON);
    r.setSkim(true);
    r.goto("x", 1);
    expect(walk(r, 3, "next")).toEqual(["x.1.0", "x.1.1", "x.1.2", "x.2.0"]);
  });

  test("with every step after this one skim, next stays; with every step before it skim, prev stays; neither moves the request", () => {
    const r = new StepRunner([{ id: "z", steps: [S("z0"), S("z1", true)] }] as any);
    r.setSkim(true);
    const id = r.state.requestId;
    r.next();
    expect(where(r)).toBe("z.0.0");
    expect(r.state.requestId).toBe(id);
    r.goto("z", 1);
    r.prev();
    expect(where(r)).toBe("z.0.0");
  });

  test("turning skim off puts the steps back", () => {
    const r = new StepRunner(script, undefined, ON);
    r.setSkim(true);
    r.setSkim(false);
    r.next();
    expect(where(r)).toBe("a.1.0");
  });

  test("every move, skim or not, is a new request, so a late answer for the step before is dropped", () => {
    const r = new StepRunner(script, undefined, ON);
    r.setSkim(true);
    const id = r.state.requestId;
    r.next();
    expect(r.isCurrent(id)).toBe(false);
  });
});

describe("a step that opens at a later stage", () => {
  const acts = [{ id: "a1", title: "A", steps: [{ id: "lead", kind: "map" }, { id: "arch", kind: "architecture", reveals: 4, reveal_start: 1 }, { id: "after", kind: "map" }] }];
  const make = () => new StepRunner(acts as never, undefined, ON);

  test("the arrow into it, a dot and a link open it at that stage; the base stage is not visited", () => {
    const r = make();
    r.next();
    expect([r.state.step, r.state.reveal]).toEqual([1, 1]);
    r.goto("a1", 1);
    expect(r.state.reveal).toBe(1);
    expect(new StepRunner(acts as never, { act: "a1", step: 1 }, ON).state.reveal).toBe(1);
  });

  test("it builds on to its last stage, and Back from the stage it opened at goes to the step before, not to the base", () => {
    const r = make();
    r.next();
    r.next();
    r.next();
    expect([r.state.step, r.state.reveal]).toEqual([1, 3]);
    r.prev();
    r.prev();
    expect([r.state.step, r.state.reveal]).toEqual([1, 1]);
    r.prev();
    expect([r.state.step, r.state.reveal]).toEqual([0, 0]);
  });

  test("a stage can still be asked for by number", () => {
    const r = make();
    r.goto("a1", 1, 0);
    expect(r.state.reveal).toBe(0);
  });
});

describe("Build diagrams step by step", () => {
  const script = [
    { id: "a1", steps: [{ id: "s1", kind: "architecture", reveals: 4, reveal_start: 1 }, { id: "s2", kind: "map" }, { id: "s3", kind: "architecture", reveals: 3 }] },
    { id: "a2", steps: [{ id: "t1", kind: "architecture", reveals: 2 }, { id: "t2", kind: "panel" }] },
  ] as never;
  const at = (r: StepRunner) => `${r.state.act}.${r.state.step}.${r.state.reveal}`;

  test("off is the default: the first step opens at its last stage", () => {
    expect(new StepRunner(script).stepByStep).toBe(false);
    expect(at(new StepRunner(script))).toBe("a1.0.3");
  });

  test("off, next goes straight to the next step, which opens built, and prev lands on the built step before", () => {
    const r = new StepRunner(script);
    const seen = [at(r)];
    for (let i = 0; i < 6; i++) {
      r.next();
      seen.push(at(r));
    }
    expect(seen).toEqual(["a1.0.3", "a1.1.0", "a1.2.2", "a2.0.1", "a2.1.0", "a2.1.0", "a2.1.0"]);
    const back = [at(r)];
    for (let i = 0; i < 5; i++) {
      r.prev();
      back.push(at(r));
    }
    expect(back).toEqual(["a2.1.0", "a2.0.1", "a1.2.2", "a1.1.0", "a1.0.3", "a1.0.3"]);
  });

  test("off, every step of the script is shown at its last stage, however it is reached", () => {
    const r = new StepRunner(script);
    for (const [a, steps] of [["a1", 3], ["a2", 2]] as const) {
      for (let i = 0; i < steps; i++) {
        r.goto(a, i);
        const last = Math.max(1, (r.current().step as { reveals?: number }).reveals ?? 1) - 1;
        expect(r.state.reveal, `${a}/${i}`).toBe(r.current().step.kind === "architecture" ? last : 0);
        // a dot that asks for a stage of a built step still shows it built
        r.goto(a, i, 0);
        expect(r.state.reveal, `${a}/${i} asked for 0`).toBe(r.current().step.kind === "architecture" ? last : 0);
      }
    }
  });

  test("off, E and a link also open an architecture step built", () => {
    const r = new StepRunner(script);
    r.goto("a1", 1);
    r.toggleExplainLive();
    expect(at(r)).toBe("a1.0.3");
  });

  test("on is today's stepping: the stages in order, from the stage the step opens at", () => {
    const r = new StepRunner(script, undefined, ON);
    const seen = [at(r)];
    for (let i = 0; i < 4; i++) {
      r.next();
      seen.push(at(r));
    }
    expect(seen).toEqual(["a1.0.1", "a1.0.2", "a1.0.3", "a1.1.0", "a1.2.0"]);
  });

  test("a deep link into a step opens it built, or at its opening stage when the setting is on", () => {
    expect(new StepRunner(script, { act: "a1", step: 2 }).state.reveal).toBe(2);
    expect(new StepRunner(script, { act: "a1", step: 2 }, ON).state.reveal).toBe(0);
  });

  test("turning it off finishes the step in view; turning it on leaves it where it is", () => {
    const r = new StepRunner(script, { act: "a1", step: 2 }, ON);
    const id = r.state.requestId;
    r.setStepByStep(true);
    expect(r.state.requestId).toBe(id);
    r.next();
    expect(at(r)).toBe("a1.2.1");
    r.setStepByStep(false);
    expect(at(r)).toBe("a1.2.2");
    expect(r.state.requestId).toBe(id + 2);
    r.setStepByStep(false);
    expect(r.state.requestId).toBe(id + 2);
    r.setStepByStep(true);
    expect(at(r)).toBe("a1.2.2");
    r.prev();
    expect(at(r)).toBe("a1.2.1");
  });

  test("the real script: off, every step opens at its last stage and one next moves on; on, the stages are stepped", async () => {
    const { acts: real } = await import("../data");
    const { revealsOf } = await import("../shell/StepRunner");
    const flat = real.flatMap((a) => a.steps.map((s) => ({ act: a.id, step: s })));
    const r = new StepRunner(real);
    const visited: string[] = [];
    do {
      const { step } = r.current();
      expect(r.state.reveal, `${r.state.act}/${step.id}`).toBe(revealsOf(step) - 1);
      visited.push(step.id);
      const before = at(r);
      r.next();
      if (at(r) === before) break;
    } while (visited.length < flat.length + 1);
    expect(visited).toEqual(flat.map((f) => f.step.id));
    // on: the same walk takes one press per stage
    const on = new StepRunner(real, undefined, ON);
    let presses = 0;
    for (let i = 0; i < 1000; i++) {
      const before = at(on);
      on.next();
      if (at(on) === before) break;
      presses++;
    }
    const stages = flat.reduce((n, f) => n + (revealsOf(f.step) - 1 - (f.step.kind === "architecture" ? Math.min(Math.max(0, f.step.reveal_start ?? 0), revealsOf(f.step) - 1) : 0)), 0);
    expect(presses).toBe(flat.length - 1 + stages);
  });
});

describe("a new cut", () => {
  const all = [
    { id: "a", title: "A", steps: [{ id: "a1", kind: "map", title: "a1" }, { id: "a2", kind: "architecture", title: "a2", reveals: 3 }, { id: "a3", kind: "map", title: "a3" }] },
    { id: "b", title: "B", steps: [{ id: "b1", kind: "panel", title: "b1" }] },
  ] as any;
  const cut = (...ids: string[]) => applyCut(all, { hidden: new Set(ids) });

  test("the step in view, still shown, stays at its new place as the same request: nothing reloads", () => {
    const r = new StepRunner(all, { act: "a", step: 2 }, { all });
    const id = r.state.requestId;
    r.setActs(cut("a1"));
    expect(r.current().step.id).toBe("a3");
    expect(r.state).toMatchObject({ act: "a", step: 1, requestId: id });
  });

  test("the step in view hidden: the talk goes on at the next shown step, opened as a new request", () => {
    const r = new StepRunner(all, { act: "a", step: 0 }, { all, stepByStep: true });
    const id = r.state.requestId;
    r.setActs(cut("a1"));
    expect(r.current().step.id).toBe("a2");
    expect(r.state.reveal).toBe(0);
    expect(r.state.requestId).toBe(id + 1);
  });

  test("the last step of the talk hidden: it goes back to the shown step before it", () => {
    const r = new StepRunner(all, { act: "b", step: 0 }, { all });
    r.setActs(cut("b1"));
    expect(r.current().step.id).toBe("a3");
  });

  test("a whole topic hidden: the next topic's first shown step; next and prev walk only what is shown", () => {
    const r = new StepRunner(all, { act: "a", step: 1 }, { all });
    r.setActs(cut("a1", "a2", "a3"));
    expect(r.current().step.id).toBe("b1");
    r.setActs(cut("a2"));
    expect(r.state).toMatchObject({ act: "b", step: 0 });
    r.prev();
    expect(r.current().step.id).toBe("a3");
    r.prev();
    expect(r.current().step.id).toBe("a1");
  });

  test("the place in the whole running order counts, not the place in the old cut", () => {
    // In view a1 with a2 hidden; then a2 is shown and a1 hidden: the next step is a2, not a3.
    const r = new StepRunner(cut("a2"), { act: "a", step: 0 }, { all });
    r.setActs(cut("a1"));
    expect(r.current().step.id).toBe("a2");
  });

  test("the same talk again changes nothing and tells no one", () => {
    const r = new StepRunner(all, undefined, { all });
    const seen: unknown[] = [];
    r.onChange((s) => seen.push(s));
    r.setActs(all);
    r.setActs(cut());
    expect(seen).toEqual([]);
  });
});
