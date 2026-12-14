import { execFileSync } from "node:child_process";
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { actsProblems } from "../../scripts/checkActs";
import {
  actSeconds,
  checkTiming,
  criticalLeft,
  derivedMinutes,
  DWELL_ROUTE,
  dwellFromFiles,
  formatDuration,
  formatReport,
  sumSteps,
  timingReport,
  totalSeconds,
  type Dwell,
  type TimedAct,
} from "../timing";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const APP = path.resolve(HERE, "../..");

const acts: TimedAct[] = [
  { id: "a", title: "Act A", steps: [{ id: "a0", seconds: 60 }, { id: "a1", seconds: 120, skim: true }, { id: "a2", seconds: 90 }] },
  { id: "b", title: "Act B", steps: [{ id: "b0", seconds: 45 }] },
];

describe("the two totals", () => {
  test("the critical path leaves the skim steps out, and the full run has them", () => {
    expect(sumSteps(acts[0].steps)).toEqual({ critical: 150, full: 270 });
    expect(actSeconds(acts[1])).toEqual({ critical: 45, full: 45 });
    expect(totalSeconds(acts)).toEqual({ critical: 195, full: 315 });
  });
  test("an act's minutes are its full run to the nearest minute", () => {
    expect(derivedMinutes(acts[0])).toBe(5);
    expect(derivedMinutes(acts[1])).toBe(1);
  });
  test("a step with no seconds counts as none", () => {
    expect(sumSteps([{ id: "x" }, { id: "y", seconds: 30 }])).toEqual({ critical: 30, full: 30 });
  });
  test("the time left on the critical path from a step", () => {
    expect(criticalLeft(acts, "a", 0)).toBe(195);
    expect(criticalLeft(acts, "a", 2)).toBe(135);
    expect(criticalLeft(acts, "b", 0)).toBe(45);
  });
  test("durations read as m:ss", () => {
    expect([0, 5, 65, 600, 3599, 3725].map(formatDuration)).toEqual(["0:00", "0:05", "1:05", "10:00", "59:59", "1:02:05"]);
  });
});

describe("the check", () => {
  test("passes a script whose steps all have seconds and whose minutes, when written, agree", () => {
    expect(checkTiming(acts)).toEqual([]);
    expect(checkTiming([{ ...acts[0], minutes: 5 }])).toEqual([]);
  });
  test("names a step with no seconds and one with a bad number", () => {
    expect(checkTiming([{ id: "a", steps: [{ id: "s" }, { id: "t", seconds: 0 }, { id: "u", seconds: 1.5 }] }]).join("\n")).toMatch(/step s: needs seconds[\s\S]*step t: seconds must be[\s\S]*step u: seconds must be/);
  });
  test("names an act whose written minutes disagree, and says to remove them", () => {
    const msg = checkTiming([{ ...acts[0], minutes: 9 }]).join();
    expect(msg).toMatch(/act a: minutes is 9, but its steps add up to 4:30 \(5 min\)\. Remove minutes/);
  });
  test("the real act script is clean", () => {
    expect(actsProblems(APP)).toEqual([]);
  });
  test("the build's check finds a script with a step that has no seconds", () => {
    const dir = mkdtempSync(path.join(tmpdir(), "strata-acts-"));
    try {
      // The check reads <app>/content and resolves repo paths from <app>/../../..
      const app = path.join(dir, "examples", "apps", "x");
      mkdirSync(path.join(app, "content"), { recursive: true });
      writeFileSync(path.join(app, "content", "explainers.yaml"), "{}\n");
      mkdirSync(path.join(app, "client", "src", "generated"), { recursive: true });
      writeFileSync(path.join(app, "client", "src", "generated", "sources.json"), "{}\n");
      writeFileSync(path.join(app, "content", "acts.yaml"), "acts:\n  - id: a\n    title: A\n    minutes: 3\n    steps:\n      - id: s\n        kind: map\n        title: S\n        view: { center: [0, 0], zoom: 5 }\n");
      const problems = actsProblems(app);
      expect(problems.join("\n")).toMatch(/step s: needs seconds/);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe("a rehearsal's dwell against the plan", () => {
  const dwell: Dwell[] = [
    { act: "a", step: "a0", entered: 0, left: 70_000 },
    { act: "a", step: "a2", entered: 70_000, left: 150_000 },
    { act: "a", step: "a0", entered: 150_000, left: 160_000 },
    { act: "z", step: "q", entered: 0, left: 1000 },
  ];
  const r = timingReport(acts, dwell);
  test("a step's rehearsed seconds add its visits; a step never shown has none", () => {
    expect(r.rows.map((x) => [x.step, x.planned, x.rehearsed, x.visits])).toEqual([
      ["a0", 60, 80, 2],
      ["a1", 120, null, 0],
      ["a2", 90, 80, 1],
      ["b0", 45, null, 0],
    ]);
  });
  test("the critical-path total leaves the skim steps out, on both sides", () => {
    expect(r.plannedCritical).toBe(195);
    expect(r.plannedFull).toBe(315);
    expect(r.rehearsedCritical).toBe(160);
    expect(r.rehearsedFull).toBe(160);
    expect(r.acts[0]).toMatchObject({ plannedCritical: 150, plannedFull: 270, rehearsedCritical: 160 });
    expect(r.unknown).toEqual(["z/q"]);
    expect(r.missing).toEqual(["a/a1", "b/b0"]);
  });
  test("the text says planned, rehearsed and the difference, marks skim, and names what was not shown", () => {
    const text = formatReport(r, "talk");
    expect(text).toMatch(/Timing of the recording talk/);
    expect(text).toMatch(/a0\s+1:00\s+1:20\s+\+0:20\s+2/);
    expect(text).toMatch(/a1 \*\s+2:00\s+-/);
    expect(text).toMatch(/Critical path: planned 3:15, rehearsed 2:40 \(-0:35\)/);
    expect(text).toMatch(/Full run:\s+planned 5:15, rehearsed 2:40/);
    expect(text).toMatch(/Not shown in the rehearsal, so counted as 0: b\/b0/);
    expect(text).toMatch(/not in the script \(ignored\): z\/q/);
  });
  test("dwell is read from the files of a recording, and anything else in the folder is skipped", () => {
    const cap = (d: object, route = DWELL_ROUTE) => JSON.stringify({ route, params: d, status: 200, headers: {}, ms: 0, body: Buffer.from(JSON.stringify(d)).toString("base64") });
    const out = dwellFromFiles([
      cap({ act: "a", step: "a2", entered: 5, left: 9 }),
      cap({ act: "a", step: "a0", entered: 1, left: 4 }),
      cap({ act: "a", step: "a0", entered: 1 }),
      cap({ act: "a", step: "a0", entered: 1, left: 4 }, "/api/data/x"),
      "not json",
    ]);
    expect(out).toEqual([{ act: "a", step: "a0", entered: 1, left: 4 }, { act: "a", step: "a2", entered: 5, left: 9 }]);
  });
});

describe("pnpm timing", () => {
  const run = (...args: string[]) => {
    try {
      return { out: execFileSync("pnpm", ["--silent", "timing", ...args], { cwd: APP, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] }), code: 0 };
    } catch (e) {
      const x = e as { stdout?: string; stderr?: string; status?: number };
      return { out: `${x.stdout ?? ""}${x.stderr ?? ""}`, code: x.status ?? 1 };
    }
  };

  test("prints planned against rehearsed on the fixture rehearsal, and the critical-path total", () => {
    const { out, code } = run(path.join(APP, "scripts", "fixtures", "rehearsal-timing"));
    expect(code).toBe(0);
    const steps = (parse(readFileSync(path.join(APP, "content", "acts.yaml"), "utf8")) as { acts: TimedAct[] }).acts.flatMap((a) => a.steps).map((s) => s.id);
    for (const id of steps) expect(out, id).toContain(id);
    expect(out).toMatch(/Timing of the recording rehearsal-timing/);
    expect(out).toMatch(/Critical path: planned 32:05, rehearsed \d+:\d\d \([+-]\d+:\d\d\)/);
    expect(out).toMatch(/Full run:\s+planned 39:20/);
    // The two skim steps are marked and are not on the critical path.
    expect(out).toMatch(/reg-types \*/);
    expect(out).toMatch(/reg-lods \*/);
  }, 60_000);

  test("says what is wrong when there is no recording or it holds no dwell", () => {
    expect(run().code).toBe(2);
    const none = run("no-such-recording");
    expect(none.code).toBe(2);
    expect(none.out).toMatch(/no recording no-such-recording/);
    const empty = run(path.join(APP, "e2e", "fixtures", "recording", "e2e"));
    expect(empty.code).toBe(1);
    expect(empty.out).toMatch(/has no step dwell/);
  }, 60_000);
});
