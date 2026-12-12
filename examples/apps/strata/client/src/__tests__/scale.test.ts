import { readdirSync, readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { cardProblems, isTime } from "../shell/hoodCard";
import type { ActsFile, Explainers } from "../shell/types";
import { actTotals, buildScale, fmtBytes, fmtCost, fmtCount, fmtDuration, isSizeKey, overall, pipelineCompute, sizeText, SIZE_KEYS } from "../scale/model";

const here = dirname(fileURLToPath(import.meta.url));
const app = resolve(here, "../../..");
const json = <T>(f: string): T => JSON.parse(readFileSync(resolve(app, "fixtures/queries", f), "utf8")) as T;
const stats = json<Record<string, unknown>[]>("scale_stats.json");
const summary = json<Record<string, unknown>[]>("scale_summary.json");
const runs = json<Record<string, unknown>[]>("bigger_runs.json");
const model = buildScale(stats, summary, runs);

/** The columns a query selects, between SELECT and FROM (comments out). */
function columns(file: string): string[] {
  const sql = readFileSync(resolve(app, "config/queries", file), "utf8").replace(/--.*$/gm, "");
  const body = /SELECT([\s\S]*?)FROM/i.exec(sql)![1];
  return body.split(",").map((c) => c.replace(/[`\s]/g, "")).filter(Boolean);
}

describe("the scale queries and their fixtures", () => {
  test.each([["scale_stats"], ["scale_summary"], ["bigger_runs"]])("%s: the fixture has exactly the columns the query selects", (name) => {
    const cols = columns(`${name}.sql`);
    for (const row of json<Record<string, unknown>[]>(`${name}.json`)) expect(Object.keys(row).sort()).toEqual([...cols].sort());
  });

  test("the summary is the stats added up per act and asset class", () => {
    for (const s of summary) {
      const mine = stats.filter((o) => String(o.act).split(",").includes(String(s.act)) && o.asset_class === s.asset_class);
      expect(s.bytes, `${s.act}/${s.asset_class}`).toBe(mine.reduce((a, o) => a + Number(o.bytes), 0));
      expect(s.rows).toBe(mine.reduce((a, o) => a + Number(o.rows ?? 0), 0));
      expect(s.objects).toBe(mine.length);
    }
  });
});

describe("what the screen says", () => {
  test("bytes, counts and times", () => {
    expect(fmtBytes(110e6)).toBe("110 MB");
    expect(fmtBytes(7.6e9)).toBe("7.6 GB");
    expect(fmtBytes(1.2e12)).toBe("1.2 TB");
    expect(fmtCount(214_000)).toBe("214.0 K");
    expect(fmtCount(2.1e9)).toBe("2.1 B");
    expect(fmtCount(1647)).toBe("1,647");
    expect(fmtDuration(95)).toBe("95 s");
    expect(fmtDuration(3000)).toBe("50 min");
    expect(fmtDuration(4320)).toBe("72 min");
  });

  test("a cost that was not measured says so, and is never 0", () => {
    expect(fmtCost(null)).toBe("not measured");
    expect(fmtCost(0)).toBe("$0.00");
    const pc = pipelineCompute(model);
    expect(pc.costUsd, "some runs have no cost: the total is not measured").toBeNull();
    expect(pc.reason).toMatch(/billing/);
    expect(pc.seconds).toBe(runs.reduce((a, r) => a + Number(r.seconds), 0));
    // With every run measured the cost is the sum.
    const all = buildScale(stats, summary, runs.map((r) => ({ ...r, cost_usd: 1.5 })));
    expect(pipelineCompute(all).costUsd).toBeCloseTo(7.5);
  });

  test("the totals of an act are its asset classes added up", () => {
    const t = actTotals(model, "registration");
    expect(t.classes.length).toBeGreaterThan(1);
    expect(t.bytes).toBe(summary.filter((s) => s.act === "registration").reduce((a, s) => a + Number(s.bytes), 0));
    expect(actTotals(model, "nowhere").classes).toEqual([]);
    expect(overall(model).reduce((a, c) => a + c.bytes, 0)).toBe(stats.reduce((a, o) => a + Number(o.bytes), 0));
  });
});

describe("a size beside a number comes from the tables", () => {
  test("each size key reads objects of the scale tables", () => {
    for (const k of Object.keys(SIZE_KEYS)) expect(sizeText(model, k), k).not.toBe("size not measured");
    expect(sizeText(model, "tile")).toBe(`1 of ${Number(stats.find((o) => o.object === "strata.tiles_mvt")!.rows).toLocaleString("en-US")} tiles`);
  });

  test("with no tables a size says it was not measured; it never says a number", () => {
    const empty = buildScale([], [], []);
    for (const k of Object.keys(SIZE_KEYS)) expect(sizeText(empty, k), k).toBe("size not measured");
    expect(sizeText(model, "nonsense")).toBe("size not measured");
    expect(isSizeKey("nonsense")).toBe(false);
  });
});

describe("no latency stands without a size", () => {
  const acts = (parse(readFileSync(resolve(app, "content/acts.yaml"), "utf8")) as ActsFile).acts;
  const explainers = parse(readFileSync(resolve(app, "content/explainers.yaml"), "utf8")) as Explainers;
  const facts = [
    ...Object.entries(explainers).flatMap(([k, e]) => (e.hood?.facts ?? []).map((f) => ({ where: k, f }))),
    ...acts.flatMap((a) => a.steps).flatMap((s) => (s.drawer ?? []).flatMap((d) => (d.facts ?? []).map((f) => ({ where: `${s.id}/${d.target}`, f })))),
  ];

  test("every fact that is a time names the size of the data it ran over, and the size is one the tables have", () => {
    const timed = facts.filter(({ f }) => isTime(f.v));
    expect(timed.length).toBeGreaterThan(10);
    for (const { where, f } of timed) {
      expect(f.size, `${where}: ${f.v} ${f.l}`).toBeTruthy();
      expect(isSizeKey(f.size!), `${where}: ${f.size}`).toBe(true);
    }
  });

  test("the card check fails a time with no size", () => {
    const card = { headline: "h", sentence: "s", side: "databricks", facts: [{ v: "1", l: "a" }, { v: "85 ms", l: "lookup" }] };
    expect(cardProblems(card as never, "x").join()).toMatch(/is a time with no size/);
    expect(cardProblems({ ...card, facts: [card.facts[0], { v: "85 ms", l: "lookup", size: "wells" }] } as never, "x")).toEqual([]);
    expect(cardProblems({ ...card, facts: [card.facts[0], { v: "85 ms", l: "lookup", size: "nope" }] } as never, "x").join()).toMatch(/not one of the scale tables/);
  });

  test("a screen that draws a latency draws its size too", () => {
    // Every panel or shell file that formats a time in ms or s uses the Size words (or reads them with useSize) in the same file.
    const files = ["panels", "shell"].flatMap((d) => readdirSync(resolve(here, "..", d)).filter((f) => f.endsWith(".tsx")).map((f) => join(d, f)));
    const code = (f: string) => readFileSync(resolve(here, "..", f), "utf8").replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");
    const timed = files.filter((f) => /\b(formatMs|fmtMs)\(|\}\s*ms\b/.test(code(f)));
    expect(timed.map((f) => f.split("/").pop()).sort()).toEqual(["Engines.tsx", "Footer.tsx", "MonsterCard.tsx"]);
    for (const f of timed) expect(readFileSync(resolve(here, "..", f), "utf8"), f).toMatch(/\bSize\b|useSize/);
  });
});
