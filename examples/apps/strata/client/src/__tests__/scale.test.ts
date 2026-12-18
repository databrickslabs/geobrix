import { readdirSync, readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { cardProblems, isTime } from "../shell/hoodCard";
import type { ActsFile, Explainers } from "../shell/types";
import { biggestRuns, longestRuns, billedTotal, buildScale, countOf, fmtBytes, fmtCost, fmtCount, fmtDuration, familyOf, fmtTotals, holdingsFor, measuredOn, isSizeKey, pipelineCompute, runCost, sizeText, SIZE_KEYS, totalsFor } from "../scale/model";

const here = dirname(fileURLToPath(import.meta.url));
const app = resolve(here, "../../..");
const json = <T>(f: string): T => JSON.parse(readFileSync(resolve(app, "fixtures/queries", f), "utf8")) as T;
const stats = json<Record<string, unknown>[]>("scale_stats.json");
const summary = json<Record<string, unknown>[]>("scale_summary.json");
const runs = json<Record<string, unknown>[]>("bigger_runs.json");
const costs = json<Record<string, unknown>[]>("scale_cost.json");
const model = buildScale(stats, summary, runs, costs);

describe("where the bytes are held", () => {
  test("Delta, Volume and Lakebase add up to the bytes of every act's row, and the hover says so", () => {
    for (const r of summary.filter((x) => x.asset_class === "all")) {
      const parts = [r.bytes_delta, r.bytes_volume, r.bytes_lakebase].map(Number);
      expect(parts.reduce((a, b) => a + b, 0), `act ${String(r.act)}`).toBe(Number(r.bytes));
    }
    const all = holdingsFor(model, "all")!;
    expect(all.line).toMatch(/^Delta [\d.]+ GB · Volume [\d.]+ GB · Lakebase [\d.]+ GB \(\d+ tables?\)$/);
    expect(all.copies).toMatch(/^Also held as copies: [\d.,]+ ?[KMB]? rows, [\d.,]+ ?[KMB]? tiles$/);
    expect(holdingsFor(buildScale([], [{ act: "all", asset_class: "all", bytes: 5, rows: 1, files: 1 }], []), "all")).toBeNull();
  });
  test("the chip's hover carries the breakdown beside the date", async () => {
    const { renderToStaticMarkup } = await import("react-dom/server");
    const { createElement } = await import("react");
    const { DataChip } = await import("../scale/ScaleViews");
    const { ScaleCtx } = await import("../scale/context");
    const html = renderToStaticMarkup(createElement(ScaleCtx.Provider, { value: model }, createElement(DataChip, { act: "architecture" })));
    expect(html).toMatch(/Delta [\d.]+ GB · Volume [\d.]+ GB · Lakebase [\d.]+ GB/);
    expect(html).toContain("Also held as copies");
  });
});

describe("when the scale run measured the numbers", () => {
  test("the hover's date is the run's own day, in the form 14 Dec 2026, from the summary's measured_at", () => {
    const stamp = String((summary[0] as { measured_at: string }).measured_at);
    expect(measuredOn(model)).toBe(new Date(stamp).toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" }));
    expect(measuredOn(buildScale([], [{ act: "all", asset_class: "all", bytes: 1, rows: 1, files: 1, measured_at: "2026-12-14T23:59:59Z" }], []))).toBe("14 Dec 2026");
  });
  test("a summary with no timestamp has no date to say", () => {
    expect(measuredOn(buildScale([], [{ act: "all", asset_class: "all", bytes: 1, rows: 1, files: 1 }], []))).toBeNull();
    expect(measuredOn(buildScale([], [], []))).toBeNull();
  });
  test("the chip's hover carries the line, and says nothing where there is no date", async () => {
    const { renderToStaticMarkup } = await import("react-dom/server");
    const { createElement } = await import("react");
    const { DataChip } = await import("../scale/ScaleViews");
    const { ScaleCtx } = await import("../scale/context");
    const html = (m: typeof model) => renderToStaticMarkup(createElement(ScaleCtx.Provider, { value: m }, createElement(DataChip, { act: "architecture" })));
    expect(html(model)).toMatch(/Processed in the scale run, \d{1,2} [A-Z][a-z]{2} \d{4}/);
    expect(html(buildScale(stats, summary.map((r) => ({ ...r, measured_at: undefined })), runs, costs))).not.toMatch(/Processed in the scale run/);
  });
});

// The columns the app reads, as the tables have them. A column the job adds is selected without a change (the queries are SELECT *).
const REQUIRED = {
  scale_stats: ["act", "asset_class", "object", "kind", "bytes", "rows", "files", "measured_at"],
  scale_summary: ["act", "asset_class", "objects", "bytes", "rows", "files", "bytes_unknown", "measured_at"],
  bigger_runs: ["step", "seconds", "input_bytes", "input_rows", "dbus", "cost_usd", "cost_note", "measured_at"],
  scale_cost: ["line", "kind", "name", "cost_usd", "note", "measured_at"],
} as const;

describe("the scale queries and their fixtures", () => {
  test.each(Object.entries(REQUIRED))("%s: the query selects every column, and the fixture has the columns the app reads", (name, cols) => {
    const sql = readFileSync(resolve(app, "config/queries", `${name}.sql`), "utf8").replace(/--.*$/gm, "");
    expect(sql).toMatch(/SELECT \*\s+FROM IDENTIFIER\(:strata_schema \|\| '\.[a-z_]+'\)/);
    expect(sql).toContain(`.${name}'`);
    for (const row of json<Record<string, unknown>[]>(`${name}.json`)) for (const c of cols) expect(Object.keys(row), `${name}.${c}`).toContain(c);
  });

  test("the summary has an all row for each act and for everything, and it is the sum of its asset classes where bytes are known", () => {
    for (const act of new Set(summary.map((s) => s.act))) {
      const mine = summary.filter((s) => s.act === act);
      const all = mine.find((s) => s.asset_class === "all")!;
      expect(all, String(act)).toBeTruthy();
      expect(all.rows).toBe(mine.filter((s) => s.asset_class !== "all").reduce((a, s) => a + Number(s.rows), 0));
      expect(all.bytes).toBe(mine.filter((s) => s.asset_class !== "all").reduce((a, s) => a + Number(s.bytes), 0));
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

  test("a cost is dollars where there is one; a run with none has no cost text; the total billed is the total line of scale_cost", () => {
    expect(fmtCost(2.032845)).toBe("$2.03");
    expect(pipelineCompute(model).seconds).toBe(runs.reduce((a, r) => a + Number(r.seconds), 0));
    const total = costs.find((c) => c.kind === "total")!;
    expect(billedTotal(model)).toBe(Number(total.cost_usd));
    expect(fmtCost(billedTotal(model)!)).toMatch(/^\$\d+\.\d\d$/);
    expect(billedTotal(buildScale(stats, summary, runs, []))).toBeNull();
    // A step with its own bill shows it; a step of a run of several tasks shows the bill of the whole run, said so; a step with none, nothing.
    const mine = model.runs.find((r) => r.costUsd !== null)!;
    expect(runCost(mine)).toEqual({ text: fmtCost(mine.costUsd!), whole: false });
    expect(runCost({ ...mine, costUsd: null, runCostUsd: 12.5, costScope: "run" })).toEqual({ text: "$12.50", whole: true });
    expect(runCost({ ...mine, costUsd: null, runCostUsd: null })).toBeNull();
  });

  test("each count says what it counts: pixels of a raster, tiles of a tile set, rows of a table", () => {
    expect(countOf("raster", { rows: 255353, pixels: 4.1e9 })).toBe("4.1 B pixels");
    expect(countOf("raster", { rows: 255353 })).toBe("255.4 K rows");
    expect(countOf("tiles", { rows: 353310, tiles: 314514 })).toBe("314.5 K tiles");
    expect(countOf("vector", { rows: 5238061 })).toBe("5.2 M rows");
    expect(countOf("vector", { rows: 0 })).toBe("–");
  });

  test("the chip and the panel read the same all row, written one way", () => {
    for (const act of ["all", "basin", "raster", "architecture"]) {
      const t = totalsFor(model, act);
      const row = summary.find((s) => s.act === (summary.some((x) => x.act === act) ? act : "all") && s.asset_class === "all")!;
      expect(t.bytes, act).toBe(Number(row.bytes));
      expect(t.rows).toBe(Number(row.rows));
      expect(t.files).toBe(Number(row.files));
      expect(fmtTotals(t)).toEqual({ size: fmtBytes(Number(row.bytes)), rows: `${fmtCount(Number(row.rows))} rows`, files: `${fmtCount(Number(row.files))} files` });
    }
    // The architecture act has no row of its own: it shows everything.
    expect(totalsFor(model, "architecture").bytes).toBe(totalsFor(model, "all").bytes);
    expect(totalsFor(model, "all").classes.map((c) => c.assetClass)).not.toContain("all");
  });
});

describe("a size beside a number comes from the tables", () => {
  test("each size key reads objects of the scale tables", () => {
    for (const k of Object.keys(SIZE_KEYS)) expect(sizeText(model, k), k).not.toBe("size not measured");
    const archive = stats.find((o) => o.object === "tiles/vector_basin.pmtiles")!;
    expect(sizeText(model, "tile")).toBe(`1 of ${Number(archive.tiles).toLocaleString("en-US")} tiles`);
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

  test("a step run in parts is one row: its longest part, and how many parts there were", () => {
    const rows = biggestRuns(model);
    const families = new Set(runs.map((r) => String(r.step).replace(/_p\d+$/, "")));
    expect(rows.map((r) => r.family)).toEqual([...families].sort((a, b) => a.localeCompare(b)));
    const vectors = rows.find((r) => r.family === "scale_vectors")!;
    const parts = runs.filter((r) => /^scale_vectors_p\d+$/.test(String(r.step)));
    expect(vectors.parts).toBe(parts.length);
    expect(vectors.seconds).toBe(Math.max(...parts.map((r) => Number(r.seconds))));
    expect(rows.find((r) => r.family === "land")!.parts).toBe(1);
    expect(familyOf("scale_naip_p12")).toBe("scale_naip");
    expect(familyOf("serving")).toBe("serving");
  });

  test("the run table shows the longest twelve, longest first, and counts the rest", () => {
    const { shown, more } = longestRuns(model);
    const all = biggestRuns(model);
    expect(shown.length).toBe(Math.min(12, all.length));
    expect(more).toBe(Math.max(0, all.length - 12));
    expect(shown.map((r) => r.seconds)).toEqual([...shown.map((r) => r.seconds)].sort((a, b) => b - a));
    expect(Math.min(...shown.map((r) => r.seconds))).toBeGreaterThanOrEqual(Math.max(0, ...all.filter((r) => !shown.some((x) => x.family === r.family)).map((r) => r.seconds)));
  });

  test("a screen that draws a latency draws its size too", () => {
    // Every panel or shell file that formats a time in ms or s uses the Size words (or reads them with useSize) in the same file.
    const files = ["panels", "shell"].flatMap((d) => readdirSync(resolve(here, "..", d)).filter((f) => f.endsWith(".tsx")).map((f) => join(d, f)));
    const code = (f: string) => readFileSync(resolve(here, "..", f), "utf8").replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");
    const timed = files.filter((f) => /\b(formatMs|fmtMs)\(|\}\s*ms\b/.test(code(f)));
    expect(timed.map((f) => f.split("/").pop()).sort()).toEqual(["ComplexCard.tsx", "Engines.tsx", "Footer.tsx", "ScreeningCard.tsx"]);
    for (const f of timed) expect(readFileSync(resolve(here, "..", f), "utf8"), f).toMatch(/\bSize\b|useSize/);
  });
});
