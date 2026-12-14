// The "Data in play" chip of the top bar is made from the scale tables' fixtures (and, live, from the scale tables): no number of it is typed in the app.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { buildScale, fmtCount, fmtTotals, scaleScope, totalsFor } from "../scale/model";

const here = dirname(fileURLToPath(import.meta.url));
const SRC = resolve(here, "..");

function walk(dir: string): string[] {
  return readdirSync(dir).flatMap((n) => {
    const p = join(dir, n);
    return statSync(p).isDirectory() ? (n === "__tests__" || n === "generated" ? [] : walk(p)) : /\.(ts|tsx|css)$/.test(n) ? [p] : [];
  });
}

describe("the data in play of the top bar", () => {
  test("no figure of it is written in the app: every number comes from the scale tables", () => {
    const hits = walk(SRC).filter((f) => /\b(131 GB|657\.5 K|754 files|52\.8 M rows|1,091 files|146 GB)\b/.test(readFileSync(f, "utf8")));
    expect(hits).toEqual([]);
  });

  test("the chip of each act is the act's own `all` row of the scale_summary fixture, written by the one formatter, and it moves with the table", () => {
    const q = (n: string) => JSON.parse(readFileSync(resolve(SRC, "../../fixtures/queries", `${n}.json`), "utf8")) as Record<string, unknown>[];
    const build = (summary: Record<string, unknown>[]) => buildScale(q("scale_stats"), summary, q("bigger_runs"), q("scale_cost"));
    const summary = q("scale_summary");
    for (const act of ["raster", "registration", "telemetry", "engines"]) {
      const row = summary.find((r) => r.act === act && r.asset_class === "all");
      if (!row) continue;
      const t = totalsFor(build(summary), scaleScope(act));
      expect(t.bytes, act).toBe(Number(row.bytes));
      expect(t.rows, act).toBe(Number(row.rows));
      expect(t.files, act).toBe(Number(row.files));
      expect(fmtTotals(t).files, act).toBe(`${fmtCount(Number(row.files))} files`);
    }
    // A table with other numbers gives another chip: nothing of it is fixed.
    const bumped = summary.map((r) => (r.act === "raster" && r.asset_class === "all" ? { ...r, files: Number(r.files) + 1000 } : r));
    expect(fmtTotals(totalsFor(build(bumped), "raster")).files).not.toBe(fmtTotals(totalsFor(build(summary), "raster")).files);
  });
});
