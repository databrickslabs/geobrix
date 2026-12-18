import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { cellsGeoJson, toCell } from "../map/cells";
import { LAYER_LABELS, LAYER_TIPS, LEGEND_NOTES } from "../map/layers";
import { CLASSES_IN_WORDS, countClasses, SCREENING_CLASSES, SCREENING_CLASS_NAMES } from "../map/screeningClasses";

const APP = path.resolve(__dirname, "../../..");
const SQL = readFileSync(path.resolve(APP, "../../notebooks/strata/lakeflow/serving/scale_screening.sql"), "utf8");

/** The conditions that make `classes_hit` in scale_screening.sql, as written there: each `CAST(<condition> AS INT)` of the sum. */
function classedTerms(sql: string): string[] {
  const at = sql.indexOf("classed AS (");
  const sum = sql.slice(at, sql.indexOf("AS classes_hit", at));
  return [...sum.matchAll(/CAST\((.+?) AS INT\)/g)].map((m) => m[1].trim());
}

describe("the eight classes of asset", () => {
  test("are the eight terms of classes_hit in scale_screening.sql, in its order", () => {
    const terms = classedTerms(SQL);
    expect(terms).toHaveLength(8);
    expect(SCREENING_CLASSES.map((c) => c.sql)).toEqual(terms);
  });

  test("are named on the screen: in the legend, its hover text and the lead of the step, all from the one list", () => {
    expect(SCREENING_CLASS_NAMES).toEqual(["Active wells", "Permitted wells", "Pipelines", "Storage tanks", "Power lines", "Buildings", "Roads", "Leases (BLM or GLO)"]);
    for (const text of [LEGEND_NOTES.screening, LAYER_TIPS.screening]) for (const n of SCREENING_CLASS_NAMES) expect(text.toLowerCase(), n).toContain(n.toLowerCase());
    expect(LAYER_LABELS.screening).toBe("Classes of asset present");
    const lead = (parse(readFileSync(path.resolve(APP, "content/explainers.yaml"), "utf8")) as Record<string, { lead: string }>)["eng-screening"].lead.toLowerCase();
    for (const w of ["active wells", "permitted wells", "pipelines", "storage tanks", "power lines", "buildings", "roads", "leases"]) expect(lead, w).toContain(w);
    expect(lead).toContain("scores 8");
    expect(CLASSES_IN_WORDS).toBe("active wells, permitted wells, pipelines, storage tanks, power lines, buildings, roads and leases (BLM or GLO)");
  });

  test("read from the counts of every screened cell give the table's own classes_hit", () => {
    const rows = JSON.parse(readFileSync(path.resolve(APP, "fixtures/queries/scale_screening_cells.json"), "utf8")) as Record<string, unknown>[];
    expect(rows.length).toBeGreaterThan(3000);
    const off = rows.filter((r) => countClasses(r as never) !== Number(r.classes_hit));
    expect(off.length, "cells whose classes by their counts differ from classes_hit").toBe(0);
    expect(rows.some((r) => r.classes_hit === 8)).toBe(true);
  });

  test("a cell carries the counts of the classes to the map's features, and without them the class is unknown", () => {
    const row = { i: 10, j: 20, county: "Ward", state: "TX", classes_hit: 2, wells_active: 1, buildings: 0, storage_tanks: 0, pipeline_km: 0, roads_km: 1, wells_permitted: 0, powerline_km: 0, leases: 0 };
    const cell = toCell(row, 0.04);
    expect(countClasses(cell as never)).toBe(2);
    expect(cellsGeoJson([cell!]).features[0].properties).toMatchObject({ wells_permitted: 0, powerline_km: 0, leases: 0 });
    const old = toCell({ i: 10, j: 20, classes_hit: 2, wells_active: 1 }, 0.04)!;
    expect(old.wells_permitted).toBeUndefined();
    expect(countClasses(old as never)).toBeNull();
  });
});
