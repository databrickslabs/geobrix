// The numbers typed in the drawer and explainer facts of the raster and screening steps are the tables' own today: when a table moves they fail here,
// so a fact cannot drift from the data it states.
import { EXPECTED } from "../panels/ProductsCard";
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { acts, explainers } from "../data";

const here = dirname(fileURLToPath(import.meta.url));
const fx = (name: string): Record<string, unknown>[] => JSON.parse(readFileSync(resolve(here, "../../../fixtures/queries", `${name}.json`), "utf8"));
const stat = (object: string) => fx("scale_stats").find((s) => s.object === object)!;
const n = (v: unknown) => Number(v).toLocaleString("en-US");

/** Every fact value that a step's cards state, with the step and card it is in. */
function facts(stepId: string): { where: string; v: string; l: string }[] {
  const step = acts.flatMap((a) => a.steps).find((s) => s.id === stepId)!;
  const out = [...(explainers[step.explainer!]?.hood?.facts ?? []).map((f) => ({ where: `${stepId} hood`, v: f.v, l: f.l }))];
  for (const d of step.drawer ?? []) for (const f of d.facts ?? []) out.push({ where: `${stepId}/${d.target}`, v: f.v, l: f.l });
  return out;
}
const said = (stepId: string, label: string): Set<string> => new Set(facts(stepId).filter((f) => f.l === label).map((f) => f.v));

describe("the numbers a card states are the tables'", () => {
  test("change: the pieces, the polygons", () => {
    expect(said("ras-change", "change pieces")).toEqual(new Set([n(stat("change_pieces").rows)]));
    // The step is Lease A's: its polygons are the table's rows of that lease's window (the table holds Lease B's too).
    expect(said("ras-change", "polygons")).toEqual(new Set([n(fx("change_polygons").filter((r) => String(r.id).startsWith("chg_pad_window_")).length)]));
  });

  test("the pipeline: polygons, regions, contour rows and the tiles of the demo", () => {
    expect(said("ras-pipeline", "change polygons")).toEqual(new Set([n(stat("change_polygons").rows)]));
    expect(said("ras-pipeline", "viewshed regions")).toEqual(new Set([n(stat("viewshed_area").rows)]));
    expect(said("ras-pipeline", "contour rows")).toEqual(new Set([n(stat("contours").rows)]));
    const all = fx("scale_summary").find((r) => r.act === "all" && r.asset_class === "all")!;
    expect(said("ras-pipeline", "tiles")).toEqual(new Set([n(all.tiles)]));
    expect(said("ras-pipeline", "NAIP flights")).toEqual(new Set([String(new Set(fx("aoi_products").filter((r) => r.kind === "naip").map((r) => r.vintage)).size + 1)]));
  });

  test("the viewshed: regions and visible pixels", () => {
    expect(said("ras-viewshed", "visible regions")).toEqual(new Set([n(stat("viewshed_area").rows)]));
    expect(said("ras-viewshed", "visible pixels")).toEqual(new Set([n(fx("viewshed_summary")[0].visible_pixels)]));
  });

  test("methane: the strongest plume's wells and pads within 1 km, its nearest well and its peak, from the plumes table of the workspace that makes them", () => {
    const top = [...fx("emit_plumes_meta")].sort((a, b) => Number(b.max_conc_ppmm) - Number(a.max_conc_ppmm))[0];
    expect(said("ras-methane", "wells, 1 km")).toEqual(new Set([n(top.wells_near)]));
    expect(said("ras-methane", "pads, 1 km")).toEqual(new Set([n(top.pads_near)]));
    expect(said("ras-methane", "nearest well")).toEqual(new Set([`${n(top.nearest_well_m)} m`]));
    expect(said("ras-methane", "peak ppm·m")).toEqual(new Set([n(top.max_conc_ppmm)]));
    // The wells the map haloes are those very wells: one row each in the assets of that plume.
    const assets = fx("emit_plume_assets");
    expect(assets.filter((r) => r.asset_kind === "well")).toHaveLength(Number(top.wells_near));
    expect(assets.filter((r) => r.asset_kind === "pad")).toHaveLength(Number(top.pads_near));
    expect(new Set(assets.map((r) => r.emit_id))).toEqual(new Set([top.emit_id]));
  });

  test("contours: line rows and band rows", () => {
    expect(said("ras-contours", "line rows")).toEqual(new Set([n(stat("contours").rows)]));
    expect(said("ras-contours", "band rows")).toEqual(new Set([n(stat("isobands").rows)]));
  });

  test("downloads: the leases and the COG files", () => {
    // Every lease has an elevation and a photo; a product still being made (no row in the table yet) is listed as building, so the card states the whole set.
    expect(said("ras-download", "COG files")).toEqual(new Set([String(EXPECTED.length)]));
    expect(EXPECTED.length).toBeGreaterThanOrEqual(fx("aoi_products").length);
    expect(said("ras-download", "leases")).toEqual(new Set([String(new Set(fx("aoi_products").map((r) => r.aoi_name)).size)]));
  });

  test("screening: the cells, the cells of the first area and the nine input tables", () => {
    const run = fx("scale_screening_run")[0];
    expect(said("eng-screening", "cells screened")).toEqual(new Set([n(run.areas)]));
    expect(said("eng-screening", "cells in AOI-S")).toEqual(new Set([n(run.areas_aoi_s)]));
    expect(said("eng-screening", "input tables")).toEqual(new Set([String(String(run.input_tables).split(",").length)]));
    expect(said("eng-screening", "cells listed")).toEqual(new Set([String(fx("scale_screening_top").length)]));
  });

  test("the counties' change: the NAIP files of the scale tier and the polygons of the summary", () => {
    expect(said("ras-scale-change", "NAIP files")).toEqual(new Set([n(stat("raw/scale/naip").files)]));
    expect(said("ras-scale-change", "county polygons")).toEqual(new Set([n(fx("scale_change_summary")[0].polygons), n(fx("scale_change_counts")[0].in_counties)]));
  });

  test("terrain: the tiles of the terrain archive", () => {
    expect(said("ras-terrain", "terrain tiles")).toEqual(new Set([n(stat("tiles/terrain.pmtiles").tiles)]));
  });

  test("the list of best cells is of the two counties it says", () => {
    expect(new Set(fx("scale_screening_top").map((r) => r.county))).toEqual(new Set(["Loving", "Ward"]));
  });
});
