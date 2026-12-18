// The numbers typed in the drawer and explainer facts of the raster and screening steps are the tables' own today: when a table moves they fail here,
// so a fact cannot drift from the data it states.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { acts, explainers } from "../data";
import { CHANGE_SINCE } from "../diagrams/RasterPipeline";
import { FALLBACK_DEFAULT_ON } from "../map/engineState";
import { BATCH_MAX, BATCH_WINDOW_MS } from "../../../server/tiles/batcher";
import { FILES_API_AT_ONCE, HEADER_READ } from "../../../server/tiles/pmtilesVolume";
import { PRIORITIES } from "../../../server/tiles/priority";
import { RANGE_CACHE_BYTES } from "../../../server/tiles/rangeCache";
import { TILE_SOURCES } from "../../../server/tiles/types";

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
    // The step is Lease A's: its pieces are those of that lease's window (the table holds Lease B's too, so its own row count is both).
    const window = fx("change_pieces_windows").find((r) => r.window_name === "pad_window")!;
    expect(said("ras-change", "change pieces")).toEqual(new Set([n(window.pieces)]));
    expect(fx("change_pieces_windows").reduce((a, r) => a + Number(r.pieces), 0)).toBe(Number(stat("change_pieces").rows));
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

  test("the pipeline's product cards: the patches of change_polygons, their pads and acres, the flights they lie between, and the viewshed and contour figures", () => {
    const rows = fx("change_polygons");
    expect(said("ras-pipeline", "patches")).toEqual(new Set([n(rows.length)]));
    expect(said("ras-pipeline", "pads, 1-5 acres")).toEqual(new Set([n(rows.filter((r) => r.is_pad).length)]));
    expect(said("ras-pipeline", "acres in all")).toEqual(new Set([n(Math.round(rows.reduce((a, r) => a + Number(r.acres), 0)))]));
    // the chip and the card say "since 2012" and "between 2012 and 2024": the flights of every row
    expect(new Set(rows.map((r) => `${r.first_year}-${r.last_year}`))).toEqual(new Set([`${CHANGE_SINCE}-2024`]));
    const sentence = acts.flatMap((a) => a.steps).find((s) => s.id === "ras-pipeline")!.drawer!.find((d) => d.target === "product-change_polygons" && d.sentence)!.sentence!;
    expect(sentence).toContain(`${CHANGE_SINCE} and 2024`);
    const vs = fx("viewshed_summary")[0];
    expect(said("ras-pipeline", "regions")).toEqual(new Set([n(stat("viewshed_area").rows)]));
    expect(said("ras-pipeline", "radius")).toEqual(new Set([`${vs.radius_km} km`]));
    expect(said("ras-pipeline", "observer height")).toEqual(new Set([`${vs.observer_height_m} m`]));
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
    expect(said("ras-terrain", "line rows")).toEqual(new Set([n(stat("contours").rows)]));
    expect(said("ras-terrain", "band rows")).toEqual(new Set([n(stat("isobands").rows)]));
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

  test("the registry step: the sources, the biggest polygon, the invalid rows and the size of the vector data it states", () => {
    const reg = fx("registry");
    expect(said("reg-registry", "vector sources")).toEqual(new Set([String(reg.length)]));
    expect(said("reg-registry", "max vertices")).toEqual(new Set([n(Math.max(...reg.map((r) => Number(r.vertices_max))))]));
    expect(said("reg-registry", "invalid, repaired")).toEqual(new Set([n(reg.reduce((a, r) => a + Number(r.invalid_rows), 0))]));
    const vector = fx("scale_summary").find((r) => r.act === "all" && r.asset_class === "vector")!;
    const flow = (explainers["reg-registry"].hood as { flow?: Record<string, string> }).flow!;
    expect(flow.in).toContain(`${reg.length} vector sources`);
    expect(flow.in).toContain(`${(Number(vector.bytes) / 1e9).toFixed(1)} GB and ${(Number(vector.rows) / 1e6).toFixed(1)} M rows`);
    expect(flow.stored).toContain(`(${reg.length} rows)`);
  });

  test("the scenario step: the wells, the gauges, the vector layers and the raster kinds it names, and the platform's size", () => {
    const registryLayers = new Set(fx("registry").map((r) => String(r.layer).replace(/_(tx|nm)$/, "")));
    expect(said("architecture-scenario", "wells")).toEqual(new Set([n(stat("wells").rows)]));
    expect(said("architecture-scenario", "gauges")).toEqual(new Set([n(stat("gauges_latest").rows)]));
    expect(said("architecture-scenario", "vector layers")).toEqual(new Set([String(registryLayers.size)]));
    expect(said("architecture-scenario", "raster kinds")).toEqual(new Set([String(fx("raster_kinds").length)]));
    // The telemetry steps say the same number of gauges.
    expect(said("tel-replay", "gauges")).toEqual(new Set([n(stat("gauges_latest").rows)]));
    const all = fx("scale_summary").find((r) => r.act === "all" && r.asset_class === "all")!;
    const flow = Object.values(((explainers["architecture-scenario"].hood as { flow?: Record<string, string> }).flow ?? {}) as Record<string, string>).join(" ");
    expect(flow).toContain(`${n(stat("wells").rows)} wells`);
    expect(flow).toContain(`${(Number(all.bytes) / 1e9).toFixed(0)} GB and ${(Number(all.rows) / 1e6).toFixed(1)} M rows`);
  });

  test("the vector tiles: the tiles and the size of the archive", () => {
    const a = stat("tiles/vector_basin.pmtiles");
    for (const id of ["reg-zoom", "reg-lods"]) expect(said(id, "tiles"), id).toEqual(new Set([n(a.tiles)]));
    expect(said("reg-lods", "PMTiles archive")).toEqual(new Set([`${Math.round(Number(a.bytes) / 1e6)} MB`]));
  });

  test("the build time of the levels of detail is the seconds of the tiles step's run", () => {
    const run = fx("bigger_runs").find((r) => r.step === "tiles" && r.job === "strata_lf_job")!;
    expect(said("reg-lods", "build time")).toEqual(new Set([`${n(run.seconds)} s`]));
  });

  test("the telemetry card's engine times are the measured ones: p50 of the live query on each engine, from the probe's own file", () => {
    const t = JSON.parse(readFileSync(resolve(here, "../../../fixtures/queries/live_query_timings.json"), "utf8")) as { timings: { query: string; engine: string; p50_ms: number }[] };
    const p50 = (engine: string) => t.timings.find((x) => x.query === "payload_sample" && x.engine === engine)!.p50_ms;
    expect(said("tel-variant", "DBSQL p50")).toEqual(new Set([`${n(p50("dbsql"))} ms`]));
    expect(said("tel-variant", "RT p50")).toEqual(new Set([`${n(p50("rt"))} ms`]));
    const flow = Object.values(((explainers["tel-variant"].hood as { flow?: Record<string, string> }).flow ?? {}) as Record<string, string>).join(" ");
    expect(flow).toContain(`${n(p50("dbsql"))} ms p50 on DBSQL and ${n(p50("rt"))} ms on RT`);
  });

  test("the numbers a hood's flow line states: the terrain tiles, the viewshed regions, the contour rows, the telemetry rows and the cut-up polygon", () => {
    const flow = (id: string) => Object.values(((explainers[id].hood as { flow?: Record<string, string> } | undefined)?.flow ?? {}) as Record<string, string>).join(" ");
    expect(flow("ras-terrain")).toContain(`${n(stat("tiles/terrain.pmtiles").tiles)} tiles`);
    expect(flow("ras-viewshed")).toContain(`${n(stat("viewshed_area").rows)} visible regions`);
    expect(flow("ras-terrain")).toContain(`${n(stat("contours").rows)} line rows`);
    // The telemetry table holds the replayed readings and the backfill: its rows are the table's own.
    const parts = `${n(stat("complex_parts").rows)} parts`;
    expect(flow("reg-complex")).toContain(parts);
    expect(said("reg-complex", "subdivided parts")).toEqual(new Set([n(stat("complex_parts").rows)]));
    expect(said("reg-complex", "H3 chips")).toEqual(new Set([n(stat("complex_chips").rows)]));
    const rows = `${(Number(stat("telemetry_raw").rows) / 1e6).toFixed(1)} M rows`;
    for (const id of ["tel-replay", "tel-variant"]) expect(flow(id), id).toContain(rows);
  });

  test("how the app serves the map: its resources as the bundle declares them, the Volume's measured tile time, the archive, the route and the batch", () => {
    const bundle = parse(readFileSync(resolve(here, "../../../databricks.yml"), "utf8")) as {
      resources: { apps: { strata: { user_api_scopes: string[]; resources: Record<string, unknown>[] } } };
    };
    const app = bundle.resources.apps.strata;
    for (const id of ["eng-app"]) expect(said(id, "app resources")).toEqual(new Set([String(app.resources.length)]));
    expect(said("eng-app", "SQL warehouses")).toEqual(new Set([String(app.resources.filter((r) => "sql_warehouse" in r).length)]));
    // Genie is asked as the signed-in user: the app holds the genie scope (the AppKit Genie plugin runs each call as the user).
    expect(said("eng-app", "as the user")).toEqual(new Set(["Genie"]));
    expect(app.user_api_scopes).toContain("genie");
    // The Volume's tile time is the probe's, through the deployed app, in the workspace's region; the engine map step says the same.
    const t = JSON.parse(readFileSync(resolve(here, "../../../fixtures/queries/tile_timings.json"), "utf8")) as { timings: { source: string; tileset: string; p50_ms: number }[] };
    const vol = t.timings.find((x) => x.source === "volume" && x.tileset === "vector_basin")!;
    for (const id of ["eng-app", "eng-tiles"]) expect(said(id, "Volume p50"), id).toEqual(new Set([`${n(vol.p50_ms)} ms`]));
    // The warehouse's and RT's are the same probe's, each engine read alone (fallback off) through the same route.
    for (const [source, label] of [["dbsql", "warehouse p50"], ["rt", "RT p50"]] as const) {
      const e = t.timings.find((x) => x.source === source && x.tileset === "vector_basin")!;
      expect(e, source).toBeDefined();
      expect(said("eng-tiles", label), label).toEqual(new Set([`${n(e.p50_ms)} ms`]));
    }
    expect(said("eng-app", "first read")).toEqual(new Set([`${HEADER_READ / 1024} KiB`]));
    expect(said("eng-app", "range cache")).toEqual(new Set([`${RANGE_CACHE_BYTES / 2 ** 20} MiB`]));
    expect(said("eng-app", "reads at once")).toEqual(new Set([String(FILES_API_AT_ONCE)]));
    const a = stat("tiles/vector_basin.pmtiles");
    expect(said("eng-app", "basin archive")).toEqual(new Set([`${Math.round(Number(a.bytes) / 1e6)} MB`]));
    expect(said("eng-app", "tiles")).toEqual(new Set([n(a.tiles)]));
    expect(said("eng-app", "tile sources")).toEqual(new Set([String(TILE_SOURCES.length)]));
    expect(said("eng-app", "fallback by default")).toEqual(new Set([FALLBACK_DEFAULT_ON ? "on" : "off"]));
    expect(said("eng-app", "tiles at most")).toEqual(new Set([String(BATCH_MAX)]));
    expect(said("eng-app", "tiles batched")).toEqual(new Set([`≤ ${BATCH_MAX}`]));
    expect(said("eng-app", "priorities")).toEqual(new Set([String(PRIORITIES.length)]));
    const step = acts.flatMap((x) => x.steps).find((s) => s.id === "eng-app")!;
    expect(step.drawer!.find((d) => d.target === "batcher")!.sentence).toContain(`${BATCH_WINDOW_MS} ms`);
    const flow = Object.values(((explainers["eng-app"].hood as { flow?: Record<string, string> }).flow ?? {}) as Record<string, string>).join(" ");
    expect(flow).toContain(`${Math.round(Number(a.bytes) / 1e6)} MB with ${n(a.tiles)} tiles`);
    expect(flow).toContain(`${RANGE_CACHE_BYTES / 2 ** 20} MiB`);
  });

  test("the list of best cells is of the two counties it says", () => {
    expect(new Set(fx("scale_screening_top").map((r) => r.county))).toEqual(new Set(["Loving", "Ward"]));
  });
});
