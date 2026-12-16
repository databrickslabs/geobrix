import { readFileSync, readdirSync } from "node:fs";
import path from "node:path";
import { describe, expect, test } from "vitest";
import escarpment from "../../../config/escarpment_aoi.json";
import hero from "../../../config/hero_aoi.json";
import { recordedClient } from "../queries/client";

const APP = path.resolve(__dirname, "../../..");
const REPO = path.resolve(APP, "../../..");
const queryDir = path.join(APP, "config/queries");
const fixtureDir = path.join(APP, "fixtures/queries");
const sqlFiles = readdirSync(queryDir).filter((f) => f.endsWith(".sql"));
const rowsOf = (key: string): Record<string, unknown>[] => JSON.parse(readFileSync(path.join(fixtureDir, `${key}.json`), "utf8"));

const SOURCES = readFileSync(path.join(REPO, "examples/notebooks/strata/lakeflow/land/sources.py"), "utf8");
const norm = (s: string) => s.replace(/\s+/g, " ").trim();

describe.each([
  ["hero", "HERO_AOI_WKT", hero],
  ["escarpment", "ESCARPMENT_AOI_WKT", escarpment],
])("the %s AOI", (_name, constant, aoi) => {
  test(`its config file is the land task's ${constant}`, () => {
    const m = new RegExp(`^${constant}\\s*=\\s*"([^"]+)"`, "m").exec(SOURCES);
    expect(m, `${constant} not found in sources.py`).not.toBeNull();
    expect(norm(aoi.wkt)).toBe(norm(m![1]));
  });

  test("the coordinates are the WKT's ring", () => {
    const pairs = [...aoi.wkt.matchAll(/(-?\d+(?:\.\d+)?)\s+(-?\d+(?:\.\d+)?)/g)].map((p) => [Number(p[1]), Number(p[2])]);
    expect(aoi.coordinates[0]).toEqual(pairs);
    expect(pairs[0]).toEqual(pairs[pairs.length - 1]);
  });
});

test("Lease B is the 0.04 degree box on the Pecos River breaks in Loving County, the same size as the hero and 10 km south of it", () => {
  expect(norm(escarpment.wkt)).toBe("POLYGON((-103.86 31.88, -103.82 31.88, -103.82 31.92, -103.86 31.92, -103.86 31.88))");
  const ring = (a: { coordinates: number[][][] }) => a.coordinates[0].slice(0, 4);
  const size = (a: { coordinates: number[][][] }) => [Math.max(...ring(a).map((p) => p[0])) - Math.min(...ring(a).map((p) => p[0])), Math.max(...ring(a).map((p) => p[1])) - Math.min(...ring(a).map((p) => p[1]))].map((v) => Math.round(v * 1e4) / 1e4);
  expect(size(escarpment)).toEqual(size(hero));
  expect(Math.min(...ring(hero).map((p) => p[1])) - Math.max(...ring(escarpment).map((p) => p[1]))).toBeGreaterThan(0.05);
});

describe("the analytics queries", () => {
  test("there are queries for the registry, the largest polygon, the preset AOI stats, the AOI wells, the live readings, the dots and the payloads", () => {
    expect(sqlFiles.sort()).toEqual(["aoi_products.sql", "aoi_stats_preset.sql", "aoi_wells.sql", "bigger_runs.sql", "change_polygons.sql", "change_summary.sql", "complex.sql", "emit_plume_assets.sql", "emit_plume_ring.sql", "emit_plumes_meta.sql", "gauges_latest_dots.sql", "latest_readings.sql", "payload_sample.sql", "registry.sql", "scale_aoi_s_outline.sql", "scale_change_centroids.sql", "scale_change_counts.sql", "scale_change_polygons_meta.sql", "scale_change_summary.sql", "scale_cost.sql", "scale_screening_cells.sql", "scale_screening_run.sql", "scale_screening_top.sql", "scale_stats.sql", "scale_summary.sql", "viewshed_summary.sql"]);
  });

  test("the only query that takes an AOI polygon is the wells query, which the server guards", () => {
    const takes = sqlFiles.filter((f) => /:aoi_wkt\b/.test(readFileSync(path.join(queryDir, f), "utf8").replace(/--.*$/gm, "")));
    expect(takes).toEqual(["aoi_wells.sql"]);
  });

  test.each(sqlFiles)("%s takes only parameters the app supplies, and has a recorded result", (file) => {
    const sql = readFileSync(path.join(queryDir, file), "utf8");
    const code = sql.replace(/--.*$/gm, "");
    // A colon after a name or a colon is the VARIANT path operator or a cast, not a parameter marker.
    const params = new Set([...code.matchAll(/(?<![\w:]):([a-z_]+)/g)].map((m) => m[1]));
    for (const p of params) expect(["strata_schema", "aoi_wkt", "aoi_name"], `${file} :${p}`).toContain(p);
    expect(rowsOf(file.replace(/\.sql$/, "")).length).toBeGreaterThan(0);
  });

  test("a recorded result has the columns the panels read", () => {
    expect(Object.keys(rowsOf("registry")[0])).toEqual(
      expect.arrayContaining(["asset_id", "layer", "table_name", "format", "source_crs", "rows", "vertices_p50", "vertices_p95", "vertices_max", "parts_max", "invalid_rows", "fixes"]),
    );
    expect(Object.keys(rowsOf("complex")[0])).toEqual(expect.arrayContaining(["layer", "format", "source_crs", "vertices_max", "band", "vertices"]));
    expect(Object.keys(rowsOf("aoi_stats_preset")[0]).sort()).toEqual(["aoi_name", "metric", "unit", "value"]);
    expect(Object.keys(rowsOf("aoi_wells")[0])).toEqual(expect.arrayContaining(["well_id", "operator", "lon", "lat"]));
    expect(Object.keys(rowsOf("latest_readings")[0])).toEqual(expect.arrayContaining(["gauge_id", "ts", "value", "lon", "lat", "site_name"]));
    // The trend is the serving table's: a second query, merged by the app.
    expect(Object.keys(rowsOf("latest_readings")[0])).not.toContain("trend");
    expect(Object.keys(rowsOf("gauges_latest_dots")[0])).toEqual(expect.arrayContaining(["gauge_id", "ts", "value", "trend", "lon", "lat"]));
    expect(Object.keys(rowsOf("payload_sample")[0])).toEqual(expect.arrayContaining(["gauge_id", "ingested_at", "payload", "value", "site"]));
  });

  test("the recorded payloads are JSON text with the two paths the panel reads", () => {
    for (const r of rowsOf("payload_sample")) {
      const p = JSON.parse(String(r.payload)) as Record<string, unknown>;
      expect(p.value).toBe(r.value);
      expect(p.site_name).toBe(r.site);
    }
  });

  test("the live queries are the two files the live route runs, and the payload SQL has the colon paths", () => {
    const sql = readFileSync(path.join(queryDir, "payload_sample.sql"), "utf8");
    expect(sql).toContain("payload:value::double AS value");
    expect(sql).toContain("payload:site_name::string AS site");
    expect(sql).toMatch(/ORDER BY coalesce\(ingested_at, ts\) DESC\s+LIMIT 5/);
  });

  test("the telemetry act's dots come from the Zerobus table alone, with the scan bounded", () => {
    const sql = readFileSync(path.join(queryDir, "latest_readings.sql"), "utf8");
    const code = sql.replace(/--.*$/gm, "");
    expect(code).toMatch(/FROM IDENTIFIER\(:strata_schema \|\| '\.telemetry_raw'\)/);
    expect(code).toMatch(/max\(ts\) AS ts/);
    for (const col of ["value", "lon", "lat", "site_name"]) expect(code, col).toMatch(new RegExp(`max_by\\(payload:${col}::\\w+, ts\\) AS ${col}`));
    expect(code).toMatch(/WHERE ts >= current_timestamp\(\) - INTERVAL 1 HOUR/);
    expect(code).toMatch(/GROUP BY gauge_id/);
    // gauges_latest may be missing or unreadable: the dots must not depend on it.
    expect(code).not.toMatch(/gauges_latest/);
    expect(code).not.toMatch(/\bJOIN\b/i);
    expect(sql).toMatch(/SQL warehouse/);
    expect(sql).not.toMatch(/on Lakehouse\/\/RT/);
  });

  test("the basin and agent dots come from the serving table", () => {
    const code = readFileSync(path.join(queryDir, "gauges_latest_dots.sql"), "utf8").replace(/--.*$/gm, "");
    expect(code).toMatch(/FROM IDENTIFIER\(:strata_schema \|\| '\.gauges_latest'\)/);
    expect(code).toMatch(/st_x\(geom\) AS lon/);
  });

  test("the recorded live readings are newer than the history, for the same gauges", () => {
    const hist = rowsOf("gauges_latest_dots");
    const live = rowsOf("latest_readings");
    expect(live.map((r) => r.gauge_id).sort()).toEqual(hist.map((r) => r.gauge_id).sort());
    for (const r of live) expect(Date.parse(String(r.ts))).toBeGreaterThan(Date.parse(String(hist.find((h) => h.gauge_id === r.gauge_id)!.ts)));
  });

  test("the AOI statistics are acres over 10% slope, disturbed acres and the mean slope in percent", () => {
    const rows = rowsOf("aoi_stats_preset").filter((r) => r.aoi_name === "hero");
    expect(rows.map((r) => r.metric)).toEqual(["slope_gt_10pct_acres", "disturbed_acres", "mean_slope_pct"]);
    expect(rows.map((r) => r.unit)).toEqual(["acre", "acre", "pct"]);
    const by = Object.fromEntries(rows.map((r) => [r.metric, Number(r.value)]));
    expect(by.disturbed_acres).toBeGreaterThan(0);
    expect(by.mean_slope_pct).toBeGreaterThan(0);
    expect(by.mean_slope_pct).toBeLessThan(100);
  });

  /** A screening report fixture: the rows of screen_aoi for one AOI. */
  const reportOf = (file: string) => JSON.parse(readFileSync(path.join(fixtureDir, "../engines", file), "utf8")) as { metric: string; value: number; unit: string; detail: string }[];
  const REPORT_FILE = { hero: "screen_aoi.json", escarpment: "screen_aoi_escarpment.json" } as const;
  /** The raster numbers of each AOI, as its screening report holds them (the preset table is made from the same rows). */
  const REAL = Object.fromEntries(
    (["hero", "escarpment"] as const).map((n) => [n, Object.fromEntries(reportOf(REPORT_FILE[n]).filter((r) => ["slope_gt_10pct_acres", "disturbed_acres", "mean_slope_pct"].includes(r.metric)).map((r) => [r.metric, r.value]))]),
  ) as Record<"hero" | "escarpment", Record<string, number>>;

  test.each(["hero", "escarpment"] as const)("the preset table holds the measured numbers of the %s", (name) => {
    const got = Object.fromEntries(rowsOf("aoi_stats_preset").filter((r) => r.aoi_name === name).map((r) => [r.metric, Number(r.value)]));
    expect(got).toEqual(REAL[name]);
  });

  test("the screening reports carry the same raster numbers as the preset table, in the 23 rows of screen_aoi", () => {
    const report = (file: string) => JSON.parse(readFileSync(path.join(fixtureDir, "../engines", file), "utf8")) as { metric: string; value: number; unit: string; detail: string }[];
    for (const [name, file] of [["hero", "screen_aoi.json"], ["escarpment", "screen_aoi_escarpment.json"]] as const) {
      const rows = report(file);
      expect(rows, name).toHaveLength(23); // the 22 of the screening report and the public-land share
      expect(rows.map((r) => r.metric), name).toContain("public_land_pct");
      const by = Object.fromEntries(rows.map((r) => [r.metric, r.value]));
      expect(by.slope_gt_10pct_acres, name).toBe(REAL[name].slope_gt_10pct_acres);
      expect(by.disturbed_acres, name).toBe(REAL[name].disturbed_acres);
      expect(by.mean_slope_pct, name).toBe(REAL[name].mean_slope_pct);
      // The status rows add up to the total, and the state split to the same.
      const status = rows.filter((r) => /^wells_(active|permitted|shut_in|plugged|dry_hole|cancelled|unknown)$/.test(r.metric));
      expect(status, name).toHaveLength(7);
      expect(status.reduce((n, r) => n + r.value, 0), name).toBe(by.wells_total);
      expect(by.wells_tx + by.wells_nm, name).toBe(by.wells_total);
    }
    // The counts are the data's: the wells of an AOI are the wells inside its polygon, so the report and the recorded wells agree (next test).
    for (const f of ["screen_aoi.json", "screen_aoi_escarpment.json"]) {
      const by = Object.fromEntries(report(f).map((r) => [r.metric, r.value]));
      expect(by.wells_total, f).toBeGreaterThan(0);
      // Nothing in the real data is a measurement of zero by accident: a metric that counts a class of asset is a whole number.
      for (const m of ["wells_total", "wells_tx", "wells_nm", "watersheds_hu12", "gauges_in_watersheds", "gauges_falling"]) expect(Number.isInteger(by[m]), `${f} ${m}`).toBe(true);
    }
  });

  /** The wells of the recorded query that lie inside a polygon (its ring is a box, as every preset AOI is). */
  const insideBox = (ring: number[][]) => {
    const xs = ring.map((p) => p[0]);
    const ys = ring.map((p) => p[1]);
    return rowsOf("aoi_wells").filter((w) => Number(w.lon) >= Math.min(...xs) && Number(w.lon) <= Math.max(...xs) && Number(w.lat) >= Math.min(...ys) && Number(w.lat) <= Math.max(...ys));
  };
  const wellsOfReport = (file: string) => reportOf(file).find((r) => r.metric === "wells_total")!.value;

  test("the recorded wells are the counts of the report, for each AOI", () => {
    expect(insideBox(hero.coordinates[0])).toHaveLength(wellsOfReport(REPORT_FILE.hero));
    expect(insideBox(escarpment.coordinates[0])).toHaveLength(wellsOfReport(REPORT_FILE.escarpment));
    // and the two leases hold all of them: nothing recorded lies outside both.
    expect(rowsOf("aoi_wells")).toHaveLength(wellsOfReport(REPORT_FILE.hero) + wellsOfReport(REPORT_FILE.escarpment));
  });

  test("the state split of the report adds up, and the recorded wells carry the operator the data has, or none (never the word null)", () => {
    for (const f of Object.values(REPORT_FILE)) {
      const by = Object.fromEntries(reportOf(f).map((r) => [r.metric, r.value]));
      expect(by.wells_tx + by.wells_nm, f).toBe(by.wells_total);
    }
    for (const w of rowsOf("aoi_wells")) expect(w.operator === null || (typeof w.operator === "string" && w.operator.length > 0 && w.operator !== "null"), String(w.well_id)).toBe(true);
  });

  test("the recorded client cuts the wells to the AOI asked for", async () => {
    const client = recordedClient({ aoi_wells: rowsOf("aoi_wells") });
    expect((await client.run("aoi_wells", { aoi_wkt: hero.wkt })).rows).toHaveLength(wellsOfReport(REPORT_FILE.hero));
    expect((await client.run("aoi_wells", { aoi_wkt: escarpment.wkt })).rows).toHaveLength(wellsOfReport(REPORT_FILE.escarpment));
    expect((await client.run("aoi_wells")).rows).toHaveLength(rowsOf("aoi_wells").length);
  });

  test("a query that builds a geometry from the AOI text gives its SRID, or st_intersects refuses it against a 4326 column", () => {
    for (const f of readdirSync(queryDir).filter((n) => n.endsWith(".sql"))) {
      const sql = readFileSync(path.join(queryDir, f), "utf8").replace(/--.*$/gm, "");
      for (const m of sql.matchAll(/st_geomfrom(?:wkt|text)\(([^()]*)\)/gi)) expect(m[1], `${f}: ${m[0]}`).toMatch(/,\s*4326\s*$/);
    }
    expect(readFileSync(path.join(queryDir, "aoi_wells.sql"), "utf8")).toMatch(/st_geomfromwkt\(:aoi_wkt, 4326\)/);
  });

  test("the preset statistics have the same three metrics and units for both AOIs, and the escarpment is the steeper", () => {
    const rows = rowsOf("aoi_stats_preset");
    const of = (name: string) => rows.filter((r) => r.aoi_name === name);
    expect(new Set(rows.map((r) => r.aoi_name))).toEqual(new Set(["hero", "escarpment"]));
    for (const name of ["hero", "escarpment"]) {
      expect(of(name).map((r) => [r.metric, r.unit])).toEqual([["slope_gt_10pct_acres", "acre"], ["disturbed_acres", "acre"], ["mean_slope_pct", "pct"]]);
    }
    const steep = (name: string) => Number(of(name).find((r) => r.metric === "slope_gt_10pct_acres")!.value);
    expect(steep("escarpment")).toBeGreaterThan(steep("hero"));
  });

  test("aoi_stats_preset.sql reads the preset table for one AOI, with the same three metrics in the same order", () => {
    const sql = readFileSync(path.join(queryDir, "aoi_stats_preset.sql"), "utf8").replace(/--.*$/gm, "");
    expect(sql).toMatch(/aoi_raster_stats_preset/);
    expect(sql).toMatch(/WHERE aoi_name = :aoi_name/);
    expect(sql).not.toMatch(/aoi_wkt/);
    expect([...sql.matchAll(/'([a-z_0-9]+)'/g)].map((m) => m[1]).slice(0, 3)).toEqual(["slope_gt_10pct_acres", "disturbed_acres", "mean_slope_pct"]);
    expect(sql).toMatch(/ORDER BY CASE metric/);
  });

  test("every registry row names the silver table its source was generated into, in the query and the fixture alike", () => {
    const sql = readFileSync(path.join(queryDir, "registry.sql"), "utf8");
    const byLayer = new Map([...sql.matchAll(/WHEN '(\w+)' THEN '(\w+)'/g)].map((m) => [m[1], m[2]]));
    for (const r of rowsOf("registry")) expect(r.table_name, String(r.layer)).toBe(byLayer.get(String(r.layer)));
  });

  test("the registry has one complex polygon, and the bands only grow", () => {
    expect(rowsOf("registry").filter((r) => Number(r.vertices_max) >= 50_000)).toHaveLength(1);
    const v = rowsOf("complex").sort((a, b) => Number(a.band) - Number(b.band)).map((r) => Number(r.vertices));
    expect(v).toEqual([...v].sort((a, b) => a - b));
    expect(v[v.length - 1]).toBe(Number(rowsOf("registry").find((r) => r.layer === "federal_land")!.vertices_max));
  });

  test("the recorded wells lie inside one of the two leases", () => {
    const boxes = [hero, escarpment].map((a) => {
      const [[x0, y0], , [x1, y1]] = a.coordinates[0];
      return { x0, y0, x1, y1 };
    });
    for (const w of rowsOf("aoi_wells")) {
      const lon = Number(w.lon);
      const lat = Number(w.lat);
      expect(boxes.some((b) => lon >= b.x0 && lon <= b.x1 && lat >= b.y0 && lat <= b.y1), `${w.well_id} ${lon} ${lat}`).toBe(true);
    }
  });
});

describe("the act script", () => {
  test("Act 2 shows the slope layer on the map steps", async () => {
    const { parse } = await import("yaml");
    const acts = (parse(readFileSync(path.join(APP, "content/acts.yaml"), "utf8")) as { acts: { id: string; steps: { id: string; layers?: string[] }[] }[] }).acts;
    const steps = Object.fromEntries(acts.flatMap((a) => a.steps).map((s) => [s.id, s]));
    // The tiles step and the lease's stats are one step: the imagery and the slope, with the shading under them.
    expect(steps["ras-tiles"].layers).toEqual(expect.arrayContaining(["imagery", "hillshade", "slope"]));
    expect(steps["ras-stats"]).toBeUndefined();
  });
});

describe("the fixtures", () => {
  // Fixtures are real tiles cut by the touch rule (fixtures_from_tiles.py) and kept to 6 MB each. The exceptions were put to the user: the basin's own archive holds the
  // real public land and every well (the zoom out and the zoom in of the rule), and the elevation tiles are heavy PNGs: the 3D step looks from the reservoir at the lease, so its
  // tilted frame holds the ground from the lake to the lease (7.8 MB, up from 6.8 for the camera that looked from the river bend). The two aerial photo archives hold the
  // photo one and two levels finer than the 3D step's view, for the clip that tilts to a pitch of 75 and moves in over the lease (fixtures/clip_needs.json: 7.6 and 7.9 MB, up from 5.4), and the clip ends over the breaks about a kilometre and a half further on, at zoom 15, so each holds a little more (8.5 and 8.9 MB).
  const BIG: Record<string, number> = { vector_basin: 9_000_000, terrain: 8_000_000, naip: 9_000_000, naip_aoi_s: 9_000_000 };
  const archives = readdirSync(path.join(APP, "fixtures")).filter((f) => f.endsWith(".pmtiles"));
  test.each(archives)("%s is under its budget", (file) => {
    const size = readFileSync(path.join(APP, "fixtures", file)).length;
    expect(size).toBeLessThan(BIG[file.replace(".pmtiles", "")] ?? 6_000_000);
  });
});
