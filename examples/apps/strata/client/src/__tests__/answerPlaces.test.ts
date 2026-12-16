// Where an answer of the Agent is on the ground: the roles its columns carry (a geometry, lon and lat, a box, a cell id, an id the app knows), read from the
// columns of every shape the twelve questions have, and the lookups of ids bundled with the client.
import { readFileSync, statSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { AOIS } from "../aoi";
import { explainers } from "../data";
import { boundsOf, centreOf, LOOKUPS, OUTLINE_MAX_ROWS, parseGeometry, parseWkt, placesNote, placesOf, vertices } from "../map/answerPlaces";
import { CELL_DEG, cellBox } from "../map/cells";
import type { GenieAnswer, GenieResult } from "../queries/genie";
import { fakeGenieAnswer, questionAnswer } from "../../../server/dev/fakes";

const here = dirname(fileURLToPath(import.meta.url));
const FIXTURES = resolve(here, "../../../fixtures");
const fx = <T>(name: string): T => JSON.parse(readFileSync(resolve(FIXTURES, "queries", `${name}.json`), "utf8")) as T;

/** An answer of one statement: columns by name (with a type where given), rows as text. */
const res = (columns: (string | [string, string])[], rows: (string | null)[][], extra: Partial<GenieResult> = {}): GenieResult => ({
  columns: columns.map((c) => (typeof c === "string" ? { name: c } : { name: c[0], type_name: c[1] })),
  rows,
  ...extra,
});
const ans = (...results: GenieResult[]): Pick<GenieAnswer, "columns" | "rows" | "results"> => ({ columns: results[0]?.columns.map((c) => c.name) ?? [], rows: results[0]?.rows ?? [], results });

describe("geometry in text", () => {
  test("WKT and EWKT of the seven simple types are read, and Z and M are dropped", () => {
    expect(parseWkt("POINT(-103.5 31.9)")).toEqual({ type: "Point", coordinates: [-103.5, 31.9] });
    expect(parseWkt("SRID=4326;POINT Z (-103.5 31.9 800)")).toEqual({ type: "Point", coordinates: [-103.5, 31.9] });
    expect(parseWkt("LINESTRING(0 0, 1 1, 2 1)")).toEqual({ type: "LineString", coordinates: [[0, 0], [1, 1], [2, 1]] });
    expect(parseWkt("POLYGON((0 0,1 0,1 1,0 1,0 0),(0.2 0.2,0.4 0.2,0.4 0.4,0.2 0.2))")).toMatchObject({ type: "Polygon", coordinates: [expect.any(Array), expect.any(Array)] });
    expect(parseWkt("MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,6 5,6 6,5 5)))")).toMatchObject({ type: "MultiPolygon" });
    expect(parseWkt("MULTIPOINT((1 2),(3 4))")).toEqual({ type: "MultiPoint", coordinates: [[1, 2], [3, 4]] });
    expect(parseWkt("MULTIPOINT(1 2, 3 4)")).toEqual({ type: "MultiPoint", coordinates: [[1, 2], [3, 4]] });
    expect(parseWkt("MULTILINESTRING((0 0,1 1),(2 2,3 3))")).toMatchObject({ type: "MultiLineString" });
  });

  test("text that is not geometry is refused, a GeoJSON string is read", () => {
    for (const bad of ["", "chg_pad_1", "POLYGON((0 0,1 0))", "POINT(a b)", "POINT(1 2", "GEOMETRYCOLLECTION(POINT(1 2))"]) expect(parseWkt(bad)).toBeNull();
    expect(parseGeometry(null)).toBeNull();
    expect(parseGeometry('{"type":"Point","coordinates":[-103,32]}')).toEqual({ type: "Point", coordinates: [-103, 32] });
    expect(parseGeometry("{not json")).toBeNull();
  });

  test("the centre of an area is its centroid, of the largest part of several; of a line its middle vertex", () => {
    expect(centreOf(parseWkt("POLYGON((0 0,4 0,4 2,0 2,0 0))")!)).toEqual([2, 1]);
    expect(centreOf(parseWkt("MULTIPOLYGON(((0 0,1 0,1 1,0 1,0 0)),((10 10,20 10,20 20,10 20,10 10)))")!)).toEqual([15, 15]);
    expect(centreOf(parseWkt("LINESTRING(0 0,1 1,2 2)")!)).toEqual([1, 1]);
    expect(boundsOf([parseWkt("POLYGON((0 0,4 0,4 2,0 2,0 0))")!, parseWkt("POINT(9 -1)")!])).toEqual([0, -1, 9, 2]);
  });
});

describe("the roles of a result's columns", () => {
  test("a GEOMETRY column typed by the warehouse (EWKT) is drawn as an outline", () => {
    const wkt = "SRID=4326;POLYGON((-103.86 31.98,-103.82 31.98,-103.82 32.02,-103.86 32.02,-103.86 31.98))";
    const p = placesOf(ans(res(["id", ["geom", "GEOMETRY"]], [["a", wkt]])))!;
    expect(p.role).toBe("geometry");
    expect(p.features).toHaveLength(1);
    expect(p.features[0].geometry.type).toBe("Polygon");
    expect(p.shapes).toEqual(["outline"]);
    expect(p.bounds).toEqual([-103.86, 31.98, -103.82, 32.02]);
    expect(p.features[0].properties.title).toBe("a");
  });

  test("a WKT text column the SQL named (circle_wkt, box_wkt) is found by its name, and by its values when it is named otherwise", () => {
    const circle = "POLYGON((0 0,1 0,1 1,0 1,0 0))";
    expect(placesOf(ans(res(["gauge_id", "circle_wkt"], [["g1", circle]])))!.role).toBe("geometry");
    expect(placesOf(ans(res(["gauge_id", "zone"], [["g1", circle]])))!.role).toBe("geometry");
  });

  test("many areas are drawn as a dot at each centre; few, as outlines", () => {
    const square = (i: number) => `POLYGON((${i} 0,${i + 0.5} 0,${i + 0.5} 0.5,${i} 0.5,${i} 0))`;
    const few = placesOf(ans(res(["shape"], Array.from({ length: OUTLINE_MAX_ROWS }, (_, i) => [square(i)]))))!;
    expect(few.features.every((f) => f.geometry.type === "Polygon")).toBe(true);
    const many = placesOf(ans(res(["shape"], Array.from({ length: OUTLINE_MAX_ROWS + 1 }, (_, i) => [square(i)]))))!;
    expect(many.shapes).toEqual(["point"]);
    expect(many.features[0].geometry).toEqual({ type: "Point", coordinates: [0.25, 0.25] });
  });

  test("lon and lat place each row; a row with no number, or off the globe, has no place and is counted", () => {
    const p = placesOf(ans(res(["well_id", "lon", "lat", "pipeline_m"], [["w1", "-103.49", "33.25", "220"], ["w2", "-103.5", "33.3", "10"], ["w3", "", ""], ["w4", "-9999", "33"], ["w5", null, null]])))!;
    expect(p.role).toBe("lonlat");
    expect(p.rows).toBe(5);
    expect(p.placed).toBe(2);
    expect(p.features.map((f) => f.properties.title)).toEqual(["w1", "w2"]);
    expect(p.features[0].properties.facts).toEqual([["pipeline m", "220"]]);
    expect(placesNote(p)).toBe("2 of 5 rows are on the map: the others have no place the app knows.");
  });

  test("a box (west, south, east, north) is an outline", () => {
    const p = placesOf(ans(res(["name", "west", "south", "east", "north"], [["dem", "-104.9025", "30.5814", "-102.7448", "32.9193"], ["tile", "-103.9", "32", "-103.8", "32.05"]])))!;
    expect(p.role).toBe("box");
    expect(p.features.map((f) => f.geometry.type)).toEqual(["Polygon", "Polygon"]);
    expect(p.bounds).toEqual([-104.9025, 30.5814, -102.7448, 32.9193]);
    // a box turned the wrong way round has no place
    expect(placesOf(ans(res(["west", "south", "east", "north"], [["-103", "32", "-104", "31"]])))).toBeNull();
  });

  test("a cell id is the square the screening draws: 0.04 degrees from the origin, as the screening names it", () => {
    expect(CELL_DEG).toBe(fx<{ cell_deg: number }[]>("scale_screening_run")[0].cell_deg);
    expect(cellBox("c-2591_798")).toEqual([-103.64, 31.92, -103.6, 31.96]);
    expect(cellBox("c0_0")).toEqual([0, 0, 0.04, 0.04]);
    expect(cellBox("c-2591")).toBeNull();
    // every cell of the screening table has the box its own row names
    const cells = fx<{ i: number; j: number }[]>("scale_screening_cells").slice(0, 50);
    for (const c of cells) {
      const b = cellBox(`c${c.i}_${c.j}`)!;
      expect(b[0]).toBeCloseTo(c.i * 0.04, 6);
      expect(b[1]).toBeCloseTo(c.j * 0.04, 6);
    }
    const p = placesOf(ans(res(["cell_id", "county", "classes_hit"], [["c-2591_798", "Loving", "8"], ["c-2585_786", "Ward", "8"]])))!;
    expect(p.role).toBe("cell");
    expect(p.features[0].geometry).toEqual({ type: "Polygon", coordinates: [[[-103.64, 31.92], [-103.6, 31.92], [-103.6, 31.96], [-103.64, 31.96], [-103.64, 31.92]]] });
  });

  test("ids the app knows are looked up: new pads, gauges, HUC-12 watersheds, leases", () => {
    const pads = placesOf(ans(res(["id", "window_name", "acres"], [["chg_pad_window_0173", "pad_window", "3.08"], ["chg_escarpment_1201", "escarpment", "2.25"], ["chg_nowhere_0001", "x", "1"]])))!;
    expect(pads.role).toBe("pad");
    expect(pads.placed).toBe(2);
    expect(pads.features[0].geometry).toEqual({ type: "Point", coordinates: LOOKUPS.pads.chg_pad_window_0173 });
    const huc = placesOf(ans(res(["huc12", "watershed", "wells_steep"], [["130600111001", "Chalk Bluff Draw-Pecos River", "4"]])))!;
    expect(huc.role).toBe("huc12");
    expect(huc.features[0].geometry.type).toBe("Point");
    const lease = placesOf(ans(res(["lease", "mean_slope_pct"], [["Lease A: basin floor", "1.42"], ["Lease B: Pecos breaks", "4.24"]])))!;
    expect(lease.role).toBe("lease");
    expect(lease.features.map((f) => f.geometry.type)).toEqual(["Polygon", "Polygon"]);
    expect(lease.bounds[0]).toBeCloseTo(Math.min(...vertices(parseWkt(AOIS.hero.wkt)!).map((v) => v[0])), 6);
  });

  test("a gauge and its watershed in one row: the gauge is what is drawn (the more specific id wins a tie)", () => {
    const p = placesOf(ans(res(["gauge_id", "value", "huc", "watershed"], [["USGS-08437710", "0.23", "130700070903", "Hackberry Lake-Pecos River"], ["USGS-08399500", "123.0", "130600111001", "Chalk Bluff Draw-Pecos River"]])))!;
    expect(p.role).toBe("gauge");
    expect(p.features).toHaveLength(2);
  });

  test("a geometry beats lon and lat, which beat a box, a cell and an id", () => {
    const wkt = "POINT(-103 32)";
    expect(placesOf(ans(res(["id", "lon", "lat", "wkt"], [["chg_pad_window_0173", "-103.5", "32.5", wkt]])))!.role).toBe("geometry");
    expect(placesOf(ans(res(["id", "lon", "lat"], [["chg_pad_window_0173", "-103.5", "32.5"]])))!.role).toBe("lonlat");
    expect(placesOf(ans(res(["id", "west", "south", "east", "north"], [["chg_pad_window_0173", "-103", "32", "-102", "33"]])))!.role).toBe("box");
  });
});

describe("an answer with nothing to draw", () => {
  test("counts and names with no place give none: the table stays the answer", () => {
    expect(placesOf(ans(res(["owner_class", "state", "active_wells"], [["NM State Trust", "NM", "8477"], ["University Lands", "TX", "1956"]])))).toBeNull();
    expect(placesOf(ans(res(["owner_class", "owner_name", "acres_within_1km"], [["BLM", "BLM", "473303.71"]])))).toBeNull();
  });
  test("an empty answer, a refusal with no table, and an answer with columns and no rows give none", () => {
    expect(placesOf({ columns: [], rows: [] })).toBeNull();
    expect(placesOf(ans(res(["id", "lon", "lat"], [])))).toBeNull();
    expect(placesOf({ columns: [], rows: [], results: [] })).toBeNull();
  });
  test("coordinates that are not degrees (a projected x and y named lon and lat) have no place", () => {
    expect(placesOf(ans(res(["lon", "lat"], [["500000", "3500000"]])))).toBeNull();
  });
});

describe("an answer of several statements", () => {
  test("is placed from the first statement that has places, and says which", () => {
    const metrics = res(["metric", "value", "unit"], [["mean_slope_pct", "1.07", "pct"]]);
    const circle = res(["gauge_id", "lat", "lon"], [["g1", "31.36", "-103.0"]]);
    const p = placesOf(ans(metrics, circle))!;
    expect(p.result).toBe(1);
    expect(p.results).toBe(2);
    expect(placesNote(p)).toBe("The row is on the map, from query 2 of 2.");
    expect(placesOf(ans(circle, metrics))!.result).toBe(0);
    expect(placesOf(ans(metrics, metrics))).toBeNull();
  });

  test("an answer with no `results` (the table the panel holds) is one statement", () => {
    expect(placesOf({ columns: ["lon", "lat"], rows: [["-103", "32"]] })!.role).toBe("lonlat");
  });

  test("a cut answer says so: what the manifest says of it is kept", () => {
    const p = placesOf(ans(res(["lon", "lat"], [["-103", "32"], ["-103.1", "32"]], { truncated: true, totalRows: 9000 })))!;
    expect(p.truncated).toBe(true);
    expect(p.totalRows).toBe(9000);
    expect(placesNote(p)).toBe("All 2 of 9000 rows are on the map. Genie sent only part of the rows.");
  });
});

describe("the twelve questions' answers (fakes written from the validated shapes)", () => {
  const questions = explainers["agent-genie"].questions!;
  const asAnswer = (q: string): Pick<GenieAnswer, "columns" | "rows" | "results"> => {
    const a = fakeGenieAnswer(q, FIXTURES);
    if (a.declined) return { columns: [], rows: [], results: [] };
    return ans(res(a.columns, a.rows), ...(a.more ?? []).map((m) => res(m.columns, m.rows)));
  };

  test("every chip has an answer in the fakes", () => {
    for (const q of questions) expect(questionAnswer(q.text, FIXTURES), q.id).not.toBeNull();
  });

  test("nine draw on the map and three stay a table: counts by owner (Q6, Q9) and the refusal (Q10)", () => {
    const placed = Object.fromEntries(questions.map((q) => [q.id, placesOf(asAnswer(q.text))?.role ?? null]));
    expect(placed).toEqual({ q1: "geometry", q2: "lease", q3: "pad", q4: "geometry", q5: "huc12", q6: null, q7: "lonlat", q8: "gauge", q9: null, q10: null, q11: "box", q12: "cell" });
  });

  test("Q3 puts all 392 pads of the answer on the map, each found in the lookup", () => {
    const p = placesOf(asAnswer(questions.find((q) => q.id === "q3")!.text))!;
    expect([p.rows, p.placed]).toEqual([392, 392]);
  });
});

describe("the answers of a rehearsal on the dev workspace (ids only, every value text, as the recording holds them)", () => {
  test("the basin question: four HUC-12 watersheds, all found, with a typed integer column among them", () => {
    const p = placesOf(ans(res([["huc12", "STRING"], ["watershed", "STRING"], ["gauges_falling", "INT"], ["wells_total", "INT"], ["wells_steep", "INT"], ["max_slope_pct", "DOUBLE"]], [
      ["130600111001", "Chalk Bluff Draw-Pecos River", "1", "1082", "4", "21.407169342041016"],
      ["130700070903", "Hackberry Lake-Pecos River", "1", "892", "2", "12.461252212524414"],
      ["130600111109", "Outlet Black River", "1", "490", "1", "10.866580963134766"],
      ["130600111108", "Jurnigan Draw-Black River", "1", "260", "0", null],
    ])))!;
    expect([p.role, p.placed, p.rows]).toEqual(["huc12", 4, 4]);
    expect(p.features[0].properties.title).toBe("130600111001");
  });

  test("the pads of Lease A: nine, all inside the lease", () => {
    const ids = ["0173", "0160", "0177", "0183", "0174", "0176", "0142", "0153", "0165"].map((n) => `chg_pad_window_${n}`);
    const p = placesOf(ans(res(["id", "acres", "nearest_pipeline_m"], ids.map((id) => [id, "1", "36.0"]))))!;
    expect([p.role, p.placed, p.rows]).toEqual(["pad", 9, 9]);
    const lease = boundsOf([parseWkt(AOIS.hero.wkt)!])!;
    for (const f of p.features) {
      const [x, y] = (f.geometry as { coordinates: [number, number] }).coordinates;
      expect(x >= lease[0] && x <= lease[2] && y >= lease[1] && y <= lease[3], `${f.properties.title} in Lease A`).toBe(true);
    }
  });
});

describe("the bundled lookups of ids", () => {
  const file = resolve(here, "../map/places.json");

  test("stay small: the file is under 160 KB (the client bundles it)", () => {
    expect(statSync(file).size).toBeLessThan(160 * 1024);
  });

  test("hold every pad the change fixtures name, every gauge the telemetry fixture names, and every watershed the answers name", () => {
    const pads = fx<{ id: string }[]>("change_polygons").map((r) => r.id);
    expect(pads.length).toBeGreaterThan(1000);
    expect(pads.filter((id) => !LOOKUPS.pads[id])).toEqual([]);
    const gauges = [...new Set(JSON.stringify(fx("payload_sample")).match(/USGS-\d+/g) ?? [])];
    expect(gauges.length).toBeGreaterThan(0);
    expect(gauges.filter((id) => !LOOKUPS.gauges[id])).toEqual([]);
    const named = new Set<string>();
    for (const q of explainers["agent-genie"].questions!) for (const row of fakeGenieAnswer(q.text, FIXTURES).rows) for (const v of row) if (/^1306\d{8}$|^1307\d{8}$/.test(v)) named.add(v);
    for (const row of fakeGenieAnswer(explainers["agent-genie"].prompt!, FIXTURES).rows) for (const v of row) if (/^130\d{9}$/.test(v)) named.add(v);
    expect(named.size).toBeGreaterThan(3);
    expect([...named].filter((h) => !LOOKUPS.huc12[h])).toEqual([]);
  });

  test("hold places on the ground the basin covers, a name for each watershed, and the same ids as the tables they are made from", () => {
    const inBasin = ([x, y]: number[]) => x > -107 && x < -100 && y > 29 && y < 37;
    for (const p of [...Object.values(LOOKUPS.pads), ...Object.values(LOOKUPS.gauges), ...Object.values(LOOKUPS.huc12).map((h) => [h[0], h[1]])]) expect(inBasin(p)).toBe(true);
    expect(Object.values(LOOKUPS.huc12).every((h) => typeof h[2] === "string" && h[2].length > 0)).toBe(true);
    expect(Object.keys(LOOKUPS.gauges)).toHaveLength(44);
  });
});
