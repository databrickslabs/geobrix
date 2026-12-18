// The answer of the Genie Agent on the map: sorted once when it comes, resolved against the layers drawn now.
import { describe, expect, test } from "vitest";
import { circleKm, FOCUS_TARGETS, fitWanted, placesOutside, resolveOnMap, sortAnswer, TABLE_ONLY } from "../agent/answerOnMap";
import { LOOKUPS, MAX_FEATURES } from "../map/answerPlaces";
import type { GenieAnswer } from "../queries/genie";

const WELLS: GenieAnswer = { columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-103.4", "32.2"]] };
const IDS_ONLY: GenieAnswer = { columns: ["well_id", "status"], rows: [["w1", "Active"], ["w2", "Active"]] };
const COUNTS: GenieAnswer = { columns: ["owner", "wells"], rows: [["BLM", "22828"]] };
const PADS = Object.keys(LOOKUPS.pads).slice(0, 3);
const HUCS = Object.keys(LOOKUPS.huc12).slice(0, 2);

describe("sorting an answer", () => {
  test("a wells answer can focus the basin's wells or the lease's, and has its own places too", () => {
    const s = sortAnswer(WELLS)!;
    expect(s.focus.map((f) => [f.layer, f.key, f.ids])).toEqual([["wells", "well_id", ["w1", "w2"]], ["lease_wells", "well_id", ["w1", "w2"]]]);
    expect(s.focus[0].rows).toEqual([0, 1]);
    expect(s.places!.role).toBe("lonlat");
    expect(s.rows).toBe(2);
  });

  test("new pads by id focus the change layer; watersheds by HUC-12 focus the watersheds", () => {
    const pads = sortAnswer({ columns: ["id", "acres"], rows: PADS.map((p) => [p, "2.1"]) })!;
    expect(pads.focus.map((f) => f.layer)).toEqual(["change"]);
    expect(pads.focus[0].ids).toEqual(PADS);
    expect(pads.places!.role).toBe("pad");
    const hucs = sortAnswer({ columns: ["huc12", "watershed"], rows: HUCS.map((h) => [h, "Park Tank"]) })!;
    expect(hucs.focus.map((f) => [f.layer, f.key])).toEqual([["watersheds", "huc"]]);
  });

  test("a column named id whose values are not pads is not a focus", () => {
    const s = sortAnswer({ columns: ["id", "lon", "lat"], rows: [["x1", "-103.5", "32.1"]] })!;
    expect(s.focus).toEqual([]);
    expect(s.places).not.toBeNull();
  });

  test("ids alone with no place are kept for a focus; counts, errors and empty answers sort to nothing", () => {
    expect(sortAnswer(IDS_ONLY)!.places).toBeNull();
    expect(sortAnswer(IDS_ONLY)!.focus[0].ids).toEqual(["w1", "w2"]);
    expect(sortAnswer(COUNTS)).toBeNull();
    expect(sortAnswer({ ...WELLS, error: "FAILED" })).toBeNull();
    expect(sortAnswer({ columns: ["well_id"], rows: [] })).toBeNull();
  });

  test("more ids than the map draws: the focus keeps MAX_FEATURES of them, and the row count is the answer's", () => {
    const rows = Array.from({ length: 6000 }, (_, i) => [`w${i}`, String(-104 + i / 10000), "32"]);
    const s = sortAnswer({ columns: ["well_id", "lon", "lat"], rows, results: [{ columns: [{ name: "well_id" }, { name: "lon" }, { name: "lat" }], rows, totalRows: 6000 }] })!;
    expect(s.focus[0].ids).toHaveLength(MAX_FEATURES);
    expect(s.rows).toBe(6000);
    const on = resolveOnMap(s, ["wells"]);
    expect(on.focus!.ids).toHaveLength(5000);
    expect(on.focus!.of).toBe(6000);
    const kept = new Set(on.focus!.ids);
    expect(on.focus!.features.every((f) => kept.has(rows[f.properties.row][0]))).toBe(true);
  });

  test("the targets are the layers whose tiles name a feature by one id", () => {
    expect(FOCUS_TARGETS.map((t) => `${t.layer}.${t.key}`)).toEqual(["wells.well_id", "lease_wells.well_id", "change.id", "watersheds.huc"]);
  });
});

describe("resolving against the layers drawn now", () => {
  test("a drawn layer the answer names is a focus, with the places of the focused rows", () => {
    const on = resolveOnMap(sortAnswer(WELLS), ["surface", "roads", "wells"]);
    expect(on.kind).toBe("focus");
    expect(on.focus).toMatchObject({ layer: "wells", key: "well_id", ids: ["w1", "w2"], of: 2 });
    expect(on.focus!.features).toHaveLength(2);
    expect(on.temporary).toBeNull();
  });

  test("a layer that tells its features apart only from a closer zoom is a focus from there: farther out the answer's own places are drawn", () => {
    const pads = sortAnswer({ columns: ["id", "lon", "lat"], rows: PADS.map((p) => [p, "-103.5", "32.1"]) })!;
    expect(resolveOnMap(pads, ["change"]).kind).toBe("focus");
    expect(resolveOnMap(pads, ["change"], 9.4).kind).toBe("temporary");
    expect(resolveOnMap(pads, ["change"], 10).kind).toBe("focus");
    expect(resolveOnMap(sortAnswer(WELLS), ["wells"], 5).kind).toBe("focus");
  });

  test("the lease's wells take the focus where the basin's are not drawn", () => {
    expect(resolveOnMap(sortAnswer(WELLS), ["lease_wells"]).focus!.layer).toBe("lease_wells");
  });

  test("with the layer gone the same rows are the temporary layer; with no place either, the table only", () => {
    const s = sortAnswer(WELLS)!;
    const on = resolveOnMap(s, ["surface"]);
    expect(on.kind).toBe("temporary");
    expect(on.temporary).toBe(s.places);
    expect(resolveOnMap(sortAnswer(IDS_ONLY), ["surface"])).toEqual(TABLE_ONLY);
    expect(resolveOnMap(sortAnswer(IDS_ONLY), ["wells"]).kind).toBe("focus");
    expect(resolveOnMap(null, ["wells"])).toBe(TABLE_ONLY);
  });
});

describe("places outside the view", () => {
  const f = sortAnswer(WELLS)!.places!.features;
  test("are counted against the box the camera shows; with no box known, none", () => {
    expect(placesOutside(f, [-104, 31, -103, 33])).toBe(0);
    expect(placesOutside(f, [-103.45, 32.15, -103, 33])).toBe(1);
    expect(placesOutside(f, null)).toBe(0);
  });
  test("a fit is wanted when a place is outside the view or the view is not known, never for no places", () => {
    expect(fitWanted(f, [-104, 31, -103, 33])).toBe(false);
    expect(fitWanted(f, [-103.45, 32.15, -103, 33])).toBe(true);
    expect(fitWanted(f, null)).toBe(true);
    expect(fitWanted([], null)).toBe(false);
  });
});

describe("a circle the question asks for around a gauge", () => {
  const Q1 = "Draw a 2 km circle around the falling stream gauge with the lowest latest reading, and tell me how steep, how high and how disturbed the ground around it is.";
  const GAUGE = Object.keys(LOOKUPS.gauges)[0];
  const [glon, glat] = LOOKUPS.gauges[GAUGE];
  const metrics: GenieAnswer = { columns: ["gauge_id", "ts", "latest_value", "metric", "value", "unit"], rows: [[GAUGE, "2026-12-15", "0.23", "mean_slope_pct", "1.07", "pct"], [GAUGE, "2026-12-15", "0.23", "min_elevation_m", "744.05", "m"]] };

  test("the radius is read from the words: km or m, before or after circle, buffer, radius", () => {
    expect(circleKm(Q1)).toBe(2);
    expect(circleKm("a 500 m buffer around gauge X")).toBeCloseTo(0.5, 6);
    expect(circleKm("a circle of 1.5 km around it")).toBe(1.5);
    expect(circleKm("a 2-km circle")).toBe(2);
    expect(circleKm("which gauges are falling")).toBeNull();
    expect(circleKm("a 2 km pipeline corridor")).toBeNull();
    expect(circleKm(undefined)).toBeNull();
  });

  test("a gauge answer with no geometry column is drawn as the circle when the question asks for one, 2 km about the gauge", () => {
    const p = sortAnswer(metrics, Q1)!.places!;
    expect(p.role).toBe("gauge");
    expect(p.shapes).toEqual(["outline"]);
    expect(p.features).toHaveLength(2);
    const g = p.features[0].geometry;
    expect(g.type).toBe("Polygon");
    const [w, s, e, n] = p.bounds;
    expect((n - s) / 2 * 111.32).toBeCloseTo(2, 1);
    expect((w + e) / 2).toBeCloseTo(glon, 4);
    expect((s + n) / 2).toBeCloseTo(glat, 4);
  });

  test("with no such question the gauge stays a dot; an answer that brings its own circle is left as it is", () => {
    expect(sortAnswer(metrics)!.places!.shapes).toEqual(["point"]);
    expect(sortAnswer(metrics, "Which stream gauges are falling?")!.places!.shapes).toEqual(["point"]);
    const circle = "POLYGON((-103.52 31.98, -103.5 31.96, -103.48 31.98, -103.5 32, -103.52 31.98))";
    const own = sortAnswer({ columns: ["gauge_id", "circle_wkt"], rows: [[GAUGE, circle]] }, Q1)!.places!;
    expect(own.role).toBe("geometry");
    expect(own.bounds).toEqual([-103.52, 31.96, -103.48, 32]);
  });
});
