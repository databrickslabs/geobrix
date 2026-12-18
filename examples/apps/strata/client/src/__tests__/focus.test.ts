// The focus of a Genie Agent answer on a layer the map draws: the rest of the layer dimmed, the named features at full strength, the highlight round them.
import { describe, expect, test } from "vitest";
import { sortAnswer, resolveOnMap } from "../agent/answerOnMap";
import { LOOKUPS } from "../map/answerPlaces";
import { FOCUS_DIM, FOCUS_PREFIX, FOCUS_SOURCE, focusPlan, idFilter, placesInCut, scaleOpacity } from "../map/focus";
import { SELECT_COLORS } from "../map/layers";

const wellsFocus = resolveOnMap(sortAnswer({ columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-103.4", "32.2"]] }), ["wells"]).focus!;

describe("the opacity of the rest of a focused layer", () => {
  test("a number, the stops of a zoom ramp or a step, and any other expression are scaled by the factor", () => {
    expect(scaleOpacity(0.95, 0.3)).toBeCloseTo(0.285, 6);
    expect(scaleOpacity(["interpolate", ["linear"], ["zoom"], 10, 0, 10.5, 0.95], 0.5)).toEqual(["interpolate", ["linear"], ["zoom"], 10, 0, 10.5, 0.475]);
    expect(scaleOpacity(["step", ["zoom"], 0.2, 12, 0.8], 0.5)).toEqual(["step", ["zoom"], 0.1, 12, 0.4]);
    expect(scaleOpacity(["case", ["get", "hero"], 0.2, 0.16], 0.5)).toEqual(["*", ["case", ["get", "hero"], 0.2, 0.16], 0.5]);
  });
  test("the ids are matched as text, whatever type the tiles carry them as", () => {
    expect(idFilter("huc", ["1306"])).toEqual(["in", ["to-string", ["get", "huc"]], ["literal", ["1306"]]]);
  });
});

describe("the plan of a focus", () => {
  test("on the basin's wells: the dots dimmed (not the hexagons), a full-strength copy of the named ones, and rings drawn from the answer's places", () => {
    const p = focusPlan(wellsFocus, "dark")!;
    expect(p.dim.map((d) => [d.id, d.prop])).toEqual([["strata-wells", "circle-opacity"], ["strata-wells", "circle-stroke-opacity"]]);
    const copy = p.add.find((l) => l.id === `${FOCUS_PREFIX}copy-strata-wells`)!;
    expect(copy.filter).toEqual(idFilter("well_id", ["w1", "w2"]));
    expect(copy.before).toBeUndefined();
    const marks = p.add.filter((l) => String(l.id).startsWith(`${FOCUS_PREFIX}mark-`));
    expect(marks.length).toBeGreaterThan(0);
    expect(marks.every((l) => l.source === FOCUS_SOURCE)).toBe(true);
    expect(p.data!.features).toHaveLength(2);
    expect(FOCUS_DIM).toBe(0.3);
  });

  test("on new pads: fill and line dimmed, and the highlight reads the pads' own tiles by id", () => {
    const pads = Object.keys(LOOKUPS.pads).slice(0, 2);
    const focus = { layer: "change", key: "id", ids: pads, of: 2, features: [] };
    const p = focusPlan(focus, "light")!;
    expect(p.dim.map((d) => d.id)).toEqual(["strata-change-fill", "strata-change-line"]);
    expect(p.data).toBeNull();
    const fill = p.add.find((l) => l.id === `${FOCUS_PREFIX}mark-fill`)!;
    expect(fill).toMatchObject({ source: "change", "source-layer": "change", filter: idFilter("id", pads) });
  });

  test("the lease's wells keep the filter the map has set on them (cut to the lease), and the focus is added to it", () => {
    const focus = { ...wellsFocus, layer: "lease_wells" };
    const within = ["within", { type: "MultiPolygon", coordinates: [] }];
    const p = focusPlan(focus, "dark", (id) => (id === "strata-lease_wells" ? within : undefined))!;
    expect(p.add.find((l) => l.id === `${FOCUS_PREFIX}copy-strata-lease_wells`)!.filter).toEqual(["all", within, idFilter("well_id", focus.ids)]);
  });

  test("on the lease's wells the rings are drawn only where the lease is: a well of the basin outside it gets none", () => {
    const sq = [[-103.6, 32.0], [-103.2, 32.0], [-103.2, 32.3], [-103.6, 32.3], [-103.6, 32.0]];
    const cut = ["all", ["==", ["geometry-type"], "Point"], ["within", { type: "MultiPolygon", coordinates: [[sq]] }]];
    const focus = resolveOnMap(sortAnswer({ columns: ["well_id", "lon", "lat"], rows: [["w1", "-103.5", "32.1"], ["w2", "-102.0", "32.1"]] }), ["lease_wells"]).focus!;
    const p = focusPlan(focus, "dark", (id) => (id === "strata-lease_wells" ? cut : undefined))!;
    expect(p.data!.features.map((f) => f.properties.row)).toEqual([0]);
    // no cut, no change; a cut that holds none leaves no ring (not the tile highlight, which has no cut)
    expect(focusPlan(focus, "dark")!.data!.features).toHaveLength(2);
    const none = focusPlan({ ...focus, features: focus.features.slice(1) }, "dark", () => cut)!;
    expect(none.data!.features).toEqual([]);
    expect(placesInCut(focus.features, ["within", { type: "Polygon", coordinates: [sq] }])).toHaveLength(1);
  });

  test("each theme marks in its own selection ink, so a theme switch redraws the focus in the new one", () => {
    const ring = (theme: "dark" | "light") => focusPlan(wellsFocus, theme)!.add.find((l) => l.id === `${FOCUS_PREFIX}mark-ring`)! as { paint: Record<string, unknown> };
    expect(ring("dark").paint["circle-stroke-color"]).toBe(SELECT_COLORS.dark.line);
    expect(ring("light").paint["circle-stroke-color"]).toBe(SELECT_COLORS.light.line);
  });

  test("a layer with no tiles of its own has no plan", () => {
    expect(focusPlan({ ...wellsFocus, layer: "leases" }, "dark")).toBeNull();
    expect(focusPlan({ ...wellsFocus, layer: "nope" }, "dark")).toBeNull();
  });
});
