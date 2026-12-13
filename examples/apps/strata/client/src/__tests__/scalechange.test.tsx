// @vitest-environment jsdom
// The change over Loving and Ward: the headline from the one row of the summary, the outlines and the dots of the overview, and the rows of the tooltip.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { StrataCtx } from "../context";
import { tileCard } from "../map/featureCards";
import { LAYER_DEFS, resolveLayers, styleLayers } from "../map/layers";
import { EMPTY_FRAME } from "../map/liveGauges";
import { toChanges, toDots, toRings } from "../map/loader";
import { changeHeadline, changeTook, polygonsLine, ScaleChangeCard } from "../panels/ScaleChangeCard";
import type { QueryClient, Row } from "../queries/client";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
const here = dirname(fileURLToPath(import.meta.url));
const fx = (name: string): Row[] => JSON.parse(readFileSync(resolve(here, "../../../fixtures/queries", `${name}.json`), "utf8"));
const row = fx("scale_change_summary")[0];

describe("the headline", () => {
  test("is the one row of the summary: acres, new pads, pads with no well, the imagery it read and the two flights", () => {
    const acres = Math.round(Number(row.disturbed_acres_new)).toLocaleString("en-US");
    const pads = Number(row.new_pads).toLocaleString("en-US");
    const nowell = Number(row.pads_without_well_100m).toLocaleString("en-US");
    expect(changeHeadline(row)).toMatch(new RegExp(`^${acres} acres newly disturbed since ${row.since_year} · ${pads} new pads · ${nowell} with no well record within 100 m · from [\\d.]+ GB of NAIP \\(${row.since_year} \\+ ${row.to_year}\\)$`));
    expect(changeHeadline(row)).toContain(`from ${(Number(row.input_bytes) / 1e9).toFixed(1)} GB`);
  });

  test("says what the run took, from the table's minutes, and nothing it was not told", () => {
    expect(changeTook(row)).toMatch(/^computed in \d+ min of wall-clock time, \d+ h \d+ min of compute$/);
    expect(changeTook({ ...row, wall_minutes: null })).toBeNull();
    expect(changeHeadline(undefined)).toBeNull();
    expect(changeHeadline({ ...row, input_bytes: null })).toBeNull();
  });
});

describe("the card and the dots count the same table", () => {
  const counts = fx("scale_change_counts")[0];
  const dots = fx("scale_change_centroids");

  test("the dots are every polygon of the table, the summary counts those in the two counties, and the rest lie just outside them", () => {
    expect(dots.length).toBe(Number(counts.total));
    expect(Number(counts.in_counties)).toBe(Number(row.polygons));
    expect(Number(counts.in_counties) + Number(counts.outside)).toBe(Number(counts.total));
    // The summary's pads are counted by their centre in the counties, as the table's are.
    expect(Number(counts.pads_in_counties)).toBe(Number(row.new_pads));
    expect(Number(counts.pads_total)).toBeGreaterThanOrEqual(Number(counts.pads_in_counties));
  });

  test("the line names exactly what each number counts, with both numbers read from the table", () => {
    const line = polygonsLine(counts)!;
    expect(line).toBe(`${Number(counts.in_counties).toLocaleString("en-US")} polygons in the two counties, and ${Number(counts.outside).toLocaleString("en-US")} just outside them (${Number(counts.total).toLocaleString("en-US")} drawn)`);
    expect(line).toContain(`${Number(row.polygons).toLocaleString("en-US")} polygons in the two counties`);
    expect(polygonsLine({ total: 10, in_counties: 10, outside: 0 })).toBe("10 polygons in the two counties");
    expect(polygonsLine({ total: 10 })).toBeNull();
    expect(polygonsLine(undefined)).toBeNull();
  });
});

describe("the overview", () => {
  test("the outlines are the rings of the counties, and a dot is a place and an acre count", () => {
    const rings = toRings(fx("scale_aoi_s_outline"));
    expect(rings.length).toBeGreaterThanOrEqual(2);
    for (const r of rings) {
      expect(r.length).toBeGreaterThan(3);
      expect(r[0]).toEqual(r[r.length - 1]);
    }
    expect(toRings([{ geojson: "not json" }, { geojson: JSON.stringify({ type: "Point", coordinates: [0, 0] }) }])).toEqual([]);
    const dots = toDots(fx("scale_change_centroids"));
    expect(dots).toHaveLength(fx("scale_change_centroids").length);
    expect(dots.every((d) => d.lon < -102 && d.lon > -105 && d.lat > 31 && d.lat < 33)).toBe(true);
    expect(toDots([{ lon: "x", lat: 1 }, { lon: -103, lat: 31.5 }])).toEqual([{ lon: -103, lat: 31.5, acres: 0 }]);
  });
});

describe("the layers", () => {
  test("the change of the counties draws like the lease's, from its own tiles and over its own source", () => {
    expect(LAYER_DEFS.change_aoi_s).toMatchObject({ tileset: "change_aoi_s", kind: "vector", sourceLayer: "change" });
    const ids = styleLayers(LAYER_DEFS.change_aoi_s).map((l) => l.id);
    expect(ids).toEqual(["strata-changeaois-fill", "strata-changeaois-line"]);
    expect(ids.some((i) => styleLayers(LAYER_DEFS.change).map((l) => l.id).includes(i))).toBe(false);
  });

  test("the slope and the terrain of the counties are layers like the others, and the data layer has no tiles", () => {
    expect(LAYER_DEFS.slope_aoi_s).toMatchObject({ tileset: "slope_aoi_s", kind: "raster" });
    expect(LAYER_DEFS.relief_aoi_s).toMatchObject({ tileset: "terrain_aoi_s", kind: "relief" });
    expect(LAYER_DEFS.scale_change.tileset).toBeUndefined();
    expect(resolveLayers(["change_aoi_s", "scale_change", "relief_aoi_s"]).map((d) => d.id)).toEqual(["relief_aoi_s", "scale_change", "change_aoi_s"]);
  });
});

describe("the tooltip of a polygon of the counties", () => {
  test("says the acres of the tile, and the flights and the nearest well of the table row of the same id", () => {
    const rows = toChanges(fx("scale_change_polygons_meta"));
    const byId = new Map(rows.map((r) => [r.id, r]));
    const r = rows.find((x) => x.nearest_well_m !== null && x.nearest_well_m > 1)!;
    const card = tileCard("change", { id: r.id, acres: 3.2, is_pad: true, has_well_100m: false }, (id) => byId.get(id))!;
    expect(card.rows).toEqual([{ l: "Acres", v: "3.2" }, { l: "Between", v: "2012 to 2024" }, { l: "Nearest well", v: `${Math.round(r.nearest_well_m!).toLocaleString("en-US")} m` }]);
  });
});

describe("the card", () => {
  let root: Root;
  let container: HTMLElement;
  beforeEach(() => {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });
  afterEach(() => {
    act(() => root.unmount());
    container.remove();
  });
  test("shows the headline and what the run took", async () => {
    const queries: QueryClient = { run: async (k) => ({ rows: fx(k), source: "recorded" }) };
    act(() => root.render(<StrataCtx.Provider value={{ queries, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } }}><ScaleChangeCard /></StrataCtx.Provider>));
    await act(async () => void (await new Promise((r) => setTimeout(r, 0))));
    await act(async () => void (await new Promise((r) => setTimeout(r, 0))));
    expect(container.querySelector("[data-headline]")?.textContent).toBe(changeHeadline(row));
    expect(container.querySelector("[data-took]")?.textContent).toBe(changeTook(row));
    expect(container.querySelector("[data-polygons]")?.textContent).toBe(polygonsLine(fx("scale_change_counts")[0]));
  });
});
