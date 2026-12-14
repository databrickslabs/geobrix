// Contours and elevation bands: the tile layers the map draws and what a tooltip says of a line and of a band.
import { describe, expect, test } from "vitest";
import { DASH, DEF_OF_SOURCE_LAYER, tileCard } from "../map/featureCards";
import { LAYER_DEFS, LAYER_LABELS, resolveLayers, styleLayers } from "../map/layers";

describe("the layers", () => {
  test("the bands are under the lines, both read the one contours tileset, and the fine pieces start at zoom 12 (the lines go over the basin's, the bands replace them)", () => {
    expect(LAYER_DEFS.isobands.tileset).toBe("contours");
    expect(LAYER_DEFS.contours.tileset).toBe("contours");
    expect(LAYER_DEFS.isobands.order).toBeLessThan(LAYER_DEFS.contours.order);
    expect(resolveLayers(["contours", "isobands"]).map((d) => d.id)).toEqual(["isobands", "contours"]);
    const lines = styleLayers(LAYER_DEFS.contours) as { id: string; "source-layer": string; minzoom?: number; maxzoom?: number }[];
    expect(lines.map((l) => [l["source-layer"], l.minzoom, l.maxzoom])).toEqual([["contour_50m", undefined, undefined], ["contour_10m", 12, undefined]]);
    const bands = styleLayers(LAYER_DEFS.isobands) as { "source-layer": string; minzoom?: number; maxzoom?: number }[];
    expect(bands.map((l) => [l["source-layer"], l.minzoom, l.maxzoom])).toEqual([["isoband_200m", undefined, 12], ["isoband_50m", 12, undefined]]);
    expect(LAYER_LABELS.contours).toBe("Contours");
    expect(LAYER_LABELS.isobands).toBe("Elevation bands");
  });

  test("every tile layer of the tileset has a def its tooltip belongs to", () => {
    expect(DEF_OF_SOURCE_LAYER).toMatchObject({ contour_50m: "contours", contour_10m: "contours", isoband_200m: "isobands", isoband_50m: "isobands" });
  });
});

describe("the tooltips", () => {
  test("a contour line says its height, its step and whether it is a heavy line", () => {
    expect(tileCard("contour_10m", { elev: 1500, interval: 10, major: 1 })).toEqual({ layer: "contours", title: "1,500 m", rows: [{ l: "Step", v: "10 m" }, { l: "Heavy line", v: "yes" }] });
    expect(tileCard("contour_50m", { elev: 1450, interval: 50, major: 0 })!.rows[1].v).toBe("no");
  });

  test("a band says the two heights it lies between and how tall it is", () => {
    expect(tileCard("isoband_50m", { lower: 1700, upper: 1750, band: 18 })).toEqual({ layer: "isobands", title: "1,700 to 1,750 m", rows: [{ l: "Band", v: "18" }, { l: "Height", v: "50 m" }] });
  });

  test("a field the tile does not hold is a dash, never null", () => {
    expect(tileCard("contour_10m", {})!.title).toBe("Contour");
    expect(tileCard("contour_10m", {})!.rows[0].v).toBe(DASH);
    expect(tileCard("isoband_200m", {})!.rows[1].v).toBe(DASH);
  });
});
