// No gap between the zoom ranges a layer is drawn at and the zooms its tiles are asked for: a tile that is loaded is never hidden by a gate, and the pieces of a
// layer that is cut by zoom (the 200 m and 50 m bands, the 50 m and 10 m lines) meet, so there is no zoom at which neither is drawn.
import path from "node:path";
import { describe, expect, test } from "vitest";
import { PmtilesVolume } from "../../../server/tiles/pmtilesVolume";
import { LAYER_DEFS, WELL_DOT_ZOOM, WELL_HEX_END, styleLayers, type MapTheme } from "../map/layers";

const volume = PmtilesVolume.fromDir(path.resolve(__dirname, "../../../fixtures"));
type Style = { id: string; type: string; source?: string; "source-layer"?: string; minzoom?: number; maxzoom?: number };
const stylesOf = (id: string, theme: MapTheme = "dark") => styleLayers(LAYER_DEFS[id], theme) as unknown as Style[];
const RASTER = new Set(["raster", "hillshade"]);

describe("the zoom gates of the style never hide a loaded tile", () => {
  test.each(Object.values(LAYER_DEFS).filter((d) => d.tileset))("%s: a gate starts at or before the zoom its first tile level is asked for", async (def) => {
    const info = await volume.info(def.tileset as string).catch(() => null);
    if (!info) return; // no sample of this archive: its gate is checked where it has one
    for (const l of stylesOf(def.id)) {
      if (l.minzoom === undefined || !RASTER.has(l.type)) continue; // a vector gate is a choice of the layer (the roads from z9, the 10 m contours from z12), met by the piece test below
      // A 256 px raster source draws level z from the map zoom z - 0.5 (MapLibre rounds the zoom of a raster source).
      const first = info.minzoom - 0.5;
      expect(l.minzoom, `${l.id} is gated from z${l.minzoom}, but its tiles are asked for from z${first}`).toBeLessThanOrEqual(first);
    }
  });

  test("the pieces of a layer cut by zoom meet: one's maxzoom is the next one's minzoom, the first starts at the bottom and the last has no top", () => {
    // The pieces of one layer def (its 200 m and 50 m bands, its 50 m and 10 m lines), by kind of drawing.
    const groups = new Map<string, Style[]>();
    for (const def of Object.values(LAYER_DEFS)) {
      if (!def.tileset) continue;
      for (const l of stylesOf(def.id)) groups.set(`${def.id}|${l.type}`, [...(groups.get(`${def.id}|${l.type}`) ?? []), l]);
    }
    let cut = 0;
    for (const [k, ls] of groups) {
      if (!ls.some((l) => l.maxzoom !== undefined) || ls.length < 2) continue;
      cut++;
      const sorted = [...ls].sort((a, b) => (a.minzoom ?? 0) - (b.minzoom ?? 0));
      expect(sorted[0].minzoom ?? 0, `${k}: the first piece starts above zoom 0`).toBe(0);
      // The hexagons of the wells are the one piece that ends: where the dots (a layer of their own, drawn from WELL_DOT_ZOOM) are all in before the hexagons are gone (a cross-fade).
      const wellHexes = /^wells(_dim)?\|fill$/.test(k);
      expect(sorted[sorted.length - 1].maxzoom, `${k}: the last piece has a top`).toBe(wellHexes ? WELL_HEX_END : undefined);
      if (wellHexes) expect(WELL_HEX_END - WELL_DOT_ZOOM).toBeLessThanOrEqual(0.5);
      for (let i = 1; i < sorted.length; i++) expect(sorted[i].minzoom ?? 0, `${k}: ${sorted[i - 1].id} ends at z${sorted[i - 1].maxzoom}, ${sorted[i].id} starts at z${sorted[i].minzoom}`).toBeLessThanOrEqual(sorted[i - 1].maxzoom ?? Infinity);
    }
    expect(cut, "the contour and isoband pieces are found").toBeGreaterThanOrEqual(2);
  });

  test("the local relief is gated at half a zoom before its first level, and that is the constant the layer uses", () => {
    for (const id of ["lrm", "lrm_naip"]) expect(stylesOf(id)[0].minzoom).toBe(13.5);
  });
});
