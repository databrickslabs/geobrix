import { readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import escarpment from "../../../config/escarpment_aoi.json";
import hero from "../../../config/hero_aoi.json";
import { AOIS } from "../aoi";
import { PALETTE } from "../map/layers";
import type { ActsFile, Step } from "../shell/types";

const acts = (parse(readFileSync(path.resolve(__dirname, "../../../content/acts.yaml"), "utf8")) as ActsFile).acts;
const steps = new Map<string, Step>(acts.flatMap((a) => a.steps.map((s) => [s.id, s] as const)));

const ring = hero.coordinates[0] as [number, number][];
const lons = ring.map((p) => p[0]);
const lats = ring.map((p) => p[1]);
const BBOX = { w: Math.min(...lons), e: Math.max(...lons), s: Math.min(...lats), n: Math.max(...lats) };
const CENTROID: [number, number] = [(BBOX.w + BBOX.e) / 2, (BBOX.s + BBOX.n) / 2];

const mercY = (lat: number) => Math.log(Math.tan(Math.PI / 4 + (lat * Math.PI) / 360));
/** The AOI size in CSS pixels at a zoom, in Web Mercator. MapLibre zoom counts 512 px tiles. */
function aoiPixels(zoom: number): { w: number; h: number } {
  const world = 512 * 2 ** zoom;
  return { w: ((BBOX.e - BBOX.w) / 360) * world, h: ((mercY(BBOX.n) - mercY(BBOX.s)) / (2 * Math.PI)) * world };
}
/** The zoom at which the AOI fills (1 - 2 * pad) of the smaller dimension of a stage. */
function fitZoom(width: number, height: number, pad: number): number {
  const at0 = aoiPixels(0);
  return Math.min(Math.log2((width * (1 - 2 * pad)) / at0.w), Math.log2((height * (1 - 2 * pad)) / at0.h));
}

describe("the views that show the AOI", () => {
  const AOI_STEPS = ["reg-zoom", "ras-tiles", "ras-stats", "eng-tiles"];

  test.each(AOI_STEPS)("%s is centred on the hero AOI", (id) => {
    const v = steps.get(id)!.view!;
    expect(v.center[0]).toBeCloseTo(CENTROID[0], 5);
    expect(v.center[1]).toBeCloseTo(CENTROID[1], 5);
  });

  test.each(["reg-zoom", "ras-tiles", "ras-stats"])("%s frames the whole AOI with about 15% padding on a 1600 x 750 stage", (id) => {
    const { zoom } = steps.get(id)!.view!;
    expect(Math.abs(zoom - fitZoom(1600, 750, 0.15))).toBeLessThan(0.1);
    const px = aoiPixels(zoom);
    expect((750 - px.h) / 2 / 750).toBeGreaterThan(0.14);
    expect((1600 - px.w) / 2 / 1600).toBeGreaterThan(0.14);
  });

  test.each(["reg-zoom", "ras-tiles", "ras-stats"])("%s still shows the whole AOI on a smaller 1280 x 600 stage", (id) => {
    const px = aoiPixels(steps.get(id)!.view!.zoom);
    expect(px.h).toBeLessThan(600);
    expect(px.w).toBeLessThan(1280);
  });

  test("the AOI is centred in the middle of its own bbox", () => {
    expect(CENTROID[0]).toBeCloseTo(-103.645, 6);
    expect(CENTROID[1]).toBeCloseTo(31.9825, 6);
  });
});

const lum = (hex: string): number => {
  const c = [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255).map((v) => (v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4));
  return 0.2126 * c[0] + 0.7152 * c[1] + 0.0722 * c[2];
};
const contrast = (a: string, b: string): number => {
  const [hi, lo] = [lum(a), lum(b)].sort((x, y) => y - x);
  return (hi + 0.05) / (lo + 0.05);
};

describe("the map strokes keep 3:1 against the stage", () => {
  // The stage is --bg, with a tinted centre (the lightest and darkest of the gradient).
  const STAGE = { dark: ["#0f1e24", "#1d3a3d"], light: ["#f9f7f4", "#deeae6"] } as const;
  const strokes = ["mint", "gold", "lilac", "blue", "lava", "road"] as const;

  for (const theme of ["dark", "light"] as const) {
    test.each(strokes)(`${theme}: %s`, (name) => {
      for (const bg of STAGE[theme]) expect(contrast(PALETTE[theme][name], bg), `${name} on ${bg}`).toBeGreaterThanOrEqual(3);
    });
  }

  test("the strokes are wider on the light stage", () => {
    expect(PALETTE.light.lineBoost).toBeGreaterThan(PALETTE.dark.lineBoost);
  });
});

describe("the escarpment lease", () => {
  const eRing = escarpment.coordinates[0] as [number, number][];
  const eLons = eRing.map((p) => p[0]);
  const eLats = eRing.map((p) => p[1]);
  const E = { w: Math.min(...eLons), e: Math.max(...eLons), s: Math.min(...eLats), n: Math.max(...eLats) };

  test("each preset's view is centred on its own AOI and frames it with about 15% padding on a 1600 x 750 stage", () => {
    for (const [name, box] of [["hero", BBOX], ["escarpment", E]] as const) {
      const v = AOIS[name].view;
      expect(v.center[0]).toBeCloseTo((box.w + box.e) / 2, 5);
      expect(v.center[1]).toBeCloseTo((box.s + box.n) / 2, 5);
      const world = 512 * 2 ** v.zoom;
      const w = ((box.e - box.w) / 360) * world;
      const h = ((mercY(box.n) - mercY(box.s)) / (2 * Math.PI)) * world;
      expect(Math.abs(v.zoom - fitZoom(1600, 750, 0.15))).toBeLessThan(0.1);
      expect((750 - h) / 2 / 750).toBeGreaterThan(0.14);
      expect((1600 - w) / 2 / 1600).toBeGreaterThan(0.14);
    }
  });

  test("the steps with the switch keep the hero's own view in the script, so the default is the hero", () => {
    for (const id of ["ras-stats"]) {
      expect(steps.get(id)!.view!.center).toEqual(AOIS.hero.view.center);
      expect(steps.get(id)!.view!.zoom).toBe(AOIS.hero.view.zoom);
    }
  });

  test("the escarpment lease is a different place from the hero, in the basin", () => {
    expect(AOIS.escarpment.view.center[0]).toBeLessThan(AOIS.hero.view.center[0] - 0.5);
    expect(AOIS.escarpment.label).toBe("Lease B: escarpment");
    expect(AOIS.hero.label).toBe("Lease A: basin floor");
  });
});
