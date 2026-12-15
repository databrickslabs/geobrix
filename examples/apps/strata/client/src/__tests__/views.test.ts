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
/** The box and centre of one preset AOI's own polygon. */
function boxOf(coordinates: number[][][]) {
  const xs = coordinates[0].map((p) => p[0]);
  const ys = coordinates[0].map((p) => p[1]);
  const box = { w: Math.min(...xs), e: Math.max(...xs), s: Math.min(...ys), n: Math.max(...ys) };
  return { ...box, centre: [(box.w + box.e) / 2, (box.s + box.n) / 2] as [number, number] };
}
const BOXES = { hero: boxOf(hero.coordinates), escarpment: boxOf(escarpment.coordinates) } as const;
const pixelsOf = (box: (typeof BOXES)["hero"], zoom: number) => {
  const world = 512 * 2 ** zoom;
  return { w: ((box.e - box.w) / 360) * world, h: ((mercY(box.n) - mercY(box.s)) / (2 * Math.PI)) * world };
};
const fitOf = (box: (typeof BOXES)["hero"], width: number, height: number, pad: number) => {
  const at0 = pixelsOf(box, 0);
  return Math.min(Math.log2((width * (1 - 2 * pad)) / at0.w), Math.log2((height * (1 - 2 * pad)) / at0.h));
};

// Each raster beat is about the lease where its subject is: the ground is flat on Lease A (the hero), which holds every asset class
// and the operators, and the change detection; the steep ground (the slope, the terrain, the viewshed) is Lease B (the Pecos breaks).
const FRAMED_FROM_THE_LAKE = ["ras-tiles", "ras-terrain"];
const STEP_LEASE: Record<string, "hero" | "escarpment"> = { "reg-zoom": "hero", "ras-tiles": "escarpment", "ras-terrain": "escarpment", "ras-change": "hero", "ras-micro": "hero", "ras-bands": "hero", "ras-viewshed": "escarpment", "eng-tiles": "hero" };

describe("the views that show the AOI", () => {
  const AOI_STEPS = Object.keys(STEP_LEASE);
  const FLIGHT_STEPS = ["reg-zoom"];

  test.each(AOI_STEPS.filter((id) => !FRAMED_FROM_THE_LAKE.includes(id)))("%s is centred on the lease it is about", (id) => {
    const v = steps.get(id)!.view!;
    const box = BOXES[STEP_LEASE[id]];
    expect(v.center[0]).toBeCloseTo(box.centre[0], 3);
    expect(v.center[1]).toBeCloseTo(box.centre[1], 3);
  });

  // The two steps that show the slope country between the lake and Lease B frame more than the lease: the stats step with a box (the lake to its west, the lease whole), and the
  // 3D step with a camera that stands over the lake and looks east at it, so its centre (the point looked at) is on the lake side of the lease, not on it.
  test("the stats step frames a box that holds the whole lease and the lake to its west", () => {
    const { fit, center } = steps.get("ras-tiles")!.view!;
    const box = BOXES.escarpment;
    const [w, s, e, n] = fit!.bounds;
    expect(w).toBeLessThan(box.w - 0.05);
    expect(e).toBeGreaterThan(box.e + 0.02);
    expect(s).toBeLessThan(box.s);
    expect(n).toBeGreaterThan(box.n);
    expect(center[0]).toBeCloseTo((w + e) / 2, 3);
    // On a wide stage the box reaches the west shore of the lake's southern bulb (about 103.955 W) and is otherwise the same.
    const wide = steps.get("ras-tiles")!.view!.fit!.wide!;
    expect(wide.minWidth).toBeLessThanOrEqual(1920);
    expect(wide.minWidth).toBeGreaterThan(1280);
    expect(wide.bounds[0]).toBeLessThan(-103.955);
    expect(wide.bounds.slice(1)).toEqual([s, e, n]);
    expect(center[1]).toBeCloseTo((s + n) / 2, 3);
    // The estimate (the answer when the map cannot measure) keeps the step in the zoom where the new pads and the photo are asked for.
    expect(steps.get("ras-tiles")!.view!.zoom).toBeGreaterThanOrEqual(12);
  });

  test("the 3D step looks from the lake toward the lease: east-south-east, from a low camera, at a point just west of the lease", () => {
    const v = steps.get("ras-terrain")!.view!;
    const box = BOXES.escarpment;
    expect(v.bearing!).toBeGreaterThan(80);
    expect(v.bearing!).toBeLessThan(130);
    expect(v.pitch!).toBeGreaterThanOrEqual(60);
    expect(v.pitch!).toBeLessThanOrEqual(75);
    expect(v.center[0]).toBeGreaterThan(box.w - 0.04);
    expect(v.center[0]).toBeLessThan(box.centre[0]);
    expect(Math.abs(v.center[1] - box.centre[1])).toBeLessThan(0.03);
  });

  test("a step that names a lease in the script is a step the test maps to that lease, and the raster steps all name theirs", () => {
    for (const [id, step] of steps) if (step.lease) expect(STEP_LEASE[id], id).toBe(step.lease);
    for (const id of ["ras-tiles", "ras-terrain", "ras-viewshed"]) expect(steps.get(id)!.lease, id).toBe("escarpment");
    expect(steps.get("ras-change")!.lease).toBe("hero");
  });

  test("no raster step is about Lease A's slope: the slope, terrain and viewshed beats are on the steep lease", () => {
    for (const s of steps.values()) {
      // The change since the older flight, the local relief of the lidar and the bands are Lease A's: the flat lease, with the wells.
      if (!s.id.startsWith("ras-") || s.kind === "architecture" || ["ras-change", "ras-scale-change", "ras-micro", "ras-bands", "ras-methane"].includes(s.id)) continue;
      expect(s.lease, s.id).toBe("escarpment");
      if (FRAMED_FROM_THE_LAKE.includes(s.id)) continue;
      expect(JSON.stringify(s.view?.center), s.id).toBe(JSON.stringify([BOXES.escarpment.centre[0], BOXES.escarpment.centre[1]].map((n) => Math.round(n * 1e4) / 1e4)));
    }
  });

  test.each(FLIGHT_STEPS)("%s frames the whole lease with about 15% padding on a 1600 x 750 stage", (id) => {
    const { zoom } = steps.get(id)!.view!;
    const box = BOXES[STEP_LEASE[id]];
    expect(Math.abs(zoom - fitOf(box, 1600, 750, 0.15))).toBeLessThan(0.1);
    const px = pixelsOf(box, zoom);
    expect((750 - px.h) / 2 / 750).toBeGreaterThan(0.14);
    expect((1600 - px.w) / 2 / 1600).toBeGreaterThan(0.14);
  });

  test.each(FLIGHT_STEPS)("%s still shows the whole lease on a smaller 1280 x 600 stage", (id) => {
    const px = pixelsOf(BOXES[STEP_LEASE[id]], steps.get(id)!.view!.zoom);
    expect(px.h).toBeLessThan(600);
    expect(px.w).toBeLessThan(1280);
  });

  test("the AOI is centred in the middle of its own bbox", () => {
    // The centre is the middle of the config polygon's box, to a millionth of a degree: the view in the code is that, not a number.
    expect(AOIS.hero.view.center[0]).toBeCloseTo(CENTROID[0], 6);
    expect(AOIS.hero.view.center[1]).toBeCloseTo(CENTROID[1], 6);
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
      const own = Math.min(Math.log2((1600 * 0.7) / (((box.e - box.w) / 360) * 512)), Math.log2((750 * 0.7) / (((mercY(box.n) - mercY(box.s)) / (2 * Math.PI)) * 512)));
      expect(Math.abs(v.zoom - own)).toBeLessThan(0.01);
      expect((750 - h) / 2 / 750).toBeGreaterThan(0.14);
      expect((1600 - w) / 2 / 1600).toBeGreaterThan(0.14);
    }
  });

  test("the stats step frames Lease B (with the lake to its west) on entering, and the default lease there is B", () => {
    const [w, s, e, n] = steps.get("ras-tiles")!.view!.fit!.bounds;
    expect([w < E.w, s < E.s, e > E.e, n > E.n]).toEqual([true, true, true, true]);
    expect(steps.get("ras-tiles")!.lease).toBe("escarpment");
    expect(steps.get("ras-tiles")!.aoi_switch).toBe(true);
  });

  test("the escarpment lease is a different place from the hero, 10 km south of it", () => {
    expect(AOIS.escarpment.view.center[1]).toBeLessThan(AOIS.hero.view.center[1] - 0.05);
    expect(AOIS.escarpment.label).toBe("Lease B: Pecos breaks");
    expect(AOIS.hero.label).toBe("Lease A: basin floor");
  });
});
