import { describe, expect, test, vi } from "vitest";
import { AOIS, DrawnAoiStore, chooseLease, aoiChoice, drawnAoi, stepView, viewForCorners, wellsAoiWkt, currentDrawn } from "../aoi";
import type { Corner } from "../draw/machine";
import { MAX_DRAWN_KM2, checkCorners, cornersAreaKm2, cornersToWkt, crossesItself } from "../../../server/aoiGeometry";

const SQUARE: Corner[] = [[-103.7, 31.9], [-103.66, 31.9], [-103.66, 31.94], [-103.7, 31.94]];

const ringOf = (wkt: string): Corner[] => {
  const pts = [...wkt.matchAll(/(-?\d+(?:\.\d+)?) (-?\d+(?:\.\d+)?)/g)].map((m) => [Number(m[1]), Number(m[2])] as Corner);
  return pts.slice(0, -1);
};

describe("the checks on a drawn outline", () => {
  test("a preset lease is about 15 km2, so the cap of 100 leaves room", () => {
    for (const a of Object.values(AOIS)) {
      const km2 = cornersAreaKm2(ringOf(a.wkt));
      expect(km2).toBeGreaterThan(13);
      expect(km2).toBeLessThan(17);
    }
    expect(MAX_DRAWN_KM2).toBe(100);
  });

  test("the area of a degree square at the equator is 111.2 km on a side", () => {
    expect(cornersAreaKm2([[0, 0], [0.1, 0], [0.1, 0.1], [0, 0.1]])).toBeCloseTo(123.6, 0);
  });

  test("a good outline passes, and the same outline wound the other way too", () => {
    expect(checkCorners(SQUARE)).toMatchObject({ ok: true });
    expect(checkCorners([...SQUARE].reverse())).toMatchObject({ ok: true });
  });

  test("an L-shape and a long thin shape are fine", () => {
    expect(checkCorners([[0, 0], [0.04, 0], [0.04, 0.01], [0.01, 0.01], [0.01, 0.04], [0, 0.04]])).toMatchObject({ ok: true });
    expect(checkCorners([[0, 0], [0.09, 0], [0.09, 0.005], [0, 0.005]])).toMatchObject({ ok: true });
  });

  test.each([
    ["two corners", [[0, 0], [1, 1]] as Corner[], /at least three corners/],
    ["a bow tie", [[0, 0], [1, 1], [1, 0], [0, 1]] as Corner[], /crosses itself/],
    ["three in a line", [[0, 0], [0.01, 0.01], [0.02, 0.02]] as Corner[], /crosses itself/],
    ["a corner touching a side", [[0, 0], [0.04, 0], [0.04, 0.04], [0.02, 0], [0, 0.04]] as Corner[], /crosses itself/],
    ["a sliver", [[0, 0], [0.0001, 0], [0.0001, 0.0001]] as Corner[], /too small/],
    ["a corner off the map", [[0, 0], [200, 0], [200, 1]] as Corner[], /outside the map/],
  ])("%s is refused in plain words", (_what, corners, message) => {
    const r = checkCorners(corners);
    expect(r.ok).toBe(false);
    expect(r.ok ? "" : r.error).toMatch(message);
  });

  test("over the cap is refused with the size and the limit; just under is fine", () => {
    // 0.3 degrees at 32 N is about 28 km by 33 km.
    const r = checkCorners([[-104, 31], [-103.7, 31], [-103.7, 31.3], [-104, 31.3]]);
    expect(r).toEqual({ ok: false, error: expect.stringMatching(/^That area is 9\d\d km², over the 100 km² limit for a lease\. Draw a smaller one\.$/) });
    // 0.1 by 0.09 degrees at 32 N is about 94 km2.
    expect(checkCorners([[-104, 31], [-103.9, 31], [-103.9, 31.09], [-104, 31.09]])).toMatchObject({ ok: true });
  });

  test("more than 200 corners is refused", () => {
    const many: Corner[] = Array.from({ length: 201 }, (_v, i) => [Math.cos((i / 201) * 2 * Math.PI) * 0.02, Math.sin((i / 201) * 2 * Math.PI) * 0.02] as Corner);
    expect(checkCorners(many)).toMatchObject({ ok: false, error: expect.stringMatching(/more than 200 corners/) });
    expect(checkCorners(many.slice(0, 200))).toMatchObject({ ok: true });
  });

  test("the WKT is closed, rounded to six decimals, and read back to the same corners", () => {
    const wkt = cornersToWkt([[-103.7000004, 31.9], [-103.66, 31.9], [-103.66, 31.94]]);
    expect(wkt).toBe("POLYGON((-103.7 31.9, -103.66 31.9, -103.66 31.94, -103.7 31.9))");
    expect(crossesItself(ringOf(wkt))).toBe(false);
  });
});

describe("the drawn area is the current AOI", () => {
  const outline = { corners: SQUARE, wkt: cornersToWkt(SQUARE), areaKm2: 17.3 };

  test("a drawing becomes current and is kept when a lease is picked; clearing drops it", () => {
    const s = new DrawnAoiStore();
    const heard = vi.fn();
    s.subscribe(heard);
    s.set(outline);
    expect(s.get()).toMatchObject({ active: true, drawn: { wkt: outline.wkt, areaKm2: 17.3 } });
    s.leave();
    expect(s.get()).toMatchObject({ active: false, drawn: { wkt: outline.wkt } });
    s.use();
    expect(s.get().active).toBe(true);
    s.clear();
    expect(s.get()).toEqual({ drawn: null, active: false });
    s.use();
    expect(s.get().active).toBe(false);
    expect(heard).toHaveBeenCalledTimes(4);
  });

  test("a lease button makes the lease current and keeps the drawing", () => {
    drawnAoi.set(outline);
    chooseLease("escarpment");
    expect(aoiChoice.get()).toBe("escarpment");
    expect(currentDrawn(drawnAoi.get())).toBeNull();
    expect(drawnAoi.get().drawn).not.toBeNull();
    drawnAoi.clear();
    aoiChoice.reset();
  });

  test("the camera frames the drawing: its centre, and a zoom that leaves it padding on a 750 px stage", () => {
    const v = viewForCorners(SQUARE);
    expect(v.center).toEqual([-103.68, 31.92]);
    expect(v.zoom).toBeGreaterThanOrEqual(11);
    expect(v.zoom).toBeLessThanOrEqual(13);
    // A lease-sized box is framed at the zoom of the presets.
    const lease = viewForCorners(ringOf(AOIS.hero.wkt));
    expect(lease.zoom).toBeCloseTo(AOIS.hero.view.zoom, 0);
  });

  test("a step with the switch is centred on the drawing; one without keeps its own view and the hero wells", () => {
    const d = (drawnAoi.set(outline), drawnAoi.get().drawn!);
    const flight = { id: "ras-stats", aoi_switch: true, view: { center: AOIS.hero.view.center, zoom: AOIS.hero.view.zoom } };
    const wide = { id: "eng-tiles", aoi_switch: true, view: { center: AOIS.hero.view.center, zoom: 12 } };
    const plain = { id: "p", view: { center: [-103.6, 31.9] as [number, number], zoom: 7 } };
    expect(stepView(flight, "hero", d)).toBe(d.view);
    expect(stepView(wide, "hero", d)).toEqual({ center: d.view.center, zoom: 12 });
    expect(stepView(wide, "hero", d)).toBe(stepView(wide, "hero", d));
    expect(stepView(plain, "hero", d)).toBe(plain.view);
    expect(wellsAoiWkt(flight, "hero", d)).toBe(outline.wkt);
    expect(wellsAoiWkt({ aoi_switch: false }, "hero", d)).toBe(AOIS.hero.wkt);
    drawnAoi.clear();
  });
});
