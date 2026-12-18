import { describe, expect, test, vi } from "vitest";
import escarpment from "../../../config/escarpment_aoi.json";
import hero from "../../../config/hero_aoi.json";
import { fitBoundsAt } from "../shell/types";
import { AOI_NAMES, AoiChoice, AOIS, DEFAULT_AOI, stepView, wellsAoiWkt } from "../aoi";

test("the hero is the default and the two presets are named as the data lane names them", () => {
  expect(DEFAULT_AOI).toBe("hero");
  expect(AOI_NAMES).toEqual(["hero", "escarpment"]);
  expect(AOIS.hero.name).toBe("hero");
  expect(AOIS.escarpment.name).toBe("escarpment");
  // The polygons are the config files', not numbers written here.
  expect(AOIS.hero.wkt).toBe(hero.wkt);
  expect(AOIS.escarpment.wkt).toBe(escarpment.wkt);
});

test("the choice tells its listeners once per change, and not for the same choice again", () => {
  const c = new AoiChoice();
  const on = vi.fn();
  const off = c.subscribe(on);
  expect(c.get()).toBe("hero");
  c.set("escarpment");
  c.set("escarpment");
  expect(on).toHaveBeenCalledTimes(1);
  expect(c.get()).toBe("escarpment");
  c.reset();
  expect(c.get()).toBe("hero");
  expect(on).toHaveBeenCalledTimes(2);
  off();
  c.set("escarpment");
  expect(on).toHaveBeenCalledTimes(2);
});

describe("what a step with the switch shows", () => {
  const plain = { id: "p", view: { center: [-103.6, 31.9] as [number, number], zoom: 7 } };
  const flight = { id: "ras-tiles", aoi_switch: true, view: { center: AOIS.hero.view.center, zoom: AOIS.hero.view.zoom } };
  const wide = { id: "eng-tiles", aoi_switch: true, view: { center: AOIS.hero.view.center, zoom: 12 } };

  test("a step without the switch keeps its own view and the wells of the hero area, whatever lease is chosen", () => {
    expect(stepView(plain, "escarpment")).toBe(plain.view);
    expect(wellsAoiWkt({ ...plain, aoi_switch: false }, "escarpment")).toBe(AOIS.hero.wkt);
  });

  test("a step with the switch is centred on the chosen lease, and asks for that lease's wells", () => {
    for (const name of AOI_NAMES) {
      expect(stepView(flight, name)).toBe(AOIS[name].view);
      expect(stepView(wide, name)!.center).toEqual(AOIS[name].view.center);
      expect(wellsAoiWkt(flight, name)).toBe(AOIS[name].wkt);
      expect(wellsAoiWkt(wide, name)).toBe(AOIS[name].wkt);
    }
  });

  test("a step that frames its own lease with a box keeps that frame for its lease and moves it to the other lease by the distance between them; a drawn area is framed whole", () => {
    const view = { center: AOIS.escarpment.view.center, zoom: 12.2, fit: { bounds: [-103.93, 31.85, -103.75, 31.95] as [number, number, number, number], maxZoom: 12.6, wide: { minWidth: 1600, bounds: [-103.96, 31.85, -103.75, 31.95] as [number, number, number, number] } } };
    const framed = { id: "ras-tiles", aoi_switch: true, lease: "escarpment" as const, view };
    expect(stepView(framed, "escarpment")).toBe(view);
    const other = stepView(framed, "hero")!;
    const dy = AOIS.hero.view.center[1] - AOIS.escarpment.view.center[1];
    expect(other.fit!.bounds[0]).toBeCloseTo(-103.93, 6);
    expect(other.fit!.bounds[1]).toBeCloseTo(31.85 + dy, 6);
    expect(other.fit!.bounds[3]).toBeCloseTo(31.95 + dy, 6);
    expect(other.center).toEqual([view.center[0], Math.round((view.center[1] + dy) * 1e6) / 1e6]);
    expect(other.fit!.maxZoom).toBe(12.6);
    expect(other.fit!.wide!.bounds[0]).toBeCloseTo(-103.96, 6);
    expect(other.fit!.wide!.bounds[1]).toBeCloseTo(31.85 + dy, 6);
    expect(fitBoundsAt(other, 1280)).toBe(other.fit!.bounds);
    expect(fitBoundsAt(other, 1920)).toBe(other.fit!.wide!.bounds);
    expect(stepView(framed, "hero")).toBe(other);
    const drawn = { corners: [], wkt: "", areaKm2: 1, view: { center: [-103.5, 31.5] as [number, number], zoom: 12 } };
    expect(stepView(framed, "escarpment", drawn)).toBe(drawn.view);
  });

  test("the wider engine map keeps its own zoom on either lease, and the same object comes back so the camera does not restart", () => {
    expect(stepView(wide, "escarpment")!.zoom).toBe(12);
    expect(stepView(wide, "hero")!.zoom).toBe(12);
    expect(stepView(wide, "escarpment")).toBe(stepView(wide, "escarpment"));
  });
});
