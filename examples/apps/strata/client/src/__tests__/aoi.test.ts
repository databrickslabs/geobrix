import { describe, expect, test, vi } from "vitest";
import escarpment from "../../../config/escarpment_aoi.json";
import hero from "../../../config/hero_aoi.json";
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

  test("the wider engine map keeps its own zoom on either lease, and the same object comes back so the camera does not restart", () => {
    expect(stepView(wide, "escarpment")!.zoom).toBe(12);
    expect(stepView(wide, "hero")!.zoom).toBe(12);
    expect(stepView(wide, "escarpment")).toBe(stepView(wide, "escarpment"));
  });
});
