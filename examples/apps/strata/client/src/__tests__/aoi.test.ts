import { expect, test, vi } from "vitest";
import { AOI_NAMES, AoiChoice, AOIS, DEFAULT_AOI } from "../aoi";

test("the hero is the default and the two presets are named as the data lane names them", () => {
  expect(DEFAULT_AOI).toBe("hero");
  expect(AOI_NAMES).toEqual(["hero", "escarpment"]);
  expect(AOIS.hero.name).toBe("hero");
  expect(AOIS.escarpment.name).toBe("escarpment");
  expect(AOIS.hero.wkt).toMatch(/^POLYGON\(\(-103\.665 31\.965/);
  expect(AOIS.escarpment.wkt).toMatch(/^POLYGON\(\(-104\.62 31\.58/);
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
