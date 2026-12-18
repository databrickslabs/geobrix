import { describe, expect, test } from "vitest";
import { hoverCardOf, rasterCard, viewshedCard, wellCard, type CardFound } from "../map/featureCards";

const raster = (def: string): CardFound => ({ card: rasterCard(def)!, raster: true });

describe("what a hover shows and what a click pins", () => {
  test("a raster's own card is not shown on hover, but the click still has it", () => {
    for (const def of ["ndvi_2012", "cir_2024", "emit_ch4"]) {
      const f = raster(def);
      expect(f.card.title.length).toBeGreaterThan(0);
      expect(hoverCardOf(f)).toBeNull();
    }
  });
  test("the viewshed pixel reading is a raster card too: no tooltip on hover", () => {
    const f: CardFound = { card: viewshedCard({ elevation_m: 1, observer_height_m: 10, visible_km2: 2 } as never), raster: true };
    expect(hoverCardOf(f)).toBeNull();
    expect(f.card.title.length).toBeGreaterThan(0);
  });
  test("a feature's card is shown on hover as before", () => {
    const f: CardFound = { card: wellCard({ well_id: "w1", operator: "Op", status: "active" } as never) };
    expect(hoverCardOf(f)).toBe(f.card);
    expect(hoverCardOf({ ...f, raster: false })).toBe(f.card);
  });
  test("nothing under the mouse shows nothing", () => {
    expect(hoverCardOf(null)).toBeNull();
  });
});
