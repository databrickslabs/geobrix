// The wells go from hexagons to dots at zoom 10, and a well is on the map the whole way: every hexagon that holds a well is drawn at the zooms before the dots (so the
// area the hexagons cover is as full of wells as the dots show), and between 9.7 and 10.1 each well is drawn as a visible hexagon or a visible dot (or both).
// It runs on the fixture tiles: around the leases the fixture holds the z9 and z10 tiles whole, so the count of a window is the real one.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp } from "./helpers";

/** The window the wells are counted in, in degrees: inside the z9 and z10 tiles the fixture holds, and inside the 1280 x 720 view at z10.3. */
const WINDOW = { lon: -104.45, lat: 32.3, dLon: 0.25, dLat: 0.12 };
/** A hexagon or dot drawn with less than this opacity is not seen. */
const SEEN = 0.15;

interface Count {
  zoom: number;
  /** The wells in the hexagons drawn at `SEEN` or more (the hexagon's class colour times the layer's opacity at this zoom). */
  hexSeen: number;
  /** The wells in every hexagon, drawn or not. */
  hexAll: number;
  /** The dots drawn at `SEEN` or more, and all the dots there are. */
  dotsSeen: number;
  dotsAll: number;
}

async function jumpAndCount(page: Page, zoom: number): Promise<Count> {
  await page.evaluate(([lon, lat, z]) => (window as unknown as { __strataMap: { jumpTo(o: unknown): void } }).__strataMap.jumpTo({ center: [lon, lat], zoom: z }), [WINDOW.lon, WINDOW.lat, zoom]);
  await page.waitForFunction(() => {
    const m = (window as unknown as { __strataMap: { isMoving(): boolean; areTilesLoaded(): boolean } }).__strataMap;
    return !m.isMoving() && m.areTilesLoaded();
  });
  // The tiles of the new zoom are drawn a frame after they are loaded.
  await page.waitForTimeout(1200);
  return page.evaluate((w) => {
    /* eslint-disable @typescript-eslint/no-explicit-any */
    const m = (window as any).__strataMap;
    const z: number = m.getZoom();
    const inside = (x: number, y: number) => Math.abs(x - w.lon) < w.dLon && Math.abs(y - w.lat) < w.dLat;
    const at = (v: unknown): number => {
      if (typeof v === "number") return v;
      const [, , , ...stops] = v as [string, unknown, unknown, ...number[]];
      if (z <= stops[0]) return stops[1];
      for (let i = 0; i + 3 < stops.length + 1; i += 2) if (z <= stops[i + 2]) return stops[i + 1] + ((stops[i + 3] - stops[i + 1]) * (z - stops[i])) / (stops[i + 2] - stops[i]);
      return stops[stops.length - 1];
    };
    /** A tile's copy of a feature is the same feature: one of each (a hexagon or a dot at the same place with the same count) is counted. */
    const dedupe = <T extends { x: number; y: number; n: number }>(rows: T[], r: number): T[] => {
      const out: T[] = [];
      const grid = new Map<string, T[]>();
      for (const h of rows) {
        const gx = Math.floor(h.x / r);
        const gy = Math.floor(h.y / r);
        let dup = false;
        for (let i = -1; i <= 1 && !dup; i++) for (let j = -1; j <= 1 && !dup; j++) dup = (grid.get(`${gx + i}|${gy + j}`) ?? []).some((o) => o.n === h.n && Math.abs(o.x - h.x) < r && Math.abs(o.y - h.y) < r);
        if (dup) continue;
        out.push(h);
        grid.set(`${gx}|${gy}`, [...(grid.get(`${gx}|${gy}`) ?? []), h]);
      }
      return out;
    };
    const hexes: { x: number; y: number; n: number; seen: boolean }[] = [];
    for (const l of m.getStyle().layers.filter((l: { id: string }) => /^strata-wells-density-/.test(l.id))) {
      if (z < (l.minzoom ?? 0) || z >= (l.maxzoom ?? 99)) continue;
      const opacity = at(m.getPaintProperty(l.id, "fill-opacity"));
      const fill = m.getPaintProperty(l.id, "fill-color") as unknown[];
      const alphaOf = (d: number): number => {
        let c = fill[2] as string;
        for (let i = 3; i < fill.length; i += 2) if (d >= (fill[i] as number)) c = fill[i + 1] as string;
        return Number(/,([\d.]+)\)$/.exec(c)![1]);
      };
      for (const f of m.queryRenderedFeatures({ layers: [l.id] })) {
        const ring = f.geometry.type === "Polygon" ? f.geometry.coordinates[0] : f.geometry.coordinates[0][0];
        const x = ring.reduce((a: number, c: number[]) => a + c[0], 0) / ring.length;
        const y = ring.reduce((a: number, c: number[]) => a + c[1], 0) / ring.length;
        if (inside(x, y)) hexes.push({ x, y, n: f.properties.n, seen: alphaOf(f.properties.d) * opacity >= w.seen });
      }
    }
    const cells = dedupe(hexes, 0.0015);
    const dots: { x: number; y: number; n: number }[] = [];
    const dotLayer = m.getLayer("strata-wells");
    const dotOpacity = dotLayer ? at(m.getPaintProperty("strata-wells", "circle-opacity")) : 0;
    if (dotLayer && z >= (dotLayer.minzoom ?? 0)) {
      for (const f of m.queryRenderedFeatures({ layers: ["strata-wells"] })) {
        const [x, y] = f.geometry.coordinates;
        if (inside(x, y)) dots.push({ x, y, n: 1 });
      }
    }
    const sum = (rows: { n: number }[]) => rows.reduce((t, r) => t + r.n, 0);
    return { zoom: z, hexSeen: sum(cells.filter((c) => c.seen)), hexAll: sum(cells), dotsSeen: dotOpacity >= w.seen ? dots.length : 0, dotsAll: dots.length };
  }, { ...WINDOW, seen: SEEN });
}

test("the hexagons seen at z9.5 hold the wells the dots show at z10.3, and a well is drawn as a hexagon or a dot at every zoom from 9.7 to 10.1", async ({ page }) => {
  test.setTimeout(180_000);
  await openApp(page, { hash: hashOf("eng-screening"), query: "e2e=1" });
  await expect(page.locator(".badge-fixtures")).toBeVisible();

  const hexes = await jumpAndCount(page, 9.5);
  const dots = await jumpAndCount(page, 10.3);
  expect(dots.dotsAll, "wells are in the window at z10.3").toBeGreaterThan(500);
  expect(hexes.hexAll, "the hexagons of z9.5 count every well the dots of z10.3 show (within 1.5 %)").toBeGreaterThan(dots.dotsAll * 0.985);
  expect(hexes.hexAll).toBeLessThan(dots.dotsAll * 1.015);
  // The hexagons drawn at a visible opacity hold (almost) every well of those: a one-well hexagon is not one of the clear ones.
  expect(hexes.hexSeen, "wells in the hexagons drawn at a visible opacity at z9.5").toBeGreaterThan(dots.dotsSeen * 0.985);
  expect(hexes.hexSeen).toBeLessThan(dots.dotsSeen * 1.015);

  // The hand-off: at each zoom the wells are drawn as hexagons seen, or as dots seen (the most of the two is every well).
  for (const z of [9.7, 9.8, 9.9, 10, 10.05, 10.1]) {
    const c = await jumpAndCount(page, z);
    const drawn = Math.max(c.hexSeen, c.dotsSeen);
    expect(drawn, `z${z}: wells drawn as a hexagon or a dot, of ${dots.dotsAll} (hexagons ${c.hexSeen} of ${c.hexAll}, dots ${c.dotsSeen} of ${c.dotsAll})`).toBeGreaterThan(dots.dotsAll * 0.985);
  }
});
