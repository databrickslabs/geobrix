// A view needs every tile it intersects, not only the tiles wholly inside it. The map is panned so that tiles run over the edges of the view (the arithmetic is
// client/src/map/coverage.ts), and every tile that intersects the view, the ones over the edge included, must have loaded.
import { expect, test, type Page } from "@playwright/test";
import { coveringTiles, straddles, type Bounds } from "../client/src/map/coverage";
import { hashOf, openApp } from "./helpers";

interface Probe {
  bounds: Bounds;
  zoom: number;
  sources: Record<string, { minzoom: number; maxzoom: number; tileSize: number; states: Record<string, string> }>;
}

const probe = (page: Page, ids: string[]): Promise<Probe> =>
  page.evaluate((want) => {
    const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
    const b = m.getBounds();
    const caches = m.style.sourceCaches ?? m.style.tileManagers;
    const sources: Probe["sources"] = {};
    for (const id of want) {
      const sc = caches[id];
      if (!sc) continue;
      const states: Record<string, string> = {};
      for (const t of Object.values(sc._inViewTiles._tiles) as { tileID: { canonical: { z: number; x: number; y: number } }; state: string }[]) states[`${t.tileID.canonical.z}/${t.tileID.canonical.x}/${t.tileID.canonical.y}`] = t.state;
      sources[id] = { minzoom: sc._source.minzoom, maxzoom: sc._source.maxzoom, tileSize: sc._source.tileSize, states };
    }
    return { bounds: [b.getWest(), b.getSouth(), b.getEast(), b.getNorth()] as Bounds, zoom: m.getZoom(), sources };
  }, ids);

async function settled(page: Page) {
  await page.waitForFunction(() => !(window as unknown as { __strataMap: { isMoving(): boolean } }).__strataMap.isMoving());
  await page.waitForTimeout(2200);
}

/** After each pan: every tile the view intersects is loaded, and at least one of them runs over an edge. Returns how many over the edge were seen. */
async function check(page: Page, ids: string[]): Promise<number> {
  await settled(page);
  const p = await probe(page, ids);
  let over = 0;
  for (const [id, s] of Object.entries(p.sources)) {
    for (const tile of coveringTiles(p.bounds, p.zoom, s)) {
      expect(s.states[tile], `${id} ${tile} of the view ${p.bounds.map((v) => +v.toFixed(4))} at z${p.zoom.toFixed(2)}`).toBe("loaded");
      if (straddles(tile, p.bounds)) over++;
    }
  }
  return over;
}

test("Lease B imagery and slope: every tile the view intersects loads, as the view is dragged over the edges of the tiles", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-tiles"), query: "e2e=1" });
  // The step opens with the photo switched off (a hidden layer asks for no tiles): switch it on, so its tiles are held to the same rule as the slope's.
  await page.locator('.legend-chip[data-layer="imagery"]').getByRole("switch").click();
  await settled(page);
  let over = await check(page, ["naip", "slope"]);
  // The step has its panel on the left and its legend on the right: the drags start and end on the map between them (a button released over a card is the card's).
  for (const [dx, dy] of [[-210, 0], [0, -170], [200, 120], [-90, 90]]) {
    await page.mouse.move(730, 360);
    await page.mouse.down();
    await page.mouse.move(730 + dx, 360 + dy, { steps: 8 });
    await page.mouse.up();
    over += await check(page, ["naip", "slope"]);
  }
  expect(over, "tiles that run over an edge were among those checked").toBeGreaterThan(5);
});

test("the change tiles over Loving and Ward: every vector tile the view intersects loads, dragged over the edges", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-scale-change"), query: "e2e=1" });
  await page.evaluate(() => (window as unknown as { __strataMap: { jumpTo(o: unknown): void } }).__strataMap.jumpTo({ center: [-103.5, 31.8], zoom: 11.4 }));
  let over = await check(page, ["change_aoi_s"]);
  // The drags start and end clear of the legend and the cards (a button released over a card is the card's, and the map would wait for it).
  for (const [dx, dy] of [[-250, 40], [130, -110], [200, 90]]) {
    await page.mouse.move(600, 300);
    await page.mouse.down();
    await page.mouse.move(600 + dx, 300 + dy, { steps: 8 });
    await page.mouse.up();
    over += await check(page, ["change_aoi_s"]);
  }
  expect(over).toBeGreaterThan(3);
});

test("the older flight of the swipe, and the change of Lease A, load every tile the view intersects", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), query: "e2e=1" });
  await settled(page);
  let over = await check(page, ["naip", "change"]);
  for (const [dx, dy] of [[-200, 60], [180, -80]]) {
    await page.mouse.move(300, 420);
    await page.mouse.down();
    await page.mouse.move(300 + dx, 420 + dy, { steps: 8 });
    await page.mouse.up();
    over += await check(page, ["naip", "change"]);
  }
  expect(over).toBeGreaterThan(3);
  // The second map draws the older flight from the same tiles: its own tiles of the view are loaded too.
  const cmp = await page.evaluate(() => {
    const c = (window as unknown as { __strataCompare: any }).__strataCompare; // eslint-disable-line @typescript-eslint/no-explicit-any
    const sc = (c.style.sourceCaches ?? c.style.tileManagers).naip_2012;
    const b = c.getBounds();
    const states = Object.values(sc._inViewTiles._tiles).map((t) => (t as { state: string }).state);
    return { bounds: [b.getWest(), b.getSouth(), b.getEast(), b.getNorth()] as Bounds, zoom: c.getZoom(), minzoom: sc._source.minzoom, maxzoom: sc._source.maxzoom, tileSize: sc._source.tileSize, states };
  });
  expect(cmp.states.length).toBe(coveringTiles(cmp.bounds, cmp.zoom, cmp).length);
  expect(new Set(cmp.states)).toEqual(new Set(["loaded"]));
});

test("Basin tab, live: the view is panned half a viewport to each side, and every tile it intersects loads, the empty ones as empty tiles", async ({ page }) => {
  // The page opens live (no recording named): a review is never of the recording.
  await openApp(page, { hash: "#registration/complex-polygon", query: "e2e=1", recorded: false });
  await expect(page.locator(".chip-recorded")).toHaveCount(0);
  await settled(page);
  const start = await probe(page, ["vector_basin"]);
  expect(Object.keys(start.sources)).toContain("vector_basin");
  await check(page, ["vector_basin"]);
  for (const [dx, dy] of [[-640, 0], [1280, 0], [-640, -360], [0, 720], [0, 0]]) {
    await page.evaluate(([x, y]) => (window as unknown as { __strataMap: { panBy(o: number[], opts: object): void } }).__strataMap.panBy([x, y], { animate: false }), [dx, dy]);
    await check(page, ["vector_basin"]);
  }
  // The source states no bounds of its own: nothing outside the archive's header box is held back from the request.
  const bounds = await page.evaluate(() => (window as unknown as { __strataMap: { getSource(id: string): { bounds?: unknown } } }).__strataMap.getSource("vector_basin").bounds);
  expect(bounds === undefined || (Array.isArray(bounds) && bounds[0] <= -179.9)).toBe(true);
});
