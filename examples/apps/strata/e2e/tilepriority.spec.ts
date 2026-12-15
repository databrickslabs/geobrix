// The tiles in view are read before the rest. The map goes from the imagery to the tilted terrain, where it asks for the tiles it covers together with the ancestors of the terrain and the tiles
// past the edge; each request says how soon its tile is wanted (x-strata-priority), and the server reads the tiles in view first.
//
// What is asserted, and what cannot be: MapLibre decides when it asks for a tile, and while the camera moves it asks for tiles of the zoom it has then, so the
// strict form ("every tile in view is complete before any other tile is asked for") cannot hold of the whole gesture. What the app controls is what happens
// to the requests once they are made, and that is asserted: (1) the engine reads the tiles in view apart from the rest, with the priority the page sent, (2) the requests that
// are not for the view are there to be ordered (so the checks are not empty), and (3) they are held, not starved. The order itself (the view's read goes first,
// the rest wait for it for at most 150 ms) is asserted where the clock can be controlled, in server/__tests__/tiles.priority.test.ts: in a browser under load the
// moments requests are made and answered are not steady enough to assert it.
import { expect, test, type Page } from "@playwright/test";
import { TILE_LOG } from "./tileLog";
import { hashOf, openApp, ready } from "./helpers";

test.describe.configure({ mode: "serial" });

interface Req {
  tileset: string;
  key: string;
  priority: string;
  start: number;
  end: number;
}

/** Every tile request of a source to the app, with the priority the page sent and when it began and ended. */
function watchTiles(page: Page, pattern: RegExp): Req[] & { settled(): Promise<void> } {
  const out: Req[] = [];
  const headers: Promise<void>[] = [];
  const open = new Map<unknown, Req>();
  page.on("request", (r) => {
    const m = pattern.exec(r.url());
    if (!m) return;
    const req: Req = { tileset: m[1], key: m[2] ?? "", priority: "view", start: Date.now(), end: -1 };
    open.set(r, req);
    out.push(req);
    // The headers the browser adds are known a moment after the request is: the page's own are in `allHeaders`.
    headers.push(
      r.allHeaders().then((h) => {
        req.priority = h["x-strata-priority"] ?? "view";
      }),
    );
  });
  page.on("requestfinished", (r) => {
    const req = open.get(r);
    if (req) req.end = Date.now();
  });
  return Object.assign(out, { settled: async () => void (await Promise.all(headers)) });
}

/** Every tile the map waits for is in, and a moment more for what it asks for next. */
const loaded = async (page: Page) => {
  await page.waitForFunction(() => !(window as unknown as { __strataMap: { isMoving(): boolean } }).__strataMap.isMoving());
  await page.waitForFunction(() => {
    const m = (window as unknown as { __strataMap: { style: { tileManagers?: Record<string, { _inViewTiles: { _tiles: Record<string, { state: string }> } }> } } }).__strataMap;
    return Object.entries(m.style.tileManagers ?? {}).every(([id, sc]) => id === "basemap" || Object.values(sc._inViewTiles._tiles).every((t) => t.state === "loaded" || t.state === "errored"));
  });
  await page.waitForTimeout(600);
};

/**
 * The step after the imagery: a tilted view over terrain. The map asks for the tiles it covers and, for the terrain, the ancestors of each at lower zooms and the
 * tiles just past the edge, so there are requests that are not for the view to order.
 */
const nextStep = async (page: Page): Promise<number> => {
  const pressed = Date.now();
  await page.keyboard.press("ArrowRight");
  await page.waitForFunction(() => (window as unknown as { __strataMap: { getPitch(): number } }).__strataMap.getPitch() > 20);
  await loaded(page);
  return pressed;
};

test("DBSQL: the tiles in view are read apart from the rest, with the priority the page sent, and the rest are not starved", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
  await page.locator("footer label", { hasText: "Tiles" }).locator("select").selectOption("dbsql");
  await ready(page);
  await loaded(page);
  await page.request.get("/dev/engine?dbsql=80");
  await page.request.post("/api/admin/cache/clear");
  await page.request.get("/dev/statements?clear=1");
  const reqs = watchTiles(page, /\/api\/tiles\/dbsql\/(\w+)\/(\d+\/\d+\/\d+)/);
  const watchedFrom = await nextStep(page);
  await page.request.get("/dev/engine?dbsql=120");
  await reqs.settled();

  const view = reqs.filter((r) => r.priority === "view");
  const rest = reqs.filter((r) => r.priority !== "view");
  expect(view.length, "tiles in view were asked for").toBeGreaterThan(5);
  expect(rest.length, "tiles that are not in view were asked for, so there is an order to check").toBeGreaterThan(3);
  expect(rest.every((r) => ["near", "later"].includes(r.priority))).toBe(true);

  const statements = (await (await page.request.get("/dev/statements")).json()) as { tileset: string; ids: string[]; started: number; priority: string }[];
  // (1) the statements: the priority the page sent is the priority the engine read the tiles with, and each read is of one priority (the server's own batcher says which).
  // The tiles are not joined to the requests one by one: a tile asked for again as the camera moves is asked for with another priority, and which ask a read answered is not
  // something the browser can see.
  const priorities = new Set(statements.filter((x) => x.started >= watchedFrom).map((x) => x.priority));
  expect(priorities.has("view"), "the tiles in view were read").toBe(true);
  expect([...priorities].some((p) => p !== "view"), "the tiles that are not in view were read apart from them, with the priority the page sent").toBe(true);
  for (const s of statements.filter((x) => x.started >= watchedFrom)) expect(["view", "near", "later"]).toContain(s.priority);
  // (3) the tiles that are not in view are held for the view's read, never starved: those the map did not cancel were answered, and soon after the view's last
  const answered = rest.filter((r) => r.end > 0);
  expect(answered.length, "tiles that are not in view were answered").toBeGreaterThan(0);
  const lastView = Math.max(...view.filter((r) => r.end > 0).map((r) => r.end));
  expect(Math.max(...answered.map((r) => r.end)) - lastView, "ms from the last tile of the view to the last of the rest").toBeLessThan(5000);
});

test("Volume: the range reads of a tile that is not in view say so, and the header and directory reads do not", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
  await ready(page);
  await loaded(page);
  const reqs = watchTiles(page, /\/api\/pmtiles\/(\w+)\.pmtiles/);
  await nextStep(page);
  await reqs.settled();
  const kinds = new Set(reqs.map((r) => r.priority));
  expect([...kinds].every((k) => ["view", "near", "later"].includes(k))).toBe(true);
  expect(reqs.filter((r) => r.priority !== "view").length, "tile reads that are not for the view").toBeGreaterThan(0);
  expect(reqs.filter((r) => r.priority === "view").length, "the reads of the view, the header and the directories").toBeGreaterThan(0);
});

test("a flight asks for the tiles of where it ends and for none of the cameras on the way", async ({ page }) => {
  await page.addInitScript(TILE_LOG);
  await openApp(page, { hash: hashOf("eng-tiles"), recorded: false, query: "e2e=1" });
  await ready(page);
  await loaded(page);
  await page.evaluate(() => {
    (window as unknown as { __tl: { tiles: object } }).__tl.tiles = {};
  });
  // the lease switch of the step: the map flies to the other lease
  await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
  await page.waitForFunction(() => (window as unknown as { __strataMap: { isMoving(): boolean } }).__strataMap.isMoving());
  await loaded(page);
  const classes = await page.evaluate(() => {
    const tl = (window as unknown as { __tl: { finalClasses(): Record<string, string> } }).__tl;
    return Object.values(tl.finalClasses());
  });
  const count = (k: string) => classes.filter((c) => c === k).length;
  expect(count("view"), "tiles of the destination were asked for").toBeGreaterThan(5);
  // before the flight held its sources, 8 to 12 tiles of the zooms on the way were started, and cancelled by the map
  expect(count("other-zoom") + count("ring"), "tiles that are not of the destination were asked for").toBe(0);
});
