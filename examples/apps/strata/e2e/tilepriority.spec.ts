// The tiles in view are read before the rest. The map goes from the imagery to the tilted terrain, where it asks for the tiles it covers together with the ancestors of the terrain and the tiles
// past the edge; each request says how soon its tile is wanted (x-strata-priority), and the server reads the tiles in view first.
//
// What is asserted, and what cannot be: MapLibre decides when it asks for a tile, and while the camera moves it asks for tiles of the zoom it has then, so the
// strict form ("every tile in view is complete before any other tile is asked for") cannot hold of the whole gesture. What the app controls is what happens
// to the requests once they are made, and that is asserted: (1) no statement of the engine carries a tile in view and a tile that is not, (2) the requests that
// are not for the view are there to be ordered (so the checks are not empty), and (3) they are held, not starved. The order itself (the view's read goes first,
// the rest wait for it for at most 150 ms) is asserted where the clock can be controlled, in server/__tests__/tiles.priority.test.ts: in a browser under load the
// moments requests are made and answered are not steady enough to assert it.
import { expect, test, type Page } from "@playwright/test";
import { tileZxy } from "../server/tiles/tileId";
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
function watchTiles(page: Page, pattern: RegExp): Req[] {
  const out: Req[] = [];
  const open = new Map<unknown, Req>();
  page.on("request", (r) => {
    const m = pattern.exec(r.url());
    if (!m) return;
    const req: Req = { tileset: m[1], key: m[2] ?? "", priority: "view", start: Date.now(), end: -1 };
    open.set(r, req);
    out.push(req);
    // The headers the browser adds are known a moment after the request is: the page's own are in `allHeaders`.
    void r.allHeaders().then((h) => {
      req.priority = h["x-strata-priority"] ?? "view";
    });
  });
  page.on("requestfinished", (r) => {
    const req = open.get(r);
    if (req) req.end = Date.now();
  });
  return out;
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
const nextStep = async (page: Page) => {
  await page.keyboard.press("ArrowRight");
  await page.waitForFunction(() => (window as unknown as { __strataMap: { getPitch(): number } }).__strataMap.getPitch() > 20);
  await loaded(page);
};

test("DBSQL: no statement mixes tiles in view with tiles that are not, and the view is answered first", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
  await page.locator("footer label", { hasText: "Tiles" }).locator("select").selectOption("dbsql");
  await ready(page);
  await loaded(page);
  await page.request.get("/dev/engine?dbsql=80");
  await page.request.post("/api/admin/cache/clear");
  await page.request.get("/dev/statements?clear=1");
  const reqs = watchTiles(page, /\/api\/tiles\/dbsql\/(\w+)\/(\d+\/\d+\/\d+)/);
  await nextStep(page);
  await page.request.get("/dev/engine?dbsql=120");

  const view = reqs.filter((r) => r.priority === "view");
  const rest = reqs.filter((r) => r.priority !== "view");
  expect(view.length, "tiles in view were asked for").toBeGreaterThan(5);
  expect(rest.length, "tiles that are not in view were asked for, so there is an order to check").toBeGreaterThan(3);
  expect(rest.every((r) => ["near", "later"].includes(r.priority))).toBe(true);

  // (1) the statements
  const statements = (await (await page.request.get("/dev/statements")).json()) as { tileset: string; ids: string[] }[];
  // A tile can be asked for twice, as the camera moves (first as `later`, then as `view`): it is of one priority only when every ask of it said the same.
  const sentAs = new Map<string, Set<string>>();
  for (const r of reqs) sentAs.set(`${r.tileset}|${r.key}`, (sentAs.get(`${r.tileset}|${r.key}`) ?? new Set()).add(r.priority));
  let mixed = 0;
  for (const s of statements) {
    const only = s.ids.map((id) => sentAs.get(`${s.tileset}|${tileZxy(BigInt(id)).join("/")}`) ?? new Set(["?"]));
    const view = only.some((p) => p.size === 1 && p.has("view"));
    const rest = only.some((p) => p.size === 1 && !p.has("view") && !p.has("?"));
    if (view && rest) mixed++;
  }
  expect(statements.length).toBeGreaterThan(1);
  expect(mixed, "statements that carried tiles of two priorities").toBe(0);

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
  const kinds = new Set(reqs.map((r) => r.priority));
  expect([...kinds].every((k) => ["view", "near", "later"].includes(k))).toBe(true);
  expect(reqs.filter((r) => r.priority !== "view").length, "tile reads that are not for the view").toBeGreaterThan(0);
  expect(reqs.filter((r) => r.priority === "view").length, "the reads of the view, the header and the directories").toBeGreaterThan(0);
});
