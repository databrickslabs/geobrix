// The page keeps the tiles it read while one serving system reads them, and starts again when the serving system changes. Run live against a server of its own (the
// fixture server's fake engines; see playwright.config.ts), so no other spec fills the server's tile caches between a switch and the reads that follow it.
//   - a step and back, on one source: the tiles of the first step are not asked for again;
//   - a new Tiles source: the server is told to empty its tiles for it, the next tiles are read from it (a server miss), and the p50 is of those reads only;
//   - back to a source read before: its tiles are read again, not answered from what it served earlier.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, ready } from "./helpers";

const SERVING_PORT = (Number(process.env.STRATA_E2E_PORT) || 3112) + 3;
test.use({ baseURL: `http://localhost:${SERVING_PORT}` });
test.describe.configure({ mode: "serial" });

const A = "reg-complex";
const B = "ras-change";

interface Seen {
  tiles: { url: string; source: string; cache: string; status: number }[];
  ranges: string[];
  evicts: string[];
}

/** Every tile the page asks the app for, with what the server said of it (`x-strata-cache`), every archive range, and every call that empties the server's tiles. */
function watchTiles(page: Page): Seen {
  const seen: Seen = { tiles: [], ranges: [], evicts: [] };
  page.on("request", (r) => {
    if (/\/api\/pmtiles\//.test(r.url())) seen.ranges.push(`${r.headers()["range"] ?? ""} ${r.url()}`);
    const m = /\/api\/admin\/serving\/(\w+)\/evict$/.exec(r.url());
    if (m && r.method() === "POST") seen.evicts.push(m[1]);
  });
  page.on("response", (r) => {
    const m = /\/api\/tiles\/(volume|dbsql|rt|lakebase)\/\w+\/\d+\/\d+\/\d+/.exec(r.url());
    if (m) seen.tiles.push({ url: r.url(), source: m[1], cache: r.headers()["x-strata-cache"] ?? "", status: r.status() });
  });
  return seen;
}

const go = async (page: Page, id: string) => {
  await page.evaluate((h) => (window.location.hash = h), hashOf(id));
  await ready(page);
  await settle(page);
};

/** The map has every tile it wants. */
const settle = (page: Page) =>
  page.evaluate(
    () =>
      new Promise<void>((res) => {
        const m = (window as unknown as { __strataMap: { loaded(): boolean; areTilesLoaded(): boolean; once(e: string, f: () => void): void } }).__strataMap;
        const t = setTimeout(res, 20000);
        const chk = () => (m.loaded() && m.areTilesLoaded() ? (clearTimeout(t), res()) : m.once("idle", chk));
        setTimeout(chk, 400);
      }),
  );

const choose = async (page: Page, source: string) => {
  await page.locator("footer label", { hasText: "Tiles" }).locator("select").selectOption(source);
  await ready(page);
  await settle(page);
};

const footer = (page: Page) => page.locator(".tile-lat .tile-p50");
const p50Of = async (page: Page): Promise<number | null> => {
  const m = /^p50 ([\d.]+) ms/.exec((await footer(page).textContent()) ?? "");
  return m ? Number(m[1]) : null;
};

test("a step and back on the Volume: the tiles of the first step are not asked for again", async ({ page }) => {
  const seen = watchTiles(page);
  await openApp(page, { hash: hashOf(A), recorded: false, query: "e2e=1" });
  await settle(page);
  await go(page, B);
  await expect.poll(() => seen.ranges.length).toBeGreaterThan(0);
  const before = seen.ranges.length;
  await go(page, A);
  // the sources of B went with the step and A's were made again, and not one range of an archive was asked of the server
  expect(seen.ranges.slice(before), seen.ranges.slice(before).join("\n")).toEqual([]);
  expect(await page.evaluate(() => (window as unknown as { __strataTileCache: { size: number } }).__strataTileCache.size)).toBeGreaterThan(0);
  // what came from the page's own tiles is said, apart from the median
  await expect(page.locator(".tile-lat .tile-cached")).toContainText("from cache");
  await expect(page.locator(".eb-counts")).toContainText("from cache");
});

test("an engine: a step and back is not asked for again; a new source reads from itself; back to the first reads again", async ({ page }) => {
  const seen = watchTiles(page);
  await openApp(page, { hash: hashOf(A), recorded: false, query: "e2e=1" });
  await settle(page);
  // opening the page empties the server's tiles for the source it starts on
  await expect.poll(() => seen.evicts).toEqual(["volume"]);

  await choose(page, "rt");
  expect(seen.evicts).toEqual(["volume", "rt"]);
  const first = seen.tiles.filter((t) => t.source === "rt");
  expect(first.length).toBeGreaterThan(0);
  expect(first.every((t) => t.cache === "miss"), "the first tiles of a source come from it").toBe(true);

  await go(page, B);
  const n = seen.tiles.length;
  await go(page, A);
  expect(seen.tiles.slice(n).filter((t) => t.source === "rt"), "A's tiles are held: none is asked for again").toEqual([]);

  // a new source: the server is told, and every tile it asks for is a read of that source
  const m = seen.tiles.length;
  await choose(page, "dbsql");
  expect(seen.evicts.at(-1)).toBe("dbsql");
  const db = seen.tiles.slice(m).filter((t) => t.source === "dbsql");
  expect(db.length).toBeGreaterThan(0);
  expect(db.every((t) => t.cache === "miss")).toBe(true);
  // the median is of those reads: no tile of this selection came from a cache, so nothing is said apart
  expect(await p50Of(page)).not.toBeNull();
  await expect(page.locator(".tile-lat .tile-cached")).toHaveCount(0);
  await expect(page.locator(".eb-counts")).not.toContainText("from cache");

  // back to the first source: its tiles are read again, from it (the server had served them before and was told to forget them)
  const k = seen.tiles.length;
  await choose(page, "rt");
  expect(seen.evicts.at(-1)).toBe("rt");
  const again = seen.tiles.slice(k).filter((t) => t.source === "rt");
  expect(again.length).toBeGreaterThan(0);
  expect(again.every((t) => t.cache === "miss")).toBe(true);
  expect(again.map((t) => t.url).sort()).toEqual(expect.arrayContaining(first.slice(0, 3).map((t) => t.url)));
  await expect(page.locator(".tile-lat .tile-cached")).toHaveCount(0);
});

test("the fallback switch is part of the serving system: it empties the page's tiles and the server's for the source", async ({ page }) => {
  const seen = watchTiles(page);
  await openApp(page, { hash: hashOf(A), recorded: false, query: "e2e=1" });
  await choose(page, "rt");
  const held = await page.evaluate(() => (window as unknown as { __strataTileCache: { size: number } }).__strataTileCache.size);
  expect(held).toBeGreaterThan(0);
  const evictsBefore = seen.evicts.length;
  await page.locator("footer .fallback-toggle").click();
  await expect.poll(() => seen.evicts.length).toBeGreaterThan(evictsBefore);
  expect(seen.evicts.at(-1)).toBe("rt");
  await settle(page);
  // the tiles read again are the ones of the new setting (the URL carries it), each a read of the engine
  const tiles = seen.tiles.filter((t) => t.source === "rt");
  expect(tiles.length).toBeGreaterThan(held);
});

test("the Volume is read from the network after a switch: the tile ranges are not answered by the browser's HTTP cache, and the header and directories are not read again", async ({ page }) => {
  const seen = watchTiles(page);
  await openApp(page, { hash: hashOf(A), recorded: false, query: "e2e=1" });
  await settle(page);
  await choose(page, "rt");
  const before = seen.ranges.length;
  const mark = await page.evaluate(() => performance.now());
  await choose(page, "volume");
  const after = seen.ranges.slice(before);
  expect(after.length, "the Volume's tiles are asked of the server after a switch").toBeGreaterThan(0);
  expect(after.filter((r) => r.startsWith("bytes=0-")), "the archives' headers stay read").toEqual([]);
  // every range of the switch was a transfer (a cached answer has a body and no transfer)
  const entries = await page.evaluate(
    (m) =>
      performance
        .getEntriesByType("resource")
        .filter((e) => e.startTime > m && /\/api\/pmtiles\//.test(e.name))
        .map((e) => ({ transfer: (e as PerformanceResourceTiming).transferSize, body: (e as PerformanceResourceTiming).decodedBodySize })),
    mark,
  );
  expect(entries.length).toBeGreaterThan(0);
  expect(entries.filter((e) => e.body > 0 && e.transfer === 0)).toEqual([]);
});
