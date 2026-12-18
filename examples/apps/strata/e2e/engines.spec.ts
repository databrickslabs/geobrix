// The map names what serves it, for each engine, and says when the Volume stood in. Run live against the fixture server's fake engines (not the recording):
// every tile of a layer an engine holds must come from that engine, with no fallback; an engine made to lack a tileset shows the fallback in words.
import { expect, test, type Page } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";
import { hashOf, openApp, ready, THEMES } from "./helpers";

test.describe.configure({ mode: "serial" });

/** The `x-strata-source` of every tile the page reads from the tile route of an engine, by tileset. */
function watchSources(page: Page, engine: string): Map<string, Set<string>> {
  const seen = new Map<string, Set<string>>();
  page.on("response", (r) => {
    const m = new RegExp(`/api/tiles/${engine}/(\\w+)/`).exec(r.url());
    if (!m) return;
    const set = seen.get(m[1]) ?? new Set<string>();
    set.add(r.headers()["x-strata-source"] ?? "(none)");
    seen.set(m[1], set);
  });
  return seen;
}

/** Imagery & slope opens with the NAIP photo switched off (a hidden layer asks for no tiles): these checks are about the engines serving it, so the photo is switched on first. */
const openWithPhoto = async (page: Page, opts: Parameters<typeof openApp>[1]) => {
  await openApp(page, opts);
  await page.locator('.legend-chip[data-layer="imagery"]').getByRole("switch").click();
};

const choose = async (page: Page, source: string) => {
  await page.locator("footer label", { hasText: "Tiles" }).locator("select").selectOption(source);
  await ready(page);
};
/** Makes the fake engines lack a tileset, and empties the server's tile caches so no tile read before is served from them. */
async function lack(page: Page, what: string): Promise<void> {
  await page.request.get(`/dev/engine?lack=${what}`);
  await page.request.post("/api/admin/cache/clear");
}

test.afterEach(async ({ page }) => {
  await lack(page, "none");
});

for (const engine of ["dbsql", "rt", "lakebase"] as const) {
  test(`${engine}: every raster layer of the lease is served by the engine itself, and the map says so`, async ({ page }) => {
    await openWithPhoto(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
    const seen = watchSources(page, engine);
    await choose(page, engine);
    await expect.poll(() => seen.size, { timeout: 30_000 }).toBeGreaterThanOrEqual(2);
    for (const [tileset, sources] of seen) expect([...sources], `${engine} ${tileset}`).toEqual([engine]);
    const badge = page.locator("[data-engine-badge]");
    await expect(badge).toHaveAttribute("data-source", engine);
    await expect(badge).toHaveAttribute("data-state", "ok");
    await expect(page.locator(".eb-strip")).toHaveCount(0);
    // each tile layer of the legend says what serves it
    const label = { rt: "Lakehouse RT", dbsql: "DBSQL", lakebase: "Lakebase" }[engine];
    await expect(page.locator('[data-layer="imagery"] .lg-source')).toHaveText(label);
    await expect(page.locator('[data-layer="slope"] .lg-source')).toHaveText(label);
    await expect(page.locator(".eb-counts")).toContainText(label);
  });
}

test("lakebase: the basin's tiles are served whole from the synced tables, with nothing to fill", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-tiles"), recorded: false, query: "e2e=1" });
  await choose(page, "lakebase");
  await expect.poll(async () => Number(await page.locator("[data-engine-badge]").getAttribute("data-asked")), { timeout: 30_000 }).toBeGreaterThan(0);
  await expect(page.locator('[data-layer="wells"] .lg-source')).toHaveText("Lakebase");
  await expect(page.locator('[data-layer="surface"] .lg-source')).toHaveText("Lakebase");
  await expect(page.locator("[data-fallback-prompt]")).toHaveCount(0);
});

test("an engine that lacks a tileset: the map says what is wrong and asks; filling the gaps turns the fallback on and the strip says so", async ({ page }) => {
  await lack(page, "rt:naip");
  await openWithPhoto(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
  await choose(page, "rt");
  const prompt = page.locator("[data-fallback-prompt]");
  await expect(prompt).toBeVisible();
  await expect(prompt).toContainText("Lakehouse RT has no naip tileset");
  await expect(prompt).toContainText("The map shows only what Lakehouse RT served.");
  await expect(page.locator('[data-layer="imagery"] .lg-source')).toContainText("no tiles");
  // the slope tileset is in the engine: it still comes from it, and nothing fell back
  await expect(page.locator('[data-layer="slope"] .lg-source')).toHaveText("Lakehouse RT");
  await expect(page.locator(".eb-strip")).toHaveCount(0);
  await prompt.getByRole("button", { name: "Fill the gaps from the Volume (PMTiles)" }).click();
  await ready(page);
  await expect(prompt).toHaveCount(0);
  const strip = page.locator(".eb-strip");
  await expect(strip).toBeVisible();
  await expect(strip).toContainText("Fell back to Volume");
  await expect(strip).toContainText("not in the engine's table");
  await expect(page.locator('[data-layer="imagery"] .lg-source')).toHaveText("Volume (fallback)");
  await expect(page.locator(".eb-counts")).toContainText("Volume (fallback)");
});

test("waiting keeps the engine and shows a chip; another engine clears the message", async ({ page }) => {
  await lack(page, "rt:naip");
  await openWithPhoto(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
  await choose(page, "rt");
  await page.getByRole("button", { name: "Wait for Lakehouse RT" }).click();
  await expect(page.locator("[data-fallback-prompt]")).toHaveCount(0);
  await expect(page.locator("[data-fallback-chip]")).toContainText("Lakehouse RT:");
  await expect(page.locator("[data-engine-badge]")).toHaveAttribute("data-source", "rt");
  await expect(page.locator('[data-layer="imagery"] .lg-source')).toContainText("no tiles");
  // the other engine has the tileset: choosing it is one click, and the chip of the first is gone
  await choose(page, "dbsql");
  await expect(page.locator("[data-fallback-chip]")).toHaveCount(0);
  await expect(page.locator('[data-layer="imagery"] .lg-source')).toHaveText("DBSQL");
});

for (const [reason, set, words] of [
  ["slow", "rt=3000", "is slow here"],
  ["error", "fail=rt", "is unavailable"],
] as const) {
  test(`${reason} engine: the message says so, with the engine named, and offers the three choices`, async ({ page }) => {
    await page.request.get(`/dev/engine?${set}`);
    await page.request.post("/api/admin/cache/clear");
    try {
      await openWithPhoto(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
      await choose(page, "rt");
      const prompt = page.locator("[data-fallback-prompt]");
      await expect(prompt).toBeVisible({ timeout: 20_000 });
      await expect(prompt).toContainText(`Lakehouse RT ${words}`);
      for (const b of ["Wait for Lakehouse RT", "Fill the gaps from the Volume (PMTiles)", "Use DBSQL"]) await expect(prompt.getByRole("button", { name: b })).toBeVisible();
    } finally {
      await page.request.get("/dev/engine?rt=25&fail=none");
      await page.request.post("/api/admin/cache/clear");
    }
  });
}

test("the badge opens the card of what it takes to connect, with the live values of the app", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-tiles"), recorded: false });
  await choose(page, "dbsql");
  await page.locator(".eb-main").click();
  const card = page.getByRole("dialog");
  await expect(card).toContainText("How the map connects: DBSQL");
  await expect(card).toContainText("0123456789abcdef");
  await expect(card).toContainText("SELECT tile, tile_type FROM");
  await expect(card).toContainText("RUNNING");
  await card.getByRole("button", { name: "Lakebase" }).click();
  await expect(card).toContainText("ep-fixture.database.us-west-2.cloud.databricks.com");
  await expect(card).toContainText("tiles_mvt_sync");
  await expect(card).not.toContainText("00000000-1111-4222-8333-444444444444");
  await page.keyboard.press("Escape");
  await expect(card).toHaveCount(0);
});

for (const theme of THEMES) {
  test(`the message and the chip are axe clean, ${theme} theme`, async ({ page }) => {
    await lack(page, "rt:naip");
    await openWithPhoto(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1", theme });
    await choose(page, "rt");
    await expect(page.locator("[data-fallback-prompt]")).toBeVisible();
    const serious = (await new AxeBuilder({ page }).include(".engine-badge").analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(serious.map((v) => `${v.id}: ${v.nodes.map((n) => n.target.join(" ")).join(", ")}`)).toEqual([]);
    await page.getByRole("button", { name: "Wait for Lakehouse RT" }).click();
    await expect(page.locator("[data-fallback-chip]")).toBeVisible();
    const chip = (await new AxeBuilder({ page }).include(".engine-badge").analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(chip.map((v) => v.id)).toEqual([]);
  });
}

// A warehouse that is starting is said so on the badge, instead of "tiles still slow": the fake workspace answers STARTING, the fake engine is slower than the
// route's 1.5 s, and then both come up. The seconds count, the words are whole at the smallest stage, and coming up is said as ready.
test("a starting warehouse: the chip says what DBSQL is waiting on, counts the seconds, and says ready when it is up and the tiles land", async ({ page }) => {
  test.setTimeout(150_000);
  await page.setViewportSize({ width: 1280, height: 720 });
  await page.request.get("/dev/warehouse?dbsql=STARTING");
  await page.request.get("/dev/engine?dbsql=3000");
  await page.request.post("/api/admin/cache/clear");
  try {
    await openWithPhoto(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
    await choose(page, "dbsql");
    const prompt = page.locator("[data-fallback-prompt]");
    await expect(prompt).toBeVisible({ timeout: 30_000 });
    await expect(prompt).toContainText("DBSQL is slow here");
    await prompt.getByRole("button", { name: "Wait for DBSQL" }).click();
    const chip = page.locator("[data-fallback-chip]");
    await expect(chip).toContainText("DBSQL: the warehouse is starting, waiting on its first answer · ", { timeout: 20_000 });
    await expect(chip).toHaveAttribute("data-wait", "starting");
    const words = /^DBSQL: the warehouse is starting, waiting on its first answer · (?:(\d+) min )?(\d+) s \((\d+) tiles? waiting\)$/;
    const seconds = async (): Promise<number> => {
      const m = words.exec((await chip.textContent()) ?? "");
      if (!m) throw new Error(`the chip says "${await chip.textContent()}"`);
      return Number(m[1] ?? 0) * 60 + Number(m[2]);
    };
    const first = await seconds();
    await expect.poll(seconds, { timeout: 15_000, message: "the seconds count" }).toBeGreaterThan(first + 1);
    // the words are whole: nothing of the chip or the badge is cut or out of the window
    const cut = await page.evaluate(() => {
      const out: string[] = [];
      for (const el of document.querySelectorAll<HTMLElement>(".engine-badge, .eb-chip, .eb-main")) {
        const r = el.getBoundingClientRect();
        if (el.scrollWidth > el.clientWidth + 1) out.push(`${el.className}: scrollWidth ${el.scrollWidth} > clientWidth ${el.clientWidth}`);
        if (r.left < 0 || r.right > window.innerWidth) out.push(`${el.className} is off the window`);
      }
      return out;
    });
    expect(cut).toEqual([]);
    await page.screenshot({ path: `/tmp/strata-engine-wait-1280.png`, clip: { x: 0, y: 0, width: 1280, height: 260 } });
    // it comes up: the fake workspace says RUNNING and the engine answers fast; the next ask for the slow tiles lands them
    await page.request.get("/dev/warehouse?reset=1");
    await page.request.get("/dev/engine?dbsql=120");
    await page.request.post("/api/admin/cache/clear");
    // the map asks again for every tile that timed out, the basin's vector tiles with the rest, and they all land: ready
    await expect(chip).toHaveText("DBSQL: ready, all tiles served", { timeout: 90_000 });
    await expect(chip).toHaveAttribute("data-state", "served");
  } finally {
    await page.request.get("/dev/warehouse?reset=1");
    await page.request.get("/dev/engine?dbsql=120");
    await page.request.post("/api/admin/cache/clear");
  }
});

// The retry of tiles that timed out is asked while the map keeps drawing: a raster tile that is being asked again has no picture yet, and drawing it threw
// "Cannot read properties of undefined (reading 'bind')" on a cold DBSQL. The engine answers the retry slowly (under the route's 1.5 s) so the tiles are in
// flight for a while, and the map is made to draw all through.
test("asking again for the DBSQL tiles that timed out throws nothing while the map draws, and every tile lands", async ({ page }) => {
  test.setTimeout(150_000);
  await page.setViewportSize({ width: 1280, height: 720 });
  await page.request.get("/dev/warehouse?dbsql=STARTING");
  await page.request.get("/dev/engine?dbsql=3000");
  await page.request.post("/api/admin/cache/clear");
  const thrown: string[] = [];
  page.on("pageerror", (e) => thrown.push(e.message));
  try {
    await openWithPhoto(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
    await choose(page, "dbsql");
    const prompt = page.locator("[data-fallback-prompt]");
    await expect(prompt).toBeVisible({ timeout: 30_000 });
    await prompt.getByRole("button", { name: "Wait for DBSQL" }).click();
    const chip = page.locator("[data-fallback-chip]");
    await expect(chip).toContainText("the warehouse is starting", { timeout: 30_000 });
    // the map draws all the time from here on
    await page.evaluate(() => {
      const m = (window as unknown as { __strataMap: { triggerRepaint(): void } }).__strataMap;
      window.setInterval(() => m.triggerRepaint(), 15);
    });
    // the warehouse is up and answers every tile in a second: the next ask for the tiles that timed out is in flight for that long
    await page.request.get("/dev/warehouse?reset=1");
    await page.request.get("/dev/engine?dbsql=1000");
    await page.request.post("/api/admin/cache/clear");
    await expect(chip).toHaveText("DBSQL: ready, all tiles served", { timeout: 90_000 });
    expect(thrown).toEqual([]);
  } finally {
    await page.request.get("/dev/warehouse?reset=1");
    await page.request.get("/dev/engine?dbsql=120");
    await page.request.post("/api/admin/cache/clear");
  }
});

// What the presenter is waiting on is what the map shows: the tiles of a part of the map that was left (a pan, a zoom) are not waited on, and the clock and
// the count follow the view the presenter is in. Ready is said when the engine is up and the tiles of the view they are in have landed.
test("a pan away during the wait drops the tiles left behind from the count, and the chip still reaches ready", async ({ page }) => {
  test.setTimeout(150_000);
  await page.setViewportSize({ width: 1280, height: 720 });
  await page.request.get("/dev/warehouse?dbsql=STARTING");
  await page.request.get("/dev/engine?dbsql=3000");
  await page.request.post("/api/admin/cache/clear");
  type Hook = { unserved(s: string): { tileset: string; key: string }[]; subscribe(cb: () => void): () => void };
  try {
    await openWithPhoto(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
    await choose(page, "dbsql");
    const prompt = page.locator("[data-fallback-prompt]");
    await expect(prompt).toBeVisible({ timeout: 30_000 });
    await prompt.getByRole("button", { name: "Wait for DBSQL" }).click();
    const chip = page.locator("[data-fallback-chip]");
    const waiting = async (): Promise<number> => Number(/\((\d+) tiles? waiting\)/.exec((await chip.textContent()) ?? "")?.[1] ?? NaN);
    await expect(chip).toContainText("the warehouse is starting", { timeout: 30_000 });
    // let the whole view time out, then note what is waited on
    await expect.poll(async () => {
      const a = await waiting();
      await page.waitForTimeout(2500);
      return a === (await waiting());
    }, { timeout: 30_000 }).toBe(true);
    const before = await waiting();
    expect(before).toBeGreaterThan(10);
    // what the page is waiting on, as it changes, from now on
    await page.evaluate(() => {
      const t = (window as unknown as { __strataTelemetry: Hook }).__strataTelemetry;
      const seen: number[] = [];
      (window as unknown as { __waits: number[] }).__waits = seen;
      t.subscribe(() => seen.push(t.unserved("dbsql").length));
    });
    const old = await page.evaluate(() => (window as unknown as { __strataTelemetry: Hook }).__strataTelemetry.unserved("dbsql").map((g) => `${g.tileset}/${g.key}`));
    // the presenter pans to a part of the map that shares no tile with the one they left
    await page.evaluate(() => {
      const m = (window as unknown as { __strataMap: { getCenter(): { lng: number; lat: number }; jumpTo(o: object): void } }).__strataMap;
      const c = m.getCenter();
      m.jumpTo({ center: [c.lng + 0.6, c.lat] });
    });
    // the tiles left behind are gone at once: the count dips below what it was before the new view's own tiles are slow
    await expect.poll(() => page.evaluate(() => Math.min(...((window as unknown as { __waits: number[] }).__waits.length ? (window as unknown as { __waits: number[] }).__waits : [Infinity])))).toBeLessThan(before);
    const dip = await page.evaluate(() => Math.min(...(window as unknown as { __waits: number[] }).__waits));
    // and none of them is waited on again
    await expect.poll(async () => (await page.evaluate(() => (window as unknown as { __strataTelemetry: Hook }).__strataTelemetry.unserved("dbsql").map((g) => `${g.tileset}/${g.key}`))).filter((k) => old.includes(k)).length).toBe(0);
    // the new view's own tiles are slow too, and are waited on: the count is of the view the presenter is in
    await expect.poll(() => chip.textContent().then(() => waiting()).catch(() => NaN), { timeout: 30_000 }).toBeGreaterThan(0);
    await expect.poll(async () => {
      const a = await waiting();
      await page.waitForTimeout(2500);
      return a === (await waiting());
    }, { timeout: 30_000 }).toBe(true);
    console.log(`waiting before the pan: ${before}, lowest right after it: ${dip}, then for the new view: ${await waiting()}`);
    // it comes up: the tiles of the new view land, and only then is it ready
    await page.request.get("/dev/warehouse?reset=1");
    await page.request.get("/dev/engine?dbsql=120");
    await page.request.post("/api/admin/cache/clear");
    await expect(chip).toHaveText("DBSQL: ready, all tiles served", { timeout: 90_000 });
  } finally {
    await page.request.get("/dev/warehouse?reset=1");
    await page.request.get("/dev/engine?dbsql=120");
    await page.request.post("/api/admin/cache/clear");
  }
});
