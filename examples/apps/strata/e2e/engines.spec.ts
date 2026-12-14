// The map names what serves it, for each engine, and says when the Volume stood in. Run live against the fixture server's fake engines (not the recording):
// every tile of a layer an engine holds must come from that engine, with no fallback; an engine made to lack a tileset shows the fallback in words.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, ready } from "./helpers";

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

for (const engine of ["dbsql", "rt"] as const) {
  test(`${engine}: every raster layer of the lease is served by the engine itself, and the map says so`, async ({ page }) => {
    await openApp(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
    const seen = watchSources(page, engine);
    await choose(page, engine);
    await expect.poll(() => seen.size, { timeout: 30_000 }).toBeGreaterThanOrEqual(2);
    for (const [tileset, sources] of seen) expect([...sources], `${engine} ${tileset}`).toEqual([engine]);
    const badge = page.locator("[data-engine-badge]");
    await expect(badge).toHaveAttribute("data-source", engine);
    await expect(badge).toHaveAttribute("data-state", "ok");
    await expect(page.locator(".eb-strip")).toHaveCount(0);
    // each tile layer of the legend says what serves it
    const label = engine === "rt" ? "Lakehouse RT" : "DBSQL";
    await expect(page.locator('[data-layer="imagery"] .lg-source')).toHaveText(label);
    await expect(page.locator('[data-layer="slope"] .lg-source')).toHaveText(label);
    await expect(page.locator(".eb-counts")).toContainText(label);
  });
}

test("lakebase: the basin tile's wells are made by Postgres and the rest of the tile is the Volume's", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-tiles"), recorded: false, query: "e2e=1" });
  await choose(page, "lakebase");
  await expect(page.locator("[data-engine-badge]")).toHaveAttribute("data-source", "lakebase");
  await expect.poll(async () => Number(await page.locator("[data-engine-badge]").getAttribute("data-asked")), { timeout: 30_000 }).toBeGreaterThan(0);
  await expect(page.locator(".eb-counts")).toContainText("Lakebase");
  await expect(page.locator('[data-layer="wells"] .lg-source')).toHaveText("Lakebase");
  await expect(page.locator('[data-layer="surface"] .lg-source')).toHaveText("Volume");
});

test("an engine that lacks a tileset: the map says it fell back to the Volume, in words, and the layer says so", async ({ page }) => {
  await lack(page, "rt:naip");
  await openApp(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
  await choose(page, "rt");
  const strip = page.locator(".eb-strip");
  await expect(strip).toBeVisible();
  await expect(strip).toContainText("Fell back to Volume");
  await expect(strip).toContainText("not in the engine's table");
  await expect(strip).toContainText("naip");
  await expect(page.locator("[data-engine-badge]")).toHaveAttribute("data-state", "fallback");
  await expect(page.locator('[data-layer="imagery"] .lg-source')).toHaveText("Volume (fallback)");
  // the slope tileset is in the engine: it still comes from it
  await expect(page.locator('[data-layer="slope"] .lg-source')).toHaveText("Lakehouse RT");
  await expect(page.locator(".eb-counts")).toContainText("Volume (fallback)");
});

test("with the fallback off the Volume does not stand in: the gap shows, and it says so", async ({ page }) => {
  await lack(page, "rt:naip");
  await openApp(page, { hash: hashOf("ras-tiles"), recorded: false, query: "e2e=1" });
  await choose(page, "rt");
  await page.getByRole("switch", { name: /Fallback/ }).click();
  await expect(page.getByRole("switch", { name: /Fallback/ })).toHaveAttribute("aria-checked", "false");
  await ready(page);
  await expect(page.locator(".eb-off")).toHaveText("fallback off");
  await expect(page.locator('[data-layer="imagery"] .lg-source')).toContainText("no tiles");
  await expect(page.locator(".eb-strip")).toContainText("No tile from Lakehouse RT");
  // and back on: the Volume serves it again
  await page.getByRole("switch", { name: /Fallback/ }).click();
  await ready(page);
  await expect(page.locator('[data-layer="imagery"] .lg-source')).toHaveText("Volume (fallback)");
});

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
  await expect(card).toContainText("ST_AsMVT");
  await expect(card).not.toContainText("00000000-1111-4222-8333-444444444444");
  await page.keyboard.press("Escape");
  await expect(card).toHaveCount(0);
});
