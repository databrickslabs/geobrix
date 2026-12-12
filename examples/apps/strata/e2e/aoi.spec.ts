// The two-lease switch, in recorded mode: the stats read the precomputed table for the chosen lease, the map flies to it,
// and the screening report goes by the lease's name. The answers come from the committed recording.
import { expect, test } from "@playwright/test";
import { openApp, ready, watch } from "./helpers";

const centre = async (page: import("@playwright/test").Page) => (await page.locator(".map-layer").getAttribute("data-center"))!.split(",").map(Number);

test("the raster stats follow the lease: nearly flat on the basin floor, steep at the escarpment, and the map flies there", async ({ page }) => {
  const w = watch(page);
  const hits: string[] = [];
  page.on("response", (r) => {
    if (r.url().includes("/api/analytics/query/aoi_stats_preset") && r.headers()["x-strata-recorded"] === "hit") hits.push(r.url());
  });
  await openApp(page, { hash: "#raster/2" });
  const values = page.locator(".aoi-stats .stat-value");
  await expect(values.first()).toHaveText("0.6 acres");
  const [lon0, lat0] = await centre(page);
  expect(lon0).toBeCloseTo(-103.645, 3);
  expect(lat0).toBeCloseTo(31.9825, 3);

  await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
  await expect(page.locator('.aoi-opt[data-aoi="escarpment"]')).toHaveAttribute("aria-pressed", "true");
  await expect(values.first()).toHaveText("904.7 acres");
  await expect.poll(async () => (await centre(page))[0]).toBeCloseTo(-104.6, 2);
  expect((await centre(page))[1]).toBeCloseTo(31.5975, 2);
  expect(hits.length).toBeGreaterThanOrEqual(2);

  await page.locator('.aoi-opt[data-aoi="hero"]').click();
  await expect(values.first()).toHaveText("0.6 acres");
  await ready(page);
  expect(w.errors, "console errors").toEqual([]);
});

test("the engine step has the switch too, and the report says which lease it ran for", async ({ page }) => {
  await openApp(page, { hash: "#engines/1" });
  await expect(page.locator('.aoi-opt[data-aoi="hero"]')).toHaveAttribute("aria-pressed", "true");
  await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
  await page.locator("button.btn", { hasText: /Run the report/ }).click();
  await expect(page.locator(".engine-dbsql .engine-big")).toContainText("Lease B: escarpment");
  // The escarpment lease has 2 wells: the first metric of its report is the count.
  await expect(page.locator(".engine-dbsql .metric-list li").first()).toHaveText(/wells total\s*2$/);
});

test("the simulated users and the wells layer follow the lease", async ({ page }) => {
  const bursts: string[] = [];
  page.on("request", (r) => {
    if (r.url().endsWith("/api/engines/burst")) bursts.push(r.postData() ?? "");
  });
  await openApp(page, { hash: "#engines/1" });
  await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
  await expect(page.locator(".engine-rt")).toContainText("inside Lease B: escarpment");
  await page.locator("button.btn", { hasText: /Start the burst/ }).click();
  await expect.poll(() => bursts.length).toBe(1);
  expect(JSON.parse(bursts[0])).toMatchObject({ aoi_name: "escarpment" });

  // The engine map: the camera is on the lease, and the wells layer holds the lease's 2 wells (the hero area has 318).
  await page.evaluate(() => (window.location.hash = "#engines/2"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "eng-tiles");
  await expect.poll(async () => Number((await page.locator(".map-layer").getAttribute("data-center"))!.split(",")[0])).toBeCloseTo(-104.6, 2);
  await expect(page.locator(".map-layer")).toHaveAttribute("data-zoom", "12");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-wells", "2");

  await page.evaluate(() => (window.location.hash = "#engines/1"));
  await page.locator('.aoi-opt[data-aoi="hero"]').click();
  await page.evaluate(() => (window.location.hash = "#engines/2"));
  await expect(page.locator(".map-layer")).toHaveAttribute("data-wells", "318");
});

test("the choice carries from the stats step to the engine step", async ({ page }) => {
  await openApp(page, { hash: "#raster/2" });
  await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
  await expect(page.locator(".aoi-stats .stat-value").first()).toHaveText("904.7 acres");
  for (const hash of ["#telemetry/0", "#engines/1"]) await page.evaluate((h) => (window.location.hash = h), hash);
  await expect(page.locator(".app")).toHaveAttribute("data-step", "eng-compare");
  await expect(page.locator('.aoi-opt[data-aoi="escarpment"]')).toHaveAttribute("aria-pressed", "true");
});
