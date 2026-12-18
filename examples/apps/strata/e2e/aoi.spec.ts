// The two-lease switch, in recorded mode: the stats read the precomputed table for the chosen lease, the map flies to it,
// and the screening report goes by the lease's name. The answers come from the committed recording.
import { expect, test } from "@playwright/test";
import { aoiFacts, openApp, overflows, ready, watch } from "./helpers";

const HERO = aoiFacts("hero");
const LEASE_B = aoiFacts("escarpment");

const centre = async (page: import("@playwright/test").Page) => (await page.locator(".map-layer").getAttribute("data-center"))!.split(",").map(Number);

test("the raster stats open on the steep lease, follow the lease chosen, and the map flies there", async ({ page }) => {
  const w = watch(page);
  const hits: string[] = [];
  page.on("response", (r) => {
    if (r.url().includes("/api/analytics/query/aoi_stats_preset") && r.headers()["x-strata-recorded"] === "hit") hits.push(r.url());
  });
  await openApp(page, { hash: "#raster/imagery-and-slope" });
  const values = page.locator(".aoi-stats .stat-value");
  // The step is about the escarpment, where the ground is steep: it comes up on Lease B.
  await expect(page.locator('.aoi-opt[data-aoi="escarpment"]')).toHaveAttribute("aria-pressed", "true");
  await expect(values.first()).toHaveText(LEASE_B.steepAcres);
  await expect.poll(async () => (await centre(page))[0]).toBeCloseTo(LEASE_B.centre[0], 2);
  expect((await centre(page))[1]).toBeCloseTo(LEASE_B.centre[1], 2);

  await page.locator('.aoi-opt[data-aoi="hero"]').click();
  await expect(page.locator('.aoi-opt[data-aoi="hero"]')).toHaveAttribute("aria-pressed", "true");
  await expect(values.first()).toHaveText(HERO.steepAcres);
  await expect.poll(async () => (await centre(page))[0]).toBeCloseTo(HERO.centre[0], 2);
  expect((await centre(page))[1]).toBeCloseTo(HERO.centre[1], 2);
  await expect.poll(() => hits.length).toBeGreaterThanOrEqual(2);

  await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
  await expect(values.first()).toHaveText(LEASE_B.steepAcres);
  await ready(page);
  expect(w.errors, "console errors").toEqual([]);
});

test("the engine step has the switch too, and the report says which lease it ran for", async ({ page }) => {
  await openApp(page, { hash: "#engines/engine-compare" });
  await expect(page.locator('.aoi-opt[data-aoi="hero"]')).toHaveAttribute("aria-pressed", "true");
  await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
  await page.locator("button.btn", { hasText: /Run the report/ }).click();
  await expect(page.locator(".engine-dbsql .engine-big")).toContainText("Lease B: Pecos breaks");
  // The first metric of the report is the count of wells in the lease.
  await expect(page.locator(".engine-dbsql .metric-list li").first()).toHaveText(new RegExp(`wells total\\s*${LEASE_B.wells.toLocaleString("en-US")}$`));
});

test("the simulated users and the wells layer follow the lease", async ({ page }) => {
  const bursts: string[] = [];
  page.on("request", (r) => {
    if (r.url().endsWith("/api/engines/burst")) bursts.push(r.postData() ?? "");
  });
  await openApp(page, { hash: "#engines/engine-compare" });
  await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
  await expect(page.locator(".engine-rt")).toContainText("inside Lease B: Pecos breaks");
  await page.locator("button.btn", { hasText: /Start the burst/ }).click();
  await expect.poll(() => bursts.length).toBe(1);
  expect(JSON.parse(bursts[0])).toMatchObject({ aoi_name: "escarpment" });

  // The engine map: the camera is on the lease, and the wells layer holds the lease's wells.
  await page.evaluate(() => (window.location.hash = "#engines/engine-tiles"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "eng-tiles");
  await expect.poll(async () => Number((await page.locator(".map-layer").getAttribute("data-center"))!.split(",")[0])).toBeCloseTo(LEASE_B.centre[0], 2);
  await expect(page.locator(".map-layer")).toHaveAttribute("data-zoom", "12");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-wells", String(LEASE_B.wells));

  await page.evaluate(() => (window.location.hash = "#engines/engine-compare"));
  await page.locator('.aoi-opt[data-aoi="hero"]').click();
  await page.evaluate(() => (window.location.hash = "#engines/engine-tiles"));
  await expect(page.locator(".map-layer")).toHaveAttribute("data-wells", String(HERO.wells));
});

test("the choice carries from the stats step to the engine step", async ({ page }) => {
  await openApp(page, { hash: "#raster/imagery-and-slope" });
  await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
  await expect(page.locator(".aoi-stats .stat-value").first()).toHaveText(LEASE_B.steepAcres);
  for (const hash of ["#telemetry/zerobus", "#engines/engine-compare"]) await page.evaluate((h) => (window.location.hash = h), hash);
  await expect(page.locator(".app")).toHaveAttribute("data-step", "eng-compare");
  await expect(page.locator('.aoi-opt[data-aoi="escarpment"]')).toHaveAttribute("aria-pressed", "true");
});

// The draw tool: click corners on the map beside the lease switch, double-click to finish. The drawn area has no recording, so
// it needs live mode; the dev server answers live with its stand-in engines.
test.describe("drawing an area", () => {
  const corners = [[560, 200], [940, 200], [940, 440]] as const;
  const last = [560, 440] as const;

  async function drawLease(page: import("@playwright/test").Page) {
    await page.locator("[data-draw]").click();
    await expect(page.locator("[data-draw]")).toHaveAttribute("aria-pressed", "true");
    for (const [x, y] of corners) await page.mouse.click(x, y);
    await page.mouse.dblclick(last[0], last[1]);
    await expect(page.locator('.aoi-opt[data-aoi="drawn"]')).toHaveAttribute("aria-pressed", "true");
  }

  test("a drawn area becomes the AOI, reads live, and the arrows do not step while drawing", async ({ page }) => {
    const w = watch(page);
    const bodies: { url: string; body: string }[] = [];
    page.on("request", (r) => {
      if (r.method() === "POST" && /\/api\/engines\/(screen|burst)$/.test(r.url())) bodies.push({ url: r.url(), body: r.postData() ?? "" });
    });
    await page.request.get("/dev/engine?screen=2500");
    await openApp(page, { hash: "#raster/imagery-and-slope" });
    await page.locator('.map-layer[data-map-ready="1"]').waitFor({ state: "attached" });

    // While drawing the arrows belong to the map: the step stays; Esc ends the drawing and keeps nothing.
    await page.locator("[data-draw]").click();
    await page.keyboard.press("ArrowRight");
    await page.keyboard.press("PageDown");
    await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-tiles");
    await page.keyboard.press("Escape");
    await expect(page.locator("[data-draw]")).toHaveAttribute("aria-pressed", "false");
    await expect(page.locator('.aoi-opt[data-aoi="drawn"]')).toHaveCount(0);

    await drawLease(page);
    const [lon, lat] = (await page.locator(".map-layer").getAttribute("data-center"))!.split(",").map(Number);
    expect(lon).not.toBeCloseTo(HERO.centre[0], 2);
    expect(Number.isFinite(lat)).toBe(true);
    await expect(page.locator(".aoi-note")).toContainText("A drawn area needs live mode");
    await expect(page.locator(".stat-grid")).toHaveCount(0);
    // The leases still work in recorded mode.
    await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
    await expect(page.locator(".aoi-stats .stat-value").first()).toHaveText(LEASE_B.steepAcres);
    await page.locator('.aoi-opt[data-aoi="drawn"]').click();

    // The engine step with the longest note (recorded mode, drawn area) still fits the stage.
    await page.evaluate(() => (window.location.hash = "#engines/engine-compare"));
    await expect(page.locator(".app")).toHaveAttribute("data-step", "eng-compare");
    await ready(page);
    await expect(page.locator(".aoi-note")).toContainText("needs live mode");
    expect(await overflows(page)).toEqual([]);
    await page.evaluate(() => (window.location.hash = "#raster/imagery-and-slope"));
    await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-tiles");

    // Live mode: the report reads the rasters live and says so while it runs.
    await page.keyboard.press("r");
    await expect(page.getByRole("switch", { name: "Live" })).toBeVisible();
    await expect(page.locator(".aoi-note", { hasText: "needs live mode" })).toHaveCount(0);
    await page.evaluate(() => (window.location.hash = "#engines/engine-compare"));
    await expect(page.locator(".app")).toHaveAttribute("data-step", "eng-compare");
    await expect(page.locator('.aoi-opt[data-aoi="drawn"]')).toHaveAttribute("aria-pressed", "true");
    // The drawn area's rows fit the stage: no scrollbar.
    await ready(page);
    expect(await overflows(page)).toEqual([]);
    await page.locator("button.btn", { hasText: /Run the report/ }).click();
    await expect(page.locator(".engine-dbsql")).toContainText("Reading the rasters live for a drawn area: about 15 s");
    await expect(page.locator(".engine-dbsql progress")).toBeVisible();
    await expect(page.locator(".engine-dbsql .engine-big")).toContainText("Drawn area");
    const screen = bodies.find((b) => b.url.endsWith("/screen"))!;
    expect(JSON.parse(screen.body)).toEqual({ aoi_wkt: expect.stringMatching(/^POLYGON\(\(/) });

    // The burst follows the drawn area too.
    await expect(page.locator(".engine-rt")).toContainText("inside the drawn area");
    await page.locator("button.btn", { hasText: /Start the burst/ }).click();
    await expect.poll(() => bodies.some((b) => b.url.endsWith("/burst"))).toBe(true);
    expect(JSON.parse(bodies.find((b) => b.url.endsWith("/burst"))!.body)).toMatchObject({ aoi_wkt: expect.stringMatching(/^POLYGON\(\(/) });
    expect(JSON.parse(bodies.find((b) => b.url.endsWith("/burst"))!.body)).not.toHaveProperty("aoi_name");

    // The agent's lease question has no button for a drawn area, and names the lease again once one is picked.
    await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
    await page.evaluate(() => (window.location.hash = "#agent/genie"));
    await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-genie");
    await page.locator("button.btn", { hasText: /Ask it for this lease/ }).click();
    await expect(page.locator(".agent textarea")).toHaveValue("New pads on Lease B: Pecos breaks since 2012 with no well within 100 m, and how far is each from the nearest pipeline?");
    await page.request.get("/dev/engine?screen=900");
    expect(w.errors, "console errors").toEqual([]);
  });

  test("the keys: Enter on the focused button is the button's, the drawer keeps its Esc, and the states fit the stage", async ({ page }) => {
    await openApp(page, { hash: "#raster/imagery-and-slope" });
    await page.locator('.map-layer[data-map-ready="1"]').waitFor({ state: "attached" });
    // From the keyboard: Enter on the button starts the tool, and Enter again is the button's (it stops), not "finish".
    await page.locator("[data-draw]").focus();
    await page.keyboard.press("Enter");
    await expect(page.locator("[data-draw]")).toHaveAttribute("aria-pressed", "true");
    // The cards let the mouse through to the map only while drawing.
    await expect(page.locator(".app")).toHaveAttribute("data-drawing", "1");
    expect(await page.evaluate(() => getComputedStyle(document.querySelector(".stage-panel.over-map .panel-head")!).pointerEvents)).toBe("none");
    // The drawing-in-progress state, with its hint, fits the stage.
    await page.mouse.click(700, 250);
    await expect(page.locator(".aoi-note")).toContainText("Click corners");
    await ready(page);
    expect(await overflows(page)).toEqual([]);
    // The drawer takes the first Esc; the drawing is still on; the next Esc cancels it.
    await page.keyboard.press("u");
    await expect(page.locator("dialog.hood-sheet")).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(page.locator("dialog.hood-sheet")).not.toBeVisible();
    await expect(page.locator("[data-draw]")).toHaveAttribute("aria-pressed", "true");
    await page.keyboard.press("Escape");
    await expect(page.locator("[data-draw]")).toHaveAttribute("aria-pressed", "false");
    await expect(page.locator(".app")).not.toHaveAttribute("data-drawing", "1");
    expect(await page.evaluate(() => getComputedStyle(document.querySelector(".stage-panel.over-map .panel-head")!).pointerEvents)).toBe("auto");
    // A refused outline (a bow tie) says why, and still fits.
    await page.locator("[data-draw]").click();
    await page.mouse.click(520, 200);
    await page.mouse.click(920, 420);
    await page.mouse.click(920, 200);
    await page.mouse.dblclick(520, 420);
    await expect(page.locator(".aoi-note")).toContainText("The outline crosses itself");
    await ready(page);
    expect(await overflows(page)).toEqual([]);
    // Picking a lease forgets the refusal.
    await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
    await expect(page.locator(".aoi-note")).toHaveCount(0);
  });

  test("on the engine map the caption and the overlay card let corners through to the map", async ({ page }) => {
    await openApp(page, { hash: "#engines/engine-tiles" });
    await page.locator('.map-layer[data-map-ready="1"]').waitFor({ state: "attached" });
    await page.locator("[data-draw]").click();
    // One corner under the overlay card (top right), one under the caption (bottom left), and two on the open map.
    for (const [x, y, over] of [[1240, 110, true], [1000, 420, false], [150, 600, true]] as const) {
      const hit = await page.evaluate(
        ([px, py]) => [...document.querySelectorAll(".aoi-overlay, .caption")].some((c) => {
          const r = c.getBoundingClientRect();
          return px >= r.left && px <= r.right && py >= r.top && py <= r.bottom;
        }),
        [x, y],
      );
      expect(hit, `the point ${x},${y} over a card`).toBe(over);
      await page.mouse.click(x, y);
    }
    await page.mouse.dblclick(300, 300);
    await expect(page.locator('.aoi-opt[data-aoi="drawn"]')).toHaveAttribute("aria-pressed", "true");
    await page.locator(".aoi-overlay [data-clear]").click();
  });

  test("the engine map shows the drawn area's wells and the draw tool", async ({ page }) => {
    await openApp(page, { hash: "#engines/engine-tiles" });
    await page.locator('.map-layer[data-map-ready="1"]').waitFor({ state: "attached" });
    await expect(page.locator(".aoi-overlay [data-draw]")).toBeVisible();
    await drawLease(page);
    await expect(page.locator(".map-layer")).toHaveAttribute("data-zoom", "12");
    await expect(page.locator(".aoi-overlay [data-clear]")).toBeVisible();
    await page.locator(".aoi-overlay [data-clear]").click();
    await expect(page.locator('.aoi-opt[data-aoi="drawn"]')).toHaveCount(0);
  });
});

// The stats step frames the slope country between Red Bluff Reservoir and Lease B: the lease whole and clear of the card and the legend, the lake showing past the card and its scrim
// (the dark that fades out beside the card), the zoom where the photo is drawn. The box is in acts.yaml; this holds it to the stage sizes of the talk, for either lease. On the wide
// stage the box reaches the west shore of the lake's southern bulb; on the narrow one the lake is its eastern part.
for (const stage of [{ width: 1280, height: 720 }, { width: 1920, height: 1080 }] as const) {
  for (const lease of ["escarpment", "hero"] as const) {
    test(`the stats step shows ${lease === "hero" ? "Lease A" : "Lease B"} whole, clear of the card and the legend, with the lake to its west, at ${stage.width} wide`, async ({ page }) => {
      await page.setViewportSize(stage);
      await openApp(page, { hash: "#raster/imagery-and-slope", query: "e2e=1" });
      await page.locator('.map-layer[data-map-ready="1"]').waitFor({ state: "attached" });
      await page.locator(`.aoi-opt[data-aoi="${lease}"]`).click();
      await page.waitForFunction(() => !!(window as unknown as { __strataMap?: { isMoving(): boolean } }).__strataMap && !(window as unknown as { __strataMap: { isMoving(): boolean } }).__strataMap.isMoving());
      await page.waitForTimeout(1200);
      await page.waitForFunction(() => !(window as unknown as { __strataMap: { isMoving(): boolean } }).__strataMap.isMoving());
      const g = await page.evaluate((box) => {
        const m = (window as unknown as { __strataMap: { project(p: number[]): { x: number; y: number }; getZoom(): number; getCanvas(): HTMLCanvasElement } }).__strataMap;
        const cv = m.getCanvas().getBoundingClientRect();
        const corners = [[box.w, box.s], [box.e, box.s], [box.e, box.n], [box.w, box.n]].map((p) => m.project(p));
        const xs = corners.map((p) => p.x + cv.left);
        const ys = corners.map((p) => p.y + cv.top);
        const legend = document.querySelector(".map-legend")!.getBoundingClientRect();
        let card = 0;
        for (const el of document.querySelectorAll(".stage-panel.over-map .panel-head, .stage-panel.over-map .panel-body")) {
          const r = el.getBoundingClientRect();
          if (r.width > 0) card = Math.max(card, r.right);
        }
        return { x0: Math.min(...xs), x1: Math.max(...xs), y0: Math.min(...ys), y1: Math.max(...ys), card, legend: { left: legend.left, top: legend.top, bottom: legend.bottom }, stageW: window.innerWidth, stageH: window.innerHeight, zoom: m.getZoom(), lakeX: m.project([box.lakeLng, box.lakeLat]).x + cv.left };
      }, { ...aoiFacts(lease).box, lakeLng: stage.width >= 1600 ? -103.953 : -103.925, lakeLat: 31.935 });
      // Clear of the card on its left and the legend on its right (the legend only reaches the lease where it overlaps it in height).
      expect(g.x0, "the lease is right of the card").toBeGreaterThan(g.card + 12);
      expect(g.y0).toBeGreaterThan(60);
      expect(g.y1).toBeLessThan(g.stageH - 40);
      const overlapsLegendInHeight = g.y1 > g.legend.top && g.y0 < g.legend.bottom;
      if (overlapsLegendInHeight) expect(g.x1, "the lease is left of the legend").toBeLessThan(g.legend.left - 12);
      // Where the photo is drawn (the layer is "from z11.5").
      expect(g.zoom).toBeGreaterThanOrEqual(11.55);
      // Lease B: the lake is past the card and past its scrim (a quarter strength at 36% of the width, and gone at 42%).
      if (lease === "escarpment") expect(g.lakeX, "the lake shows right of the scrim").toBeGreaterThan(g.stageW * 0.36);
    });
  }
}
