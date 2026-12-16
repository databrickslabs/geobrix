// The basemap under the map: the Esri canvas of the theme, the presenter's choice of imagery or topo, its credit, and the map
// with the provider out of reach. The provider is never the real one: helpers.routeProvider answers it with local tiles.
import { expect, test, type Page } from "@playwright/test";
import { openApp, overflows, press, ready, routeProvider, THEMES, VIEWPORTS, watch } from "./helpers";

const surface = (page: Page) => page.locator(".map-surface").first();
const layerOrder = async (page: Page) => ((await surface(page).getAttribute("data-style-layers")) ?? "").split(",").filter(Boolean);

/** The basemap is the bottom of the map's stack, and every data layer is above it. */
async function expectUnderneath(page: Page, id: string) {
  await expect(surface(page)).toHaveAttribute("data-basemap", id);
  await expect.poll(async () => (await layerOrder(page))[0]).toBe("strata-basemap");
  const order = await layerOrder(page);
  expect(order.filter((l) => l === "strata-basemap")).toHaveLength(1);
  expect(order.length).toBeGreaterThan(1);
}

for (const theme of THEMES) {
  test(`the ${theme} theme has its gray canvas under every data layer`, async ({ page }) => {
    const provider = await routeProvider(page);
    await openApp(page, { theme, hash: "#registration/basin-to-pad" });
    const id = theme === "light" ? "light" : "dark";
    await expectUnderneath(page, id);
    await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", id);
    const service = theme === "light" ? "World_Light_Gray_Base" : "World_Dark_Gray_Base";
    await expect.poll(() => provider.urls.some((u) => u.startsWith(`https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/${service}/MapServer/tile/`))).toBe(true);
    // Only the provider of the theme was asked.
    expect(provider.urls.every((u) => u.includes(service))).toBe(true);
    // Levels, then rows, then columns, as the service takes them; and none deeper than the service's own (the map stretches the last).
    for (const u of provider.urls) {
      const m = /\/tile\/(\d+)\/(\d+)\/(\d+)$/.exec(u);
      expect(m, u).not.toBeNull();
      expect(Number(m![1])).toBeLessThanOrEqual(16);
    }
  });
}

test("the theme switch swaps the gray canvas", async ({ page }) => {
  const provider = await routeProvider(page);
  await openApp(page, { theme: "dark", hash: "#registration/basin-to-pad" });
  await expectUnderneath(page, "dark");
  await page.getByRole("button", { name: "Switch to light theme" }).click();
  await expectUnderneath(page, "light");
  await expect.poll(() => provider.urls.some((u) => u.includes("World_Light_Gray_Base"))).toBe(true);
  await page.getByRole("button", { name: "Switch to dark theme" }).click();
  await expectUnderneath(page, "dark");
});

test("the toggle switches to imagery and topo; the choice stays through a theme change; gray follows the theme again", async ({ page }) => {
  const provider = await routeProvider(page);
  await openApp(page, { theme: "dark", hash: "#registration/basin-to-pad" });
  const select = page.getByLabel("Basemap");
  await expect(select).toHaveValue("gray");
  // Keyboard: the select is in the tab order, and a choice hands the keys back to the steps.
  await select.focus();
  await expect(select).toBeFocused();
  await select.selectOption("imagery");
  await expectUnderneath(page, "imagery");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "imagery");
  await expect.poll(() => provider.urls.some((u) => /\/services\/World_Imagery\/MapServer\/tile\/\d+\/\d+\/\d+$/.test(u))).toBe(true);
  await expect(select).not.toBeFocused();
  await page.getByRole("button", { name: "Switch to light theme" }).click();
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
  await expectUnderneath(page, "imagery");
  await select.selectOption("topo");
  await expectUnderneath(page, "topo");
  await expect.poll(() => provider.urls.some((u) => /\/services\/World_Topo_Map\/MapServer\/tile\/\d+\/\d+\/\d+$/.test(u))).toBe(true);
  await page.getByRole("button", { name: "Switch to dark theme" }).click();
  await expectUnderneath(page, "topo");
  // Steps do not reset it.
  await press(page, "ArrowRight");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "topo");
  await select.selectOption("gray");
  await expectUnderneath(page, "dark");
  await page.getByRole("button", { name: "Switch to light theme" }).click();
  await expectUnderneath(page, "light");
  // Nothing but the four services was asked.
  expect(provider.urls.every((u) => /^https:\/\/services\.arcgisonline\.com\/ArcGIS\/rest\/services\/(Canvas\/World_(Light|Dark)_Gray_Base|World_Imagery|World_Topo_Map)\/MapServer\/tile\//.test(u))).toBe(true);
});

test("the credit is the provider's, and it changes with the basemap", async ({ page }) => {
  await openApp(page, { theme: "dark", hash: "#registration/basin-to-pad" });
  const credit = page.locator(".map-layer .maplibregl-ctrl-attrib").first();
  await expect(credit).toContainText("Powered by Esri");
  await expect(credit.getByRole("link", { name: "Esri" })).toHaveAttribute("href", "https://www.esri.com");
  await expect(credit).toContainText("Powered by Esri | HERE, Garmin");
  await expect(credit).not.toContainText("Esri, HERE");
  const select = page.getByLabel("Basemap");
  await select.selectOption("imagery");
  await expect(credit).toContainText("Powered by Esri | Vantor, Earthstar Geographics");
  await select.selectOption("topo");
  await expect(credit).toContainText("Powered by Esri | HERE, Garmin, Intermap");
  await expect(credit).toContainText("Powered by Esri");
});

const CREDIT: Record<string, string> = { gray: "HERE, Garmin", topo: "Intermap", imagery: "Earthstar Geographics" };

// The steps where the map is in view with something else on it.
const MAP_STEPS = [
  { hash: "#registration/complex-polygon", id: "reg-complex" },
  { hash: "#raster/imagery-and-slope", id: "ras-tiles" },
  { hash: "#telemetry/replay", id: "tel-replay" },
  { hash: "#engines/engine-tiles", id: "eng-tiles" },
];

// A step that draws the NAIP photo has the Esri photo under it where the gray canvas would be, so its credit is the photo's (see underPhoto in map/basemap.ts). None of the steps
// above opens with the photo drawn: Imagery & slope opens with it switched off, and shows the gray canvas's credit until the photo's switch is on.
const PHOTO_STEPS = new Set<string>();

for (const viewport of VIEWPORTS) {
  for (const theme of THEMES) {
    test(`the credit meets nothing, ${theme} theme at ${viewport.width}x${viewport.height}`, async ({ page }) => {
      await page.setViewportSize(viewport);
      await openApp(page, { theme, hash: MAP_STEPS[0].hash });
      for (const choice of ["gray", "topo", "imagery"]) {
        await page.getByLabel("Basemap").selectOption(choice);
        for (const s of MAP_STEPS) {
          await page.goto(`/?recorded=e2e${s.hash}`);
          await page.locator(".app").waitFor();
          await ready(page);
          await expect(page.locator(".app")).toHaveAttribute("data-step", s.id);
          // The choice is state of the page, so a fresh page is gray again: pick it once more.
          await page.getByLabel("Basemap").selectOption(choice);
          await expect(page.locator(".map-layer .maplibregl-ctrl-attrib").first()).toContainText(choice === "gray" && PHOTO_STEPS.has(s.id) ? CREDIT.imagery : CREDIT[choice]);
          const found = await page.evaluate(() => {
            const box = (el: Element) => {
              const r = el.getBoundingClientRect();
              return { l: r.left, t: r.top, r: r.right, b: r.bottom, w: r.width, h: r.height };
            };
            const attr = document.querySelector(".map-layer .maplibregl-ctrl-attrib");
            if (!attr) return { missing: true as const };
            const a = box(attr);
            const host = box(document.querySelector(".stage-host")!);
            const hit = (sel: string) =>
              [...document.querySelectorAll(sel)]
                .map((e) => ({ sel, ...box(e) }))
                .filter((b) => b.w > 0 && b.h > 0 && b.l < a.r && b.r > a.l && b.t < a.b && b.b > a.t)
                .map((b) => `${b.sel} ${Math.round(b.l)},${Math.round(b.t)}-${Math.round(b.r)},${Math.round(b.b)}`);
            const overlaps = [
              // The legend's box: its entries scroll inside it and are clipped to it (an entry scrolled out of the list is not on the map), so only the box is held to the credit.
              ...hit(".map-layer .map-legend"),
              ...hit(".stage .caption, .stage .complex-card, .stage .aoi-overlay, .stage .panel-head, .stage .panel-body, .stage .card, .stage .stat"),
              ...hit(".map-layer .maplibregl-ctrl-top-left .maplibregl-ctrl"),
              ...hit("footer.foot, footer.foot *"),
            ];
            const lines = Math.round(a.h / 16);
            return { missing: false as const, overlaps, inside: a.l >= host.l - 1 && a.r <= host.r + 1 && a.b <= host.b + 1 && a.t >= host.t, lines, box: a, host };
          });
          expect(found.missing, `${s.id}: the credit is on the map`).toBe(false);
          if (found.missing) continue;
          expect(found.overlaps, `${s.id} ${choice}: the credit overlaps ${found.overlaps.join(" | ")}`).toEqual([]);
          expect(found.inside, `${s.id} ${choice}: the credit sits inside the stage ${JSON.stringify([found.box, found.host])}`).toBe(true);
          // The full credit: at most two lines, never cut off.
          expect(found.lines, `${s.id} ${choice}: lines of credit`).toBeLessThanOrEqual(2);
          expect(await overflows(page), `${s.id} ${choice}`).toEqual([]);
        }
      }
    });
  }
}

test("Imagery & slope opens on the gray canvas with the gray credit; the imagery's switch brings the Esri photo and its credit back, and off again takes them away", async ({ page }) => {
  await openApp(page, { theme: "dark", hash: "#raster/imagery-and-slope", query: "e2e=1" });
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-tiles");
  const credit = page.locator(".map-layer .maplibregl-ctrl-attrib").first();
  const imagery = page.locator('.legend-chip[data-layer="imagery"]').getByRole("switch");
  await expect(imagery).toHaveAttribute("aria-checked", "false");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "dark");
  await expect(credit).toContainText(CREDIT.gray);
  await expect(credit).not.toContainText(CREDIT.imagery);
  await imagery.click();
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "imagery");
  await expect(credit).toContainText(CREDIT.imagery);
  await imagery.click();
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "dark");
  await expect(credit).toContainText(CREDIT.gray);
});

test("with the provider out of reach the map is the stage background and the data layers still draw, with one warning", async ({ page }) => {
  const seen = watch(page);
  const warnings: string[] = [];
  page.on("console", (m) => {
    if (m.type() === "warning") warnings.push(m.text());
  });
  const provider = await routeProvider(page, { blocked: true });
  await openApp(page, { theme: "dark", hash: "#registration/basin-to-pad", blockProvider: true });
  // The data layers are drawn (openApp waits for them), the basemap layer is there, and nothing says the map failed.
  await expectUnderneath(page, "dark");
  await expect(page.locator(".map-layer")).not.toHaveAttribute("data-applied", "");
  await expect(page.locator(".map-error")).toHaveCount(0);
  await expect.poll(() => warnings.filter((w) => w.includes("Basemap tiles are not reachable")).length).toBe(1);
  // Move around: a pan to other steps asks for more tiles, and the provider is left alone.
  const asked = provider.urls.length;
  await press(page, "ArrowLeft");
  await press(page, "ArrowRight");
  await page.getByLabel("Basemap").selectOption("imagery");
  await expectUnderneath(page, "imagery");
  await page.waitForTimeout(500);
  expect(provider.urls.length - asked, "requests to a provider that did not answer").toBeLessThanOrEqual(2);
  expect(warnings.filter((w) => w.includes("Basemap tiles are not reachable"))).toHaveLength(1);
  // Errors: the browser's one line for the request that failed, and nothing else; no flood.
  const errors = seen.errors.filter((e) => !/Failed to load resource|net::ERR_FAILED/.test(e));
  expect(errors).toEqual([]);
  expect(seen.errors.length).toBeLessThanOrEqual(2);
  // The stage shows through: the credit is still the provider's, and the step is not covered by anything.
  await expect(page.locator(".map-layer .maplibregl-ctrl-attrib").first()).toContainText("Powered by Esri");
  expect(await overflows(page)).toEqual([]);
});

test("a provider that did not answer is left alone for the pause, even when it is back", async ({ page }) => {
  const provider = await routeProvider(page, { blocked: true });
  await openApp(page, { theme: "dark", hash: "#registration/basin-to-pad", blockProvider: true });
  await expectUnderneath(page, "dark");
  provider.serve();
  // Not asked again while it is paused (30 s): a basemap change is a new source, and its tiles come back clear with no request.
  // (The retry after the pause is covered by the unit test, which owns the clock.)
  const asked = provider.urls.length;
  await page.getByLabel("Basemap").selectOption("topo");
  await expectUnderneath(page, "topo");
  await page.waitForTimeout(500);
  expect(provider.urls.length - asked).toBeLessThanOrEqual(0);
});

for (const theme of THEMES) {
  test(`the Agent's map has the ${theme} gray canvas under the answer once it is shown, and its tiles are asked for and drawn`, async ({ page }) => {
    const provider = await routeProvider(page);
    await openApp(page, { theme, hash: "#agent/genie", stepByStep: false, query: "e2e=1" });
    await page.locator('button[data-question="q2"]').click();
    await expect(page.locator(".agent-table tbody tr").first()).toBeVisible();
    provider.urls.length = 0;
    await page.locator("button.agent-view").click();
    await expect(page.locator(".map-layer")).toHaveClass(/is-visible/);
    const id = theme === "light" ? "light" : "dark";
    // The answer is a deck layer, so the canvas is the only style layer: the answer has nothing under it but this.
    await expect(surface(page)).toHaveAttribute("data-basemap", id);
    await expect.poll(async () => await layerOrder(page)).toEqual(["strata-basemap"]);
    await expect.poll(() => surface(page).getAttribute("data-answer-places")).toBe("2");
    // The canvas is the one the map is asked to draw, visible, and the tiles of it have arrived (not the stage gradient showing through).
    await expect
      .poll(() =>
        page.evaluate(() => {
          const m = (window as unknown as { __strataMap: { getLayoutProperty(l: string, p: string): unknown; getPaintProperty(l: string, p: string): unknown; areTilesLoaded(): boolean } }).__strataMap;
          return [m.getLayoutProperty("strata-basemap", "visibility") ?? "visible", m.getPaintProperty("strata-basemap", "raster-opacity") ?? 1, m.areTilesLoaded()];
        }),
      )
      .toEqual(["visible", 1, true]);
    const service = theme === "light" ? "World_Light_Gray_Base" : "World_Dark_Gray_Base";
    // The flight to the answer ends, and the tiles of where it ends are asked for from the provider of the theme, and only from it.
    await expect.poll(() => page.evaluate(() => (window as unknown as { __strataMap: { isMoving(): boolean } }).__strataMap.isMoving()), { timeout: 60_000 }).toBe(false);
    await expect.poll(() => provider.urls.length).toBeGreaterThan(0);
    expect(provider.urls.every((u) => u.includes(service))).toBe(true);
  });
}
