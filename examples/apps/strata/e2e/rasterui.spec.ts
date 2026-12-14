// The raster lane's views: the timelapse over every flight of Lease A, the local relief and the bands switch. A layer whose tiles are not made yet is
// listed as building and nothing is drawn for it; the timelapse draws the flights that have tiles.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

/** The legend rows of the picture the step is about: what a lease holds (its wells, pipelines and new pads) is on every step about a lease and is checked on its own. */
const picture = (page: Page) => page.locator(".map-legend .legend-chip:not([data-layer=\"lease_wells\"]):not([data-layer=\"pipelines\"]):not([data-layer=\"change\"]) .legend-label");

const opacity = (page: Page, year: number) => page.evaluate((y) => (window as unknown as { __strataMap: { getPaintProperty(l: string, p: string): number } }).__strataMap.getPaintProperty(`strata-tl_${y}`, "raster-opacity"), year);

test("the timelapse: a slider over every flight, play and pause, the year, and each frame's tiles loaded before it shows", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("ras-timelapse"), query: "e2e=1" });
  const bar = page.getByRole("group", { name: "Timelapse" });
  await expect(bar).toBeVisible();
  const slider = bar.getByRole("slider", { name: "Flight year" });
  await expect(slider).toHaveAttribute("max", "6");
  // The legend lists the frame in view, not the photo under it.
  await expect(picture(page)).toHaveText(["Aerial photo, 2024"]);
  // The newest flight is the frame it opens on, and only that frame is drawn.
  await expect(bar.locator("output")).toHaveText("2024");
  await expect.poll(() => opacity(page, 2024)).toBe(1);
  expect(await opacity(page, 2012)).toBe(0);
  // Every frame is on the map at once, and the tiles of the view are loaded for each: a frame is there when the slider reaches it.
  await expect
    .poll(
      () =>
        page.evaluate(() => {
          const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
          const caches = m.style.sourceCaches ?? m.style.tileManagers;
          return [2012, 2014, 2016, 2018, 2020, 2022, 2024].every((y) => {
            const tiles = Object.values(caches[`naip_lease_a_${y}`]._inViewTiles._tiles) as { state: string }[];
            return tiles.length > 0 && tiles.every((t) => t.state === "loaded");
          });
        }),
      { timeout: 60000 },
    )
    .toBe(true);
  // The slider moves the frame.
  await slider.fill("0");
  await expect(bar.locator("output")).toHaveText("2012");
  await expect.poll(() => opacity(page, 2012)).toBe(1);
  expect(await opacity(page, 2024)).toBe(0);
  // Play steps on by itself, and pause holds the frame.
  await bar.getByRole("button", { name: "Play the timelapse" }).click();
  await expect(bar.locator("output")).not.toHaveText("2012", { timeout: 8000 });
  await bar.getByRole("button", { name: "Pause the timelapse" }).click();
  const held = await bar.locator("output").textContent();
  await page.waitForTimeout(2600);
  await expect(bar.locator("output")).toHaveText(held!);
  expect(w.errors).toEqual([]);
});

test("the change polygons are offered on the pair that has them: 2024, against 2012", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-timelapse"), query: "e2e=1" });
  const bar = page.getByRole("group", { name: "Timelapse" });
  const box = bar.getByRole("checkbox", { name: /New ground, 2012 to 2024/ });
  await expect(box).toBeEnabled();
  const strataLayer = (id: string) => page.evaluate((i) => (window as unknown as { __strataMap: { getLayoutProperty(l: string, p: string): string | undefined } }).__strataMap.getLayoutProperty(i, "visibility"), id);
  await expect.poll(() => strataLayer("strata-change-fill")).toBe("none");
  await box.check();
  await expect.poll(() => strataLayer("strata-change-fill")).toBe("visible");
  await bar.getByRole("slider").fill("3");
  await expect(box).toBeDisabled();
  await expect.poll(() => strataLayer("strata-change-fill")).toBe("none");
});

test("the local relief: over the photo or bare, each choice has its tiles and its ramp, and only the one shown is drawn", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-micro"), query: "e2e=1" });
  const sw = page.getByRole("group", { name: "Relief" });
  await expect(sw.locator('[data-option="blend"]')).not.toHaveAttribute("data-building", "1");
  await expect(sw.locator('[data-option="bare"]')).not.toHaveAttribute("data-building", "1");
  await expect(sw.locator('[data-option="blend"]')).toHaveAttribute("aria-pressed", "true");
  const entry = page.locator('.legend-chip[data-layer="lrm_naip"]');
  await expect(entry).not.toHaveAttribute("data-building", "1");
  await expect(entry.locator(".lg-words")).toContainText("-1.5 to -0.3 to 0 to 0.3 to 1.5 · m above or below the 30 m average");
  await expect(entry.locator(".lg-zoom")).toHaveText("from z13.5");
  const styled = () => page.locator(".map-surface").getAttribute("data-style-layers");
  await expect.poll(styled).toMatch(/strata-lrm_naip/);
  // The other choice is not listed while it is not the one shown; choosing it swaps them. The legend lists only what is seen: the relief covers the photo
  // (the blend has it in), so neither the photo nor the photo basemap under it is listed in either mode.
  await expect(page.locator('.legend-chip[data-layer="lrm"]')).toHaveCount(0);
  await expect(picture(page)).toHaveText(["Local relief over imagery"]);
  await expect(page.locator(".map-legend [data-basemap-note]")).toHaveCount(0);
  await sw.locator('[data-option="bare"]').click();
  await expect(page.locator('.legend-chip[data-layer="lrm"]')).toBeVisible();
  await expect(picture(page)).toHaveText(["Local relief"]);
  await expect(page.locator(".map-legend [data-basemap-note]")).toHaveCount(0);
  await expect(page.locator('.legend-chip[data-layer="lrm_naip"]')).toHaveCount(0);
  const hidden = await page.evaluate(() => (window as unknown as { __strataMap: { getLayoutProperty(l: string, p: string): string | undefined } }).__strataMap.getLayoutProperty("strata-lrm_naip", "visibility"));
  expect(hidden).toBe("none");
});

test("the bands switch: true colour, false-colour infrared and NDVI are all there for each flight, each listed alone", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-bands"), query: "e2e=1" });
  const sw = page.getByRole("group", { name: "Bands" });
  await expect(sw.locator('[data-option="rgb"]')).not.toHaveAttribute("data-building", "1");
  await expect(sw.locator('[data-option="cir"]')).not.toHaveAttribute("data-building", "1");
  await expect(sw.locator('[data-option="ndvi"]')).not.toHaveAttribute("data-building", "1");
  await expect(sw.locator('[data-option="ndvi"]')).toHaveAttribute("aria-pressed", "true");
  await expect(sw.locator('button[data-year="2024"]')).toHaveAttribute("aria-pressed", "true");
  await sw.locator('button[data-year="2012"]').click();
  await expect(sw.locator('button[data-year="2012"]')).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator('.legend-chip[data-layer="ndvi_2012"]')).not.toHaveAttribute("data-building", "1");
  // The NDVI picture covers the photo, so the legend lists it alone, with the ticks where the colour changes.
  await expect(picture(page)).toHaveText(["NDVI, 2012"]);
  await expect(page.locator('.legend-chip[data-layer="ndvi_2012"] .lg-words')).toHaveText("-0.075 to 0 to 0.12 to 0.36 · NDVI");
  await sw.locator('[data-option="cir"]').click();
  await expect(page.locator('.legend-chip[data-layer="cir_2012"]')).not.toHaveAttribute("data-building", "1");
  await expect(picture(page)).toHaveText(["False-colour infrared, 2012"]);
  await sw.locator('button[data-year="2024"]').click();
  await expect(picture(page)).toHaveText(["False-colour infrared, 2024"]);
  await sw.locator('[data-option="rgb"]').click();
  await expect(picture(page)).toHaveText(["True colour, 2024"]);
});

test("true colour follows the year: the flight's own archive is asked for and drawn, and the other year's layer is hidden", async ({ page }) => {
  const urls: string[] = [];
  page.on("request", (r) => {
    if (/\/api\/(pmtiles|tiles)\//.test(r.url())) urls.push(r.url());
  });
  await openApp(page, { hash: hashOf("ras-bands"), query: "e2e=1" });
  const sw = page.getByRole("group", { name: "Bands" });
  const visibility = (layer: string) => page.evaluate((l) => (window as unknown as { __strataMap: { getLayoutProperty(l: string, p: string): string | undefined } }).__strataMap.getLayoutProperty(l, "visibility"), layer);
  const asked = (year: number) => urls.filter((u) => u.includes(`naip_lease_a_${year}`)).length;
  await sw.locator('[data-option="rgb"]').click();
  await expect(sw.locator('button[data-year="2024"]')).toHaveAttribute("aria-pressed", "true");
  await expect.poll(() => visibility("strata-rgb_2024")).not.toBe("none");
  expect(await visibility("strata-rgb_2012")).toBe("none");
  await expect.poll(() => asked(2024)).toBeGreaterThan(0);
  const before2012 = asked(2012);
  await sw.locator('button[data-year="2012"]').click();
  await expect(picture(page)).toHaveText(["True colour, 2012"]);
  await expect.poll(() => visibility("strata-rgb_2012")).not.toBe("none");
  expect(await visibility("strata-rgb_2024")).toBe("none");
  await expect.poll(() => asked(2012)).toBeGreaterThan(before2012);
});

test("the new steps are axe clean", async ({ page }) => {
  for (const id of ["ras-timelapse", "ras-micro", "ras-bands"]) {
    await openApp(page, { hash: hashOf(id), query: "e2e=1" });
    await expect(page.locator(".app")).toHaveAttribute("data-step", id);
    await page.locator(".map-controls").waitFor();
    const bad = (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(bad.map((v) => `${id} ${v.id}: ${v.nodes.slice(0, 2).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
  }
});
