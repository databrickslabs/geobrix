// The legend: every layer of the step with the symbols the map draws, bottom left above the caption; a click turns a layer off and on; it folds away.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const labels = (page: Page) => page.locator(".map-legend .legend-chip .legend-label").allTextContents();

const STEPS: [string, string[]][] = [
  ["basin-map", ["Gauges", "Wells", "Pipelines", "roads", "Public and trust land", "Watersheds"]],
  ["reg-zoom", ["Wells", "roads", "Public and trust land"]],
  ["ras-change", ["Wells of the lease", "New ground", "Pipelines", "Imagery"]],
  ["ras-viewshed", ["Wells of the lease", "Pipelines", "Viewshed", "Shaded relief"]],
  ["eng-tiles", ["Wells of the lease", "Wells", "New ground", "Pipelines", "Public and trust land"]],
];

for (const [id, want] of STEPS) {
  test(`${id}: the legend lists ${want.join(", ")}, with a symbol for each, and is axe clean`, async ({ page }) => {
    const w = watch(page);
    await openApp(page, { hash: hashOf(id), query: "e2e=1" });
    await expect.poll(() => labels(page), { timeout: 30000 }).toEqual(want);
    for (const e of await page.locator(".map-legend .legend-chip").all()) expect(await e.locator(".lg-swatch-row").count(), (await e.textContent()) ?? undefined).toBeGreaterThan(0);
    const bad = (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(bad.map((v) => `${v.id}: ${v.nodes.slice(0, 2).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
    expect(w.errors).toEqual([]);
  });
}

test("the legend does not cover the caption card, the map's controls or a card over the map, at 1280x720", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 });
  for (const id of ["basin-map", "reg-zoom", "ras-change", "eng-tiles", "ras-terrain", "ras-micro", "ras-bands"]) {
    await openApp(page, { hash: hashOf(id), query: "e2e=1" });
    await expect.poll(() => labels(page), { timeout: 30000 }).not.toEqual([]);
    const boxes = await page.evaluate(() => {
      const r = (s: string) => [...document.querySelectorAll(s)].filter((e) => (e as HTMLElement).offsetParent !== null).map((e) => e.getBoundingClientRect()).map((b) => ({ l: b.left, t: b.top, r: b.right, b: b.bottom }));
      return { legend: r(".map-legend .lg-head, .map-legend .lg-list"), others: r(".caption, .maplibregl-ctrl-top-left .maplibregl-ctrl, .map-card, .stage-map .card:not(.caption), .footer, footer.foot") };
    });
    for (const a of boxes.legend) for (const b of boxes.others) {
      const apart = a.r <= b.l + 0.5 || b.r <= a.l + 0.5 || a.b <= b.t + 0.5 || b.b <= a.t + 0.5;
      expect(apart, `${id}: the legend (${JSON.stringify(a)}) overlaps a card (${JSON.stringify(b)})`).toBe(true);
    }
  }
});

test("a step with the NAIP photo has the Esri photo under it, and the legend says so; a step without keeps the gray canvas", async ({ page }) => {
  for (const id of ["ras-terrain", "ras-micro", "ras-bands", "ras-change"]) {
    await openApp(page, { hash: hashOf(id), query: "e2e=1" });
    await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "imagery");
    await expect.poll(() => labels(page), { timeout: 30000 }).not.toEqual([]);
    // Where a relief or band picture fills the map (its tiles are there), it hides the photo and the basemap, so the legend lists neither.
    const covered = id === "ras-micro" || id === "ras-bands";
    await expect(page.locator(".map-legend [data-basemap-note]")).toHaveCount(covered ? 0 : 1);
    if (!covered) await expect(page.locator(".map-legend [data-basemap-note]")).toHaveText("Esri World Imagery, outside the NAIP flights");
  }
  for (const id of ["basin-map", "ras-methane", "eng-tiles"]) {
    await openApp(page, { hash: hashOf(id), query: "e2e=1" });
    await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "dark");
    await expect(page.locator(".map-legend [data-basemap-note]")).toHaveCount(0);
  }
});

test("the two counties of the scale step are each named in the legend, in their own colour, and a dot stands for a change polygon", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-scale-change"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("The two counties");
  const entry = page.locator('.legend-chip[data-layer="scale_change"]');
  await expect(entry.locator(".lg-words")).toHaveText(["Loving County, TX", "Ward County, TX", "A change polygon, until its tiles take over at z10"]);
  const colours = await entry.locator('.lg-swatch-row[data-kind="fill"] .lg-fill').evaluateAll((els) => els.map((e) => getComputedStyle(e).borderTopColor));
  expect(colours).toHaveLength(2);
  expect(colours[0]).not.toBe(colours[1]);
});

test("the new ground of the small-shapes step is drawn as outlines, and its legend symbols are lines", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-micro"), query: "e2e=1" });
  const entry = page.locator('.legend-chip[data-layer="change"]');
  await expect(entry).toBeVisible({ timeout: 30000 });
  await expect(entry.locator('.lg-swatch-row[data-kind="line"]')).toHaveCount(3);
  await expect(entry.locator('.lg-swatch-row[data-kind="fill"]')).toHaveCount(0);
});

test("a click on an entry turns its layer off and on, on the map and in the legend", async ({ page }) => {
  await openApp(page, { hash: hashOf("basin-map"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("Wells");
  const vis = () => page.evaluate(() => (window as unknown as { __strataMap: { getLayoutProperty(id: string, p: string): string | undefined } }).__strataMap.getLayoutProperty("strata-wells", "visibility"));
  const entry = page.locator('.legend-chip[data-layer="wells"]');
  await expect.poll(vis).not.toBe("none");
  await entry.getByRole("button", { name: /Wells: on, turn off/ }).click();
  await expect.poll(vis).toBe("none");
  await expect(entry).toHaveAttribute("data-hidden", "1");
  await entry.getByRole("button", { name: /Wells: off, turn on/ }).click();
  await expect.poll(vis).toBe("visible");
  await expect(entry).not.toHaveAttribute("data-hidden", "1");
});

test("the legend folds away to a pill and stays folded on the next step", async ({ page }) => {
  await openApp(page, { hash: hashOf("basin-map"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).not.toEqual([]);
  await page.getByRole("button", { name: /^Legend/ }).click();
  await expect(page.locator(".map-legend .lg-list")).toHaveCount(0);
  await page.evaluate((h) => (window.location.hash = h), hashOf("reg-zoom"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "reg-zoom");
  await expect(page.getByRole("button", { name: /^Legend/ })).toBeVisible();
  await expect(page.locator(".map-legend .lg-list")).toHaveCount(0);
  await page.getByRole("button", { name: /^Legend/ }).click();
  await expect(page.locator(".map-legend .lg-list")).toBeVisible();
});

test("the contours legend names the piece the map draws at the zoom it is at", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-terrain"), query: "e2e=1" });
  await page.getByRole("group", { name: "Heights" }).locator('[data-option="lines"]').click();
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("Contours");
  const rows = () => page.locator('.legend-chip[data-layer="contours"] .lg-words').allTextContents();
  await page.evaluate(() => (window as unknown as { __strataMap: { jumpTo(o: object): void } }).__strataMap.jumpTo({ zoom: 10 }));
  await expect(page.locator(".zoom-readout [data-live-zoom]")).toHaveText("10.0");
  await expect.poll(rows).toEqual(["50 m lines"]);
  await page.evaluate(() => (window as unknown as { __strataMap: { jumpTo(o: object): void } }).__strataMap.jumpTo({ zoom: 13.5 }));
  await expect(page.locator(".zoom-readout [data-live-zoom]")).toHaveText("13.5");
  await expect.poll(rows).toEqual(["50 m lines", "10 m lines, around the leases"]);
});
