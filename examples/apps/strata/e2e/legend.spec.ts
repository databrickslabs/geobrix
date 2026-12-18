// The legend: every layer of the step with the symbols the map draws, bottom left above the caption; a click turns a layer off and on; it folds away.
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const labels = (page: Page) => page.locator(".map-legend .legend-chip .legend-label").allTextContents();

const STEPS: [string, string[]][] = [
  ["reg-complex", ["Public and trust land", "roads"]],
  ["reg-zoom", ["Wells", "roads", "Public and trust land"]],
  ["ras-change", ["New ground", "Older flight", "Wells of the lease", "Pipelines", "Imagery"]],
  ["ras-viewshed", ["Proposed pad", "Viewshed", "Wells of the lease", "Pipelines", "Shaded relief"]],
  ["eng-tiles", ["Wells", "Wells of the lease", "New ground", "Pipelines", "Public and trust land"]],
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
  for (const id of ["reg-complex", "reg-zoom", "ras-change", "eng-tiles", "ras-terrain", "ras-micro", "ras-bands"]) {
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
  for (const id of ["reg-complex", "ras-methane", "eng-tiles"]) {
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
  await openApp(page, { hash: hashOf("reg-zoom"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("Wells");
  const vis = () => page.evaluate(() => (window as unknown as { __strataMap: { getLayoutProperty(id: string, p: string): string | undefined } }).__strataMap.getLayoutProperty("strata-wells", "visibility"));
  const entry = page.locator('.legend-chip[data-layer="wells"]');
  await expect.poll(vis).not.toBe("none");
  await entry.getByRole("switch", { name: "Wells" }).click();
  await expect.poll(vis).toBe("none");
  await expect(entry).toHaveAttribute("data-hidden", "1");
  await expect(entry.getByRole("switch", { name: "Wells" })).toHaveAttribute("aria-checked", "false");
  await entry.getByRole("switch", { name: "Wells" }).click();
  await expect.poll(vis).toBe("visible");
  await expect(entry).not.toHaveAttribute("data-hidden", "1");
});

test("the legend folds away to a pill and stays folded on the next step", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-zoom"), query: "e2e=1" });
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

// ---- The legend as a list of switches ----

const surface = (page: Page) => page.locator(".map-layer .map-surface");
const hiddenParts = (page: Page) => surface(page).getAttribute("data-hidden-parts");
const sw = (page: Page, layer: string) => page.locator(`.legend-chip[data-layer="${layer}"]`).getByRole("switch");
const groupsOf = (page: Page) =>
  page.evaluate(() => {
    const out: Record<string, string[]> = {};
    let g = "";
    for (const li of document.querySelectorAll(".map-legend .lg-list > li")) {
      if (li.classList.contains("lg-group")) out[(g = li.textContent ?? "")] = [];
      else if ((li as HTMLElement).dataset.layer) out[g].push((li as HTMLElement).dataset.layer!);
    }
    return out;
  });

test("the legend groups its layers by what they are to the step: the point, what supports it, the ground", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("Older flight");
  expect(await groupsOf(page)).toEqual({ "The point of this step": ["change", "naip2012"], Supporting: ["lease_wells", "pipelines"], Context: ["imagery"] });
  await openApp(page, { hash: hashOf("tel-replay"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("Gauges");
  expect(await groupsOf(page)).toEqual({ "The point of this step": ["gauges"], Context: ["watersheds"] });
});

test("a switch hides a layer, the header counts what is hidden, Show all layers brings it back, and the next step starts with everything on", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("reg-zoom"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("Wells");
  const vis = (id: string) => page.evaluate((id) => (window as unknown as { __strataMap: { getLayoutProperty(id: string, p: string): string | undefined } }).__strataMap.getLayoutProperty(id, "visibility"), id);
  await expect(page.getByRole("button", { name: "Show all layers" })).toHaveCount(0);
  await sw(page, "roads").click();
  await sw(page, "wells").click();
  await expect(page.locator(".map-legend .lg-head")).toContainText("2 hidden");
  await expect.poll(() => vis("strata-roads")).toBe("none");
  // the wells are tiles and the lease's dots on the deck: both go
  await expect.poll(() => hiddenParts(page)).toContain("deck:wells");
  const chip = page.locator('.legend-chip[data-layer="wells"]');
  await expect(chip.locator(".lg-hidden")).toHaveText("hidden");
  expect(await chip.locator(".legend-label").evaluate((e) => getComputedStyle(e).textDecorationLine)).toBe("line-through");
  await page.getByRole("button", { name: "Show all layers" }).click();
  await expect.poll(() => vis("strata-roads")).toBe("visible");
  await expect.poll(() => hiddenParts(page)).toBe("");
  await expect(page.locator(".map-legend .lg-head")).not.toContainText("hidden");
  // a layer hidden on one step is shown again when the presenter comes back to it
  await sw(page, "roads").click();
  await expect(page.locator(".map-legend .lg-head")).toContainText("1 hidden");
  await page.keyboard.press("ArrowRight");
  await expect(page.locator(".app")).not.toHaveAttribute("data-step", "reg-zoom");
  await page.keyboard.press("ArrowLeft");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "reg-zoom");
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("Wells");
  await expect(page.locator(".map-legend .lg-head")).not.toContainText("hidden");
  await expect.poll(() => vis("strata-roads")).toBe("visible");
  expect(w.errors).toEqual([]);
});

test("the keyboard turns a layer off and on: the switch takes the space bar, and says whether it is on", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-complex"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("roads");
  const roads = sw(page, "roads");
  await roads.focus();
  await expect(roads).toHaveAttribute("aria-checked", "true");
  await page.keyboard.press("Space");
  await expect(roads).toHaveAttribute("aria-checked", "false");
  await page.keyboard.press("Space");
  await expect(roads).toHaveAttribute("aria-checked", "true");
});

test("the older flight switches off with its handle, and its own map stops asking for tiles", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("Older flight");
  await expect(page.locator(".swipe-handle")).toBeVisible();
  const cmp = () => page.evaluate(() => (window as unknown as { __strataCompare?: { getLayoutProperty(id: string, p: string): string } }).__strataCompare?.getLayoutProperty("strata-compare", "visibility") ?? "visible");
  await expect.poll(cmp).toBe("visible");
  await sw(page, "naip2012").click();
  await expect(page.locator(".swipe-handle")).toHaveCount(0);
  await expect.poll(cmp).toBe("none");
  expect(await page.locator(".map-compare").evaluate((e) => getComputedStyle(e).display)).toBe("none");
  await sw(page, "naip2012").click();
  await expect(page.locator(".swipe-handle")).toBeVisible();
  await expect.poll(cmp).toBe("visible");
});

test("the 3D terrain switch flattens the ground to 0x under the same camera, and lifts it again", async ({ page }) => {
  // The ground is eased over frames, and a loaded machine draws them late: run on a CPU slowed six times, and wait for the ease, not for a fixed few seconds.
  await (await page.context().newCDPSession(page)).send("Emulation.setCPUThrottlingRate", { rate: 6 });
  await openApp(page, { hash: hashOf("ras-terrain"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("3D terrain");
  const state = () => page.evaluate(() => { const m = (window as unknown as { __strataMap: { getTerrain(): { exaggeration: number } | null; getPitch(): number } }).__strataMap; return { x: m.getTerrain()?.exaggeration ?? null, pitch: m.getPitch() }; });
  await expect.poll(async () => (await state()).x, { timeout: 30000 }).toBe(5);
  const pitch = (await state()).pitch;
  await sw(page, "terrain").click();
  await expect.poll(async () => (await state()).x, { timeout: 30000 }).toBe(0);
  expect((await state()).pitch).toBe(pitch);
  await sw(page, "terrain").click();
  await expect.poll(async () => (await state()).x, { timeout: 30000 }).toBe(5);
});

test("with the imagery off the Esri photo goes too, and the theme's gray canvas shows; the footer's Basemap select still chooses", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), query: "e2e=1" });
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "imagery");
  await expect(page.locator(".map-legend [data-basemap-note]")).toHaveCount(1);
  await sw(page, "imagery").click();
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "dark");
  await expect(page.locator(".map-legend [data-basemap-note]")).toHaveCount(0);
  const vis = () => page.evaluate(() => (window as unknown as { __strataMap: { getLayoutProperty(id: string, p: string): string | undefined } }).__strataMap.getLayoutProperty("strata-imagery_aoi_s", "visibility"));
  await expect.poll(vis).toBe("none");
  await page.locator("label.foot-label", { hasText: "Basemap" }).locator("select").selectOption("topo");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "topo");
  await page.locator("label.foot-label", { hasText: "Basemap" }).locator("select").selectOption("gray");
  await sw(page, "imagery").click();
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "imagery");
  await expect.poll(vis).toBe("visible");
});

test("the layers a step draws on the deck have switches: the gauges, the two counties, the pad of the viewshed", async ({ page }) => {
  for (const [id, layer, part] of [["tel-replay", "gauges", "deck:gauges"], ["ras-scale-change", "scale_change", "deck:scale_change"], ["ras-viewshed", "viewshed_pad", "deck:viewshed_pad"]] as const) {
    await openApp(page, { hash: hashOf(id), query: "e2e=1" });
    await expect.poll(() => labels(page), { timeout: 30000 }).not.toEqual([]);
    await expect(sw(page, layer), `${id} lists ${layer} with a switch`).toBeVisible();
    await sw(page, layer).click();
    await expect.poll(() => hiddenParts(page)).toContain(part);
    await sw(page, layer).click();
    await expect.poll(() => hiddenParts(page)).toBe("");
  }
});

test("a hidden layer asks for no tiles, however the map is moved, until it is shown", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 });
  await openApp(page, { hash: hashOf("ras-tiles"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("slope > 10%");
  await page.evaluate(() => new Promise<void>((res) => { const m = (window as unknown as { __strataMap: { loaded(): boolean; areTilesLoaded(): boolean; once(e: string, f: () => void): void } }).__strataMap; const chk = () => (m.loaded() && m.areTilesLoaded() ? res() : m.once("idle", chk)); chk(); }));
  const asked: string[] = [];
  page.on("request", (r) => { const m = /\/api\/pmtiles\/(\w+)\.pmtiles/.exec(r.url()); if (m && r.headers().range && !/bytes=0-/.test(r.headers().range ?? "")) asked.push(m[1]); });
  await sw(page, "slope").click();
  await expect.poll(() => hiddenParts(page)).not.toBeNull();
  const move = (dx: number) => page.evaluate((dx) => { const m = (window as unknown as { __strataMap: { getCanvas(): HTMLCanvasElement; unproject(p: number[]): { lng: number; lat: number }; jumpTo(o: object): void; getZoom(): number } }).__strataMap; m.jumpTo({ center: m.unproject([m.getCanvas().clientWidth * (0.5 + dx), m.getCanvas().clientHeight * 0.5]) }); }, dx);
  await move(0.9);
  await page.waitForTimeout(1500);
  await move(-1.8);
  await page.waitForTimeout(1500);
  expect(asked.filter((a) => a === "slope"), "no tile of the hidden slope is asked for").toEqual([]);
  expect(asked.length, "the layers that are on are still read where the map goes").toBeGreaterThan(0);
  // shown again, the layer reads the tiles of where the map is
  await sw(page, "slope").click();
  await expect.poll(() => asked.includes("slope"), { timeout: 20000 }).toBe(true);
});

test("the legend fits the stage at 1280 x 720, scrolling inside itself, with layers hidden or not", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 });
  for (const id of ["ras-tiles", "eng-tiles", "ras-scale-change", "ras-change"]) {
    await openApp(page, { hash: hashOf(id), query: "e2e=1" });
    await expect.poll(() => labels(page), { timeout: 30000 }).not.toEqual([]);
    for (const hide of [false, true]) {
      if (hide) await page.locator(".legend-chip .lg-toggle[role=switch]").first().click();
      const r = await page.evaluate(() => {
        const box = (s: string) => { const b = document.querySelector(s)!.getBoundingClientRect(); return { l: b.left, t: b.top, r: b.right, b: b.bottom }; };
        const list = document.querySelector<HTMLElement>(".map-legend .lg-list")!;
        return { stage: box(".stage-host"), legend: box(".map-legend"), head: box(".map-legend .lg-head"), list: box(".map-legend .lg-list"), scrolls: list.scrollHeight > list.clientHeight, overflow: getComputedStyle(list).overflowY };
      });
      const where = `${id}${hide ? " with a layer hidden" : ""}`;
      expect(r.legend.t, `${where}: the legend's top is inside the stage`).toBeGreaterThanOrEqual(r.stage.t - 0.5);
      expect(r.legend.b, `${where}: the legend's bottom is inside the stage`).toBeLessThanOrEqual(r.stage.b + 0.5);
      expect(r.head.t, `${where}: the header is on screen`).toBeGreaterThanOrEqual(0);
      expect(["auto", "scroll"], where).toContain(r.overflow);
      if (r.scrolls) expect(r.list.b - r.list.t, `${where}: a scrolling list is a bounded box`).toBeLessThan(r.stage.b - r.stage.t);
    }
  }
});

test("a legend tooltip opens beside the legend, not over its entries", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 720 });
  await openApp(page, { hash: hashOf("eng-tiles"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).not.toEqual([]);
  const tag = page.locator(".map-legend .lg-source").first();
  await expect(tag).toBeVisible({ timeout: 30000 });
  await tag.hover();
  const tip = page.locator("#strata-tip[data-open]");
  await expect(tip).toBeVisible();
  const [t, l] = await Promise.all([tip.boundingBox(), page.locator(".map-legend").boundingBox()]);
  expect(t!.x, "the tooltip starts right of the legend").toBeGreaterThanOrEqual(l!.x + l!.width);
});

for (const theme of ["dark", "light"] as const) {
  test(`the legend with layers hidden is axe clean, in the ${theme} theme`, async ({ page }) => {
    const w = watch(page);
    await openApp(page, { hash: hashOf("ras-change"), theme, query: "e2e=1" });
    await expect.poll(() => labels(page), { timeout: 30000 }).toContain("Older flight");
    await sw(page, "pipelines").click();
    await sw(page, "naip2012").click();
    await expect(page.locator(".map-legend .lg-head")).toContainText("2 hidden");
    await expect(page.getByRole("button", { name: "Show all layers" })).toBeVisible();
    const bad = (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(bad.map((v) => `${v.id}: ${v.nodes.slice(0, 2).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
    expect(w.errors).toEqual([]);
  });
}

// The steps that open with the new ground switched off, as it hides what they show: the slope; the bands. Run on a CPU slowed six times, as a loaded machine is: the layer is
// never visible to the map, not for a frame, so it asks for no tile however late the frames come. (Imagery & slope also opens with the NAIP photo off, so the count of hidden
// layers there is one more: `rest`, the layers that stay off when the new ground is switched on.)
for (const [step, story, rest] of [["ras-tiles", "slope", 1], ["ras-bands", "ndvi_2024", 0]] as const) {
test(`${step} opens with the new ground switched off, so ${story} shows: a switch draws it, the next step and back hide it again, Show all layers shows it`, async ({ page }) => {
  const w = watch(page);
  const cdp = await page.context().newCDPSession(page);
  await cdp.send("Emulation.setCPUThrottlingRate", { rate: 6 });
  // The touch rule: a layer that opens off asks for no tile (its archive's header is read for the legend; tiles are ranges past it).
  const asked: string[] = [];
  page.on("request", (r) => { const m = /\/api\/pmtiles\/(\w+)\.pmtiles/.exec(r.url()); if (m && r.headers().range && !/bytes=0-/.test(r.headers().range ?? "")) asked.push(m[1]); });
  await openApp(page, { hash: hashOf(step), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("New ground");
  await expect.poll(() => asked.includes(story), { timeout: 60000 }).toBe(true);
  await page.waitForTimeout(3000);
  expect(asked.filter((a) => a === "change"), "no tile of the new ground is asked for while it is off").toEqual([]);
  const vis = () => page.evaluate(() => (window as unknown as { __strataMap: { getLayoutProperty(id: string, p: string): string | undefined } }).__strataMap.getLayoutProperty("strata-change-fill", "visibility"));
  const chip = page.locator('.legend-chip[data-layer="change"]');
  const closed = async () => {
    await expect(chip).toHaveAttribute("data-hidden", "1");
    await expect(chip.locator(".lg-hidden")).toHaveText("hidden");
    await expect(sw(page, "change")).toHaveAttribute("aria-checked", "false");
    await expect(page.locator(".map-legend .lg-head")).toContainText(`${1 + rest} hidden`);
    await expect.poll(vis).toBe("none");
  };
  // hidden on arrival, and the slope (the point of the step) is not
  await closed();
  await expect(page.locator(`.legend-chip[data-layer="${story}"]`)).not.toHaveAttribute("data-hidden", "1");
  // switched on, it is drawn
  await sw(page, "change").click();
  await expect(chip).not.toHaveAttribute("data-hidden", "1");
  await expect.poll(vis).toBe("visible");
  await expect.poll(() => asked.includes("change"), { timeout: 20000 }).toBe(true);
  if (rest) await expect(page.locator(".map-legend .lg-head")).toContainText(`${rest} hidden`);
  else await expect(page.locator(".map-legend .lg-head")).not.toContainText("hidden");
  // away and back: it is hidden again
  await page.keyboard.press("ArrowRight");
  await expect(page.locator(".app")).not.toHaveAttribute("data-step", step);
  await page.keyboard.press("ArrowLeft");
  await expect(page.locator(".app")).toHaveAttribute("data-step", step);
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("New ground");
  await closed();
  // Show all layers turns it on
  await page.getByRole("button", { name: "Show all layers" }).click();
  await expect(chip).not.toHaveAttribute("data-hidden", "1");
  await expect.poll(vis).toBe("visible");
  await expect(page.getByRole("button", { name: "Show all layers" })).toHaveCount(0);
  // it shows every layer that was off, the photo of Imagery & slope too
  if (rest) await expect(page.locator('.legend-chip[data-layer="imagery"]')).not.toHaveAttribute("data-hidden", "1");
  expect(w.errors).toEqual([]);
});
}

// Imagery & slope opens with the NAIP photo switched off, so the slope reads on its own: the photo is still drawn (a hidden layer asks for no tiles), and its switch brings it back.
test("ras-tiles opens with the NAIP photo switched off: its switch draws it, the Esri photo comes back under it, and the next step and back hide it again", async ({ page }) => {
  const w = watch(page);
  const asked: string[] = [];
  page.on("request", (r) => { const m = /\/api\/pmtiles\/(\w+)\.pmtiles/.exec(r.url()); if (m && r.headers().range && !/bytes=0-/.test(r.headers().range ?? "")) asked.push(m[1]); });
  await openApp(page, { hash: hashOf("ras-tiles"), query: "e2e=1" });
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("slope > 10%");
  await expect.poll(() => asked.includes("slope"), { timeout: 60000 }).toBe(true);
  await page.waitForTimeout(3000);
  expect(asked.filter((a) => a === "naip" || a === "naip_aoi_s"), "no tile of the photo is asked for while it is off").toEqual([]);
  const vis = () => page.evaluate(() => (window as unknown as { __strataMap: { getLayoutProperty(id: string, p: string): string | undefined } }).__strataMap.getLayoutProperty("strata-imagery_aoi_s", "visibility"));
  const chip = page.locator('.legend-chip[data-layer="imagery"]');
  const closed = async () => {
    await expect(chip).toHaveAttribute("data-hidden", "1");
    await expect(sw(page, "imagery")).toHaveAttribute("aria-checked", "false");
    await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "dark");
    await expect.poll(vis).toBe("none");
  };
  await closed();
  await expect(page.locator('.legend-chip[data-layer="slope"]')).not.toHaveAttribute("data-hidden", "1");
  await sw(page, "imagery").click();
  await expect(chip).not.toHaveAttribute("data-hidden", "1");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-basemap", "imagery");
  await expect.poll(vis).toBe("visible");
  await expect.poll(() => asked.some((a) => a === "naip" || a === "naip_aoi_s"), { timeout: 30000 }).toBe(true);
  await page.keyboard.press("ArrowRight");
  await expect(page.locator(".app")).not.toHaveAttribute("data-step", "ras-tiles");
  await page.keyboard.press("ArrowLeft");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-tiles");
  await expect.poll(() => labels(page), { timeout: 30000 }).toContain("slope > 10%");
  await closed();
  expect(w.errors).toEqual([]);
});
