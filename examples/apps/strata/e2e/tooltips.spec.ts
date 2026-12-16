// Tooltips: a feature on the map says what it is on hover and keeps saying it when clicked; the app's own controls say what they
// are on hover and on keyboard focus. Every tooltip is the real fields of the data, never "null", and never takes the mouse.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, mapSteps, openApp, THEMES, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const fixture = <T>(name: string): T => JSON.parse(readFileSync(path.resolve(here, "../fixtures/queries", name), "utf8")) as T;

type Pt = { x: number; y: number };
const tip = (page: Page) => page.locator(".map-tip:not(.map-popup)");
const popup = (page: Page) => page.locator(".map-popup");

async function mapReady(page: Page): Promise<void> {
  await page.waitForFunction(() => !!(window as unknown as { __strataMap?: unknown }).__strataMap);
  await page.waitForFunction(() => (document.querySelector(".map-layer.is-visible") as HTMLElement | null)?.dataset.applied !== "");
  // The tiles are in: the features can be asked for.
  await page.evaluate(
    () =>
      new Promise<void>((done) => {
        const map = (window as unknown as { __strataMap: import("maplibre-gl").Map }).__strataMap;
        const check = () => (map.loaded() && !map.isMoving() ? done() : void map.once("idle", check));
        check();
      }),
  );
}

/** Where the map's own box is on the page. */
async function origin(page: Page): Promise<Pt> {
  return page.evaluate(() => {
    const r = document.querySelector(".map-layer.is-visible .map-canvas")!.getBoundingClientRect();
    return { x: r.left, y: r.top };
  });
}

/** Points in the map (container pixels) where the mouse is over a feature of the tile layer, and nothing covers the map there. */
async function candidates(page: Page, sourceLayer: string): Promise<Pt[]> {
  return page.evaluate((layer) => {
    type Map = import("maplibre-gl").Map;
    const map = (window as unknown as { __strataMap: Map }).__strataMap;
    const canvas = map.getCanvas();
    const w = canvas.clientWidth;
    const h = canvas.clientHeight;
    const host = document.querySelector(".map-layer.is-visible .map-canvas")!.getBoundingClientRect();
    const ids = map.getStyle().layers.filter((l) => l.id.startsWith("strata-") && l.type !== "raster" && l.id !== "strata-basemap").map((l) => l.id);
    const free = (p: Pt) => {
      const el = document.elementFromPoint(host.left + p.x, host.top + p.y);
      return !!el && !!el.closest(".map-canvas");
    };
    const top = (p: Pt) => map.queryRenderedFeatures([p.x, p.y], { layers: ids }).find((f) => ["public_land", "watersheds", "pipelines", "roads", "wells", "wells_density"].includes(f.sourceLayer ?? ""))?.sourceLayer;
    const out: Pt[] = [];
    type Pt = { x: number; y: number };
    const tryPoint = (p: Pt) => {
      if (p.x < 8 || p.y < 8 || p.x > w - 8 || p.y > h - 8) return;
      if (out.length < 8 && free(p) && top(p) === layer && !out.some((o) => Math.hypot(o.x - p.x, o.y - p.y) < 40)) out.push(p);
    };
    // The vertices of the layer's own features first (points and lines are thin), then a grid (for the polygons).
    const own = ids.filter((id) => (map.getLayer(id) as unknown as { sourceLayer?: string }).sourceLayer === layer);
    for (const f of map.queryRenderedFeatures({ layers: own })) {
      const g = f.geometry as { type: string; coordinates: unknown };
      const flat: number[][] = [];
      const walk = (c: unknown): void => {
        if (Array.isArray(c) && typeof c[0] === "number") flat.push(c as number[]);
        else if (Array.isArray(c)) c.forEach(walk);
      };
      walk(g.coordinates);
      for (let i = 0; i < flat.length && out.length < 8; i += Math.max(1, Math.floor(flat.length / 6))) {
        const p = map.project([flat[i][0], flat[i][1]]);
        tryPoint({ x: Math.round(p.x), y: Math.round(p.y) });
      }
      if (out.length >= 8) break;
    }
    for (let y = 16; y < h && out.length < 8; y += 14) for (let x = 16; x < w && out.length < 8; x += 14) tryPoint({ x, y });
    return out;
  }, sourceLayer);
}

/** Moves the mouse to the first of the points where a tooltip of the layer shows, and returns it. */
async function hoverUntilTip(page: Page, pts: Pt[], def: string): Promise<Pt> {
  const o = await origin(page);
  for (const p of pts) {
    await page.mouse.move(o.x + p.x + 30, o.y + p.y + 30);
    await page.mouse.move(o.x + p.x, o.y + p.y, { steps: 2 });
    try {
      await expect(tip(page).first()).toBeVisible({ timeout: 800 });
      if ((await tip(page).first().getAttribute("data-layer")) === def) return p;
    } catch {
      // not a hit: next point
    }
  }
  throw new Error(`no tooltip of ${def} at ${JSON.stringify(pts)}`);
}

const noNull = async (page: Page, el = tip(page).first()) => {
  const text = (await el.innerText()).toLowerCase();
  expect(text).not.toContain("null");
  expect(text).not.toContain("undefined");
  expect(text).not.toContain("nan");
};

const VECTOR: { layer: string; def: string }[] = [
  { layer: "public_land", def: "surface" },
  { layer: "watersheds", def: "watersheds" },
  { layer: "pipelines", def: "pipelines" },
  { layer: "roads", def: "roads" },
  // The wells are hexagons (a count of every well in them) below z10 and a dot each from it: the step's own zoom shows the hexagons, and the dots are looked for at z11.
  { layer: "wells_density", def: "wells" },
  { layer: "wells", def: "wells" },
];

for (const v of VECTOR) {
  test(`a ${v.layer} feature has a tooltip on hover and a pinned popup on click`, async ({ page }) => {
    const w = watch(page);
    // The first map step that draws the layer.
    // (The roads start at zoom 9, so they are looked for in the pad-sized step.)
    const stepId = { public_land: "reg-complex", watersheds: "tel-replay", roads: "reg-zoom", pipelines: "ras-micro", wells_density: "reg-zoom", wells: "reg-zoom" }[v.layer]!;
    const step = mapSteps().find((s) => s.id === stepId)!;
    await openApp(page, { hash: step.hash, query: "e2e=1" });
    await mapReady(page);
    if (v.layer === "wells_density") {
      await page.evaluate(() => (window as unknown as { __strataMap: { jumpTo(o: object): void } }).__strataMap.jumpTo({ zoom: 8 }));
      await page.waitForFunction(() => {
        const m = (window as unknown as { __strataMap: { getStyle(): { layers: { id: string }[] }; queryRenderedFeatures(g: undefined, o: object): unknown[] } }).__strataMap;
        const ids = m.getStyle().layers.map((l) => l.id).filter((id) => id.startsWith("strata-wells-density-"));
        return m.queryRenderedFeatures(undefined, { layers: ids }).length > 0;
      });
    }
    if (v.layer === "wells") {
      await page.evaluate(() => (window as unknown as { __strataMap: { jumpTo(o: object): void } }).__strataMap.jumpTo({ zoom: 11 }));
      await page.waitForFunction(() => (window as unknown as { __strataMap: { queryRenderedFeatures(g: undefined, o: object): unknown[] } }).__strataMap.queryRenderedFeatures(undefined, { layers: ["strata-wells"] }).length > 0);
    }
    const pts = await candidates(page, v.layer);
    expect(pts.length, `${v.layer} features in view`).toBeGreaterThan(0);
    const at = await hoverUntilTip(page, pts, v.def);
    const card = tip(page).first();
    const title = ((await card.locator(".tip-title").textContent()) ?? "").trim();
    expect(title.length).toBeGreaterThan(0);
    expect(await card.locator(".tip-rows > div").count()).toBeLessThanOrEqual(3);
    await noNull(page, card);
    // The tooltip takes no mouse: the map under it stays the map's.
    expect(await card.evaluate((el) => getComputedStyle(el).pointerEvents)).toBe("none");
    if (v.layer === "public_land") await expect(card.locator("dt").first()).toHaveText("Class");
    // A tile well with no operator property has none on file; one with it says it.
    if (v.layer === "wells") await expect(card.locator("dt").first()).toHaveText("Operator");
    // A hexagon says how many wells it counts.
    if (v.layer === "wells_density") await expect(card.locator("dt").first()).toHaveText("In this hexagon");
    // A click pins the same card.
    const o = await origin(page);
    await page.mouse.click(o.x + at.x, o.y + at.y);
    await expect(popup(page)).toBeVisible();
    await expect(popup(page).locator(".tip-title")).toHaveText(title);
    await noNull(page, popup(page));
    // It stays when the mouse goes away, and the close button and Escape close it.
    await page.mouse.move(o.x + 10, o.y + 10);
    await expect(popup(page)).toBeVisible();
    await popup(page).getByRole("button", { name: "Close" }).click();
    await expect(popup(page)).toHaveCount(0);
    expect(w.errors).toEqual([]);
  });
}

test("a well from the AOI query says its operator, or that none is on file, and its status", async ({ page }) => {
  const w = watch(page);
  const wells = fixture<{ well_id: string; operator: string | null; status: string | null; lon: number; lat: number }[]>("aoi_wells.json");
  await openApp(page, { hash: hashOf("eng-tiles"), query: "e2e=1" });
  await mapReady(page);
  await page.waitForFunction(() => Number((document.querySelector(".map-layer.is-visible") as HTMLElement).dataset.wells) > 0);
  const o = await origin(page);
  const inView = async (row: { lon: number; lat: number }): Promise<Pt | null> =>
    page.evaluate(({ lon, lat, ox, oy }) => {
      const map = (window as unknown as { __strataMap: import("maplibre-gl").Map }).__strataMap;
      const p = map.project([lon, lat]);
      const el = document.elementFromPoint(ox + p.x, oy + p.y);
      return p.x > 8 && p.y > 8 && p.x < map.getCanvas().clientWidth - 8 && p.y < map.getCanvas().clientHeight - 8 && el?.closest(".map-canvas") ? { x: p.x, y: p.y } : null;
    }, { ...row, ox: o.x, oy: o.y });
  for (const wantOperator of [true, false]) {
    let seen = false;
    for (const row of wells.filter((r) => (r.operator ? true : false) === wantOperator)) {
      const p = await inView(row);
      if (!p) continue;
      await page.mouse.move(o.x + p.x + 40, o.y + p.y + 40);
      await page.mouse.move(o.x + p.x, o.y + p.y, { steps: 2 });
      try {
        await expect(tip(page).first().locator(".tip-title")).toHaveText(row.well_id, { timeout: 800 });
      } catch {
        continue; // another dot is on top of this one
      }
      const rows = await tip(page).first().locator(".tip-rows > div").allInnerTexts();
      expect(rows[0].replace(/\s+/g, " ")).toContain(wantOperator ? row.operator! : "not on file");
      if (row.status) expect(rows[1]).toContain(row.status);
      await noNull(page);
      seen = true;
      break;
    }
    expect(seen, wantOperator ? "a well with an operator" : "a well with no operator on file").toBe(true);
  }
  expect(w.errors).toEqual([]);
});

test("a gauge says its reading and when it was read", async ({ page }) => {
  const w = watch(page);
  const gauges = fixture<{ gauge_id: string; lon: number; lat: number }[]>("latest_readings.json");
  await openApp(page, { hash: hashOf("tel-replay"), query: "e2e=1" });
  await mapReady(page);
  const o = await origin(page);
  let seen = false;
  for (const g of gauges) {
    const p = await page.evaluate(({ lon, lat }) => {
      const map = (window as unknown as { __strataMap: import("maplibre-gl").Map }).__strataMap;
      const q = map.project([lon, lat]);
      return q.x > 8 && q.y > 8 && q.x < map.getCanvas().clientWidth - 8 && q.y < map.getCanvas().clientHeight - 8 ? { x: q.x, y: q.y } : null;
    }, g);
    if (!p) continue;
    await page.mouse.move(o.x + p.x + 40, o.y + p.y + 40);
    await page.mouse.move(o.x + p.x, o.y + p.y, { steps: 2 });
    try {
      await expect(tip(page).first()).toBeVisible({ timeout: 1000 });
    } catch {
      continue;
    }
    if ((await tip(page).first().getAttribute("data-layer")) !== "gauges") continue;
    await expect(tip(page).first().locator(".tip-title")).toHaveText(g.gauge_id);
    await expect(tip(page).first()).toContainText("ago");
    await noNull(page);
    seen = true;
    break;
  }
  expect(seen).toBe(true);
  expect(w.errors).toEqual([]);
});

/** A spot of the ras-change map with no vector feature on it (the wells, the pipelines and the new pads of the lease are drawn too): the raster on top is all there is. */
async function plainRaster(page: Page): Promise<Pt> {
  return page.evaluate(() => {
    const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
    const vec = m.getStyle().layers.filter((l: { type: string; id: string }) => ["circle", "line", "fill"].includes(l.type) && l.id.startsWith("strata-")).map((l: { id: string }) => l.id);
    for (let y = 200; y < 460; y += 12) for (let x = 400; x < 760; x += 12) if (m.queryRenderedFeatures([[x - 6, y - 6], [x + 16, y + 16]], { layers: vec }).length === 0) return { x, y };
    return { x: 400, y: 200 };
  });
}

test("a raster has no tooltip on hover; a click pins a card that says which layer it is, and what it shows", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("ras-change"), query: "e2e=1" });
  await mapReady(page);
  const o = await origin(page);
  const spot = await plainRaster(page);
  // The mouse moves over the picture: no tooltip follows it, and the cursor stays the plain one.
  await page.mouse.move(o.x + spot.x, o.y + spot.y);
  await page.mouse.move(o.x + spot.x + 6, o.y + spot.y + 3, { steps: 4 });
  await page.waitForTimeout(400);
  await expect(tip(page)).toHaveCount(0);
  await expect(popup(page)).toHaveCount(0);
  expect(await page.evaluate(() => (window as unknown as { __strataMap: { getCanvas(): HTMLElement } }).__strataMap.getCanvas().style.cursor)).not.toBe("pointer");
  // A click pins the raster's card.
  await page.mouse.click(o.x + spot.x + 6, o.y + spot.y + 3);
  await expect(popup(page)).toBeVisible();
  await expect(popup(page).locator(".tip-title")).toHaveText(/^(Imagery|Hillshade|Slope over 10%)$/);
  await expect(popup(page).locator("dt")).toHaveText("Shows");
  await noNull(page, popup(page));
  // It stays while the mouse moves on over the picture, and nothing else shows beside it.
  await page.mouse.move(o.x + spot.x + 30, o.y + spot.y + 12, { steps: 3 });
  await expect(popup(page)).toBeVisible();
  await expect(tip(page)).toHaveCount(0);
  await popup(page).getByRole("button", { name: "Close" }).click();
  await expect(popup(page)).toHaveCount(0);
  expect(w.errors).toEqual([]);
});

// The controls of the app: the same words on hover and on keyboard focus, and aria-describedby points at them while they show.
type Loc = (p: Page) => ReturnType<Page["locator"]>;
// `focus`: what takes the keyboard focus (the element itself by default); false where the element is a label that cannot be focused.
const CHROME: { name: string; hash?: string; query?: string; locator: Loc; label: RegExp; focus?: Loc | false; same?: boolean }[] = [
  { name: "a step dot", locator: (p) => p.locator(".dots button.dot").first(), label: /./ },
  { name: "a minor dot", hash: "#registration/formats", locator: (p) => p.locator(".dots button.minor").first(), label: /./ },
  { name: "the live switch", locator: (p) => p.locator(".foot button.chip[role=switch]"), label: /^Recorded: answers are played back.*R switches to live$/ },
  { name: "the recorded label", locator: (p) => p.locator(".foot .badge-recorded"), label: /^Recorded mode: click for details$/ },
  { name: "the tile source select", locator: (p) => p.locator(".foot select").first(), label: /^Tiles/ },
  { name: "the basemap select", locator: (p) => p.locator(".foot select").nth(1), label: /Gray follows the theme/ },
  { name: "the theme toggle", locator: (p) => p.locator(".theme-toggle"), label: /^Light or dark/ },
  { name: "an act tab", locator: (p) => p.locator(".acts a, nav a").nth(1), label: /./ },
  { name: "a layer in the layer list", hash: hashOf("ras-change"), locator: (p) => p.locator('.map-legend .legend-chip[data-layer="lease_wells"]'), label: /./, focus: (p) => p.locator('.map-legend .legend-chip[data-layer="lease_wells"] .lg-toggle'), same: false },
  { name: "the zoom readout", hash: hashOf("reg-zoom"), locator: (p) => p.locator(".zoom-readout"), label: /^Zoom level of the map now/, focus: false },
  { name: "the Live or recorded switch in the presenter menu", query: "presenter=1", locator: (p) => p.locator(".presenter-menu button[role=switch], [role=dialog] button[role=switch]").first(), label: /Live or recorded/ },
];

for (const c of CHROME) {
  test(`${c.name} has a tooltip on hover and on keyboard focus`, async ({ page }) => {
    const w = watch(page);
    await openApp(page, { hash: c.hash ?? "#registration/registry", query: ["e2e=1", c.query].filter(Boolean).join("&") });
    const el = c.locator(page);
    await expect(el).toBeVisible();
    const box = page.locator("#strata-tip");
    // Hover.
    await el.hover();
    await expect(box).toHaveAttribute("data-open", "1");
    await expect(box.locator(".tip-label")).toHaveText(c.label);
    // aria-describedby is on the control that can take the focus: the element, or the one inside it.
    const heard = typeof c.focus === "function" ? c.focus(page) : el;
    await expect(heard).toHaveAttribute("aria-describedby", "strata-tip");
    const words = await box.innerText();
    expect(words).not.toContain("\\n");
    expect(words.toLowerCase()).not.toContain("null");
    expect(await box.locator(".tip-value").count()).toBeLessThanOrEqual(4);
    // It never blocks the mouse.
    expect(await box.evaluate((e) => getComputedStyle(e).pointerEvents)).toBe("none");
    await page.mouse.move(2, 2);
    await expect(box).not.toHaveAttribute("data-open", "1");
    await expect(heard).not.toHaveAttribute("aria-describedby", /./);
    // Focus by keyboard: the same words, on the control that has the focus.
    if (c.focus !== false) {
      const target = c.focus ? c.focus(page) : el;
      await page.keyboard.press("Tab"); // a key press makes the next focus a keyboard one
      await target.focus();
      await expect(box).toHaveAttribute("data-open", "1");
      if (c.same !== false) expect((await box.innerText()).replace(/\s+/g, " ")).toBe(words.replace(/\s+/g, " "));
      await expect(target).toHaveAttribute("aria-describedby", "strata-tip");
    }
    expect(w.errors).toEqual([]);
  });
}

for (const theme of THEMES) {
  test(`axe is clean with a pinned popup and a control tooltip showing, ${theme} theme`, async ({ page }) => {
    const w = watch(page);
    await openApp(page, { theme, hash: hashOf("reg-zoom"), query: "e2e=1" });
    await mapReady(page);
    const pts = await candidates(page, "public_land");
    const at = await hoverUntilTip(page, pts, "surface");
    const o = await origin(page);
    await page.mouse.click(o.x + at.x, o.y + at.y);
    await expect(popup(page)).toBeVisible();
    await page.locator(".theme-toggle").hover();
    await expect(page.locator("#strata-tip")).toHaveAttribute("data-open", "1");
    const results = await new AxeBuilder({ page }).analyze();
    const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
    expect(w.errors).toEqual([]);
  });
}

for (const theme of THEMES) {
  test(`axe is clean with a pinned raster popup showing, ${theme} theme`, async ({ page }) => {
    const w = watch(page);
    await openApp(page, { theme, hash: hashOf("ras-change"), query: "e2e=1" });
    await mapReady(page);
    const o = await origin(page);
    const spot = await plainRaster(page);
    await page.mouse.move(o.x + spot.x - 4, o.y + spot.y - 4);
    await page.mouse.click(o.x + spot.x, o.y + spot.y);
    await expect(popup(page)).toBeVisible();
    await expect(popup(page).locator("dt")).toHaveText("Shows");
    const results = await new AxeBuilder({ page }).analyze();
    const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
    expect(w.errors).toEqual([]);
  });
}
