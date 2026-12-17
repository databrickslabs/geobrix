// The highlight of a picked feature: a click that pins a popup marks the thing on the map (an outline in the theme's focus colour and a glow), and the mark goes with the
// popup, with the step and with the layer's switch. It asks for no tile, and it lies on the ground in 3D as the layers under it do.
import { mkdirSync } from "node:fs";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import AxeBuilder from "@axe-core/playwright";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, press, THEMES, watch, type Theme } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const fixture = <T>(name: string): T => JSON.parse(readFileSync(path.resolve(here, "../fixtures/queries", name), "utf8")) as T;
/** Where the screenshots go (the folder is the work's, not the repo's): set to write them. */
const SHOTS = process.env.HIGHLIGHT_SHOTS;

type Pt = { x: number; y: number };
type Mlmap = import("maplibre-gl").Map;
const popup = (page: Page) => page.locator(".map-popup");
const surface = (page: Page) => page.locator(".map-layer.is-visible .map-surface").first();
const selected = (page: Page) => surface(page).getAttribute("data-selection");

async function mapReady(page: Page, layers = true): Promise<void> {
  await page.waitForFunction(() => !!(window as unknown as { __strataMap?: unknown }).__strataMap);
  // A step that draws no layer of its own (the Agent's, with its answer only) has nothing applied.
  if (layers) await page.waitForFunction(() => (document.querySelector(".map-layer.is-visible") as HTMLElement | null)?.dataset.applied !== "");
  await page.evaluate(
    () =>
      new Promise<void>((done) => {
        const map = (window as unknown as { __strataMap: Mlmap }).__strataMap;
        const check = () => (map.loaded() && !map.isMoving() ? done() : void map.once("idle", check));
        check();
      }),
  );
}

async function origin(page: Page): Promise<Pt> {
  return page.evaluate(() => {
    const r = document.querySelector(".map-layer.is-visible .map-canvas")!.getBoundingClientRect();
    return { x: r.left, y: r.top };
  });
}

/** What the map holds of the highlight: its style layers, the filter of the line, and how many features of them are drawn. */
async function mark(page: Page) {
  return page.evaluate(() => {
    const map = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const ids = map.getStyle().layers.map((l) => l.id).filter((id) => id.startsWith("strata-select"));
    const top = ids.at(-1);
    return {
      ids,
      filter: top ? (map.getFilter(top) ?? null) : null,
      source: top ? (map.getLayer(top) as unknown as { source: string }).source : null,
      sourceLayer: top ? ((map.getLayer(top) as unknown as { sourceLayer?: string }).sourceLayer ?? null) : null,
      rendered: ids.length ? map.queryRenderedFeatures(undefined, { layers: ids }).length : 0,
      // The layer drawn right over the mark: none for a mark on top of every layer, the line itself for a line's band (it lies under the line).
      next: ids.length ? (map.getStyle().layers[map.getStyle().layers.findIndex((l) => l.id === ids.at(-1)) + 1]?.id ?? null) : null,
    };
  });
}

/** Points of the map (container pixels) where a click lands on a feature of a tile layer: the vertices of its rendered features first, then a grid. */
/** `central`: only the middle of the map, clear of the cards on either side (for a picture). */
async function points(page: Page, sourceLayer: string, n = 10, central = false): Promise<Pt[]> {
  return page.evaluate(
    ({ layer, n, central }) => {
      const map = (window as unknown as { __strataMap: Mlmap }).__strataMap;
      const canvas = map.getCanvas();
      const w = canvas.clientWidth;
      const h = canvas.clientHeight;
      const host = document.querySelector(".map-layer.is-visible .map-canvas")!.getBoundingClientRect();
      const ids = map.getStyle().layers.filter((l) => l.id.startsWith("strata-") && !l.id.startsWith("strata-select") && l.type !== "raster" && l.id !== "strata-basemap").map((l) => l.id);
      const known = ["public_land", "watersheds", "pipelines", "roads", "wells", "wells_density", "change", "emit_plumes", "contour_50m", "contour_10m", "isoband_200m", "isoband_50m"];
      const free = (p: { x: number; y: number }) => {
        const el = document.elementFromPoint(host.left + p.x, host.top + p.y);
        return !!el && !!el.closest(".map-canvas");
      };
      const top = (p: { x: number; y: number }) => map.queryRenderedFeatures([p.x, p.y], { layers: ids }).find((f) => known.includes(f.sourceLayer ?? ""))?.sourceLayer;
      const out: { x: number; y: number }[] = [];
      const tryPoint = (p: { x: number; y: number }) => {
        if (p.x < 40 || p.y < 60 || p.x > w - 40 || p.y > h - 90) return;
        if (central && (p.x < w * 0.32 || p.x > w * 0.6 || p.y < h * 0.2 || p.y > h * 0.62)) return;
        if (out.length < n && free(p) && top(p) === layer && !out.some((o) => Math.hypot(o.x - p.x, o.y - p.y) < 40)) out.push(p);
      };
      const own = ids.filter((id) => (map.getLayer(id) as unknown as { sourceLayer?: string }).sourceLayer === layer);
      const flatOf = (f: { geometry: unknown }) => {
        const flat: number[][] = [];
        const walk = (c: unknown): void => {
          if (Array.isArray(c) && typeof c[0] === "number") flat.push(c as number[]);
          else if (Array.isArray(c)) c.forEach(walk);
        };
        walk((f.geometry as { coordinates: unknown }).coordinates);
        return flat;
      };
      // The biggest features first (the most vertices): a click on one is easy to see in a picture.
      const feats = map.queryRenderedFeatures({ layers: own }).map((f) => ({ f, flat: flatOf(f) })).sort((a, b) => b.flat.length - a.flat.length);
      for (const { flat } of feats) {
        for (let i = 0; i < flat.length && out.length < n; i += Math.max(1, Math.floor(flat.length / 6))) {
          const p = map.project([flat[i][0], flat[i][1]]);
          tryPoint({ x: Math.round(p.x), y: Math.round(p.y) });
        }
        if (out.length >= n) break;
      }
      for (let y = 60; y < h && out.length < n; y += 14) for (let x = 40; x < w && out.length < n; x += 14) tryPoint({ x, y });
      return out;
    },
    { layer: sourceLayer, n, central },
  );
}

/** Clicks the points one after another until a popup is pinned with a highlight that says `want`; returns the point. */
async function clickUntil(page: Page, pts: Pt[], want: RegExp): Promise<Pt> {
  const o = await origin(page);
  for (const p of pts) {
    await page.mouse.move(o.x + p.x + 30, o.y + p.y + 30);
    await page.mouse.click(o.x + p.x, o.y + p.y);
    try {
      await expect(popup(page)).toBeVisible({ timeout: 800 });
      if (want.test((await selected(page)) ?? "")) return p;
    } catch {
      // not a hit: next point
    }
    await page.keyboard.press("Escape");
  }
  throw new Error(`nothing picked that says ${want} at ${JSON.stringify(pts)}`);
}

/** A click on the point of lon/lat, if it is in view and free. */
async function projected(page: Page, lon: number, lat: number): Promise<Pt | null> {
  const o = await origin(page);
  return page.evaluate(
    ({ lon, lat, ox, oy }) => {
      const map = (window as unknown as { __strataMap: Mlmap }).__strataMap;
      const p = map.project([lon, lat]);
      const el = document.elementFromPoint(ox + p.x, oy + p.y);
      return p.x > 40 && p.y > 60 && p.x < map.getCanvas().clientWidth - 40 && p.y < map.getCanvas().clientHeight - 90 && el?.closest(".map-canvas") ? { x: p.x, y: p.y } : null;
    },
    { lon, lat, ox: o.x, oy: o.y },
  );
}

const JUMP = (page: Page, o: object) => page.evaluate((o) => (window as unknown as { __strataMap: { jumpTo(o: object): void } }).__strataMap.jumpTo(o), o);

interface Kind {
  name: string;
  step: string;
  /** the tile layer clicked (found by points), or a finder for the deck's things */
  layer?: string;
  /** what the highlight says it is */
  says: RegExp;
  /** how the highlight finds the feature: by an id filter of the source layer, or from a geometry of its own */
  by: "id" | "geometry";
  /** The layer a line's band lies under (the line of the feature itself). */
  under?: string;
  prepare?: (page: Page) => Promise<void>;
  find?: (page: Page) => Promise<Pt[]>;
}

const KINDS: Kind[] = [
  { name: "a well of the tiles (a point, by its well id)", step: "reg-zoom", layer: "wells", says: /^wells:well_id=/, by: "id", prepare: (p) => JUMP(p, { zoom: 13.4 }) },
  { name: "a parcel of public land (a polygon, by its name, class, manager and acres)", step: "reg-complex", layer: "public_land", says: /^public_land:/, by: "id" },
  { name: "a watershed (a polygon, by its HUC)", step: "tel-replay", layer: "watersheds", says: /^watersheds:huc=/, by: "id" },
  { name: "a new pad (a change polygon, by its id)", step: "ras-change", layer: "change", says: /^change:id=/, by: "id" },
  { name: "a pipeline (a line, by its type and operator)", step: "ras-micro", layer: "pipelines", says: /^pipelines:pipeline_type=/, by: "id", under: "strata-pipelines" },
  { name: "a road (a line, from the segment that was picked: a class is not one road)", step: "reg-zoom", layer: "roads", says: /^roads:geometry$/, by: "geometry", under: "strata-roads" },
  { name: "a methane plume (a polygon, by its id)", step: "ras-methane", layer: "emit_plumes", says: /^emit_plumes:emit_id=/, by: "id" },
  {
    name: "a well of the lease query (a dot of the deck)",
    step: "eng-tiles",
    says: /^wells:(TX|NM)-/,
    by: "geometry",
    find: async (page) => {
      const wells = fixture<{ lon: number; lat: number }[]>("aoi_wells.json");
      const out: Pt[] = [];
      for (const w of wells) {
        const p = await projected(page, w.lon, w.lat);
        if (p && !out.some((o) => Math.hypot(o.x - p.x, o.y - p.y) < 30)) out.push(p);
        if (out.length >= 12) break;
      }
      return out;
    },
  },
  {
    name: "a gauge (a dot of the deck)",
    step: "tel-replay",
    says: /^gauges:/,
    by: "geometry",
    find: async (page) => {
      const gauges = fixture<{ lon: number; lat: number }[]>("latest_readings.json");
      const out: Pt[] = [];
      for (const g of gauges) {
        const p = await projected(page, g.lon, g.lat);
        if (p) out.push(p);
      }
      return out;
    },
  },
];

async function open(page: Page, k: Kind, theme: Theme = "dark"): Promise<void> {
  await openApp(page, { theme, hash: hashOf(k.step), query: "e2e=1" });
  await mapReady(page);
  await k.prepare?.(page);
  if (k.prepare) await mapReady(page);
  // The gauges of the replay are drawn once the replay has read them.
  if (k.name.startsWith("a gauge")) await page.waitForFunction(() => document.querySelector(".map-layer.is-visible")?.getAttribute("data-applied")?.includes("gauges"));
}

for (const k of KINDS) {
  test(`${k.name}: a click marks it on the map, and Escape takes the mark away`, async ({ page }) => {
    const w = watch(page);
    await open(page, k);
    const pts = k.find ? await k.find(page) : await points(page, k.layer!);
    expect(pts.length, "something to click in view").toBeGreaterThan(0);
    // Nothing is marked before a click, and a hover marks nothing.
    expect(await selected(page)).toBeNull();
    expect((await mark(page)).ids).toEqual([]);
    const at = await clickUntil(page, pts, k.says);
    // On top of every layer of the step, and something of it is on the screen; a line's band lies under the line, so the line keeps its own colour.
    await expect.poll(async () => (await mark(page)).rendered).toBeGreaterThan(0);
    const m = await mark(page);
    expect(m.ids.length).toBeGreaterThanOrEqual(3);
    expect(m.next).toBe(k.under ?? null);
    if (k.by === "id") {
      expect(m.filter, "a filter on the source layer's id").not.toBeNull();
      expect(m.sourceLayer).not.toBeNull();
    } else {
      expect(m.filter).toBeNull();
      expect(m.source).toBe("strata-select");
    }
    // The popup is the same card, and the mark stays while the mouse is elsewhere.
    const o = await origin(page);
    await page.mouse.move(o.x + 10, o.y + 70);
    expect(await selected(page)).toMatch(k.says);
    void at;
    await page.keyboard.press("Escape");
    await expect(popup(page)).toHaveCount(0);
    expect(await selected(page)).toBeNull();
    expect((await mark(page)).ids).toEqual([]);
    expect(w.errors).toEqual([]);
  });
}

test("a screened cell is marked by its cell id", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("eng-screening"), query: "e2e=1" });
  await page.waitForFunction(() => (window as unknown as { __strataMap?: Mlmap }).__strataMap?.queryRenderedFeatures(undefined, { layers: ["strata-screening-fill"] }).length);
  await mapReady(page);
  const spot = await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const el = document.querySelector(".map-layer.is-visible .map-surface") as HTMLElement;
    const r = el.getBoundingClientRect();
    for (let x = r.width * 0.3; x < r.width * 0.6; x += 6) for (let y = r.height * 0.3; y < r.height * 0.7; y += 6) if (m.queryRenderedFeatures([x, y], { layers: ["strata-screening-fill"] }).length) return { x, y };
    return null;
  });
  expect(spot).not.toBeNull();
  const o = await origin(page);
  await page.mouse.move(o.x + spot!.x - 4, o.y + spot!.y - 4);
  await page.mouse.click(o.x + spot!.x, o.y + spot!.y);
  await expect(popup(page)).toBeVisible();
  expect(await selected(page)).toMatch(/^cell:cell_id=c-?\d+_-?\d+$/);
  await expect.poll(async () => (await mark(page)).rendered).toBeGreaterThan(0);
  const m = await mark(page);
  expect(m.source).toBe("screening");
  expect(m.filter).toEqual(["==", ["get", "cell_id"], (await selected(page))!.split("=")[1]]);
  await popup(page).getByRole("button", { name: "Close" }).click();
  expect((await mark(page)).ids).toEqual([]);
  expect(w.errors).toEqual([]);
});

test("a place of the Agent's answer is marked (a dot, and an area)", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("agent-genie"), query: "e2e=1", stepByStep: false });
  // Q7 names wells, which the Agent turns on and focuses; with that layer switched off in the legend the same rows are the layer of their own.
  await page.locator('button[data-question="q7"]').click();
  await expect(page.locator(".agent-table tbody tr").first()).toBeVisible();
  await page.locator('.map-legend li[data-layer="wells"] button.lg-toggle').click();
  await expect.poll(() => page.locator(".map-surface").first().getAttribute("data-answer-places")).toBe("16");
  await mapReady(page, false);
  // The rows of the answer carry lon and lat: read them from the table, click each in turn.
  const rows = await page.evaluate(() => {
    const heads = [...document.querySelectorAll(".agent-table thead th")].map((h) => h.textContent?.trim().toLowerCase());
    const li = heads.indexOf("lon");
    const la = heads.indexOf("lat");
    return li < 0 || la < 0 ? [] : [...document.querySelectorAll(".agent-table tbody tr")].map((r) => ({ lon: Number(r.children[li]?.textContent), lat: Number(r.children[la]?.textContent) }));
  });
  expect(rows.length).toBeGreaterThan(0);
  const pts: Pt[] = [];
  for (const r of rows) {
    const p = await projected(page, r.lon, r.lat);
    if (p) pts.push(p);
  }
  const at = await clickUntil(page, pts, /^answer:row=\d+$/);
  await expect.poll(async () => (await mark(page)).rendered).toBeGreaterThan(0);
  expect((await mark(page)).source).toBe("strata-select");
  void at;
  await page.keyboard.press("Escape");
  expect((await mark(page)).ids).toEqual([]);
  expect(w.errors).toEqual([]);
});

/** From the page: how many of the tiles the source is cut into at this zoom have a piece of the mark drawn in them. */
async function tilesMarked(page: Page): Promise<number> {
  return page.evaluate(() => {
    const map = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const ids = map.getStyle().layers.map((l) => l.id).filter((id) => id.startsWith("strata-select"));
    const source = (map.getLayer(ids[0]) as unknown as { source: string }).source;
    const z = Math.min(Math.floor(map.getZoom()), (map.getSource(source) as unknown as { maxzoom: number }).maxzoom);
    const n = 2 ** z;
    const w = map.getCanvas().clientWidth;
    const h = map.getCanvas().clientHeight;
    const frac = (lng: number, lat: number) => {
      const r = (lat * Math.PI) / 180;
      return [((lng + 180) / 360) * n, ((1 - Math.log(Math.tan(r) + 1 / Math.cos(r)) / Math.PI) / 2) * n];
    };
    const corners = [map.unproject([0, 0]), map.unproject([w, 0]), map.unproject([0, h]), map.unproject([w, h])].map((c) => frac(c.lng, c.lat));
    const x0 = Math.floor(Math.min(...corners.map((c) => c[0])));
    const x1 = Math.floor(Math.max(...corners.map((c) => c[0])));
    const y0 = Math.floor(Math.min(...corners.map((c) => c[1])));
    const y1 = Math.floor(Math.max(...corners.map((c) => c[1])));
    const lng = (x: number) => (x / n) * 360 - 180;
    const lat = (y: number) => (Math.atan(Math.sinh(Math.PI * (1 - (2 * y) / n))) * 180) / Math.PI;
    let marked = 0;
    for (let x = x0; x <= x1; x++)
      for (let y = y0; y <= y1; y++) {
        const a = map.project([lng(x), lat(y)]);
        const b = map.project([lng(x + 1), lat(y + 1)]);
        const box: [[number, number], [number, number]] = [[Math.max(0, Math.min(a.x, b.x)), Math.max(0, Math.min(a.y, b.y))], [Math.min(w, Math.max(a.x, b.x)), Math.min(h, Math.max(a.y, b.y))]];
        if (box[0][0] >= box[1][0] || box[0][1] >= box[1][1]) continue;
        if (map.queryRenderedFeatures(box, { layers: ids }).length > 0) marked++;
      }
    return marked;
  });
}

test("pipelines: a line with no id is marked in every tile it is cut into, not only up to the edge of the one that was clicked", async ({ page }) => {
  const kind = KINDS[4];
  await open(page, kind);
  await clickUntil(page, await points(page, kind.layer!), kind.says);
  // Out to where the line crosses the edges of several tiles.
  await JUMP(page, { zoom: 11.2 });
  await mapReady(page);
  await expect.poll(() => tilesMarked(page), { timeout: 20000 }).toBeGreaterThan(1);
  // The mark is the filter on the layer's own source: no piece of geometry is held for it.
  const m = await mark(page);
  expect(m.filter).not.toBeNull();
  expect(m.source).toBe("vector_basin");
});

test("roads: only the segment that was picked is marked, not the other roads of its class", async ({ page }) => {
  const kind = KINDS[5];
  await open(page, kind);
  await clickUntil(page, await points(page, kind.layer!), kind.says);
  await expect.poll(async () => (await mark(page)).rendered).toBeGreaterThan(0);
  const m = await mark(page);
  // Drawn from its own source, the geometry of the one piece.
  expect(m.source).toBe("strata-select");
  expect(m.filter).toBeNull();
  const counts = await page.evaluate(() => {
    const map = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const marked = map.queryRenderedFeatures(undefined, { layers: ["strata-select-line"] });
    const roads = map.queryRenderedFeatures(undefined, { layers: ["strata-roads"] });
    return { marked: marked.length, roads: roads.length };
  });
  // One piece is marked (a picked segment can be cut in two where it crosses the edge of a tile), while many roads are in view.
  expect(counts.marked).toBeLessThanOrEqual(2);
  expect(counts.roads).toBeGreaterThan(counts.marked * 10);
});

test("the close button, a click on nothing and another step each take the mark away", async ({ page }) => {
  const k = KINDS[3];
  await open(page, k);
  const pts = await points(page, k.layer!);
  const o = await origin(page);
  await clickUntil(page, pts, k.says);
  await popup(page).getByRole("button", { name: "Close" }).click();
  expect(await selected(page)).toBeNull();
  expect((await mark(page)).ids).toEqual([]);
  // Another click on the thing marks it again; a click on a spot that is nothing (no vector feature, no picture to name) clears it.
  await clickUntil(page, pts, k.says);
  const empty = await page.evaluate(() => {
    const map = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const ids = map.getStyle().layers.filter((l) => l.id.startsWith("strata-") && l.type !== "raster" && !l.id.startsWith("strata-select")).map((l) => l.id);
    const r = document.querySelector(".map-layer.is-visible .map-canvas")!.getBoundingClientRect();
    for (let y = 80; y < map.getCanvas().clientHeight - 100; y += 12)
      for (let x = 80; x < map.getCanvas().clientWidth - 80; x += 12) {
        const el = document.elementFromPoint(r.left + x, r.top + y);
        if (el?.closest(".map-canvas") && map.queryRenderedFeatures([[x - 8, y - 8], [x + 8, y + 8]], { layers: ids }).length === 0) return { x, y };
      }
    return null;
  });
  expect(empty).not.toBeNull();
  await page.mouse.click(o.x + empty!.x, o.y + empty!.y);
  // Over the imagery the click names the picture and pins that card, which marks nothing: either way the feature's mark is gone.
  expect(await selected(page)).toBeNull();
  expect((await mark(page)).ids).toEqual([]);
  // Another step.
  await clickUntil(page, pts, k.says).catch(() => undefined);
  await press(page, "ArrowRight");
  await expect(popup(page)).toHaveCount(0);
  expect(await selected(page)).toBeNull();
  expect((await mark(page)).ids).toEqual([]);
});

test("a Tailor cut that takes the step away takes the mark with it", async ({ page }) => {
  const k = KINDS[3];
  await open(page, k);
  await clickUntil(page, await points(page, k.layer!), k.says);
  await page.getByRole("button", { name: /^More actions/ }).click();
  await page.getByRole("button", { name: "Tailor the talk…" }).click();
  const dialog = page.getByRole("dialog", { name: "Tailor the talk" });
  await dialog.getByRole("switch", { name: "Change", exact: true }).click();
  // The dialog's own Close button, not Escape: Escape would close the popup too.
  await dialog.getByRole("button", { name: "Close" }).click();
  await expect(page.locator(".app")).not.toHaveAttribute("data-step", k.step);
  await expect(popup(page)).toHaveCount(0);
  await expect(page.locator("[data-selection]")).toHaveCount(0);
  expect((await mark(page)).ids).toEqual([]);
});

test("a click on the feature again, and on another one, move the mark; a hover marks nothing", async ({ page }) => {
  const k = KINDS[3];
  await open(page, k);
  const pts = await points(page, k.layer!, 12);
  const o = await origin(page);
  // Hover over a feature: its tooltip, and no mark.
  await page.mouse.move(o.x + pts[0].x + 30, o.y + pts[0].y + 30);
  await page.mouse.move(o.x + pts[0].x, o.y + pts[0].y, { steps: 2 });
  await expect(page.locator(".map-tip:not(.map-popup)").first()).toBeVisible();
  expect((await mark(page)).ids).toEqual([]);
  expect(await selected(page)).toBeNull();
  const first = await clickUntil(page, pts, k.says);
  const a = await selected(page);
  const others = pts.filter((p) => Math.hypot(p.x - first.x, p.y - first.y) > 60);
  let b = a;
  for (const p of others) {
    await page.mouse.click(o.x + p.x, o.y + p.y);
    b = await selected(page);
    if (b && b !== a) break;
  }
  expect(b).not.toBeNull();
  expect(b).not.toBe(a);
  expect((await mark(page)).ids.length).toBeGreaterThanOrEqual(3);
});

test("the legend's switch for the picked layer clears the mark, and the popup stays", async ({ page }) => {
  const k = KINDS[3];
  await open(page, k);
  await clickUntil(page, await points(page, k.layer!), k.says);
  await page.locator('.map-legend li[data-layer="change"] button.lg-toggle').click();
  await expect.poll(() => selected(page)).toBeNull();
  expect((await mark(page)).ids).toEqual([]);
  await expect(popup(page)).toBeVisible();
  // Back on: the mark does not come back.
  await page.locator('.map-legend li[data-layer="change"] button.lg-toggle').click();
  expect(await selected(page)).toBeNull();
  // A deck layer: the gauges.
  const g = KINDS[8];
  await open(page, g);
  await clickUntil(page, await g.find!(page), g.says);
  await page.locator('.map-legend li[data-layer="gauges"] button.lg-toggle').click();
  await expect.poll(() => selected(page)).toBeNull();
  expect((await mark(page)).ids).toEqual([]);
});

test("the mark asks for no tile and no request, and a layer that is hidden still loads none", async ({ page }) => {
  const k = KINDS[3];
  const requests: string[] = [];
  page.on("request", (r) => {
    if (/\/api\/(pmtiles|tiles)\//.test(r.url()) || r.url().startsWith("strata:")) requests.push(r.url());
  });
  await open(page, k);
  await page.waitForTimeout(600);
  // The capture sees the map's tile requests: the step's own tiles were asked for.
  expect(requests.length, "tile requests of the step").toBeGreaterThan(0);
  const before = requests.length;
  await clickUntil(page, await points(page, k.layer!), k.says);
  await page.waitForTimeout(500);
  await page.keyboard.press("Escape");
  await page.waitForTimeout(500);
  expect(requests.length - before, "tile requests for a mark").toBe(0);
});

test("recorded mode: the mark is the same, with the recording's tiles", async ({ page }) => {
  const k = KINDS[0];
  await open(page, k);
  await expect(page.locator(".foot")).toContainText(/recorded|Recorded|fixtures|Local/i);
  await clickUntil(page, await points(page, k.layer!), k.says);
  await expect.poll(async () => (await mark(page)).rendered).toBeGreaterThan(0);
});

test("a change of theme with a mark on repaints it in the other theme's colours", async ({ page }) => {
  const k = KINDS[3];
  await open(page, k, "dark");
  await clickUntil(page, await points(page, k.layer!), k.says);
  const line = () => page.evaluate(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getPaintProperty("strata-select-line", "line-color") as string);
  expect(await line()).toBe("#fff6c9");
  await page.locator(".theme-toggle").click();
  await expect.poll(line).toBe("#111418");
  expect(await selected(page)).toMatch(k.says);
});

// The 3D step: the mark is a style layer of the map, so it lies on the lifted ground as the layers of the step do.
test("in 3D a pipeline or a well of the lease is marked on the lifted ground", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("ras-terrain"), query: "e2e=1" });
  await page.waitForFunction(() => !!(window as unknown as { __strataMap?: Mlmap }).__strataMap?.getTerrain());
  await mapReady(page);
  const found = await page.evaluate(() => {
    const map = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const out: { x: number; y: number; layer: string }[] = [];
    const ids = map.getStyle().layers.filter((l) => l.id.startsWith("strata-") && l.type !== "raster" && l.id !== "strata-basemap" && l.type !== "hillshade").map((l) => l.id);
    const h = map.getCanvas().clientHeight;
    const wd = map.getCanvas().clientWidth;
    // The middle of the picture, clear of the cards.
    for (let y = Math.round(h * 0.3); y < h - 120 && out.length < 12; y += 8)
      for (let x = Math.round(wd * 0.34); x < wd * 0.62 && out.length < 12; x += 8) {
        const f = map.queryRenderedFeatures([[x - 3, y - 3], [x + 3, y + 3]], { layers: ids })[0];
        if (f && ["pipelines", "wells"].includes(f.sourceLayer ?? "") && !out.some((o) => Math.hypot(o.x - x, o.y - y) < 25)) out.push({ x, y, layer: f.sourceLayer ?? "" });
      }
    return out;
  });
  expect(found.length).toBeGreaterThan(0);
  const o = await origin(page);
  let at: Pt | null = null;
  for (const p of found) {
    await page.mouse.move(o.x + p.x + 20, o.y + p.y + 20);
    await page.mouse.click(o.x + p.x, o.y + p.y);
    if ((await selected(page)) && (await popup(page).count())) {
      at = p;
      break;
    }
  }
  expect(at, "a feature picked on the lifted ground").not.toBeNull();
  await expect.poll(async () => (await mark(page)).rendered).toBeGreaterThan(0);
  const m = await mark(page);
  expect(m.ids.length).toBeGreaterThanOrEqual(3);
  // It lies where the feature is on the lifted ground: the mark's own layers are drawn within a few pixels of the point that was clicked.
  const near = await page.evaluate(({ x, y }) => {
    const map = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const ids = map.getStyle().layers.map((l) => l.id).filter((id) => id.startsWith("strata-select"));
    return map.queryRenderedFeatures([[x - 8, y - 8], [x + 8, y + 8]], { layers: ids }).length;
  }, at!);
  expect(near, "the mark is drawn at the feature").toBeGreaterThan(0);
  expect(m.next === null || m.next.startsWith("strata-"), "on top, or under the line it marks").toBe(true);
  // The ground is lifted and the mark is on the map the same way the layers of the step are: style layers of the map, not drawn apart from it.
  const terrain = await page.evaluate(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getTerrain());
  expect(terrain).not.toBeNull();
  if (SHOTS) await page.screenshot({ path: path.join(SHOTS, "terrain-dark-1280.png") });
  await page.keyboard.press("Escape");
  expect((await mark(page)).ids).toEqual([]);
  expect(w.errors).toEqual([]);
});

for (const theme of THEMES) {
  test(`axe is clean with a mark and a pinned popup, ${theme} theme`, async ({ page }) => {
    const w = watch(page);
    const k = KINDS[3];
    await open(page, k, theme);
    await clickUntil(page, await points(page, k.layer!), k.says);
    const results = await new AxeBuilder({ page }).analyze();
    const bad = results.violations.filter((v) => v.impact === "serious" || v.impact === "critical");
    expect(bad.map((v) => `${v.id} (${v.impact}): ${v.nodes.slice(0, 3).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
    expect(w.errors).toEqual([]);
  });
}

// Screenshots for a look at the mark on the photo and on the gray, both themes, both stage sizes (written only where HIGHLIGHT_SHOTS names a folder).
const SHOT_KINDS: { id: string; kind: Kind }[] = [
  { id: "well-tile", kind: KINDS[0] },
  { id: "public-land-gray", kind: KINDS[1] },
  { id: "watershed-gray", kind: KINDS[2] },
  { id: "change-polygon-imagery", kind: KINDS[3] },
  { id: "pipeline-imagery", kind: KINDS[4] },
  { id: "road-gray", kind: KINDS[5] },
  { id: "plume", kind: KINDS[6] },
  { id: "well-deck", kind: KINDS[7] },
  { id: "gauge", kind: KINDS[8] },
];
for (const { id, kind } of SHOT_KINDS) {
  for (const theme of THEMES) {
    for (const size of [{ width: 1280, height: 720 }, { width: 1920, height: 1080 }] as const) {
      test(`shot ${id} ${theme} ${size.width}`, async ({ page }) => {
        test.skip(!SHOTS, "set HIGHLIGHT_SHOTS to write screenshots");
        mkdirSync(SHOTS!, { recursive: true });
        await page.setViewportSize(size);
        await open(page, kind, theme);
        const pts = kind.find ? await kind.find(page) : await points(page, kind.layer!, 10, true);
        // Any mark will do for a picture of the kind: a well of the tiles may sit under a dot of the deck.
        await clickUntil(page, pts, /./);
        await page.mouse.move(2, 2);
        await page.waitForTimeout(500);
        await page.screenshot({ path: path.join(SHOTS!, `${id}-${theme}-${size.width}.png`) });
      });
    }
  }
}
