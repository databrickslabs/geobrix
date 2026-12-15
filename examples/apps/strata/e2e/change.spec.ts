// New ground on Lease A: the same ground in two flights with a handle between them (a second map, in step with the first), the change
// polygons with their tooltips, and the card of the three numbers of change_summary with the size they were found in.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const fx = <T>(name: string): T => JSON.parse(readFileSync(path.resolve(here, "../fixtures/queries", name), "utf8")) as T;
const summary = fx<{ aoi_name: string; since_year: number; to_year: number; disturbed_acres_new: number; new_pads: number; pads_without_well_100m: number }[]>("change_summary.json").find((r) => r.aoi_name === "hero")!;
const polygons = fx<{ id: string; acres: number; first_year: number; last_year: number; nearest_well_m: number | null; is_pad: boolean; has_well_100m: boolean }[]>("change_polygons.json");

interface Mlmap {
  getPitch(): number;
  getBearing(): number;
  _listeners?: Record<string, unknown[]>;
  getContainer(): HTMLElement;
  getZoom(): number;
  getCenter(): { lng: number; lat: number };
  project(p: [number, number]): { x: number; y: number };
  isMoving(): boolean;
  queryRenderedFeatures(p?: unknown, o?: unknown): { properties: Record<string, unknown> }[];
  jumpTo(o: unknown): void;
}
const win = (page: Page) => page.evaluate(() => {
  const w = window as unknown as { __strataMap: Mlmap; __strataCompare?: Mlmap };
  return { main: { z: w.__strataMap.getZoom(), c: w.__strataMap.getCenter() }, cmp: w.__strataCompare ? { z: w.__strataCompare.getZoom(), c: w.__strataCompare.getCenter() } : null };
});

async function open(page: Page) {
  await openApp(page, { hash: hashOf("ras-change"), query: "e2e=1" });
  await page.waitForFunction(() => !!(window as unknown as { __strataCompare?: unknown }).__strataCompare);
  await page.waitForFunction(() => !(window as unknown as { __strataMap: Mlmap }).__strataMap.isMoving());
}

test("a second map holds the older flight, follows the first, and is cut at the handle", async ({ page }) => {
  const w = watch(page);
  await open(page);
  await expect(page.locator(".map-layer")).toHaveAttribute("data-applied", /naip2012/);
  await expect(page.locator(".map-surface")).toHaveAttribute("data-compare", "naip_2012");
  // Moving the first map moves the second, whatever moved it.
  await page.evaluate(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.jumpTo({ center: [-103.835, 32.004], zoom: 13.6 }));
  await page.waitForFunction(() => Math.abs((window as unknown as { __strataCompare: Mlmap }).__strataCompare.getZoom() - 13.6) < 1e-6);
  const a = await win(page);
  expect(a.cmp!.z).toBeCloseTo(a.main.z, 6);
  expect(a.cmp!.c.lng).toBeCloseTo(a.main.c.lng, 6);
  expect(a.cmp!.c.lat).toBeCloseTo(a.main.c.lat, 6);
  // The handle is a slider named for the two flights, in the middle, and the second map is clipped there.
  const handle = page.getByRole("slider", { name: `Swipe between the ${summary.since_year} and ${summary.to_year} flights` });
  await expect(handle).toHaveAttribute("aria-valuenow", "50");
  const clip = () => page.locator(".map-compare").evaluate((el) => (el as HTMLElement).style.clipPath);
  expect(await clip()).toMatch(/inset\(0(px)? 50(\.0+)?% 0(px)? 0(px)?\)/);
  await handle.focus();
  await page.keyboard.press("ArrowRight");
  await expect(handle).toHaveAttribute("aria-valuenow", "55");
  expect(await clip()).toMatch(/inset\(0(px)? 45(\.0+)?% 0(px)? 0(px)?\)/);
  await page.keyboard.press("Home");
  await expect(handle).toHaveAttribute("aria-valuenow", "0");
  // A drag moves it too.
  const box = (await page.locator(".map-layer").boundingBox())!;
  const h = (await handle.boundingBox())!;
  await page.mouse.move(h.x + h.width / 2, box.y + box.height / 2);
  await page.mouse.down();
  await page.mouse.move(box.x + box.width * 0.7, box.y + box.height / 2, { steps: 6 });
  await page.mouse.up();
  const now = Number(await handle.getAttribute("aria-valuenow"));
  expect(now).toBeGreaterThan(60);
  expect(now).toBeLessThan(80);
  expect(w.errors).toEqual([]);
});

test("the card shows the three numbers of change_summary and the size they were found in", async ({ page }) => {
  await open(page);
  const card = page.getByRole("complementary", { name: "New ground on Lease A" });
  await expect(card).toBeVisible();
  await expect(card.locator('[data-figure="acres"] dd')).toHaveText(summary.disturbed_acres_new.toFixed(1));
  await expect(card.locator('[data-figure="pads"] dd')).toHaveText(String(summary.new_pads));
  await expect(card.locator('[data-figure="nowell"] dd')).toHaveText(String(summary.pads_without_well_100m));
  await expect(card).toContainText(`${summary.since_year} to ${summary.to_year}`);
  await expect(card.locator('[data-size="change"]')).toHaveText(/found in .* pixels of the older flight .*: .* pieces, .* polygons/);
});

test("hovering a change polygon says its acres, the flights it lies between and its nearest well", async ({ page }) => {
  await open(page);
  // The synthetic tiles carry the real ids and acres: pick the largest polygon on screen at this view.
  await page.waitForTimeout(1500);
  const hit = await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    // Only the newer flight's side (the right of the handle, clear of the card) shows the polygons.
    const el = document.querySelector(".map-surface") as HTMLElement;
    const f = m.queryRenderedFeatures([[el.clientWidth * 0.55, 40], [el.clientWidth - 400, el.clientHeight - 40]] as never, { layers: ["strata-change-fill"] } as never);
    const best = [...f].sort((a, b) => Number(b.properties.acres) - Number(a.properties.acres))[0];
    return best ? { id: String(best.properties.id), acres: Number(best.properties.acres) } : null;
  });
  expect(hit, "a change polygon is drawn").not.toBeNull();
  const row = polygons.find((p) => p.id === hit!.id)!;
  // Find the pixel of the polygon: sweep the map for a point where the tip names it.
  const where = await page.evaluate((id) => {
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const el = document.querySelector(".map-surface") as HTMLElement;
    const w = el.clientWidth, h = el.clientHeight;
    for (let y = 40; y < h - 40; y += 6) for (let x = w * 0.55; x < w - 400; x += 6) {
      const f = m.queryRenderedFeatures([x, y] as never, { layers: ["strata-change-fill"] } as never);
      if (f.some((q) => String(q.properties.id) === id)) {
        const r = el.getBoundingClientRect();
        return { x: r.left + x, y: r.top + y };
      }
    }
    return null;
  }, hit!.id);
  expect(where).not.toBeNull();
  // The lease's wells are drawn over the polygons on this step too (they sit on the pads): they would answer the hover first, so they are put aside for this check.
  await page.evaluate(() => (window as unknown as { __strataMap: Mlmap & { setLayoutProperty(l: string, p: string, v: string): void } }).__strataMap.setLayoutProperty("strata-lease_wells", "visibility", "none"));
  await page.mouse.move(where!.x - 3, where!.y - 3);
  await page.mouse.move(where!.x, where!.y);
  const tip = page.locator(".map-tip[data-layer='change']");
  await expect(tip).toBeVisible();
  await expect(tip).toContainText("Acres");
  await expect(tip).toContainText(`${row.first_year} to ${row.last_year}`);
  await expect(tip).toContainText(row.nearest_well_m === null ? "none within 5 km" : row.nearest_well_m < 1 ? "on the pad" : "m");
  await expect(tip).toContainText(row.is_pad ? "New pad" : "New ground");
});

const camera = (page: Page) =>
  page.evaluate(() => {
    const w = window as unknown as { __strataMap: Mlmap; __strataCompare: Mlmap };
    const f = (m: Mlmap) => ({ pitch: m.getPitch(), bearing: m.getBearing(), zoom: m.getZoom(), lng: m.getCenter().lng, lat: m.getCenter().lat });
    return { main: f(w.__strataMap), cmp: f(w.__strataCompare) };
  });

test("the second map takes the first one's pitch and bearing as well as its centre and zoom, whatever moves the first", async ({ page }) => {
  await open(page);
  for (const [pitch, bearing] of [[40, 33], [10, -70], [0, 0]]) {
    await page.evaluate(([p, b]) => (window as unknown as { __strataMap: Mlmap & { jumpTo(o: unknown): void } }).__strataMap.jumpTo({ pitch: p, bearing: b, zoom: 13.2 }), [pitch, bearing]);
    await page.waitForFunction(([p, b]) => Math.abs((window as unknown as { __strataCompare: Mlmap }).__strataCompare.getPitch() - p) < 1e-6 && Math.abs((window as unknown as { __strataCompare: Mlmap }).__strataCompare.getBearing() - b) < 1e-6, [pitch, bearing]);
    const c = await camera(page);
    expect(c.cmp.pitch).toBeCloseTo(c.main.pitch, 6);
    expect(c.cmp.bearing).toBeCloseTo(c.main.bearing, 6);
    expect(c.cmp.zoom).toBeCloseTo(c.main.zoom, 6);
    expect(c.cmp.lng).toBeCloseTo(c.main.lng, 6);
    expect(c.cmp.lat).toBeCloseTo(c.main.lat, 6);
  }
});

test("leaving the step takes the second map away: its element, its map, and the first map's two listeners", async ({ page }) => {
  await open(page);
  const listeners = () =>
    page.evaluate(() => {
      const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
      return { move: m._listeners?.move?.length ?? 0, resize: m._listeners?.resize?.length ?? 0, compare: document.querySelectorAll(".map-compare").length, attr: document.querySelector(".map-surface")?.getAttribute("data-compare") ?? null };
    });
  const withSwipe = await listeners();
  expect(withSwipe).toMatchObject({ compare: 1, attr: "naip_2012" });
  const second = await page.evaluateHandle(() => (window as unknown as { __strataCompare: Mlmap }).__strataCompare.getContainer());
  await page.evaluate(() => (window.location.hash = "#raster/imagery-and-slope"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-tiles");
  await page.waitForFunction(() => document.querySelectorAll(".map-compare").length === 0);
  const without = await listeners();
  expect(without).toMatchObject({ compare: 0, attr: null });
  expect(without.move).toBe(withSwipe.move - 1);
  expect(without.resize).toBe(withSwipe.resize - 1);
  expect(await second.evaluate((el) => (el as HTMLElement).isConnected)).toBe(false);
  // And back again: one second map, one pair of listeners.
  await page.evaluate(() => (window.location.hash = "#raster/change"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-change");
  await page.waitForFunction(() => document.querySelectorAll(".map-compare").length === 1);
  expect(await listeners()).toMatchObject({ move: withSwipe.move, resize: withSwipe.resize, compare: 1 });
});

test("a change polygon under the older flight is not there to hover", async ({ page }) => {
  await open(page);
  await page.waitForTimeout(1500);
  const where = await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const el = document.querySelector(".map-surface") as HTMLElement;
    const r = el.getBoundingClientRect();
    for (let y = 60; y < r.height - 160; y += 4) for (let x = r.width * 0.55; x < r.width - 380; x += 4) if (m.queryRenderedFeatures([x, y] as never, { layers: ["strata-change-fill"] } as never).length) return { x: r.left + x, y: r.top + y };
    return null;
  });
  expect(where, "a polygon on the newer side").not.toBeNull();
  await page.mouse.move(where!.x + 8, where!.y + 8);
  await page.mouse.move(where!.x, where!.y);
  await expect(page.locator(".map-tip[data-layer='change']")).toBeVisible();
  // The handle at the far right puts the older flight over everything: the polygons are hidden, so there is nothing to say of them.
  const handle = page.getByRole("slider");
  await handle.focus();
  await page.keyboard.press("End");
  await expect(handle).toHaveAttribute("aria-valuenow", "100");
  await page.mouse.move(where!.x + 40, where!.y + 40);
  await page.mouse.move(where!.x, where!.y);
  await page.waitForTimeout(500);
  await expect(page.locator(".map-tip[data-layer='change']")).toHaveCount(0);
});
