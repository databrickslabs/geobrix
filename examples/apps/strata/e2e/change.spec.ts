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
    const f = m.queryRenderedFeatures(undefined, { layers: ["strata-change-fill"] });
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
    for (let y = 40; y < h - 40; y += 6) for (let x = 40; x < w - 40; x += 6) {
      const f = m.queryRenderedFeatures([x, y] as never, { layers: ["strata-change-fill"] } as never);
      if (f.some((q) => String(q.properties.id) === id)) {
        const r = el.getBoundingClientRect();
        return { x: r.left + x, y: r.top + y };
      }
    }
    return null;
  }, hit!.id);
  expect(where).not.toBeNull();
  await page.mouse.move(where!.x - 3, where!.y - 3);
  await page.mouse.move(where!.x, where!.y);
  const tip = page.locator(".map-tip[data-layer='change']");
  await expect(tip).toBeVisible();
  await expect(tip).toContainText("Acres");
  await expect(tip).toContainText(`${row.first_year} to ${row.last_year}`);
  await expect(tip).toContainText(row.nearest_well_m === null ? "none within 5 km" : row.nearest_well_m < 1 ? "on the pad" : "m");
  await expect(tip).toContainText(row.is_pad ? "New pad" : "New ground");
});
