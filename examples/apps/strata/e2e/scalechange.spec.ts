// The whole of Loving and Ward, changed: the headline from the summary table, an overview of dots and outlines below the first zoom of the tiles, and the
// polygons with their tooltips once the tiles are there.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const fx = <T>(name: string): T => JSON.parse(readFileSync(path.resolve(here, "../fixtures", name), "utf8")) as T;
const summary = fx<Record<string, number | string>[]>("queries/scale_change_summary.json")[0];
const window_ = fx<{ bbox: number[] }>("change_aoi_s_window.json").bbox;

interface Mlmap {
  isMoving(): boolean;
  jumpTo(o: unknown): void;
  getZoom(): number;
  queryRenderedFeatures(p?: unknown, o?: unknown): { properties: Record<string, unknown> }[];
}

test("the headline is the table's row, and the overview has the outlines and the dots below the tiles' first zoom", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("ras-scale-change"), query: "e2e=1" });
  const acres = Math.round(Number(summary.disturbed_acres_new)).toLocaleString("en-US");
  await expect(page.locator("[data-headline]")).toContainText(`${acres} acres newly disturbed since ${summary.since_year}`);
  await expect(page.locator("[data-headline]")).toContainText(`${Number(summary.new_pads).toLocaleString("en-US")} new pads`);
  await expect(page.locator("[data-headline]")).toContainText(`${(Number(summary.input_bytes) / 1e9).toFixed(1)} GB of NAIP (${summary.since_year} + ${summary.to_year})`);
  await expect(page.locator("[data-took]")).toContainText("of wall-clock time");
  const counts = fx<Record<string, number>[]>("queries/scale_change_counts.json")[0];
  await expect(page.locator("[data-polygons]")).toHaveText(`${counts.in_counties.toLocaleString("en-US")} polygons in the two counties, and ${counts.outside.toLocaleString("en-US")} just outside them (${counts.total.toLocaleString("en-US")} drawn)`);
  // The yellow square is Lease A, and both leases are named while the map is far out.
  await expect(page.locator(".map-surface")).toHaveAttribute("data-lease-labels", "Lease A,Lease B");
  await expect(page.locator(".map-layer")).toHaveAttribute("data-applied", /scale_change,change_aoi_s/);
  await page.waitForFunction(() => !(window as unknown as { __strataMap: Mlmap }).__strataMap.isMoving());
  // The slope and the terrain of the counties are drawn under the change, from their own fixture tiles.
  await expect(page.locator(".map-surface")).toHaveAttribute("data-style-layers", /strata-changeaois-fill/);
  await expect(page.locator(".map-surface")).toHaveAttribute("data-style-layers", /slopeaois/);
  await expect(page.locator(".map-surface")).toHaveAttribute("data-style-layers", /reliefaois/);
  expect(await page.evaluate(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getZoom())).toBeLessThan(10);
  await expect(page.locator(".map-surface")).toHaveAttribute("data-overview", "outline,dots");
  // The slope is listed with its swatches, not as building, and the data layer names the two counties, each in its own colour.
  await expect(page.locator('.legend-chip[data-layer="slope_aoi_s"]')).not.toHaveAttribute("data-building", "1");
  await expect(page.locator('.legend-chip[data-layer="slope_aoi_s"] .lg-swatch-row')).not.toHaveCount(0);
  await expect(page.locator('.legend-chip[data-layer="scale_change"]')).toContainText("Loving County, TX");
  await expect(page.locator('.legend-chip[data-layer="scale_change"]')).toContainText("Ward County, TX");
  await expect(page.locator('.legend-chip[data-layer="change_aoi_s"]')).toContainText("New ground");
  expect(w.errors).toEqual([]);
});

test("past the first zoom the tiles take over from the dots, and a polygon says its acres, its flights and its nearest well", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-scale-change"), query: "e2e=1" });
  const [west, south, east, north] = window_;
  await page.evaluate(([lng, lat]) => (window as unknown as { __strataMap: Mlmap }).__strataMap.jumpTo({ center: [lng, lat], zoom: 11.6 }), [(west + east) / 2, (south + north) / 2]);
  await expect(page.locator(".map-surface")).toHaveAttribute("data-overview", "outline");
  // Close in, the outlines need no name.
  await expect(page.locator(".map-surface")).toHaveAttribute("data-lease-labels", "");
  await page.waitForFunction(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.queryRenderedFeatures(undefined, { layers: ["strata-changeaois-fill"] }).length > 0);
  const where = await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const el = document.querySelector(".map-surface") as HTMLElement;
    const r = el.getBoundingClientRect();
    for (let y = 80; y < r.height - 140; y += 4) for (let x = 60; x < r.width - 420; x += 4) if (m.queryRenderedFeatures([x, y] as never, { layers: ["strata-changeaois-fill"] } as never).length) return { x: r.left + x, y: r.top + y };
    return null;
  });
  expect(where, "a polygon of the counties").not.toBeNull();
  await page.mouse.move(where!.x + 6, where!.y + 6);
  await page.mouse.move(where!.x, where!.y);
  const tip = page.locator(".map-tip[data-layer='change']");
  await expect(tip).toBeVisible();
  await expect(tip).toContainText("Acres");
  await expect(tip).toContainText(`${summary.since_year} to ${summary.to_year}`);
  await expect(tip).toContainText("Nearest well");
});

test("the note says the tiles are a sample window where the map runs past it, and not at the planned views", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-scale-change"), query: "e2e=1" });
  await page.waitForFunction(() => !(window as unknown as { __strataMap: Mlmap }).__strataMap.isMoving());
  // The window is where the archive has tiles for the frames the talk shows: its own box, from the archive.
  const info = (await (await page.request.get("/api/tiles/info")).json()) as Record<string, { window?: boolean; bounds: number[] }>;
  expect(info.change_aoi_s.window).toBe(true);
  const [west, south, east, north] = info.change_aoi_s.bounds;
  const jump = (center: [number, number], zoom: number) => page.evaluate(([c, z]) => (window as unknown as { __strataMap: Mlmap }).__strataMap.jumpTo({ center: c, zoom: z }), [center, zoom] as const);
  // The overview asks for no tiles of the window; the planned close view is inside it.
  await expect(page.locator("[data-window-note]")).toHaveCount(0);
  await jump([-103.5, 31.8], 11.4);
  await page.waitForTimeout(500);
  await expect(page.locator("[data-window-note]")).toHaveCount(0);
  // Ward's close view is a planned view too, and inside the window.
  await jump([-103.2, 31.5], 11.4);
  await page.waitForTimeout(500);
  await expect(page.locator("[data-window-note]")).toHaveCount(0);
  // Pushed past the west edge of the window, the frame runs past it.
  await jump([west - 0.05, (south + north) / 2], 11.4);
  await expect(page.locator("[data-window-note]")).toContainText("Sample window");
  expect(east).toBeGreaterThan(west);
});
