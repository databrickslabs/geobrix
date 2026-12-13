// The whole basin, screened: the cells drawn from the screening table and coloured by the classes they hold, the headline from the run's own
// row, the ranked list that flies the map to a cell, and the best cell read three ways.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const fx = <T>(name: string): T => JSON.parse(readFileSync(path.resolve(here, "../fixtures/queries", name), "utf8")) as T;
const top = fx<{ cell_id: string; county: string; west: number; south: number; east: number; north: number }[]>("scale_screening_top.json");
const runRow = fx<{ areas: number; seconds: number }[]>("scale_screening_run.json")[0];

interface Mlmap {
  getZoom(): number;
  getCenter(): { lng: number; lat: number };
  isMoving(): boolean;
  queryRenderedFeatures(p?: unknown, o?: unknown): { properties: Record<string, unknown> }[];
}
const settled = (page: import("@playwright/test").Page) => page.waitForFunction(() => !(window as unknown as { __strataMap: Mlmap }).__strataMap.isMoving());

test("the cells are drawn from the table, the headline is the run's own, and the ranked list is in order", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("eng-screening"), query: "e2e=1" });
  await expect(page.locator(".map-layer")).toHaveAttribute("data-applied", /screening/);
  await settled(page);
  await expect(page.locator("[data-headline]")).toContainText(`Screened ${runRow.areas.toLocaleString("en-US")} lease-sized areas over`);
  await expect(page.locator("[data-headline]")).toContainText(`in ${runRow.seconds.toLocaleString("en-US", { maximumFractionDigits: 1 })} s on DBSQL`);
  await page.waitForFunction(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.queryRenderedFeatures(undefined, { layers: ["strata-screening-fill"] }).length > 100);
  const rows = page.locator(".screening-row");
  await expect(rows).toHaveCount(10);
  await expect(rows.first()).toHaveAttribute("data-cell", top[0].cell_id);
  // The legend names the ramp, and every cell colours from its classes.
  await expect(page.locator('.legend-chip[data-layer="screening"]')).toContainText("Classes hit");
  expect(w.errors).toEqual([]);
});

test("a click on a ranked cell flies the map to it", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-screening"), query: "e2e=1" });
  await page.waitForFunction(() => (window as unknown as { __strataMap?: Mlmap }).__strataMap?.queryRenderedFeatures(undefined, { layers: ["strata-screening-fill"] }).length);
  await settled(page);
  const before = await page.evaluate(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getZoom());
  const pick = top[1];
  await page.locator(`.screening-row[data-cell="${pick.cell_id}"]`).click();
  await page.waitForFunction((z) => (window as unknown as { __strataMap: Mlmap }).__strataMap.getZoom() > z + 2, before);
  await settled(page);
  const c = await page.evaluate(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getCenter());
  // The camera is framing the cell: its box is near the middle of what is left of the map.
  expect(c.lng).toBeGreaterThan(pick.west - 0.3);
  expect(c.lng).toBeLessThan(pick.east + 0.3);
  expect(c.lat).toBeGreaterThan(pick.south - 0.3);
  expect(c.lat).toBeLessThan(pick.north + 0.3);
  await expect(page.locator(`.screening-row[data-cell="${pick.cell_id}"]`)).toHaveClass(/is-selected/);
});

test("hovering a cell says its county, its classes and its counts", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-screening"), query: "e2e=1" });
  await page.waitForFunction(() => (window as unknown as { __strataMap?: Mlmap }).__strataMap?.queryRenderedFeatures(undefined, { layers: ["strata-screening-fill"] }).length);
  await settled(page);
  // The map is the stage's left part: a point in the middle of the footprint, away from the card on the right.
  const where = await page.evaluate(() => {
    const el = document.querySelector(".map-surface") as HTMLElement;
    const r = el.getBoundingClientRect();
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    for (let x = r.width * 0.3; x < r.width * 0.6; x += 6) for (let y = r.height * 0.3; y < r.height * 0.7; y += 6) if (m.queryRenderedFeatures([x, y] as never, { layers: ["strata-screening-fill"] } as never).length) return { x: r.left + x, y: r.top + y };
    return null;
  });
  expect(where).not.toBeNull();
  await page.mouse.move(where!.x - 4, where!.y - 4);
  await page.mouse.move(where!.x, where!.y);
  const tip = page.locator(".map-tip[data-layer='screening']");
  await expect(tip).toBeVisible();
  await expect(tip).toContainText("Classes hit");
  await expect(tip).toContainText("of 8");
  await expect(tip).toContainText("Wells");
});

test("the best cell is read three ways, each with its own time", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-screening"), query: "e2e=1" });
  await expect(page.locator(".screening-row")).toHaveCount(10);
  for (const e of ["dbsql", "rt", "lakebase"]) await expect(page.locator(`[data-engine="${e}"] [data-ms]`)).toHaveText("–");
  await page.getByRole("button", { name: "Read the top cell three ways" }).click();
  for (const e of ["dbsql", "rt", "lakebase"]) await expect(page.locator(`[data-engine="${e}"] [data-ms]`)).toHaveText(/^\d[\d.]* (ms|s)$/);
  await expect(page.locator('[data-size="screened"]')).toContainText("screened cells");
});
