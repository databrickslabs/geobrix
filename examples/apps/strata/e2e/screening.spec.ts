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
  await expect(page.locator('.legend-chip[data-layer="screening"]')).toContainText("Classes of asset present");
  // and names the eight, on the screen: not only in its hover text
  for (const name of ["Active wells", "Permitted wells", "Pipelines", "Storage tanks", "Power lines", "Buildings", "Roads", "Leases (BLM or GLO)"]) {
    await expect(page.locator('.legend-chip[data-layer="screening"]')).toContainText(name.toLowerCase().replace("(blm or glo)", "(BLM or GLO)"));
  }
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
  // The camera frames the cell with its neighbours around it, not the cell alone: about z10 to 11, at most one cell wide in six.
  const z = await page.evaluate(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getZoom());
  expect(z).toBeGreaterThan(9);
  expect(z).toBeLessThan(11.2);
  // The cell has a bright outline of its own over the others.
  await page.waitForFunction(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.queryRenderedFeatures(undefined, { layers: ["strata-screening-pick"] }).length > 0);
  // The camera is centred on it: its box is near the middle of what is left of the map.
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
  await expect(tip).toContainText("Classes present");
  await expect(tip).toContainText("of 8");
  // the eight classes, each with a mark, and the marks add up to the count the card says
  const items = tip.locator(".tip-checks li");
  await expect(items).toHaveCount(8);
  for (const name of ["Active wells", "Permitted wells", "Pipelines", "Storage tanks", "Power lines", "Buildings", "Roads", "Leases (BLM or GLO)"]) await expect(tip).toContainText(name);
  const said = Number(/(\d) of 8/.exec((await tip.innerText()) ?? "")?.[1]);
  expect(await tip.locator('.tip-checks li[data-on="1"]').count()).toBe(said);
});

test("in recorded mode the best cell's three times are there, measured, each with its size", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-screening"), query: "e2e=1" });
  await expect(page.locator(".screening-row")).toHaveCount(10);
  // The times are the ones measured on the dev workspace (scripts/measure_screening.py), bundled with the client: nothing is sent, and nothing needs a click.
  const measured = fx<{ engine: string; ms: number }[]>("screening_reads.json");
  const say = (ms: number) => (ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`);
  expect(measured.map((m) => m.engine)).toEqual(["dbsql", "rt", "lakebase"]);
  for (const m of measured) {
    const li = page.locator(`[data-engine="${m.engine}"]`);
    await expect(li.locator("[data-ms]")).toHaveText(say(m.ms));
    await expect(li.locator('[data-size="screenedRow"]')).toContainText("3,485 cells");
  }
  await expect(page.locator("[data-note]")).toContainText("measured from a laptop");
  await expect(page.getByRole("button", { name: "Read the top cell three ways" })).toHaveCount(0);
});

test("the list says what it is ranked by: classes present, then active wells, in that order", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-screening"), query: "e2e=1" });
  await expect(page.locator(".screening-head")).toContainText("Active wells");
  const wells = await page.locator(".screening-row .wells").allInnerTexts();
  expect(wells.map(Number)).toEqual(top.map((t) => Number((t as unknown as { wells_active: number }).wells_active)));
});
