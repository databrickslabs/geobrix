// What can see the proposed pad on Lease B: the viewshed over the hillshade, the pad, the card of its numbers and the tooltips.
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
const row = (JSON.parse(readFileSync(path.resolve(here, "../fixtures/queries/viewshed_summary.json"), "utf8")) as Record<string, number | string>[])[0];

interface Mlmap {
  isMoving(): boolean;
  project(p: [number, number]): { x: number; y: number };
  queryRenderedFeatures(p?: unknown, o?: unknown): unknown[];
}

async function open(page: Page) {
  await openApp(page, { hash: hashOf("ras-viewshed"), query: "e2e=1" });
  await expect(page.locator(".map-layer")).toHaveAttribute("data-applied", /viewshed/);
  await page.waitForFunction(() => !(window as unknown as { __strataMap: Mlmap }).__strataMap.isMoving());
  await page.waitForTimeout(1200);
}

test("the card says the acres that can see the pad, the height and reach, and the size they were found in", async ({ page }) => {
  const w = watch(page);
  await open(page);
  const card = page.getByRole("complementary", { name: "What can see the pad" });
  await expect(card.locator('[data-figure="visible_acres"]')).toContainText(Math.round(Number(row.visible_acres)).toLocaleString("en-US"));
  await expect(card.locator('[data-figure="visible_km2"]')).toContainText(`${Number(row.visible_km2).toLocaleString("en-US", { maximumFractionDigits: 1 })} km`);
  await expect(card).toContainText(`${row.observer_height_m} m structure`);
  await expect(card.locator('[data-size="viewshed"]')).toHaveText(/found in .* pixels of the 10 m DEM .*: .* regions/);
  await expect(page.locator('.legend-chip[data-layer="viewshed"]')).toContainText("Viewshed");
  expect(w.errors).toEqual([]);
});

test("hovering the shaded ground says what the colour is, and hovering the pad says what stands on it", async ({ page }) => {
  await open(page);
  // A point on the map with no deck dot under it, away from the card on the right: the top raster is the viewshed.
  const where = await page.evaluate(() => {
    const el = document.querySelector(".map-surface") as HTMLElement;
    const r = el.getBoundingClientRect();
    return { x: r.left + r.width * 0.35, y: r.top + r.height * 0.7 };
  });
  await page.mouse.move(where.x - 4, where.y - 4);
  await page.mouse.move(where.x, where.y);
  const tip = page.locator(".map-tip[data-layer='viewshed']");
  await expect(tip).toBeVisible();
  await expect(tip).toContainText("Seen from the pad");
  await expect(tip).toContainText("acres");
  // The pad: its dot is drawn at the pad's place.
  const pad = await page.evaluate(([lon, lat]) => {
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const p = m.project([lon, lat]);
    const r = (document.querySelector(".map-surface") as HTMLElement).getBoundingClientRect();
    return { x: r.left + p.x, y: r.top + p.y };
  }, [Number(row.pad_lon), Number(row.pad_lat)] as [number, number]);
  await page.mouse.move(pad.x + 30, pad.y + 30);
  await page.mouse.move(pad.x, pad.y);
  await expect(page.locator(".map-tip[data-layer='viewshed']")).toContainText("escarpment pad 1");
});
