// Contours and elevation bands on Lease B: the "Photo, lines and bands" choice of the 3D step's Heights switch. The tile layers at the step's zoom, and the tooltips of a line and of a band.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

interface Mlmap {
  isMoving(): boolean;
  queryRenderedFeatures(p?: unknown, o?: unknown): { properties: Record<string, unknown>; layer: { id: string } }[];
}

async function open(page: Page) {
  await openApp(page, { hash: hashOf("ras-terrain"), query: "e2e=1" });
  // The step opens on the photo; the lines and bands are on the map and hidden until the switch asks for them.
  await expect(page.locator('.legend-chip[data-layer="contours"]')).toHaveCount(0);
  await page.getByRole("group", { name: "Heights" }).locator('[data-option="lines"]').click();
  await expect(page.locator(".map-layer")).toHaveAttribute("data-applied", /contours/);
  await page.waitForFunction(() => !(window as unknown as { __strataMap: Mlmap }).__strataMap.isMoving());
  await page.waitForFunction(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.queryRenderedFeatures(undefined, { layers: ["strata-contours-10m"] }).length > 0);
}

test("at the step's zoom the lease's 10 m lines and 50 m bands are drawn, the basin's 50 m lines stay under them, and the 200 m bands are gone", async ({ page }) => {
  const w = watch(page);
  await open(page);
  const n = (layer: string) => page.evaluate((l) => (window as unknown as { __strataMap: Mlmap }).__strataMap.queryRenderedFeatures(undefined, { layers: [l] }).length, layer);
  expect(await n("strata-contours-10m")).toBeGreaterThan(0);
  expect(await n("strata-isobands-50m")).toBeGreaterThan(0);
  expect(await n("strata-contours-50m")).toBeGreaterThan(0);
  expect(await n("strata-isobands-200m")).toBe(0);
  await expect(page.locator('.legend-chip[data-layer="contours"]')).toContainText("Contours");
  await expect(page.locator('.legend-chip[data-layer="isobands"]')).toContainText("Elevation bands");
  expect(w.errors).toEqual([]);
});

test("hovering a band says its two heights, and hovering a line says its height", async ({ page }) => {
  await open(page);
  const find = (want: "band" | "line") =>
    page.evaluate((kind) => {
      const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
      const el = document.querySelector(".map-surface") as HTMLElement;
      const r = el.getBoundingClientRect();
      for (let y = r.height - 60; y > 80; y -= 3) {
        for (let x = r.width * 0.3; x < r.width - 60; x += 3) {
          const lines = m.queryRenderedFeatures([[x - 3, y - 3], [x + 3, y + 3]] as never, { layers: ["strata-contours-10m"] } as never).length;
          const bands = m.queryRenderedFeatures([[x - 3, y - 3], [x + 3, y + 3]] as never, { layers: ["strata-isobands-50m"] } as never).length;
          if ((kind === "line" && lines) || (kind === "band" && bands && !lines)) return { x: r.left + x, y: r.top + y };
        }
      }
      return null;
    }, want);
  const band = await find("band");
  expect(band).not.toBeNull();
  await page.mouse.move(band!.x - 5, band!.y - 5);
  await page.mouse.move(band!.x, band!.y);
  await expect(page.locator(".map-tip[data-layer='isobands']")).toContainText(" to ");
  const line = await find("line");
  expect(line).not.toBeNull();
  await page.mouse.move(line!.x + 6, line!.y + 6);
  await page.mouse.move(line!.x, line!.y);
  await expect(page.locator(".map-tip[data-layer='contours']")).toContainText("Step");
});
