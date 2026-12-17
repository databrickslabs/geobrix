// The Genie answer's area is a wash under the points and lines of the map, and the smallest feature under the pointer is the one a click finds: with the 2 km circle of Q1
// drawn, the wells inside it can be clicked, and empty ground inside it is the answer. Recorded mode, the committed e2e recording and its fixture tiles.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

type Mlmap = {
  getStyle(): { layers: { id: string }[] };
  queryRenderedFeatures(g?: unknown, o?: { layers?: string[] }): { layer: { id: string }; properties: Record<string, unknown> }[];
  project(p: [number, number]): { x: number; y: number };
  isMoving(): boolean;
  areTilesLoaded(): boolean;
};
const surface = (page: Page) => page.locator(".map-surface").first();
const attr = async (page: Page, name: string) => (await surface(page).getAttribute(name)) ?? "";

/** Q1 asked and drawn: the circle on the map, the camera at rest and the tiles in. */
async function askQ1(page: Page): Promise<void> {
  await openApp(page, { hash: hashOf("agent-genie"), stepByStep: false, query: "e2e=1" });
  await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "open");
  await page.locator('button[data-question="q1"]').click();
  await expect.poll(() => attr(page, "data-answer-places")).toBe("1");
  await expect.poll(() => page.evaluate(() => { const m = (window as unknown as { __strataMap: Mlmap }).__strataMap; return !m.isMoving() && m.areTilesLoaded(); }), { timeout: 30_000 }).toBe(true);
  await page.waitForTimeout(800);
}

/** The pixel (in the page) of each feature of a layer that the map draws and that nothing of the page covers. */
const featurePixels = (page: Page, layer: string) =>
  page.evaluate((layer) => {
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const box = document.querySelector(".map-canvas")!.getBoundingClientRect();
    const covered = [...document.querySelectorAll(".genie-dock, .map-legend, .stage-map > :not(h1), .map-controls, .zoom-readout, .engine-badge")].map((e) => e.getBoundingClientRect());
    const seen = new Set<string>();
    return m
      .queryRenderedFeatures(undefined, { layers: [layer] })
      .flatMap((f) => {
        const g = (f as unknown as { geometry: { type: string; coordinates: [number, number] } }).geometry;
        if (g.type !== "Point") return [];
        const p = m.project(g.coordinates);
        const x = box.left + p.x;
        const y = box.top + p.y;
        const key = `${Math.round(x)},${Math.round(y)}`;
        if (seen.has(key) || p.x < 40 || p.y < 40 || p.x > box.width - 40 || p.y > box.height - 40 || covered.some((c) => x > c.left - 6 && x < c.right + 6 && y > c.top - 6 && y < c.bottom + 6)) return [];
        seen.add(key);
        return [{ x, y }];
      });
  }, layer);

test("the answer's area is a layer of the map under the roads, the pipelines and the wells, and above the relief", async ({ page }) => {
  const w = watch(page);
  await askQ1(page);
  const ids = await page.evaluate(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getStyle().layers.map((l) => l.id));
  const at = (id: string) => ids.indexOf(id);
  expect(at("answer-area-fill")).toBeGreaterThan(-1);
  expect(at("answer-area-fill")).toBeGreaterThan(at("strata-relief_basin"));
  for (const over of ids.filter((id) => /^strata-(wells_dim|pipelines_dim|roads|wells|lease_wells)/.test(id))) expect(at("answer-area-fill"), `under ${over}`).toBeLessThan(at(over));
  expect(await attr(page, "data-answer-area")).not.toBe("top");
  expect(w.errors, "console errors").toEqual([]);
});

test("clicking a well inside the circle opens the well's card, and the wash does not take the click", async ({ page }) => {
  await askQ1(page);
  const wells = await featurePixels(page, "strata-wells_dim");
  expect(wells.length, "wells drawn inside the circle").toBeGreaterThan(0);
  let opened = false;
  for (const p of wells.slice(0, 12)) {
    await page.mouse.click(p.x, p.y);
    const popup = page.locator(".map-popup");
    if ((await popup.count()) > 0 && /Operator/.test((await popup.first().textContent()) ?? "")) {
      opened = true;
      break;
    }
  }
  expect(opened, "a click on a well opens its card").toBe(true);
});

test("clicking empty ground inside the circle opens the answer's card", async ({ page }) => {
  await askQ1(page);
  const spot = await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
    const box = document.querySelector(".map-canvas")!.getBoundingClientRect();
    const covered = [...document.querySelectorAll(".genie-dock, .map-legend, .stage-map > :not(h1), .map-controls, .zoom-readout, .engine-badge")].map((e) => e.getBoundingClientRect());
    const ids = m.getStyle().layers.map((l) => l.id).filter((id) => id.startsWith("strata-") && !/relief|basemap|hillshade|raster/.test(id));
    // The middle of the circle: where the answer's place is drawn.
    const c = document.querySelector(".map-surface")!.getAttribute("data-answer-bounds")!.split(",").map(Number);
    const mid = m.project([(c[0] + c[2]) / 2, (c[1] + c[3]) / 2]);
    for (let r = 0; r < 160; r += 12) {
      for (let a = 0; a < 360; a += 30) {
        const x = mid.x + r * Math.cos((a * Math.PI) / 180);
        const y = mid.y + r * Math.sin((a * Math.PI) / 180);
        const px = box.left + x;
        const py = box.top + y;
        if (covered.some((e) => px > e.left - 8 && px < e.right + 8 && py > e.top - 8 && py < e.bottom + 8)) continue;
        if (m.queryRenderedFeatures([[x - 6, y - 6], [x + 6, y + 6]], { layers: ids.filter((id) => !!m.getStyle().layers.find((l) => l.id === id)) }).length === 0) return { x: px, y: py };
      }
    }
    return null;
  });
  expect(spot, "an empty spot inside the circle").not.toBeNull();
  await page.mouse.click(spot!.x, spot!.y);
  const popup = page.locator(".map-popup");
  await expect(popup).toBeVisible();
  await expect(popup).not.toContainText("Operator");
  await expect(popup).toContainText(/gauge|circle|2 km|USGS/i);
});
