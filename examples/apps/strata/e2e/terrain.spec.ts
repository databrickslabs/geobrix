// 3D terrain on Lease B: the elevation tiles (terrain-RGB) lift the ground, the NAIP photo drapes over it, and the map tilts and turns.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

interface Mlmap {
  getTerrain(): { source: string; exaggeration: number } | null;
  getSource(id: string): { type: string; encoding?: string } | undefined;
  getPitch(): number;
  getBearing(): number;
  isMoving(): boolean;
}
const map = (page: Page) => page.evaluate(() => {
  const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
  return { terrain: m.getTerrain(), source: m.getSource("terrain") ? { type: m.getSource("terrain")!.type, encoding: (m.getSource("terrain") as { encoding?: string }).encoding } : null, pitch: m.getPitch(), bearing: m.getBearing() };
});
const settled = (page: Page) => page.waitForFunction(() => !(window as unknown as { __strataMap: Mlmap }).__strataMap.isMoving());

test("the terrain step lifts the ground from terrain-RGB tiles, tilted and turned, and the control tilts and turns it", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("ras-terrain"), query: "e2e=1" });
  await page.waitForFunction(() => !!(window as unknown as { __strataMap?: Mlmap }).__strataMap?.getTerrain());
  await settled(page);
  const a = await map(page);
  expect(a.source).toEqual({ type: "raster-dem", encoding: "mapbox" });
  expect(a.terrain?.source).toBe("terrain");
  expect(a.pitch).toBeGreaterThan(50);
  // The step opens at the pitch and bearing the script says (the camera of the Pecos breaks looks east along the river bend, tilted low); the control then turns it.
  expect(a.bearing).toBeGreaterThanOrEqual(0);
  // The photo is draped: the imagery layer is on, over the lifted ground.
  await expect(page.locator(".map-layer")).toHaveAttribute("data-applied", /imagery,terrain|terrain,imagery/);
  // The control tilts and turns.
  const group = page.getByRole("group", { name: "Tilt and turn the map" });
  await expect(group).toBeVisible();
  await group.getByRole("button", { name: "Tilt down" }).click();
  await page.waitForTimeout(700);
  await settled(page);
  expect((await map(page)).pitch).toBeLessThan(a.pitch - 5);
  await group.getByRole("button", { name: "Turn right" }).click();
  await page.waitForTimeout(700);
  await settled(page);
  expect((await map(page)).bearing).toBeGreaterThan(a.bearing + 10);
  expect(w.errors).toEqual([]);
});

test("the terrain is gone on the next step, and the map is flat again", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-terrain"), query: "e2e=1" });
  await page.waitForFunction(() => !!(window as unknown as { __strataMap?: Mlmap }).__strataMap?.getTerrain());
  await page.evaluate(() => (window.location.hash = "#raster/3"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-stats");
  await page.waitForFunction(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getTerrain() === null);
  await expect(page.getByRole("group", { name: "Tilt and turn the map" })).toHaveCount(0);
  await page.waitForFunction(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getPitch() < 5);
});
