// 3D terrain on Lease B: the elevation tiles (terrain-RGB) lift the ground, the NAIP photo drapes over it, and the map tilts and turns.
import { expect, test, type Page } from "@playwright/test";
import { aoiFacts, hashOf, openApp, watch } from "./helpers";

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
  // The step opens at the pitch and bearing the script says (the camera of the Pecos breaks stands over the reservoir and looks east-south-east at the lease, tilted low); the control then turns it.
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
  await page.evaluate(() => (window.location.hash = "#raster/imagery-and-slope"));
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-tiles");
  await page.waitForFunction(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getTerrain() === null);
  await expect(page.getByRole("group", { name: "Tilt and turn the map" })).toHaveCount(0);
  await page.waitForFunction(() => (window as unknown as { __strataMap: Mlmap }).__strataMap.getPitch() < 5);
});

// The camera of the step stands over Red Bluff Reservoir and looks east-south-east at Lease B: at both stage sizes the lake shows in the foreground (the lower part of the
// frame, below the lease) and the whole lease is in view beyond it, still lifted (the heights switch is on) with the photo draped.
for (const stage of [{ width: 1280, height: 720 }, { width: 1920, height: 1080 }] as const) {
  test(`the terrain step looks from the lake toward the lease: the lake in the foreground, the lease beyond, ${stage.width} wide`, async ({ page }) => {
    await page.setViewportSize(stage);
    await openApp(page, { hash: hashOf("ras-terrain"), query: "e2e=1" });
    await page.waitForFunction(() => !!(window as unknown as { __strataMap?: Mlmap }).__strataMap?.getTerrain());
    await settled(page);
    const box = aoiFacts("escarpment").box;
    const g = await page.evaluate((b) => {
      const m = (window as unknown as { __strataMap: { project(p: number[]): { x: number; y: number }; getCanvas(): HTMLCanvasElement } }).__strataMap;
      const cv = m.getCanvas();
      const lake = m.project([-103.923, 31.908]);
      const corners = [[b.w, b.s], [b.e, b.s], [b.e, b.n], [b.w, b.n]].map((p) => m.project(p));
      return { w: cv.clientWidth, h: cv.clientHeight, lake, leaseY: [Math.min(...corners.map((p) => p.y)), Math.max(...corners.map((p) => p.y))], leaseX: [Math.min(...corners.map((p) => p.x)), Math.max(...corners.map((p) => p.x))] };
    }, box);
    expect(g.lake.y, "the lake is in the lower part of the frame").toBeGreaterThan(g.h * 0.55);
    expect(g.lake.y, "and inside it").toBeLessThan(g.h + 1);
    expect(g.leaseY[1], "the lease is above the lake").toBeLessThan(g.lake.y);
    expect(g.leaseY[0], "the lease is in view, below the horizon").toBeGreaterThan(g.h * 0.2);
    expect(g.leaseX[0]).toBeGreaterThan(0);
    expect(g.leaseX[1]).toBeLessThan(g.w);
  });
}
