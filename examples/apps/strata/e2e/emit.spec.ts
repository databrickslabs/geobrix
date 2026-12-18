// Methane from space (NASA EMIT), matched to the wells and pads nearby: the plume tiles over the strongest plume, their legend, and a tooltip with no operator.
import AxeBuilder from "@axe-core/playwright";
import { expect, test } from "@playwright/test";
import { hashOf, openApp, watch } from "./helpers";

test("the methane step: the strongest plume in view, the ramp in ppm·m, and the lead-not-attribution line", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("ras-methane"), query: "e2e=1" });
  await expect(page.locator(".caption-title")).toContainText("Methane from space, matched to the wells and pads nearby");
  await expect(page.locator(".caption-lead")).toContainText("lead to check on the ground, not an attribution");
  await expect(page.locator(".app")).toHaveAttribute("data-step", "ras-methane");
  const ramp = page.locator('.legend-chip[data-layer="emit_ch4"]');
  await expect(ramp).toBeVisible();
  await expect(ramp.locator(".lg-words")).toContainText("100 to 300 to 900 to 2,400 to 5,000+ · ppm·m");
  await expect(page.locator('.legend-chip[data-layer="emit_plumes"]')).toBeVisible();
  await expect(page.locator('.legend-chip[data-layer="wells_dim"]')).toBeVisible();
  await expect(page.locator('.legend-chip[data-layer="emit_assets"] .lg-words')).toHaveText(["1 km from the plume", "Wells within 1 km", "Pads within 1 km"]);
  // The camera is on the strongest plume at z12 to 13.
  const view = await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: { getZoom(): number; getCenter(): { lng: number; lat: number } } }).__strataMap;
    return { z: m.getZoom(), lng: m.getCenter().lng, lat: m.getCenter().lat };
  });
  expect(view.z).toBeGreaterThanOrEqual(12);
  expect(view.z).toBeLessThanOrEqual(13);
  expect(Math.abs(view.lng + 103.8343)).toBeLessThan(0.01);
  expect(Math.abs(view.lat - 31.8079)).toBeLessThan(0.01);
  // Its tiles are drawn: the methane picture and the outline of the plume are in the style, and the page never names an operator.
  await expect(page.locator(".map-surface")).toHaveAttribute("data-style-layers", /strata-emit_ch4.*strata-emit_plumes-fill/);
  expect((await page.locator("body").innerText()).toLowerCase()).not.toContain("operator");
  // The match is on the map: a halo on each of the 38 wells within 1 km of the strongest plume (the table's own count), and the dashed line round it.
  const drawn = await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
    const f = m.querySourceFeatures("emit_assets") as { properties: { part: string } }[];
    return { wells: new Set(f.filter((x) => x.properties.part === "well").map((x) => JSON.stringify((x as any).geometry.coordinates))).size, ring: f.some((x) => x.properties.part === "ring"), dash: m.getPaintProperty("strata-emit_assets-ring", "line-dasharray") }; // eslint-disable-line @typescript-eslint/no-explicit-any
  });
  expect(drawn.wells).toBe(38);
  expect(drawn.ring).toBe(true);
  expect(drawn.dash).toEqual([3, 3]);
  // The wells of the basin around it are the real ones, dimmed: the dots are drawn from the vector tiles.
  expect(await page.evaluate(() => (window as unknown as { __strataMap: any }).__strataMap.queryRenderedFeatures({ layers: ["strata-wells_dim"] }).length)).toBeGreaterThan(5); // eslint-disable-line @typescript-eslint/no-explicit-any
  expect(w.errors).toEqual([]);
});

test("hovering the plume says its peak, its rate or that no wind matched, and what is near, with no operator", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-methane"), query: "e2e=1" });
  await page.waitForFunction(() => !!(window as unknown as { __strataMap?: unknown }).__strataMap);
  // A point inside a plume, found on the map the way a person would point at it.
  const find = () =>
    page.evaluate(() => {
      const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
      const canvas = m.getCanvas();
      // Clear of the legend and the caption on the left, and the cards on the right.
      for (let y = 80; y < canvas.clientHeight - 200; y += 12)
        for (let x = 340; x < canvas.clientWidth - 360; x += 12) if (m.queryRenderedFeatures([x, y], { layers: ["strata-emit_plumes-fill"] }).length) return { x, y };
      return null;
    });
  let at: { x: number; y: number } | null = null;
  await expect.poll(async () => (at = await find()), { timeout: 45000 }).not.toBeNull();
  const box = await page.locator(".map-surface").boundingBox();
  const p = at as unknown as { x: number; y: number };
  await page.mouse.move(box!.x + p.x - 3, box!.y + p.y - 3);
  await page.mouse.move(box!.x + p.x, box!.y + p.y, { steps: 4 });
  const tip = page.locator(".map-tip[data-layer='emit_plumes']");
  await expect(tip).toBeVisible({ timeout: 15000 });
  await expect(tip).toContainText("Methane plume");
  await expect(tip).toContainText("ppm·m");
  await expect(tip).toContainText(/wells?, \d+ pads?/);
  expect((await tip.innerText()).toLowerCase()).not.toContain("operator");
  expect(await tip.locator(".tip-rows > div").count()).toBeLessThanOrEqual(3);
});

test("the methane step is axe clean", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-methane"), query: "e2e=1" });
  await expect(page.locator('.legend-chip[data-layer="emit_ch4"]')).toBeVisible();
  const bad = (await new AxeBuilder({ page }).analyze()).violations.filter((v) => v.impact === "serious" || v.impact === "critical");
  expect(bad.map((v) => `${v.id}: ${v.nodes.slice(0, 2).map((n) => n.target.join(" ")).join(" | ")}`)).toEqual([]);
});
