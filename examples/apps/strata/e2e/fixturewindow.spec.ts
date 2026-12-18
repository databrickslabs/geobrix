// A local fixture run says what it is: the footer chip, and a faint dashed outline of the tiles each windowed tileset holds. (A deployed app reads whole archives from the
// Volume, so it has neither: client/src/__tests__/fixtureWindow.test.tsx holds that side.)
import { expect, test } from "@playwright/test";
import { hashOf, openApp } from "./helpers";

test("the fixture server's tiles are windows: the chip names them and the map outlines them, dashed and faint", async ({ page }) => {
  await openApp(page, { hash: hashOf("eng-tiles"), query: "e2e=1" });
  await expect(page.locator(".badge-fixtures")).toHaveText("Local fixtures: real tiles inside the outlines");
  await expect(page.locator("[data-fixture-window]")).toHaveCount(1);
  const line = await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: { getLayer(id: string): { paint?: unknown } | undefined; getPaintProperty(l: string, p: string): unknown } }).__strataMap;
    return { there: !!m.getLayer("strata-fixture-window-line"), dash: m.getPaintProperty("strata-fixture-window-line", "line-dasharray"), opacity: m.getPaintProperty("strata-fixture-window-line", "line-opacity") };
  });
  expect(line.there).toBe(true);
  expect(line.dash).toEqual([3, 3]);
  expect(Number(line.opacity)).toBeLessThan(0.5);
});

test("a step on an archive that is a window gets the outline at every zoom the window has tiles for", async ({ page }) => {
  await openApp(page, { hash: hashOf("reg-complex"), query: "e2e=1" });
  await expect(page.locator("[data-fixture-window]")).toHaveCount(1);
  await page.evaluate(() => (window as unknown as { __strataMap: { jumpTo(o: unknown): void } }).__strataMap.jumpTo({ center: [-103.84, 32], zoom: 11.2 }));
  await expect.poll(() => page.locator("[data-fixture-window]").getAttribute("data-fixture-window")).not.toBe("0");
});
