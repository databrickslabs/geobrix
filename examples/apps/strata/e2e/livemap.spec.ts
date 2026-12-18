// The zoom readout and the level-of-detail legend follow the map as it is now: the wheel, a drag, the buttons or a flight move
// them, and a step's own view is only where the camera starts. Moving the map never snaps either back.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, mapSteps, openApp, watch } from "./helpers";

const readout = (page: Page) => page.locator(".zoom-readout [data-live-zoom]");

async function jump(page: Page, zoom: number): Promise<void> {
  await page.evaluate((z) => (window as unknown as { __strataMap: { jumpTo(o: object): void } }).__strataMap.jumpTo({ zoom: z }), zoom);
}

for (const s of mapSteps()) {
  test(`the readout follows the map on ${s.id} and does not snap back`, async ({ page }) => {
    const w = watch(page);
    await openApp(page, { hash: s.hash, query: "e2e=1" });
    await page.waitForFunction(() => !!(window as unknown as { __strataMap?: unknown }).__strataMap);
    // At the start it says the step's own zoom.
    await expect.poll(async () => Number(await readout(page).textContent())).toBeGreaterThan(0);
    for (const z of [9, 13, 15]) {
      await jump(page, z);
      await expect(readout(page)).toHaveText(z.toFixed(1));
      await expect(page.locator(".map-layer.is-visible")).toHaveAttribute("data-live-zoom", String(z));
    }
    // Nothing moves it back: not the step's view, not a redraw, not a poll.
    await page.waitForTimeout(600);
    await expect(readout(page)).toHaveText("15.0");
    expect(w.errors).toEqual([]);
  });
}

test("the legend highlights the band of the live zoom: 13 to 15 changes the readout and the band", async ({ page }) => {
  const w = watch(page);
  await openApp(page, { hash: hashOf("reg-zoom"), query: "e2e=1" });
  await page.waitForFunction(() => !!(window as unknown as { __strataMap?: unknown }).__strataMap);
  const live = page.locator(".complex-card tr.is-live th");
  await jump(page, 13);
  await expect(readout(page)).toHaveText("13.0");
  await expect(live).toHaveText("z 11–13");
  await jump(page, 15);
  await expect(readout(page)).toHaveText("15.0");
  await expect(live).toHaveText("z 14+");
  await expect(page.locator(".complex-card tr[aria-current=true]")).toHaveCount(1);
  // Every edge of a band, from either side: whole zoom levels are read, so 13.99 is still level 13.
  const edges: [number, string][] = [
    [7.99, "z 5–7"],
    [8, "z 8–10"],
    [10.99, "z 8–10"],
    [11, "z 11–13"],
    [13.99, "z 11–13"],
    [14, "z 14+"],
  ];
  for (const [z, band] of edges) {
    await jump(page, z);
    await expect(live, `zoom ${z}`).toHaveText(band);
  }
  expect(w.errors).toEqual([]);
});
