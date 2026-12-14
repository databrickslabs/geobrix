// Past the edge of the data an engine draws what the Volume draws: nothing. The empty tile of an engine was once answered with an image of our own (a half-opaque blue
// pixel), which drew a blue band down the edge of the basin relief on the warehouse, RT and Lakebase and not on the Volume. This reads a patch of pixels where the
// archives have no tile, on each source, and holds each to the Volume's.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, openApp, ready } from "./helpers";

type Mlmap = { jumpTo(o: unknown): void; loaded(): boolean; areTilesLoaded(): boolean };
const map = (page: Page) => page.evaluate(() => (window as unknown as { __strataMap: unknown }).__strataMap !== undefined);

/** The mean colour of a patch of the stage, read from a screenshot. */
async function patch(page: Page, clip: { x: number; y: number; width: number; height: number }): Promise<number[]> {
  const png = await page.screenshot({ clip });
  return page.evaluate(async (b64) => {
    const img = new Image();
    img.src = `data:image/png;base64,${b64}`;
    await img.decode();
    const c = document.createElement("canvas");
    c.width = img.width;
    c.height = img.height;
    const g = c.getContext("2d")!;
    g.drawImage(img, 0, 0);
    const d = g.getImageData(0, 0, c.width, c.height).data;
    const sum = [0, 0, 0];
    for (let i = 0; i < d.length; i += 4) for (let k = 0; k < 3; k++) sum[k] += d[i + k];
    return sum.map((v) => Math.round(v / (d.length / 4)));
  }, png.toString("base64"));
}

test("where the archives have no tile, the warehouse, RT and Lakebase draw the same pixels as the Volume", async ({ page }) => {
  await openApp(page, { hash: hashOf("ras-change"), recorded: false, query: "e2e=1" });
  await expect.poll(() => map(page)).toBe(true);
  const info = (await (await page.request.get("/api/tiles/info")).json()) as Record<string, { bounds: number[]; window?: boolean }>;
  expect(info.naip.window, "the NAIP fixture is a window: past it the archive has no tile").toBe(true);
  const [w, s, , n] = info.naip.bounds;
  // Well west of the window: no tile of the photo, the photo of the counties or the change.
  const spot: [number, number] = [w - 0.5, (s + n) / 2];
  const sample = async (source: string): Promise<number[]> => {
    await page.locator("footer label", { hasText: "Tiles" }).locator("select").selectOption(source);
    await ready(page);
    await page.evaluate((c) => (window as unknown as { __strataMap: Mlmap }).__strataMap.jumpTo({ center: c, zoom: 11 }), spot);
    await page.waitForFunction(() => {
      const m = (window as unknown as { __strataMap: Mlmap }).__strataMap;
      return m.loaded() && m.areTilesLoaded();
    });
    await page.waitForTimeout(1500);
    return patch(page, { x: 720, y: 250, width: 60, height: 60 });
  };
  const volume = await sample("volume");
  for (const source of ["dbsql", "rt", "lakebase"]) {
    const got = await sample(source);
    for (let i = 0; i < 3; i++) expect(Math.abs(got[i] - volume[i]), `${source} channel ${i}: ${got} against the Volume ${volume}`).toBeLessThanOrEqual(3);
  }
});
