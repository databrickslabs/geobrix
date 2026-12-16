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
  getBounds(): { getWest(): number; getEast(): number; getSouth(): number; getNorth(): number };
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

test("the whole analysis ring is in view, over relief that reaches past it: no edge of the data shows inside", async ({ page }) => {
  await open(page);
  await expect(page.locator(".map-layer")).toHaveAttribute("data-applied", /relief,viewshed/);
  const lon = Number(row.pad_lon), lat = Number(row.pad_lat), km = Number(row.radius_km);
  const b = await page.evaluate(() => {
    const v = (window as unknown as { __strataMap: Mlmap }).__strataMap.getBounds();
    return { w: v.getWest(), e: v.getEast(), s: v.getSouth(), n: v.getNorth() };
  });
  const dlat = km / 110.574, dlon = km / (111.32 * Math.cos((lat * Math.PI) / 180));
  expect(b.w).toBeLessThan(lon - dlon);
  expect(b.e).toBeGreaterThan(lon + dlon);
  expect(b.s).toBeLessThan(lat - dlat);
  expect(b.n).toBeGreaterThan(lat + dlat);
  // The elevation tiles hold the whole ring: their window is wider than it.
  const info = await (await page.request.get("/api/tiles/info")).json();
  const [w, s2, e, n] = info.terrain.bounds as number[];
  expect(w).toBeLessThan(lon - dlon);
  expect(e).toBeGreaterThan(lon + dlon);
  expect(s2).toBeLessThan(lat - dlat);
  expect(n).toBeGreaterThan(lat + dlat);
});

test("a click reads the pixel: seen from the pad on the shaded ground, not visible on clear ground inside the ring, nothing outside it; a hover shows no tooltip", async ({ page }) => {
  await open(page);
  const lon = Number(row.pad_lon), lat = Number(row.pad_lat), km = Number(row.radius_km);
  // Scan the map for a point of each kind, with the page's own reading of the tile under it.
  const found = await page.evaluate(
    async ([plon, plat, radius]) => {
      const w = window as unknown as { __strataMap: Mlmap & { unproject(p: [number, number]): { lng: number; lat: number } }; __strataViewshed: (lng: number, lat: number) => Promise<boolean | null> };
      const el = document.querySelector(".map-surface") as HTMLElement;
      const r = el.getBoundingClientRect();
      const out: Record<string, { x: number; y: number } | null> = { visible: null, clear: null, outside: null };
      for (let y = 90; y < r.height - 140; y += 9) {
        for (let x = 40; x < r.width * 0.62; x += 9) {
          const ll = w.__strataMap.unproject([x, y]);
          const km = Math.hypot((ll.lng - plon) * 111.32 * Math.cos((plat * Math.PI) / 180), (ll.lat - plat) * 110.574);
          if (km > radius + 1) {
            // A point of the picture itself: not under a control or a card drawn over the map.
            if (!out.outside && document.elementFromPoint(r.left + x, r.top + y)?.classList.contains("maplibregl-canvas")) out.outside = { x: r.left + x, y: r.top + y };
            continue;
          }
          if (km > radius - 0.5) continue;
          const seen = await w.__strataViewshed(ll.lng, ll.lat);
          if (seen && !out.visible) out.visible = { x: r.left + x, y: r.top + y };
          if (seen === false && !out.clear) out.clear = { x: r.left + x, y: r.top + y };
        }
      }
      return out;
    },
    [lon, lat, km] as [number, number, number],
  );
  expect(found.visible, "ground the pad can be seen from").not.toBeNull();
  expect(found.clear, "ground inside the ring it cannot").not.toBeNull();
  const hover = async (p: { x: number; y: number }) => {
    await page.mouse.move(p.x + 6, p.y + 6);
    await page.mouse.move(p.x, p.y);
  };
  const click = async (p: { x: number; y: number }) => {
    await hover(p);
    await page.mouse.click(p.x, p.y);
  };
  // The ground is a picture: a hover over it says nothing, on shaded and on clear ground alike.
  await hover(found.visible!);
  await page.waitForTimeout(500);
  await expect(page.locator(".map-tip:not(.map-popup)")).toHaveCount(0);
  await hover(found.clear!);
  await page.waitForTimeout(500);
  await expect(page.locator(".map-tip:not(.map-popup)")).toHaveCount(0);
  await click(found.visible!);
  await expect(page.locator(".map-popup[data-layer='viewshed']")).toContainText("Seen from the pad");
  await click(found.clear!);
  await expect(page.locator(".map-popup[data-layer='viewshed']")).toContainText("Not visible from the pad");
  await expect(page.locator(".map-popup[data-layer='viewshed']")).not.toContainText("Seen from the pad");
  if (found.outside) {
    await click(found.outside);
    await page.waitForTimeout(500);
    await expect(page.locator(".map-popup")).toHaveCount(0);
  }
});

test("hovering the pad says what stands on it", async ({ page }) => {
  await open(page);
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
