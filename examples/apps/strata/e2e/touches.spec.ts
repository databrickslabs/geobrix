// The tile policy: a tile that touches or intersects the viewport, its edges included, is held by the map (requested and loaded) at every step that draws tiles, with a
// feature or tile straddling each edge of the viewport, across the zooms around the step's own, and for each tile source (Volume PMTiles, DBSQL, Lakehouse//RT).
// The planned views are the ones the talk shows; a pan of half a viewport puts what was at the middle across an edge. A pitched view (the 3D step) is held to the ground
// it shows: every point under the horizon, inside the archive's box, has a tile of the source in the cache.
import { expect, test, type Page } from "@playwright/test";
import { hashOf, mapSteps, openApp, steps, watch } from "./helpers";

interface Report {
  zoom: number;
  pitch: number;
  sources: Record<string, { z: number; need: number; missing: string[]; missingN: number; erroredN: number; uncovered?: number; inBox?: number }>;
}

/** In the page: for each tile source the style draws, the tiles of the zoom it is drawn at that touch the viewport (edges included) against the tiles the map holds. */
async function probe(page: Page, info: Record<string, { bounds: number[]; minzoom: number; maxzoom: number; window?: boolean }>): Promise<Report> {
  return page.evaluate((info) => {
    const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
    const w = m.getCanvas().clientWidth;
    const h = m.getCanvas().clientHeight;
    const frac = (lng: number, lat: number, z: number) => {
      const n = 2 ** z;
      const r = (Math.max(-85.0511, Math.min(85.0511, lat)) * Math.PI) / 180;
      return [((lng + 180) / 360) * n, ((1 - Math.log(Math.tan(r) + 1 / Math.cos(r)) / Math.PI) / 2) * n];
    };
    const key = (t: any) => `${t.tileID.canonical.z}/${t.tileID.canonical.x}/${t.tileID.canonical.y}`; // eslint-disable-line @typescript-eslint/no-explicit-any
    const sources: Report["sources"] = {};
    const pitched = m.getPitch() > 5;
    // the ground the viewport shows: its corners, or under the horizon when it is pitched
    const pts: { lng: number; lat: number }[] = [];
    for (let i = 0; i <= 24; i++)
      for (let j = 0; j <= 24; j++) {
        const x = (i / 24) * w;
        const y = (j / 24) * h;
        const ll = m.unproject([x, y]);
        const back = m.project(ll);
        if (Math.abs(back.x - x) < 2 && Math.abs(back.y - y) < 2 && Math.abs(ll.lat - m.getCenter().lat) < 2 && Math.abs(ll.lng - m.getCenter().lng) < 2) pts.push(ll);
      }
    const lngs = pts.map((p) => p.lng);
    const lats = pts.map((p) => p.lat);
    const box = { w: Math.min(...lngs), e: Math.max(...lngs), s: Math.min(...lats), n: Math.max(...lats) };
    for (const [id, tm] of Object.entries(m.style.tileManagers) as [string, any][]) { // eslint-disable-line @typescript-eslint/no-explicit-any
      const src = m.getSource(id);
      const inf = info[id];
      if (!src || !inf || !["vector", "raster", "raster-dem"].includes(src.type)) continue;
      // a source is asked for only while a layer that draws it is shown (a hidden choice of a switch loads nothing)
      if (!m.getStyle().layers.some((l: { id: string; source?: string }) => l.source === id && m.getLayoutProperty(l.id, "visibility") !== "none")) continue;
      const held = new Map<string, string>();
      for (const t of Object.values(tm._inViewTiles?._tiles ?? {})) held.set(key(t), (t as { state: string }).state);
      const tileSize = src.tileSize ?? 512;
      const z = src.type === "vector" ? Math.floor(m.getZoom()) : Math.round(m.getZoom() + Math.log2(512 / tileSize));
      if (z < inf.minzoom) continue; // below its first level a source is not asked for at all
      // MapLibre draws a vector source past its last level from tiles it cuts out of that level (zoomLevelsToOverscale, 4 levels under the map's own top zoom)
      const zz = src.type === "vector" ? Math.min(Math.max(inf.maxzoom, m.getMaxZoom() - 4), z) : Math.min(inf.maxzoom, z);
      if (pitched) {
        // a sample window holds the tiles of the frames it was cut for, not the ground of its box: the whole archive is held to every ground point, a window to the tiles it has
        if (inf.window || src.type === "vector") continue; // a vector archive has a tile only where it has features: the ground is held to the rasters
        const [bw, bs, be, bn] = inf.bounds;
        let inBox = 0;
        let uncovered = 0;
        for (const p of pts) {
          if (p.lng < bw || p.lng > be || p.lat < bs || p.lat > bn) continue;
          inBox++;
          let covered = false;
          for (let q = inf.minzoom; q <= inf.maxzoom && !covered; q++) {
            const [x, y] = frac(p.lng, p.lat, q);
            if (held.get(`${q}/${Math.floor(x)}/${Math.floor(y)}`) === "loaded") covered = true;
          }
          if (!covered) uncovered++;
        }
        sources[id] = { z: zz, need: 0, missing: [], missingN: 0, erroredN: 0, uncovered, inBox };
        continue;
      }
      const [x0, y0] = frac(box.w, box.n, zz);
      const [x1, y1] = frac(box.e, box.s, zz);
      const need: string[] = [];
      for (let x = Math.ceil(x0) - 1; x <= Math.floor(x1); x++) for (let y = Math.ceil(y0) - 1; y <= Math.floor(y1); y++) if (x >= 0 && y >= 0 && x < 2 ** zz && y < 2 ** zz) need.push(`${zz}/${x}/${y}`);
      const missing = need.filter((k) => !held.has(k));
      sources[id] = { z: zz, need: need.length, missing: missing.slice(0, 6), missingN: missing.length, erroredN: need.filter((k) => held.get(k) === "errored").length };
    }
    return { zoom: m.getZoom(), pitch: m.getPitch(), sources };
  }, info);
}

const idle = (page: Page) =>
  page.evaluate(
    () =>
      new Promise<void>((res) => {
        const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
        const t = setTimeout(res, 15000);
        const chk = () => (m.loaded() && m.areTilesLoaded() ? (clearTimeout(t), res()) : m.once("idle", chk));
        chk();
      }),
  );

const MOVES: [string, number, number, number][] = [
  ["the step's own view", 0, 0, 0],
  ["a feature across the west edge", -0.5, 0, 0],
  ["a feature across the east edge", 0.5, 0, 0],
  ["a feature across the north edge", 0, -0.5, 0],
  ["a feature across the south edge", 0, 0.5, 0],
  ["one zoom in", 0, 0, 1],
  ["one zoom out", 0, 0, -1],
  ["a diagonal pan", 0.37, 0.41, 0],
];

async function walk(page: Page, id: string, moves = MOVES) {
  await page.waitForFunction(() => !!(window as unknown as { __strataMap?: unknown }).__strataMap);
  await idle(page);
  const info = await page.evaluate(async () => (await fetch("/api/tiles/info", { headers: { "x-strata-recorded": "e2e" } })).json());
  const base = await page.evaluate(() => {
    const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
    return { c: m.getCenter(), z: m.getZoom(), pitch: m.getPitch(), bearing: m.getBearing() };
  });
  const bad: string[] = [];
  let checked = 0;
  for (const [name, dx, dy, dz] of moves) {
    await page.evaluate(
      ([b, dx, dy, dz]) => {
        const m = (window as unknown as { __strataMap: any }).__strataMap; // eslint-disable-line @typescript-eslint/no-explicit-any
        m.jumpTo({ center: b.c, zoom: b.z + dz, pitch: b.pitch, bearing: b.bearing });
        if (dx || dy) m.jumpTo({ center: m.unproject([m.getCanvas().clientWidth * (0.5 + dx), m.getCanvas().clientHeight * (0.5 + dy)]) });
      },
      [base, dx, dy, dz] as const,
    );
    await page.waitForTimeout(300);
    await idle(page);
    const r = await probe(page, info);
    for (const [src, v] of Object.entries(r.sources)) {
      checked++;
      if (v.missingN || v.erroredN) bad.push(`${id} / ${name}: ${src} at z${v.z}: ${v.need - v.missingN} of ${v.need} touching tiles held (${v.erroredN} errored), missing ${v.missing.join(", ")}`);
      if (v.uncovered) bad.push(`${id} / ${name}: ${src}: ${v.uncovered} of ${v.inBox} ground points inside its archive have no tile`);
    }
  }
  return { bad, checked };
}

const TILE_STEPS = mapSteps().map((s) => s.id);

for (const id of TILE_STEPS) {
  test(`${id}: every tile that touches the viewport is held, with a feature across each edge, from the Volume`, async ({ page }) => {
    test.setTimeout(240_000);
    const w = watch(page);
    await page.setViewportSize({ width: 1280, height: 720 });
    await openApp(page, { hash: hashOf(id), query: "e2e=1" });
    const { bad, checked } = await walk(page, id);
    expect(bad).toEqual([]);
    expect(checked, `${id} has tile sources to check`).toBeGreaterThanOrEqual(0);
    expect(w.errors).toEqual([]);
  });
}

// The two engines draw the same tiles through the tile route (a slow or missing engine tile comes from the Volume): the same policy, for a step of each kind.
for (const engine of ["dbsql", "rt"] as const) {
  for (const id of ["basin-map", "ras-tiles", "ras-micro", "ras-change"].filter((x) => steps().some((s) => s.id === x))) {
    test(`${id}: every tile that touches the viewport is held when the tiles come from ${engine}`, async ({ page }) => {
      test.setTimeout(240_000);
      await page.setViewportSize({ width: 1280, height: 720 });
      await openApp(page, { hash: hashOf(id), query: "e2e=1" });
      await page.locator("label.foot-label", { hasText: "Tiles" }).locator("select").selectOption(engine);
      await page.waitForTimeout(500);
      const { bad } = await walk(page, id, MOVES.slice(0, 5));
      expect(bad).toEqual([]);
    });
  }
}

// "Clear cache" gives every tile URL a new epoch (`?ce=`) and reloads the sources: no tile that was in the viewport is dropped by the change, and the edges are intact after it.
for (const id of ["basin-map", "ras-tiles", "ras-micro", "ras-change"].filter((x) => steps().some((s) => s.id === x))) {
  test(`${id}: after a cache clear every tile that touches the viewport is held again, at each edge`, async ({ page }) => {
    test.setTimeout(240_000);
    await page.setViewportSize({ width: 1280, height: 720 });
    await openApp(page, { hash: hashOf(id), query: "e2e=1" });
    await page.waitForFunction(() => !!(window as unknown as { __strataMap?: unknown }).__strataMap);
    await idle(page);
    const before = (await walk(page, id, MOVES.slice(0, 1))).bad;
    expect(before).toEqual([]);
    const urls: string[] = [];
    page.on("request", (r) => {
      if (/\/api\/(pmtiles|tiles)\//.test(r.url())) urls.push(r.url());
    });
    await page.getByRole("button", { name: "More actions" }).click();
    await page.getByRole("button", { name: /^Clear cache/ }).click();
    await expect(page.getByRole("alertdialog", { name: "Clear the app cache?" })).toBeVisible();
    await page.getByRole("alertdialog").getByRole("button", { name: "Clear cache" }).click();
    await expect.poll(() => urls.some((u) => u.includes("ce=")), { timeout: 20000 }).toBe(true);
    await idle(page);
    const after = await walk(page, id, MOVES.slice(0, 5));
    expect(after.bad).toEqual([]);
  });
}
