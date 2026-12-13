// @vitest-environment jsdom
// The viewshed step: the pad's row from `viewshed_summary`, the tooltip of the shaded ground and of the pad, and the card of its numbers.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { StrataCtx } from "../context";
import { notVisibleCard, padCard, viewshedCard } from "../map/featureCards";
import { insideRing, pixelOf, tileZoom, visibleAt, VISIBLE_ALPHA } from "../map/viewshedSample";
import { EMPTY_FRAME } from "../map/liveGauges";
import { toViewshed } from "../map/loader";
import { ringOf } from "../map/controller";
import { LAYER_DEFS, LAYER_LABELS, resolveLayers, styleLayers } from "../map/layers";
import { ViewshedCard } from "../panels/ViewshedCard";
import type { QueryClient, Row } from "../queries/client";
import { ScaleProvider } from "../scale/context";
import { buildScale, sizeText } from "../scale/model";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const here = dirname(fileURLToPath(import.meta.url));
const fx = (name: string): Row[] => JSON.parse(readFileSync(resolve(here, "../../../fixtures/queries", `${name}.json`), "utf8"));
const row = fx("viewshed_summary")[0];

describe("the pad's row", () => {
  test("reads the pad's place, height and the area it can be seen from", () => {
    const v = toViewshed(row)!;
    expect(v.pad_lon).toBe(Number(row.pad_lon));
    expect(v.pad_lat).toBe(Number(row.pad_lat));
    expect(v.visible_acres).toBe(Number(row.visible_acres));
    expect(v.observer_height_m).toBe(Number(row.observer_height_m));
  });

  test("a row with no place or no area is not a viewshed", () => {
    expect(toViewshed(undefined)).toBeNull();
    expect(toViewshed({ ...row, pad_lon: null })).toBeNull();
    expect(toViewshed({ ...row, visible_acres: "" })).toBeNull();
  });
});

describe("the layer", () => {
  test("is a picture over the hillshade, with its own name and one style layer", () => {
    expect(LAYER_DEFS.viewshed).toMatchObject({ tileset: "viewshed", kind: "raster" });
    expect(LAYER_DEFS.viewshed.order).toBeGreaterThan(LAYER_DEFS.hillshade.order);
    expect(LAYER_LABELS.viewshed).toBe("Viewshed");
    expect(styleLayers(LAYER_DEFS.viewshed).map((l) => l.id)).toEqual(["strata-viewshed"]);
  });
});

describe("the edge of the analysis", () => {
  test("the ring is as far from the pad as the radius says, in every direction", () => {
    const [lon, lat] = [Number(row.pad_lon), Number(row.pad_lat)];
    const ring = ringOf([lon, lat], Number(row.radius_km));
    expect(ring[0]).toEqual(ring[ring.length - 1]);
    for (const [x, y] of ring) {
      const km = Math.hypot((x - lon) * 111.32 * Math.cos((lat * Math.PI) / 180), (y - lat) * 110.574);
      expect(km).toBeCloseTo(Number(row.radius_km), 1);
    }
  });

  test("the relief is shaded from the elevation tiles, which have no window of their own, and does not lift the ground", () => {
    expect(LAYER_DEFS.relief).toMatchObject({ tileset: "terrain", kind: "relief" });
    expect(resolveLayers(["relief"]).some((d) => d.kind === "dem")).toBe(false);
    expect(styleLayers(LAYER_DEFS.relief).map((l) => [l.id, l.type])).toEqual([["strata-relief", "hillshade"]]);
  });
});

describe("which ground the pad can be seen from", () => {
  const v = toViewshed(row)!;
  const info = { minzoom: 8, maxzoom: 14 };

  test("a point is on a pixel of a tile of its zoom, and the pad's own tile holds it", () => {
    const p = pixelOf(v.pad_lon, v.pad_lat, 12);
    expect(p.z).toBe(12);
    expect(p.px).toBeGreaterThanOrEqual(0);
    expect(p.px).toBeLessThan(256);
    expect(p.py).toBeLessThan(256);
    // The north-west corner of a tile is its pixel 0, 0; a point a pixel in is pixel 1, 1.
    expect(pixelOf(-180, 85.0511287798, 0)).toMatchObject({ x: 0, y: 0, px: 0, py: 0 });
    expect(pixelOf(0.0001, 0, 1)).toMatchObject({ x: 1, y: 1, px: 0 });
  });

  test("the tile zoom is the map's, rounded and held to the tileset's", () => {
    expect([tileZoom(10.6, info), tileZoom(3, info), tileZoom(19, info)]).toEqual([11, 8, 14]);
  });

  test("a pixel with colour is visible and a clear one is not, and a tile that is not there has no visible pixel", async () => {
    const alpha = new Uint8Array(256 * 256);
    const p = pixelOf(v.pad_lon + 0.01, v.pad_lat, 11);
    alpha[p.py * 256 + p.px] = 150;
    alpha[p.py * 256 + p.px + 1] = VISIBLE_ALPHA - 1;
    const tile = async (z: number, x: number, y: number) => (z === p.z && x === p.x && y === p.y ? alpha : null);
    expect(await visibleAt(v.pad_lon + 0.01, v.pad_lat, 11, info, tile)).toBe(true);
    // The next pixel east is clear (alpha under the half of the drawn one).
    const next = (256 * 360) / 2 ** 11;
    expect(await visibleAt(v.pad_lon + 0.01 + 360 / 2 ** 11 / 256, v.pad_lat, 11, info, tile), String(next)).toBe(false);
    expect(await visibleAt(v.pad_lon - 0.5, v.pad_lat, 11, info, tile)).toBe(false);
  });

  test("the ground inside the ring is the only ground the card speaks of", () => {
    expect(insideRing(v.pad_lon, v.pad_lat, v)).toBe(true);
    expect(insideRing(v.pad_lon + (v.radius_km - 0.5) / (111.32 * Math.cos((v.pad_lat * Math.PI) / 180)), v.pad_lat, v)).toBe(true);
    expect(insideRing(v.pad_lon + (v.radius_km + 0.5) / (111.32 * Math.cos((v.pad_lat * Math.PI) / 180)), v.pad_lat, v)).toBe(false);
    expect(insideRing(v.pad_lon, v.pad_lat + (v.radius_km + 0.5) / 110.574, v)).toBe(false);
  });

  test("the card of ground that cannot see the pad says so", () => {
    const c = notVisibleCard(v);
    expect(c.title).toBe("Not visible from the pad");
    expect(c.layer).toBe("viewshed");
    expect(c.rows.map((r) => r.l)).toEqual(["Structure", "Reach"]);
  });
});

describe("the tooltips", () => {
  const v = toViewshed(row)!;

  test("the shaded ground says the acres that can see the pad, the height of the structure and the reach", () => {
    const c = viewshedCard(v);
    expect(c.layer).toBe("viewshed");
    expect(c.title).toBe("Seen from the pad");
    expect(c.rows).toEqual([
      { l: "Can see the pad", v: `${Math.round(v.visible_acres).toLocaleString("en-US")} acres` },
      { l: "Structure", v: `${v.observer_height_m} m tall` },
      { l: "Reach", v: `${v.radius_km} km` },
    ]);
  });

  test("the pad says its id, the ground it stands on and the area it is seen from", () => {
    const c = padCard(v);
    expect(c.title).toBe("escarpment pad 1");
    expect(c.rows.map((r) => r.l)).toEqual(["Ground", "Structure", "Seen from"]);
    expect(c.rows[0].v).toBe(`${Math.round(v.elevation_m).toLocaleString("en-US")} m`);
  });
});

describe("the card", () => {
  let root: Root;
  let container: HTMLElement;
  beforeEach(() => {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });
  afterEach(() => {
    act(() => root.unmount());
    container.remove();
  });
  const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
  const queries: QueryClient = { run: async (key) => ({ rows: fx(key), source: "recorded" }) };

  test("shows the visible acres and the numbers of the look, and says what they were found in", async () => {
    act(() =>
      root.render(
        <StrataCtx.Provider value={{ queries, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } }}>
          <ScaleProvider queries={queries}>
            <ViewshedCard />
          </ScaleProvider>
        </StrataCtx.Provider>,
      ),
    );
    await flush();
    await flush();
    expect(container.querySelector('[data-figure="visible_acres"]')?.textContent).toContain(Math.round(Number(row.visible_acres)).toLocaleString("en-US"));
    expect(container.querySelector('[data-figure="visible_km2"]')?.textContent).toBe(`${Number(row.visible_km2).toLocaleString("en-US", { maximumFractionDigits: 1 })} km²`);
    const size = container.querySelector('[data-size="viewshed"]')?.textContent ?? "";
    expect(size).toMatch(/^found in .* pixels of the 10 m DEM \(.*\): .* regions$/);
  });

  test("the size says nothing it did not find", () => {
    expect(sizeText(buildScale([], [], []), "viewshed")).toBe("size not measured");
  });
});
