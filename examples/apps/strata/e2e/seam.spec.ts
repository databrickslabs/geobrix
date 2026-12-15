// The federal-land layer draws no line where the tiles meet. The tiles are cut on a grid, so a polygon crossing a cut is two
// pieces; stroking the pieces would leave a straight line at the cut. The check reads the map's own pixels along the tile
// edges of a small committed fixture (never the real archive) and finds no column there that differs from its neighbours,
// on rows that are inside the land on both sides of the edge.
import { expect, test } from "@playwright/test";
import { aoiFacts, openApp, THEMES, watch } from "./helpers";

const Z = 12;

for (const theme of THEMES) {
  for (const planted of [false, true]) {
    test(`${planted ? "the check sees a line when one is drawn on the tile edge" : "no seam is drawn along a tile edge of the federal land"}, ${theme} theme`, async ({
      page,
    }) => {
      const w = watch(page);
      const hero = aoiFacts("hero");
      await openApp(page, { theme, hash: "#registration/basin-to-pad", query: "e2e=1" });
      await page.waitForFunction(
        () => !!(window as unknown as { __strataMap?: unknown }).__strataMap,
      );

      const result = await page.evaluate(
        async ({ lon, lat, z, planted }) => {
          type Gl = WebGL2RenderingContext;
          const map = (
            window as unknown as { __strataMap: import("maplibre-gl").Map }
          ).__strataMap;
          const n = 2 ** z;
          const tileX = Math.floor(((lon + 180) / 360) * n);
          const edgeLon = (x: number) => (x / n) * 360 - 180;
          // Only the federal land over the basemap: a road or a well crossing the edge is not a seam.
          for (const l of map.getStyle().layers)
            if (
              l.id.startsWith("strata-") &&
              l.id !== "strata-basemap" &&
              !l.id.startsWith("strata-surface")
            )
              map.setLayoutProperty(l.id, "visibility", "none");
          const idle = () =>
            new Promise<void>((r) => map.once("idle", () => r()));
          const frame = () =>
            new Promise<{ w: number; h: number; px: Uint8Array }>((r) => {
              map.once("render", () => {
                const gl = (
                  map as unknown as { painter: { context: { gl: Gl } } }
                ).painter.context.gl;
                const w = gl.drawingBufferWidth;
                const h = gl.drawingBufferHeight;
                const px = new Uint8Array(w * h * 4);
                gl.readPixels(0, 0, w, h, gl.RGBA, gl.UNSIGNED_BYTE, px);
                r({ w, h, px });
              });
              map.triggerRepaint();
            });
          let best = { rows: 0, bad: 0, x: 0, worst: 0 };
          for (const dx of [0, 1, -1, 2, -2]) {
            const edge = edgeLon(tileX + 1 + dx);
            if (planted) {
              // A one-pixel line on this edge, as a stroked seam would be: the check must find it.
              const id = `planted-${dx}`;
              map.addSource(id, {
                type: "geojson",
                data: {
                  type: "LineString",
                  coordinates: [
                    [edge, lat - 1],
                    [edge, lat + 1],
                  ],
                },
              });
              map.addLayer({
                id,
                type: "line",
                source: id,
                paint: { "line-color": "#ff0000", "line-width": 1.5 },
              });
            }
            map.jumpTo({ center: [edge, lat], zoom: z });
            await idle();
            const f = await frame();
            const cw = map.getCanvas().clientWidth;
            const ratio = f.w / cw;
            const ex = Math.round(map.project([edge, lat]).x);
            const px = (x: number, y: number) => {
              // readPixels counts rows from the bottom
              const j =
                (Math.round(x * ratio) +
                  (f.h - 1 - Math.round(y * ratio)) * f.w) *
                4;
              return [f.px[j], f.px[j + 1], f.px[j + 2]];
            };
            const dist = (a: number[], b: number[]) =>
              Math.abs(a[0] - b[0]) +
              Math.abs(a[1] - b[1]) +
              Math.abs(a[2] - b[2]);
            let rows = 0;
            let bad = 0;
            let worst = 0;
            const ch = map.getCanvas().clientHeight;
            for (let y = 80; y < ch - 80; y += 3) {
              const inside = (x: number) =>
                map.queryRenderedFeatures([x, y], {
                  layers: ["strata-surface-fill", "strata-surface-fill-legacy"],
                }).length > 0;
              // Inside the land on both sides, for 24 px each way, so any outline there is the cut's and not a boundary's.
              if (![-24, -12, -4, 4, 12, 24].every((d) => inside(ex + d)))
                continue;
              rows++;
              const around = [px(ex - 10, y), px(ex + 10, y)];
              for (const d of [-1, 0, 1]) {
                const dd = Math.min(
                  dist(px(ex + d, y), around[0]),
                  dist(px(ex + d, y), around[1]),
                );
                worst = Math.max(worst, dd);
                if (dd > 40) bad++;
              }
            }
            if (rows > best.rows) best = { rows, bad, x: ex, worst };
          }
          return best;
        },
        { lon: hero.centre[0], lat: hero.centre[1], z: Z, planted },
      );
      // The rows checked are real (the edge runs through land) and none of them carries a line.
      expect(result.rows, JSON.stringify(result)).toBeGreaterThanOrEqual(15);
      if (planted)
        expect(result.bad, JSON.stringify(result)).toBeGreaterThan(
          result.rows / 2,
        );
      else expect(result.bad, JSON.stringify(result)).toBe(0);
      expect(w.errors).toEqual([]);
    });
  }
}
