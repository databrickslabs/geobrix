// A recorded run holds a window of each tileset, not the whole archive. The window must hold every frame the talk shows: for each map step, at the planned
// camera (the step's `view`, and its `zoom_in` where it has one) and at both stage sizes, every tileset the map draws must have tiles under the whole visible
// frame. A tileset is a tileset where the map asks for its tiles (from its first zoom up); below that the step draws something else (dots, outlines).
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";
import { parse } from "yaml";
import { hashOf, openApp } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));
interface View {
  center: [number, number];
  zoom: number;
  pitch?: number;
  bearing?: number;
}
interface Step {
  id: string;
  kind: string;
  view?: View;
  zoom_in?: View;
  layers?: string[];
}
const mapSteps = (parse(readFileSync(path.resolve(here, "../content/acts.yaml"), "utf8")) as { acts: { steps: Step[] }[] }).acts.flatMap((a) => a.steps).filter((s) => s.kind === "map" && s.view && s.layers?.length);
const STAGES = [
  { width: 1280, height: 720 },
  { width: 1920, height: 1080 },
] as const;

interface Frame {
  zoom: number;
  box: [number, number, number, number];
  sources: { id: string }[];
}

for (const stage of STAGES) {
  for (const step of mapSteps) {
    for (const which of ["view", "zoom_in"] as const) {
      if (which === "zoom_in" && !step.zoom_in) continue;
      test(`${step.id} at its ${which === "view" ? "opening view" : "zoom-in"}: every tileset has tiles under the whole frame, ${stage.width} wide`, async ({ page }) => {
        // KNOWN DATA GAP: the real Lease B imagery covers only the lease plus about 500 m, so the terrain step's 1920 frame runs past it. The raster-quality work is
        // widening that window. Until it lands this case is expected to fail; when the data arrives it passes, which makes the run fail loudly: delete this line then.
        test.fail(step.id === "ras-terrain" && stage.width === 1920 && which === "view", "Lease B imagery covers the lease plus about 500 m only; widening in progress");
        await page.setViewportSize(stage);
        await openApp(page, { hash: hashOf(step.id), query: "e2e=1" });
        await page.waitForFunction(() => !!(window as unknown as { __strataMap?: { isMoving(): boolean } }).__strataMap && !(window as unknown as { __strataMap: { isMoving(): boolean } }).__strataMap.isMoving());
        await page.waitForTimeout(800);
        if (which === "zoom_in") {
          const v = step.zoom_in!;
          await page.evaluate((view) => (window as unknown as { __strataMap: { jumpTo(o: unknown): void } }).__strataMap.jumpTo({ center: view.center, zoom: view.zoom, pitch: 0, bearing: 0 }), v);
        }
        const frame = await page.evaluate((): Frame => {
          const m = (window as unknown as {
            __strataMap: {
              getZoom(): number;
              getPitch(): number;
              getContainer(): HTMLElement;
              unproject(p: [number, number]): { lng: number; lat: number };
              getStyle(): { sources: Record<string, { minzoom?: number; bounds?: number[]; tiles?: string[] }> };
            };
          }).__strataMap;
          const el = m.getContainer();
          // A tilted map shows ground to the horizon: the frame is the part below the horizon, from a third of the way down.
          const top = m.getPitch() > 5 ? el.clientHeight * 0.4 : 0;
          const pts = [[0, top], [el.clientWidth, top], [0, el.clientHeight], [el.clientWidth, el.clientHeight]].map(([x, y]) => m.unproject([x, y]));
          const lngs = pts.map((p) => p.lng);
          const lats = pts.map((p) => p.lat);
          const sources = Object.entries(m.getStyle().sources)
            .filter(([id, s]) => Array.isArray(s.tiles) && !id.startsWith("strata-basemap"))
            .map(([id]) => ({ id }));
          return { zoom: m.getZoom(), box: [Math.min(...lngs), Math.min(...lats), Math.max(...lngs), Math.max(...lats)], sources };
        });
        // Only a sample window can end mid-frame: the archive says so itself (`window`). A whole archive ends where its data ends.
        const info = (await (await page.request.get("/api/tiles/info")).json()) as Record<string, { window?: boolean; minzoom: number; bounds: number[] }>;
        for (const s of frame.sources) {
          const t = info[s.id];
          // Tiles are asked for from the first zoom up; below it the step draws something else.
          if (!t?.window || frame.zoom < t.minzoom) continue;
          const [w, so, e, n] = t.bounds;
          const [fw, fs, fe, fn] = frame.box;
          expect({ tileset: s.id, west: fw >= w - 1e-6, south: fs >= so - 1e-6, east: fe <= e + 1e-6, north: fn <= n + 1e-6, frame: frame.box.map((v) => +v.toFixed(3)), window: t.bounds.map((v) => +v.toFixed(3)) }).toMatchObject({ west: true, south: true, east: true, north: true });
        }
      });
    }
  }
}
