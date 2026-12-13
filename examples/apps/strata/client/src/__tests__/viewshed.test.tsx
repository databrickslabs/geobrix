// @vitest-environment jsdom
// The viewshed step: the pad's row from `viewshed_summary`, the tooltip of the shaded ground and of the pad, and the card of its numbers.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { StrataCtx } from "../context";
import { padCard, viewshedCard } from "../map/featureCards";
import { EMPTY_FRAME } from "../map/liveGauges";
import { toViewshed } from "../map/loader";
import { LAYER_DEFS, LAYER_LABELS, styleLayers } from "../map/layers";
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

describe("the tooltips", () => {
  const v = toViewshed(row)!;

  test("the shaded ground says the acres that can see the pad, the height of the structure and the reach", () => {
    const c = viewshedCard(v);
    expect(c.layer).toBe("viewshed");
    expect(c.title).toBe("Seen from the pad");
    expect(c.rows).toEqual([
      { l: "Can see the pad", v: `${Math.round(v.visible_acres).toLocaleString("en-US")} acres` },
      { l: "Structure", v: `${v.observer_height_m} m tall` },
      { l: "Looked at from", v: `up to ${v.radius_km} km` },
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
