// @vitest-environment jsdom
// A local fixture run holds real tiles in windows: the map outlines them and the footer says what the outlines are. A deployed app reads whole archives from the
// Volume: it has no windows, and so no outline and no chip.
import { act } from "react";
import { createRoot } from "react-dom/client";
import { expect, test } from "vitest";
import { FIXTURE_CHIP, fixtureMode, levelAt, outlineOf, windowOutlines } from "../map/fixtureWindow";
import type { TilesetInfo } from "../shared";
import { Footer } from "../shell/Footer";
import type { Act } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const base = { type: "mvt" as const, minzoom: 5, maxzoom: 15, bounds: [-105, 31, -103, 33] as [number, number, number, number], center: [-104, 32, 5] as [number, number, number] };
const fixture: Record<string, TilesetInfo> = { vector_basin: { ...base, tileset: "vector_basin", window: true, windowTiles: { "10": { "415": [[216, 217]], "416": [[216, 217]] } } } };
const deployed: Record<string, TilesetInfo> = { vector_basin: { ...base, tileset: "vector_basin" } };

const a: Act = { id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s" }] };
function footer(fixtures: boolean): HTMLElement {
  const el = document.createElement("div");
  act(() => createRoot(el).render(<Footer acts={[a]} act={a} step={0} live onLive={() => undefined} tileSource="volume" onTileSource={() => undefined} showTimer={false} fixtures={fixtures} onGoto={() => undefined} />));
  return el;
}

test("fixture mode is a tileset that is a sample window with its tiles named, and only that", () => {
  expect(fixtureMode(fixture)).toBe(true);
  expect(fixtureMode(deployed)).toBe(false);
  expect(fixtureMode(null)).toBe(false);
  expect(fixtureMode({ a: { ...base, tileset: "a", window: true } })).toBe(false);
});

test("the outline of a window is its block's edge: no line between two tiles of the block, and nothing for a whole archive", () => {
  // 2 x 2 tiles: eight outer edges, none inside
  expect(outlineOf({ "415": [[216, 217]], "416": [[216, 217]] }, 10)).toHaveLength(8);
  const f = windowOutlines(Object.values(fixture), 10.4);
  expect(f.features).toHaveLength(1);
  expect(windowOutlines(Object.values(deployed), 10.4).features).toHaveLength(0);
  // below the archive's first level nothing is asked for, so nothing is outlined
  expect(windowOutlines(Object.values(fixture), 4)).toEqual({ type: "FeatureCollection", features: [] });
  expect(levelAt({ type: "png", minzoom: 8, maxzoom: 14 }, 12)).toBe(13);
  expect(levelAt(base, 12.9)).toBe(12);
});

test("the footer chip is there in a fixture run and not in a deployed one", () => {
  expect(footer(true).querySelector(".badge-fixtures")?.textContent).toBe(FIXTURE_CHIP);
  expect(footer(false).querySelector(".badge-fixtures")).toBeNull();
  expect(FIXTURE_CHIP).toBe("Local fixtures: real tiles inside the outlines");
});
