// The layers a step's questions turn on are held to the fixture rule too: a recorded run of the Genie step must find their tiles at the step's views, though the step opens without them.
import { describe, expect, test } from "vitest";
import { fixtureNeeds, layersOf, tilesetsOf, type ArchiveInfo } from "../map/fixturePlan";
import type { Act, Step } from "../shell/types";
import { acts } from "../data";

const step = (over: Partial<Step>): Step => ({ id: "s", kind: "map", title: "S", label: "S", seconds: 30, view: { center: [-103.4, 31.65], zoom: 9 }, layers: ["relief_basin", "wells_dim"], ...over }) as Step;

describe("asks_for", () => {
  test("is read with the step's own layers: a step that draws none of them still holds their tiles", () => {
    expect(layersOf(step({}))).not.toContain("slope");
    expect(layersOf(step({ asks_for: ["slope", "change", "gauges"] }))).toEqual(expect.arrayContaining(["relief_basin", "wells_dim", "slope", "change", "gauges"]));
    expect(tilesetsOf(step({ asks_for: ["slope", "change"] }))).toEqual(expect.arrayContaining(["relief_basin", "slope", "change"]));
  });

  test("the Genie step names the layers Q1 turns on, and a close view of its circle", () => {
    const genie = acts.flatMap((a: Act) => a.steps).find((s) => s.id === "agent-genie")!;
    expect(genie.asks_for).toEqual(expect.arrayContaining(["slope", "change", "gauges"]));
    expect(genie.layers).not.toContain("slope");
    const close = ([] as unknown[]).concat(genie.zoom_in ?? []) as { center: [number, number]; zoom: number }[];
    expect(close).toHaveLength(1);
    // The 2 km circle round the gauge the question is about (-103.006, 31.367).
    expect(close[0].center[0]).toBeCloseTo(-103.006, 2);
    expect(close[0].center[1]).toBeCloseTo(31.367, 2);
    expect(close[0].zoom).toBeGreaterThanOrEqual(13.5);
  });

  test("the plan has needs for the slope and the new ground at the close view", () => {
    const archives: Record<string, ArchiveInfo> = { slope: { minzoom: 8, maxzoom: 14, tileSize: 256 }, change: { minzoom: 10, maxzoom: 16, tileSize: 512 } };
    const genie = acts.flatMap((a: Act) => a.steps).find((s) => s.id === "agent-genie")!;
    const needs = fixtureNeeds([{ id: "a", title: "A", steps: [genie] } as Act], archives);
    for (const t of ["slope", "change"]) expect(needs.some((n) => n.tileset === t && n.of === "zoom_in"), t).toBe(true);
  });
});
