import { describe, expect, test } from "vitest";
import { CLIP_STAGE, clipFixtureNeeds, fixtureNeeds, planOf, type ArchiveInfo, type ClipNeeds } from "../map/fixturePlan";

// The tiles a docs clip asks for (fixtures/clip_needs.json, by step, tileset and level) become needs of the fixture rule, so the cut keeps them.
const archives: Record<string, ArchiveInfo> = {
  naip: { minzoom: 12, maxzoom: 17, tileSize: 256 },
  vector_basin: { minzoom: 6, maxzoom: 14, tileSize: 512 },
};

const clip: ClipNeeds = {
  "ras-terrain": {
    naip: { "16": ["13880/26700", "13881/26700"], "17": ["27761/53401"] },
    vector_basin: { "14": ["3470/6675"] },
    // a tileset no archive is cut for asks for nothing
    hillshade_gone: { "14": ["1/1"] },
  },
};

describe("the tiles a docs clip needs", () => {
  test("each tileset and level of the clip is one need, at the clip's stage, with z/x/y tile ids", () => {
    const needs = clipFixtureNeeds(clip, archives);
    expect(needs).toHaveLength(3);
    expect(needs.every((n) => n.step === "ras-terrain" && n.of === "clip" && n.stage === CLIP_STAGE)).toBe(true);
    expect(needs.find((n) => n.tileset === "naip" && n.z === 16)!.tiles).toEqual(["16/13880/26700", "16/13881/26700"]);
    expect(needs.find((n) => n.tileset === "naip" && n.z === 17)!.tiles).toEqual(["17/27761/53401"]);
    expect(needs.find((n) => n.tileset === "vector_basin")!.tiles).toEqual(["14/3470/6675"]);
  });

  test("a tileset with no archive is left out, and no clip asks for nothing", () => {
    expect(clipFixtureNeeds(clip, archives).some((n) => n.tileset === "hillshade_gone")).toBe(false);
    expect(clipFixtureNeeds({}, archives)).toEqual([]);
  });

  test("fixtureNeeds and planOf carry the clip's tiles into the cut, and without a clip they are as before", () => {
    expect(fixtureNeeds([], archives, clip)).toEqual(clipFixtureNeeds(clip, archives));
    expect(fixtureNeeds([], archives)).toEqual([]);
    const plan = planOf([], archives, clip);
    expect(plan.tiles.naip).toEqual({ 16: ["13880/26700", "13881/26700"], 17: ["27761/53401"] });
    expect(plan.tiles.vector_basin).toEqual({ 14: ["3470/6675"] });
    expect(planOf([], archives).tiles).toEqual({});
  });
});
