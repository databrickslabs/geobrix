import { describe, expect, test } from "vitest";
import { acts } from "../data";
import { applyCut } from "../shell/cut";
import { hashFor, resolveHash } from "../shell/hash";

const raster = acts.find((a) => a.id === "raster")!;

describe("the address of a step", () => {
  test("is #<topic>/<label>, both in link form", () => {
    expect(hashFor(raster, 1)).toBe("#raster/imagery-and-slope");
    expect(hashFor(raster, 2)).toBe("#raster/3d-terrain");
    expect(hashFor(acts.find((a) => a.id === "engines")!, 2)).toBe("#engines/app-serving");
    expect(hashFor(acts[0], 2)).toBe("#architecture/whats-served");
  });

  test("every step's address opens that step, and nothing is said", () => {
    for (const a of acts) a.steps.forEach((_, i) => expect(resolveHash(hashFor(a, i), acts, acts), `${a.id} ${i}`).toEqual({ act: a.id, step: i }));
  });

  test("a link written by hand still opens it: capitals, a slash at the end, the label as it reads, the topic alone", () => {
    expect(resolveHash("#Raster/3D-Terrain/", acts, acts)).toEqual({ act: "raster", step: 2 });
    expect(resolveHash("#raster/Imagery%20%26%20slope", acts, acts)).toEqual({ act: "raster", step: 1 });
    expect(resolveHash("#raster", acts, acts)).toEqual({ act: "raster", step: 0 });
    expect(resolveHash("#raster/", acts, acts)).toEqual({ act: "raster", step: 0 });
  });

  test("a label the topic does not have opens its first shown step, and says so", () => {
    expect(resolveHash("#raster/nope", acts, acts)).toEqual({ act: "raster", step: 0, notice: { text: "No step 'nope' in Raster" } });
    const noFile = applyCut(acts, { hidden: new Set(["ras-file"]) });
    expect(resolveHash("#raster/nope", acts, noFile)).toMatchObject({ act: "raster", step: 0 });
    expect(noFile.find((a) => a.id === "raster")!.steps[0].id).toBe("ras-tiles");
  });

  test("an unknown topic opens the first shown step; an empty hash is nothing", () => {
    expect(resolveHash("#weather/today", acts, acts)).toEqual({ act: "architecture", step: 0 });
    expect(resolveHash("", acts, acts)).toBeUndefined();
    expect(resolveHash("#", acts, acts)).toBeUndefined();
  });

  test("a step the cut hides opens the next shown step, and offers to show it", () => {
    const shown = applyCut(acts, { hidden: new Set(["ras-terrain"]) });
    expect(resolveHash("#raster/3d-terrain", acts, shown)).toEqual({ act: "raster", step: 2, notice: { text: "3D terrain is hidden in this cut.", show: "ras-terrain" } });
    expect(shown.find((a) => a.id === "raster")!.steps[2].id).toBe("ras-change");
  });
});
