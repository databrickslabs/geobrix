import { describe, expect, test } from "vitest";
import { frameOf, pastWindow } from "../map/windowNote";

const info = { window: true, minzoom: 10, bounds: [-103.8, 31.67, -103.2, 31.93] as [number, number, number, number] };

describe("the sample window", () => {
  test("a frame is the box a map of that size shows: wider for a bigger stage, narrower for a closer zoom", () => {
    const a = frameOf([-103.5, 31.8], 11.4, 1280, 620);
    const b = frameOf([-103.5, 31.8], 11.4, 1920, 960);
    const c = frameOf([-103.5, 31.8], 12.4, 1280, 620);
    expect(b[2] - b[0]).toBeGreaterThan(a[2] - a[0]);
    expect(c[2] - c[0]).toBeCloseTo((a[2] - a[0]) / 2, 6);
    expect((a[0] + a[2]) / 2).toBeCloseTo(-103.5, 9);
  });

  test("inside the box there is no note, past it there is, and a zoom below the first has nothing to say", () => {
    expect(pastWindow(frameOf([-103.5, 31.8], 11.4, 1920, 960), 11.4, info)).toBe(false);
    expect(pastWindow(frameOf([-103.2, 31.8], 11.4, 1280, 620), 11.4, info)).toBe(true);
    expect(pastWindow(frameOf([-103.2, 31.8], 8.7, 1280, 620), 8.7, info)).toBe(false);
  });

  test("a whole archive, or a tileset with no info, never has a window to run past", () => {
    expect(pastWindow(frameOf([0, 0], 12, 1280, 620), 12, { ...info, window: undefined })).toBe(false);
    expect(pastWindow(frameOf([0, 0], 12, 1280, 620), 12, undefined)).toBe(false);
  });
});
