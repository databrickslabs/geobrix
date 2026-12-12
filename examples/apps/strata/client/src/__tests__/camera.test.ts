import { describe, expect, test } from "vitest";
import { flightDuration, planCamera } from "../map/camera";

const BASIN = { center: [-103.6, 31.9] as [number, number], zoom: 7 };
const PAD = { center: [-103.55, 31.85] as [number, number], zoom: 15 };

describe("the camera", () => {
  test("a flight from the basin to the pad takes about two and a half seconds", () => {
    const ms = flightDuration(BASIN, PAD);
    expect(ms).toBeGreaterThanOrEqual(2300);
    expect(ms).toBeLessThanOrEqual(2700);
  });

  test("a flight is longer the more zoom levels it crosses, within bounds", () => {
    const near = flightDuration(BASIN, { ...BASIN, zoom: 8 });
    const far = flightDuration(BASIN, { ...BASIN, zoom: 14 });
    expect(far).toBeGreaterThan(near);
    expect(flightDuration(BASIN, { ...BASIN, zoom: 7.2 })).toBeGreaterThanOrEqual(700);
    expect(flightDuration({ center: [0, 0], zoom: 0 }, { center: [100, 60], zoom: 22 })).toBeLessThanOrEqual(3200);
  });

  test("the same view is no move", () => {
    expect(planCamera(BASIN, { ...BASIN }, false).method).toBe("none");
  });

  test("a new view is a flight with a duration", () => {
    const plan = planCamera(BASIN, PAD, false);
    expect(plan.method).toBe("flyTo");
    expect(plan.options).toMatchObject({ center: PAD.center, zoom: 15, essential: true });
    expect(plan.options.duration).toBe(flightDuration(BASIN, PAD));
  });

  test("reduced motion jumps instead of flying", () => {
    const plan = planCamera(BASIN, PAD, true);
    expect(plan.method).toBe("jumpTo");
    expect(plan.options.duration).toBeUndefined();
    expect(plan.options.zoom).toBe(15);
  });

  test("a change of pitch alone is a move", () => {
    expect(planCamera(BASIN, { ...BASIN, pitch: 40 }, false).method).toBe("flyTo");
  });
});
