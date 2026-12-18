// Fitting an answer as it lands: the box the camera frames, the ease in place, and the pulse that marks what came.
import { describe, expect, test } from "vitest";
import { fitBoundsOf, MIN_FIT_HALF_SIDE, type PlaceFeature } from "../map/answerPlaces";
import { planCamera } from "../map/camera";
import { PULSE_BEATS, PULSE_MS, pulseAt, pulseScale, pulseWanted } from "../map/pulse";

const point = (x: number, y: number): PlaceFeature => ({ type: "Feature", geometry: { type: "Point", coordinates: [x, y] }, properties: { row: 0, title: "", facts: [] } });
const square = (w: number, s: number, e: number, n: number): PlaceFeature => ({ type: "Feature", geometry: { type: "Polygon", coordinates: [[[w, s], [e, s], [e, n], [w, n], [w, s]]] }, properties: { row: 0, title: "", facts: [] } });

describe("the box the camera fits", () => {
  test("none for no place", () => {
    expect(fitBoundsOf([])).toBeNull();
  });

  test("one place: a box of about a kilometre round it, so the ground reads", () => {
    const [w, s, e, n] = fitBoundsOf([point(-103.5, 32)])!;
    expect(e - w).toBeCloseTo(2 * MIN_FIT_HALF_SIDE, 6);
    expect(n - s).toBeCloseTo(2 * MIN_FIT_HALF_SIDE, 6);
    expect((w + e) / 2).toBeCloseTo(-103.5, 6);
    expect((s + n) / 2).toBeCloseTo(32, 6);
  });

  test("many places: their extent, as it is", () => {
    expect(fitBoundsOf([point(-104, 31), point(-103, 32.5), point(-103.5, 31.7)])).toEqual([-104, 31, -103, 32.5]);
  });

  test("a mix of dots and areas: the extent of all of them", () => {
    expect(fitBoundsOf([point(-104, 31.2), square(-103.4, 31.5, -103.2, 31.9)])).toEqual([-104, 31.2, -103.2, 31.9]);
  });

  test("places in a line: the thin side is brought to the least, with the same air on all sides", () => {
    const [w, s, e, n] = fitBoundsOf([point(-104, 32), point(-103, 32)])!;
    expect(w).toBeCloseTo(-104 - MIN_FIT_HALF_SIDE, 6);
    expect(e).toBeCloseTo(-103 + MIN_FIT_HALF_SIDE, 6);
    expect(n - s).toBeCloseTo(2 * MIN_FIT_HALF_SIDE, 6);
  });
});

describe("the ease", () => {
  const from = { center: [-103.4, 31.65] as [number, number], zoom: 9, pitch: 40, bearing: 15 };
  test("takes the time it is given and keeps the angle it is given", () => {
    const plan = planCamera(from, { center: [-103.5, 31.8], zoom: 11, pitch: 40, bearing: 15, ease: { ms: 800 } }, false);
    expect(plan.method).toBe("flyTo");
    expect(plan.options.duration).toBe(800);
    expect(plan.options.pitch).toBe(40);
    expect(plan.options.bearing).toBe(15);
  });

  test("without it the flight is as long as the distance asks, and with reduced motion the camera jumps", () => {
    expect(planCamera(from, { center: [-103.5, 31.8], zoom: 13 }, false).options.duration).not.toBe(800);
    expect(planCamera(from, { center: [-103.5, 31.8], zoom: 11, ease: { ms: 800 } }, true).method).toBe("jumpTo");
  });
});

describe("the pulse", () => {
  test("two beats over 1.2 s: at rest before and after, up at the middle of each beat", () => {
    expect(PULSE_MS).toBe(1200);
    expect(PULSE_BEATS).toBe(2);
    expect(pulseAt(0)).toBe(0);
    expect(pulseAt(PULSE_MS)).toBe(0);
    expect(pulseAt(PULSE_MS + 500)).toBe(0);
    expect(pulseAt(-5)).toBe(0);
    expect(pulseAt(PULSE_MS / 4)).toBeCloseTo(1, 6);
    expect(pulseAt((3 * PULSE_MS) / 4)).toBeCloseTo(1, 6);
    expect(pulseAt(PULSE_MS / 2)).toBeCloseTo(0, 6);
    // it is never negative nor over one
    for (let t = 0; t <= PULSE_MS; t += 25) {
      expect(pulseAt(t)).toBeGreaterThanOrEqual(0);
      expect(pulseAt(t)).toBeLessThanOrEqual(1);
    }
  });

  test("a width is itself at rest and grows by the gain at the top", () => {
    expect(pulseScale(0)).toBe(1);
    expect(pulseScale(1, 1.5)).toBe(2.5);
  });

  test("with reduced motion there is no pulse, only the steady highlight", () => {
    expect(pulseWanted(true)).toBe(false);
    expect(pulseWanted(false)).toBe(true);
  });
});
