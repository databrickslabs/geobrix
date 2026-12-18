import { describe, expect, test } from "vitest";
import { EMPTY_FRAME, PULSE_MS, mergeReadings, anyPulsing, formatAge, freshnessSeconds, gaugeLayers, nextFrame, pulseProgress, toReadings, trendColor } from "../map/liveGauges";

const row = (id: string, ts: string, extra: object = {}) => ({ gauge_id: id, ts, value: 4.2, trend: "falling", lon: -103.6, lat: 31.9, ...extra });
const T0 = Date.parse("2026-12-10T06:00:00Z");

describe("readings from the latest_readings rows", () => {
  test("a row becomes a reading with the time in ms", () => {
    expect(toReadings([row("g1", "2026-12-10T06:00:00Z")])).toEqual([{ gauge_id: "g1", ts: T0, value: 4.2, trend: "falling", lon: -103.6, lat: 31.9 }]);
  });
  test("a row with no usable time or position is left out, and a null value is kept", () => {
    const out = toReadings([row("a", "not a date"), row("b", "2026-12-10T06:00:00Z", { lon: null }), row("c", "2026-12-10T06:00:00Z", { value: null, trend: null }), row("d", "2026-12-10T06:00:00Z", { lat: "x" })]);
    expect(out.map((r) => r.gauge_id)).toEqual(["c"]);
    expect(out[0].value).toBeNull();
    expect(out[0].trend).toBeNull();
  });
  test("a time that arrives as a Date or as ms is read", () => {
    expect(toReadings([{ ...row("a", ""), ts: new Date(T0) }])[0].ts).toBe(T0);
    expect(toReadings([{ ...row("a", ""), ts: T0 }])[0].ts).toBe(T0);
  });
});

describe("a dot pulses when its reading's time changes", () => {
  const a = (ts: number) => ({ gauge_id: "a", ts, value: 1, trend: "flat", lon: 1, lat: 1 });
  const b = (ts: number) => ({ gauge_id: "b", ts, value: 1, trend: "flat", lon: 2, lat: 2 });

  test("the first poll draws the dots and pulses none", () => {
    const f = nextFrame(EMPTY_FRAME, [a(1), b(1)], 1000);
    expect(f.points.map((p) => p.pulseAt)).toEqual([null, null]);
    expect(f.changed).toBe(0);
    expect(f.polls).toBe(1);
  });

  test("the same reading again is not news", () => {
    const f1 = nextFrame(EMPTY_FRAME, [a(1), b(1)], 1000);
    const f2 = nextFrame(f1, [a(1), b(1)], 3000);
    expect(f2.points.map((p) => p.pulseAt)).toEqual([null, null]);
    expect(f2.changed).toBe(0);
  });

  test("a gauge whose time moved pulses at the poll's clock, and the others do not", () => {
    const f1 = nextFrame(EMPTY_FRAME, [a(1), b(1)], 1000);
    const f2 = nextFrame(f1, [a(2), b(1)], 3000);
    expect(f2.points.map((p) => p.pulseAt)).toEqual([3000, null]);
    expect(f2.changed).toBe(1);
  });

  test("a pulse is kept until the next poll shows the gauge unchanged, and then until it ends", () => {
    const f1 = nextFrame(EMPTY_FRAME, [a(1)], 0);
    const f2 = nextFrame(f1, [a(2)], 2000);
    const f3 = nextFrame(f2, [a(2)], 4000);
    expect(f3.points[0].pulseAt).toBe(2000);
    expect(pulseProgress(f3.points[0].pulseAt, 4000)).toBeNull();
  });

  test("a gauge that appears after the first poll does not pulse; one that goes away leaves the frame", () => {
    const f1 = nextFrame(EMPTY_FRAME, [a(1)], 0);
    const f2 = nextFrame(f1, [a(1), b(5)], 2000);
    expect(f2.points.map((p) => p.pulseAt)).toEqual([null, null]);
    expect(nextFrame(f2, [b(5)], 4000).points.map((p) => p.gauge_id)).toEqual(["b"]);
  });

  test("a poll that returns nothing is a frame with no dots, and an empty answer is not an error", () => {
    const f = nextFrame(nextFrame(EMPTY_FRAME, [a(1)], 0), [], 2000);
    expect(f.points).toEqual([]);
    expect(f.maxTs).toBeNull();
  });
});

describe("freshness is now minus the newest reading", () => {
  test("the newest time of any gauge", () => {
    const f = nextFrame(EMPTY_FRAME, [{ gauge_id: "a", ts: T0, value: 1, trend: null, lon: 1, lat: 1 }, { gauge_id: "b", ts: T0 + 4000, value: 1, trend: null, lon: 1, lat: 1 }], 0);
    expect(f.maxTs).toBe(T0 + 4000);
    expect(freshnessSeconds(f, T0 + 7500)).toBe(3.5);
  });
  test("never negative (a clock a little behind the producer's), and null before any reading", () => {
    const f = nextFrame(EMPTY_FRAME, [{ gauge_id: "a", ts: T0 + 5000, value: 1, trend: null, lon: 1, lat: 1 }], 0);
    expect(freshnessSeconds(f, T0)).toBe(0);
    expect(freshnessSeconds(EMPTY_FRAME, T0)).toBeNull();
  });
  test.each([
    [null, "no readings yet"],
    [0, "0 s"],
    [3.9, "3 s"],
    [125, "2 min 5 s"],
    [15000, "4 h 10 min"],
  ])("%s is written as %s", (s, text) => {
    expect(formatAge(s)).toBe(text);
  });
});

describe("the pulse", () => {
  test("runs from 0 to 1 over its duration, and is over after", () => {
    expect(pulseProgress(1000, 1000)).toBe(0);
    expect(pulseProgress(1000, 1000 + PULSE_MS / 2)).toBeCloseTo(0.5);
    expect(pulseProgress(1000, 1000 + PULSE_MS)).toBeNull();
    expect(pulseProgress(null, 5)).toBeNull();
    expect(pulseProgress(1000, 500)).toBeNull();
  });
  test("a frame is pulsing while any dot is", () => {
    const f = nextFrame(nextFrame(EMPTY_FRAME, [{ gauge_id: "a", ts: 1, value: 1, trend: null, lon: 1, lat: 1 }], 0), [{ gauge_id: "a", ts: 2, value: 1, trend: null, lon: 1, lat: 1 }], 100);
    expect(anyPulsing(f, 200)).toBe(true);
    expect(anyPulsing(f, 100 + PULSE_MS + 1)).toBe(false);
  });
});

describe("the layers", () => {
  const f = nextFrame(nextFrame(EMPTY_FRAME, [{ gauge_id: "a", ts: 1, value: 1, trend: "falling", lon: 1, lat: 1 }, { gauge_id: "b", ts: 1, value: 1, trend: "rising", lon: 2, lat: 2 }], 0), [{ gauge_id: "a", ts: 2, value: 1, trend: "falling", lon: 1, lat: 1 }, { gauge_id: "b", ts: 1, value: 1, trend: "rising", lon: 2, lat: 2 }], 1000);

  test("every gauge is a dot, and only the one that changed has a ring", () => {
    const [dots, rings] = gaugeLayers(f, 1200, { theme: "dark" });
    expect((dots.props.data as unknown[]).length).toBe(2);
    expect((rings.props.data as unknown[]).length).toBe(1);
  });
  test("no ring once the pulse is over", () => {
    const [, rings] = gaugeLayers(f, 1000 + PULSE_MS + 5, { theme: "dark" });
    expect((rings.props.data as unknown[]).length).toBe(0);
  });
  test("a falling gauge is warm and a rising one cool, in both themes", () => {
    for (const theme of ["dark", "light"] as const) {
      expect(trendColor("falling", theme)).not.toEqual(trendColor("rising", theme));
      expect(trendColor("flat", theme)).not.toEqual(trendColor("falling", theme));
      expect(trendColor(null, theme)).toEqual(trendColor("flat", theme));
    }
  });
});

describe("the live readings over the history", () => {
  const r = (id: string, ts: number, trend: string | null = null, value = 1) => ({ gauge_id: id, ts, value, trend, lon: 1, lat: 1 });
  test("a live reading wins and a gauge with none keeps its history", () => {
    const out = mergeReadings([r("a", 1, "falling", 1), r("b", 1, "rising", 2)], [r("a", 9, null, 7)]);
    expect(out.map((x) => [x.gauge_id, x.ts, x.value, x.trend])).toEqual([["a", 9, 7, "falling"], ["b", 1, 2, "rising"]]);
  });
  test("a live trend wins over the history's, and a gauge only the live table has is kept", () => {
    const out = mergeReadings([r("a", 1, "falling")], [r("a", 9, "rising"), r("c", 9, null)]);
    expect(out.find((x) => x.gauge_id === "a")?.trend).toBe("rising");
    expect(out.map((x) => x.gauge_id).sort()).toEqual(["a", "c"]);
  });
});
