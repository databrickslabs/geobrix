import { describe, expect, test } from "vitest";
import { percentile } from "../routes/engines";
import { makeEngines, type ScreenEngine } from "../routes/engines";
import { fakeRt } from "./helpers";

const AOI = "POLYGON((-103.7 31.95,-103.6 31.95,-103.6 32.0,-103.7 32.0,-103.7 31.95))";
const instant = async () => {};

describe("the burst", () => {
  test("burst reports percentiles and errors", async () => {
    const res = await makeEngines({ rt: fakeRt([10, 20, 30, 40, 1000]) }).burst({ users: 5, seconds: 1 });
    expect(res.p50).toBe(30);
    expect(res.errors).toBe(0);
  });

  test("the slowest of five is the p95, and qps is requests over the time they took", async () => {
    let t = 0;
    const res = await makeEngines({ rt: fakeRt([10, 20, 30, 40, 1000]), sleep: async (ms) => void (t += ms), now: () => t }).burst({ users: 5, seconds: 1 });
    expect(res.p95).toBe(1000);
    expect(res.requests).toBe(5);
    expect(res.qps).toBeGreaterThan(0);
  });

  test("each user clicks once a second: 50 users for 10 seconds is 500 lookups", async () => {
    let t = 0;
    const rt = fakeRt([5]);
    const res = await makeEngines({ rt, sleep: async (ms) => void (t += Math.max(0, ms)), now: () => t }).burst({ users: 50, seconds: 10 });
    expect(rt.calls).toHaveLength(500);
    expect(res.requests).toBe(500);
    expect(res.users).toBe(50);
    expect(res.seconds).toBe(10);
  });

  test("a lookup that fails is an error, not a latency", async () => {
    const res = await makeEngines({ rt: fakeRt([10, 20, 30], [1]), sleep: instant }).burst({ users: 3, seconds: 1 });
    expect(res.errors).toBe(1);
    expect(res.requests).toBe(3);
    // The two that answered took 10 and 30 ms; the failed one is not a latency.
    expect([res.p50, res.p95]).toEqual([10, 30]);
  });

  test("every lookup is a point inside the AOI", async () => {
    const rt = fakeRt([1]);
    await makeEngines({ rt, aoi: AOI, sleep: instant, rng: seeded(7) }).burst({ users: 40, seconds: 1 });
    expect(rt.calls).toHaveLength(40);
    for (const c of rt.calls) {
      expect(c.lon).toBeGreaterThanOrEqual(-103.7);
      expect(c.lon).toBeLessThanOrEqual(-103.6);
      expect(c.lat).toBeGreaterThanOrEqual(31.95);
      expect(c.lat).toBeLessThanOrEqual(32.0);
    }
  });

  test("the caps hold: at most 100 users and 30 seconds, and the answer says it was capped", async () => {
    let t = 0;
    const rt = fakeRt([1]);
    const res = await makeEngines({ rt, sleep: async (ms) => void (t += Math.max(0, ms)), now: () => t }).burst({ users: 5000, seconds: 600 });
    expect(res.users).toBe(100);
    expect(res.seconds).toBe(30);
    expect(res.capped).toBe(true);
    expect(rt.calls).toHaveLength(100 * 30);
  });

  test("the caps can be set", async () => {
    const res = await makeEngines({ rt: fakeRt([1]), sleep: instant, caps: { users: 4, seconds: 2 } }).burst({ users: 50, seconds: 10 });
    expect(res).toMatchObject({ users: 4, seconds: 2, capped: true });
  });

  test("a missing or odd request gets the defaults of 50 users for 10 seconds", async () => {
    const res = await makeEngines({ rt: fakeRt([1]), sleep: instant }).burst({} as never);
    expect(res).toMatchObject({ users: 50, seconds: 10, capped: false });
    const odd = await makeEngines({ rt: fakeRt([1]), sleep: instant }).burst({ users: Number.NaN, seconds: -3 });
    expect(odd).toMatchObject({ users: 50, seconds: 10 });
  });

  test("a second burst while one runs is refused", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const rt = { lookup: async () => (await gate, { ms: 1 }) };
    const e = makeEngines({ rt, sleep: instant });
    const first = e.burst({ users: 2, seconds: 1 });
    await expect(e.burst({ users: 2, seconds: 1 })).rejects.toThrow(/already running/);
    release();
    await first;
    await expect(e.burst({ users: 2, seconds: 1 })).resolves.toBeTruthy();
  });

  test("without an RT engine the burst says so", async () => {
    await expect(makeEngines({}).burst({ users: 1, seconds: 1 })).rejects.toThrow(/Lakehouse\/\/RT/);
  });

  test("percentiles are nearest-rank", () => {
    expect(percentile([10, 20, 30, 40, 1000], 50)).toBe(30);
    expect(percentile([10, 20, 30, 40, 1000], 95)).toBe(1000);
    expect(percentile([7], 50)).toBe(7);
    expect(percentile([], 50)).toBe(0);
  });
});

describe("the screening report", () => {
  test("runs screen_aoi on the warehouse and returns the rows with the time it took", async () => {
    const asked: string[] = [];
    const dbsql: ScreenEngine = {
      async screen(wkt) {
        asked.push(wkt);
        return [{ metric: "wells_total", value: 318, unit: "count", detail: "" }];
      },
    };
    const res = await makeEngines({ dbsql }).screen(AOI);
    expect(asked).toEqual([AOI]);
    expect(res.rows).toHaveLength(1);
    expect(res.ms).toBeGreaterThanOrEqual(0);
  });

  test("an AOI that is not a polygon never reaches the warehouse", async () => {
    let called = false;
    const dbsql: ScreenEngine = { screen: async () => ((called = true), []) };
    const e = makeEngines({ dbsql });
    await expect(e.screen("DROP TABLE x")).rejects.toThrow(/POLYGON/);
    await expect(e.screen("POINT(1 2)")).rejects.toThrow(/POLYGON/);
    expect(called).toBe(false);
  });

  test("without a warehouse the report says so", async () => {
    await expect(makeEngines({}).screen(AOI)).rejects.toThrow(/warehouse/);
  });
});

/** A small seeded generator, so a random point is the same on every run. */
function seeded(seed: number): () => number {
  let s = seed >>> 0;
  return () => {
    s = (s * 1664525 + 1013904223) >>> 0;
    return s / 2 ** 32;
  };
}

describe("the hero AOI", () => {
  test("is read from config/hero_aoi.json, and the default burst clicks inside it", async () => {
    const { heroAoiWkt, aoiBounds } = await import("../aoi");
    const b = aoiBounds(heroAoiWkt());
    const rt = fakeRt([1]);
    await makeEngines({ rt, sleep: instant }).burst({ users: 20, seconds: 1 });
    for (const c of rt.calls) {
      expect(c.lon).toBeGreaterThanOrEqual(b.minLon);
      expect(c.lon).toBeLessThanOrEqual(b.maxLon);
      expect(c.lat).toBeGreaterThanOrEqual(b.minLat);
      expect(c.lat).toBeLessThanOrEqual(b.maxLat);
    }
  });
});
