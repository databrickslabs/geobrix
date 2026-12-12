import { describe, expect, test } from "vitest";
import { MAX_WKT_BYTES, aoiBounds, presetAoiWkt, randomPointIn, validateAoiWkt, validateDrawnAoi } from "../aoi";

const SQUARE = "POLYGON((-103.7 31.95,-103.6 31.95,-103.6 32.0,-103.7 32.0,-103.7 31.95))";
const L_SHAPE = "POLYGON((0 0,10 0,10 2,2 2,2 10,0 10,0 0))";
const HOLE = "POLYGON((0 0,10 0,10 10,0 10,0 0),(3 3,7 3,7 7,3 7,3 3))";

describe("validateAoiWkt", () => {
  test("accepts a polygon and a multipolygon, and says which", () => {
    expect(validateAoiWkt(SQUARE)).toMatchObject({ ok: true, type: "POLYGON" });
    expect(validateAoiWkt(`MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,6 5,6 6,5 5)))`)).toMatchObject({ ok: true, type: "MULTIPOLYGON" });
    expect(validateAoiWkt(`  polygon ((0 0, 1 0, 1 1, 0 0))  `)).toMatchObject({ ok: true, type: "POLYGON" });
  });

  test.each([
    ["a point", "POINT(1 2)"],
    ["a line", "LINESTRING(0 0,1 1)"],
    ["a collection", "GEOMETRYCOLLECTION(POLYGON((0 0,1 0,1 1,0 0)))"],
    ["an empty polygon", "POLYGON EMPTY"],
    ["text before the polygon", "x; POLYGON((0 0,1 0,1 1,0 0))"],
    ["a statement after it", "POLYGON((0 0,1 0,1 1,0 0)); DROP TABLE saved_aoi"],
    ["a quote", "POLYGON((0 0,1 0,1 1,0 0)')"],
    ["letters in the coordinates", "POLYGON((a b,1 0,1 1,0 0))"],
    ["an unclosed ring", "POLYGON((0 0,1 0,1 1,0 1))"],
    ["too few points", "POLYGON((0 0,1 0,0 0))"],
    ["an out of range longitude", "POLYGON((0 0,181 0,1 1,0 0))"],
    ["an out of range latitude", "POLYGON((0 0,1 91,1 1,0 0))"],
    ["an empty string", ""],
    ["a number", 42 as never],
    ["nothing", undefined as never],
  ])("refuses %s", (_name, wkt) => {
    const r = validateAoiWkt(wkt);
    expect(r.ok).toBe(false);
  });

  test("the size is capped at 100 KB", () => {
    expect(MAX_WKT_BYTES).toBe(100 * 1024);
    const ring = Array.from({ length: 9000 }, (_v, i) => `${(i / 1e5).toFixed(5)} ${(i / 2e5).toFixed(5)}`);
    const big = `POLYGON((${ring.join(",")},${ring[0]}))`;
    expect(big.length).toBeGreaterThan(MAX_WKT_BYTES);
    const r = validateAoiWkt(big);
    expect(r.ok).toBe(false);
    expect((r as { error: string }).error).toMatch(/100 KB/);
  });
});

describe("random points inside the AOI", () => {
  test("the bounds are those of every vertex", () => {
    expect(aoiBounds(SQUARE)).toEqual({ minLon: -103.7, minLat: 31.95, maxLon: -103.6, maxLat: 32.0 });
  });

  test("a point of an L-shape is never in the notch, and never in a hole", () => {
    let s = 3;
    const rng = () => ((s = (s * 1664525 + 1013904223) >>> 0) / 2 ** 32);
    for (let i = 0; i < 300; i++) {
      const [x, y] = randomPointIn(L_SHAPE, rng);
      expect(x <= 2 || y <= 2).toBe(true);
      const [hx, hy] = randomPointIn(HOLE, rng);
      expect(hx > 3 && hx < 7 && hy > 3 && hy < 7).toBe(false);
    }
  });

  test("a polygon that cannot be sampled still gives a point: its bounding box centre", () => {
    expect(randomPointIn("POLYGON((0 0,1 0,2 0,0 0))", () => 0.5)).toEqual([1, 0]);
  });
});

describe("validateDrawnAoi", () => {
  test("just under 100 km2 is accepted", () => {
    expect(validateDrawnAoi("POLYGON((0 0,0.0899 0,0.0899 0.0899,0 0.0899,0 0))")).toMatchObject({ ok: true });
  });

  test("accepts one lease-sized outline and reports its area; the presets pass", () => {
    expect(validateDrawnAoi(SQUARE)).toMatchObject({ ok: true, wkt: SQUARE });
    expect((validateDrawnAoi(SQUARE) as { areaKm2: number }).areaKm2).toBeCloseTo(52.1, 0);
    expect(validateDrawnAoi(presetAoiWkt("hero"))).toMatchObject({ ok: true });
    expect(validateDrawnAoi(presetAoiWkt("escarpment"))).toMatchObject({ ok: true });
  });

  test.each([
    ["an outline over 100 km2", "POLYGON((-104 31,-103.7 31,-103.7 31.3,-104 31.3,-104 31))", /over the 100 km² limit/],
    ["an outline that crosses itself", "POLYGON((0 0,0.04 0.04,0.04 0,0 0.04,0 0))", /crosses itself/],
    ["a strip 1000 km long", "POLYGON((-110 32,-99 32,-99 32.0008,-110 32.0008,-110 32))", /too long/],
    ["a strip round the globe", "POLYGON((-179.9 32,179.9 32,179.9 32.00002,-179.9 32.00002,-179.9 32))", /too long/],
    ["just over 100 km2", "POLYGON((0 0,0.0901 0,0.0901 0.0901,0 0.0901,0 0))", /over the 100 km² limit/],
    ["a sliver", "POLYGON((0 0,0.0001 0,0.0001 0.0001,0 0))", /too small/],
    ["a multipolygon", "MULTIPOLYGON(((0 0,0.04 0,0.04 0.04,0 0)),((1 1,1.04 1,1.04 1.04,1 1)))", /one POLYGON/],
    ["a polygon with a hole", "POLYGON((0 0,0.05 0,0.05 0.05,0 0.05,0 0),(0.01 0.01,0.02 0.01,0.02 0.02,0.01 0.01))", /no holes/],
    ["a point", "POINT(1 2)", /POLYGON/],
    ["text that is not WKT", "DROP TABLE x", /POLYGON/],
  ])("refuses %s", (_what, wkt, message) => {
    const r = validateDrawnAoi(wkt);
    expect(r.ok).toBe(false);
    expect(r.ok ? "" : r.error).toMatch(message);
  });

  test("refuses a WKT of more than 200 corners and one over 16 KB", () => {
    const ring = Array.from({ length: 201 }, (_v, i) => `${(Math.cos((i / 201) * 2 * Math.PI) * 0.02).toFixed(6)} ${(Math.sin((i / 201) * 2 * Math.PI) * 0.02).toFixed(6)}`);
    expect(validateDrawnAoi(`POLYGON((${[...ring, ring[0]].join(",")}))`)).toMatchObject({ ok: false, error: expect.stringMatching(/more than 200 corners/) });
    const huge = `POLYGON((0 0,${"0.00001 0.00001,".repeat(2000)}0.04 0,0.04 0.04,0 0))`;
    expect(validateDrawnAoi(huge)).toMatchObject({ ok: false, error: expect.stringMatching(/16 KB/) });
  });
});
