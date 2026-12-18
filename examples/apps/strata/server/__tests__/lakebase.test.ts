import { describe, expect, test } from "vitest";
import { presetAoiWkt } from "../aoi";
import { makeLakebase, type PgLike } from "../routes/lakebase";

const SQUARE = "POLYGON((-103.7 31.95,-103.6 31.95,-103.6 32.0,-103.7 32.0,-103.7 31.95))";

interface Call {
  text: string;
  values: unknown[];
}

/** A pg that records what it is asked and answers from a script (the first matching rule). */
function fakePg(rules: { match: RegExp; rows?: Record<string, unknown>[]; error?: object }[] = []): PgLike & { calls: Call[] } {
  const calls: Call[] = [];
  return {
    calls,
    async query(text, values = []) {
      calls.push({ text, values });
      const rule = rules.find((r) => r.match.test(text));
      if (rule?.error) throw Object.assign(new Error((rule.error as { message?: string }).message ?? "pg error"), rule.error);
      return { rows: rule?.rows ?? [] };
    },
  };
}

describe("saving an AOI", () => {
  test("the WKT, the name and the note are bind parameters, and the geometry is built in the database", async () => {
    const pg = fakePg([{ match: /INSERT INTO public\.saved_aoi/, rows: [{ id: 7 }] }]);
    const out = await makeLakebase({ pg }).saveAoi({ name: "Hero AOI", note: "pad 3", wkt: SQUARE });
    expect(out).toEqual({ id: 7 });
    expect(pg.calls).toHaveLength(1);
    expect(pg.calls[0].text).toMatch(/ST_GeomFromText\(\$3, 4326\)/);
    expect(pg.calls[0].values).toEqual(["Hero AOI", "pad 3", SQUARE]);
    expect(pg.calls[0].text).not.toContain("103.7");
    expect(pg.calls[0].text).not.toContain("Hero");
  });

  test("a name that looks like SQL stays a value", async () => {
    const pg = fakePg([{ match: /INSERT/, rows: [{ id: 1 }] }]);
    await makeLakebase({ pg }).saveAoi({ name: "x'); DROP TABLE saved_aoi; --", note: "", wkt: SQUARE });
    expect(pg.calls[0].text).not.toMatch(/DROP/);
    expect(pg.calls[0].values[0]).toMatch(/DROP TABLE/);
  });

  test("a drawn area is checked like one: a crossing, an over-size or a very long outline is refused before the insert; the presets are kept", async () => {
    const pg = fakePg([{ match: /INSERT/, rows: [{ id: 5 }] }]);
    const lake = makeLakebase({ pg });
    const bad = [
      ["a crossing outline", "POLYGON((0 0,0.04 0.04,0.04 0,0 0.04,0 0))", /crosses itself/],
      ["over 100 km2", "POLYGON((-104 31,-103.7 31,-103.7 31.3,-104 31.3,-104 31))", /100 km²/],
      ["a long thin strip", "POLYGON((-110 32,-99 32,-99 32.0008,-110 32.0008,-110 32))", /too long/],
    ] as const;
    for (const [what, wkt, message] of bad) await expect(lake.saveAoi({ name: "a", note: "", wkt }), what).rejects.toMatchObject({ status: 400, message: expect.stringMatching(message) });
    expect(pg.calls).toHaveLength(0);
    await expect(lake.saveAoi({ name: "hero", note: "", wkt: presetAoiWkt("hero") })).resolves.toMatchObject({ id: expect.any(Number) });
    await expect(lake.saveAoi({ name: "esc", note: "", wkt: presetAoiWkt("escarpment") })).resolves.toMatchObject({ id: expect.any(Number) });
  });

  test.each([
    ["no name", { name: "", note: "", wkt: SQUARE }, /name/],
    ["a long name", { name: "n".repeat(121), note: "", wkt: SQUARE }, /name/],
    ["a long note", { name: "a", note: "n".repeat(2001), wkt: SQUARE }, /note/],
    ["a point", { name: "a", note: "", wkt: "POINT(1 2)" }, /POLYGON/],
    ["no AOI", { name: "a", note: "", wkt: "" }, /AOI/],
  ])("refuses %s with a 400 and never reaches the database", async (_n, body, msg) => {
    const pg = fakePg();
    await expect(makeLakebase({ pg }).saveAoi(body as never)).rejects.toMatchObject({ status: 400, message: expect.stringMatching(msg) });
    expect(pg.calls).toHaveLength(0);
  });

  test("a note may be left out", async () => {
    const pg = fakePg([{ match: /INSERT/, rows: [{ id: 2 }] }]);
    await makeLakebase({ pg }).saveAoi({ name: "a", wkt: SQUARE } as never);
    expect(pg.calls[0].values[1]).toBe("");
  });

  test("a MULTIPOLYGON is saved the same way: the column takes any geometry", async () => {
    const pg = fakePg([{ match: /INSERT/, rows: [{ id: 9 }] }]);
    const multi = "MULTIPOLYGON(((-103.7 31.9,-103.68 31.9,-103.68 31.92,-103.7 31.9)),((-103.66 31.9,-103.64 31.9,-103.64 31.92,-103.66 31.9)))";
    expect(await makeLakebase({ pg }).saveAoi({ name: "two pads", note: "", wkt: multi })).toEqual({ id: 9 });
    expect(pg.calls[0].text).toMatch(/ST_GeomFromText\(\$3, 4326\)/);
    expect(pg.calls[0].values[2]).toBe(multi);
  });

  test("a MULTIPOLYGON gets the same bounds over all its parts, and nothing oversized reaches the database", async () => {
    const pg = fakePg([{ match: /INSERT/, rows: [{ id: 1 }] }]);
    const lake = makeLakebase({ pg });
    const part = (x: number, y: number, d = 0.02) => `((${x} ${y},${x + d} ${y},${x + d} ${y + d},${x} ${y}))`;
    const parts = (n: number, d = 0.002) => Array.from({ length: n }, (_v, i) => part(-103.7 + (i % 10) * 0.01, 31.9 + Math.floor(i / 10) * 0.01, d)).join(",");
    const bad: [string, string, RegExp][] = [
      ["a part over 100 km2", `MULTIPOLYGON(${part(0, 0, 0.3)})`, /over the 100 km² limit/],
      ["parts that add up past 100 km2", `MULTIPOLYGON(${part(0, 0, 0.1)},${part(0.12, 0, 0.1)})`, /over the 100 km² limit/],
      ["small parts spread over a box over 0.25 degrees", `MULTIPOLYGON(${part(0, 0, 0.01)},${part(0.3, 0, 0.01)})`, /too long/],
      ["parts in a strip round the globe", `MULTIPOLYGON(${part(-179, 32, 0.001)},${part(178, 32, 0.001)})`, /too long/],
      ["more than 20 parts", `MULTIPOLYGON(${parts(21)})`, /more than 20 parts/],
      ["a part with a hole", "MULTIPOLYGON(((0 0,0.05 0,0.05 0.05,0 0.05,0 0),(0.01 0.01,0.02 0.01,0.02 0.02,0.01 0.01)))", /no holes/],
      ["a part that crosses itself", "MULTIPOLYGON(((0 0,0.04 0.04,0.04 0,0 0.04,0 0)))", /crosses itself/],
    ];
    for (const [what, wkt, message] of bad) await expect(lake.saveAoi({ name: "a", note: "", wkt }), what).rejects.toMatchObject({ status: 400, message: expect.stringMatching(message) });
    expect(pg.calls).toHaveLength(0);
    // 20 small parts are fine.
    await expect(lake.saveAoi({ name: "a", note: "", wkt: `MULTIPOLYGON(${parts(20)})` })).resolves.toEqual({ id: 1 });
  });

  test("a missing table is a 503 that names it", async () => {
    const pg = fakePg([{ match: /INSERT/, error: { code: "42P01", message: 'relation "saved_aoi" does not exist' } }]);
    await expect(makeLakebase({ pg }).saveAoi({ name: "a", note: "", wkt: SQUARE })).rejects.toMatchObject({ status: 503, message: expect.stringMatching(/saved_aoi/) });
  });

  test("without a Lakebase connection the answer is a 503", async () => {
    await expect(makeLakebase({ pg: null }).saveAoi({ name: "a", note: "", wkt: SQUARE })).rejects.toMatchObject({ status: 503, message: expect.stringMatching(/Lakebase/) });
    await expect(makeLakebase({ pg: null }).listAois()).rejects.toMatchObject({ status: 503 });
  });
});

describe("listing and the PostGIS query", () => {
  test("the saved AOIs, newest first, without their geometry", async () => {
    const rows = [{ id: 2, name: "b", note: "", created_at: "2026-12-12T10:00:00Z" }];
    const pg = fakePg([{ match: /FROM public\.saved_aoi/, rows }]);
    expect(await makeLakebase({ pg }).listAois()).toEqual(rows);
    expect(pg.calls[0].text).toMatch(/ORDER BY created_at DESC/);
    expect(pg.calls[0].text).not.toMatch(/\bgeom\b/);
  });

  test("the count of wells in the saved AOI is one ST_Intersects over the geometry rebuilt from WKB", async () => {
    const pg = fakePg([{ match: /SELECT 1 FROM public\.saved_aoi/, rows: [{ "?column?": 1 }] }, { match: /ST_Intersects/, rows: [{ count: 318 }] }]);
    const out = await makeLakebase({ pg }).postgis({ aoi_id: 7 });
    expect(out.count).toBe(318);
    expect(out.ms).toBeGreaterThanOrEqual(0);
    const q = pg.calls.find((c) => /ST_Intersects/.test(c.text))!;
    expect(q.text).toMatch(/FROM public\.wells_sync w, public\.saved_aoi a/);
    expect(q.text).toMatch(/ST_SetSRID\(ST_GeomFromWKB\(w\.wkb\), 4326\)/);
    expect(q.values).toEqual([7]);
  });

  test("the table and the WKB column can be named, and must be plain names", async () => {
    const pg = fakePg([{ match: /SELECT 1/, rows: [{}] }, { match: /ST_Intersects/, rows: [{ count: 1 }] }]);
    await makeLakebase({ pg, wellsTable: "public.wells_geo", wkbColumn: "geom_wkb" }).postgis({ aoi_id: 1 });
    expect(pg.calls.find((c) => /ST_Intersects/.test(c.text))!.text).toMatch(/FROM public\.wells_geo w[\s\S]*w\.geom_wkb/);
    expect(() => makeLakebase({ pg, wellsTable: "wells; drop table x" })).toThrow(/plain/);
    expect(() => makeLakebase({ pg, wkbColumn: "a b" })).toThrow(/plain/);
  });

  test.each([["a string", "7; DROP"], ["zero", 0], ["a fraction", 1.5], ["nothing", undefined]])("an AOI id that is %s is a 400", async (_n, id) => {
    const pg = fakePg();
    await expect(makeLakebase({ pg }).postgis({ aoi_id: id as never })).rejects.toMatchObject({ status: 400 });
    expect(pg.calls).toHaveLength(0);
  });

  test("an AOI that was never saved is a 404", async () => {
    const pg = fakePg([{ match: /SELECT 1 FROM public\.saved_aoi/, rows: [] }]);
    await expect(makeLakebase({ pg }).postgis({ aoi_id: 99 })).rejects.toMatchObject({ status: 404 });
  });
});

test("with a schema, every table is that schema's: the saved areas and the synced wells", async () => {
  const pg = fakePg([{ match: /INSERT INTO strata_lb\.saved_aoi/, rows: [{ id: 3 }] }, { match: /SELECT 1 FROM strata_lb\.saved_aoi/, rows: [{}] }, { match: /ST_Intersects/, rows: [{ count: 2 }] }]);
  const lb = makeLakebase({ pg, schema: "strata_lb" });
  await lb.saveAoi({ name: "a", note: "", wkt: SQUARE });
  await lb.postgis({ aoi_id: 3 });
  expect(pg.calls.find((c) => /ST_Intersects/.test(c.text))!.text).toMatch(/FROM strata_lb\.wells_sync w, strata_lb\.saved_aoi a/);
  expect(pg.calls.every((c) => !/\bpublic\./.test(c.text))).toBe(true);
  expect(() => makeLakebase({ pg, schema: "a b" })).toThrow(/plain/);
});
