import { describe, expect, test, vi } from "vitest";
import { presetAoiWkt } from "../aoi";
import { dbsqlScreen, FROMFILE_UNAVAILABLE, isFromfileMissing, makeEngines, percentile, type ScreenEngine } from "../routes/engines";
import type { SqlParam, SqlRunner } from "../sql/runner";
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

  test("the clicks fall in the lease the request names, and in the hero area without a name", async () => {
    const inBox = (lease: string, c: { lon: number; lat: number }) => {
      const xs = [...lease.matchAll(/(-?\d+(?:\.\d+)?) (-?\d+(?:\.\d+)?)/g)].map((m) => Number(m[1]));
      const ys = [...lease.matchAll(/(-?\d+(?:\.\d+)?) (-?\d+(?:\.\d+)?)/g)].map((m) => Number(m[2]));
      return c.lon >= Math.min(...xs) && c.lon <= Math.max(...xs) && c.lat >= Math.min(...ys) && c.lat <= Math.max(...ys);
    };
    const hero = presetAoiWkt("hero");
    const escarpment = presetAoiWkt("escarpment");
    for (const [name, lease, other] of [["escarpment", escarpment, hero], ["hero", hero, escarpment], [undefined, hero, escarpment]] as const) {
      const rt = fakeRt([1]);
      await makeEngines({ rt, sleep: instant, rng: seeded(11) }).burst({ users: 30, seconds: 1, aoi_name: name });
      expect(rt.calls, String(name)).toHaveLength(30);
      expect(rt.calls.every((c) => inBox(lease, c)), String(name)).toBe(true);
      expect(rt.calls.some((c) => inBox(other, c)), String(name)).toBe(false);
    }
  });

  test("a name in the request wins over the engine's default area, and an unknown name is a 400 that runs nothing and holds no guard", async () => {
    const rt = fakeRt([1]);
    const e = makeEngines({ rt, aoi: AOI, sleep: instant, rng: seeded(3) });
    await e.burst({ users: 5, seconds: 1, aoi_name: "escarpment" });
    expect(rt.calls.every((c) => c.lat >= 31.88 && c.lat <= 31.92)).toBe(true); // Lease B is 10 km south of the hero (31.98 to 32.02)
    for (const bad of ["mesa", "constructor", 7 as never]) await expect(e.burst({ users: 2, seconds: 1, aoi_name: bad })).rejects.toMatchObject({ status: 400, message: expect.stringMatching(/hero or escarpment/) });
    expect(rt.calls).toHaveLength(5);
    await expect(e.burst({ users: 2, seconds: 1 })).resolves.toBeTruthy();
  });

  test("an area the presenter drew takes the clicks: they all fall in it, and a bad one is a 400 that runs nothing", async () => {
    const drawn = "POLYGON((-103.0 31.0,-102.98 31.0,-102.98 31.02,-103.0 31.02,-103.0 31.0))";
    const rt = fakeRt([1]);
    const e = makeEngines({ rt, sleep: instant, rng: seeded(5) });
    await e.burst({ users: 30, seconds: 1, aoi_wkt: drawn });
    expect(rt.calls).toHaveLength(30);
    expect(rt.calls.every((c) => c.lon >= -103.0 && c.lon <= -102.98 && c.lat >= 31.0 && c.lat <= 31.02)).toBe(true);
    const bad = [
      ["POLYGON((-104 31,-103.7 31,-103.7 31.3,-104 31.3,-104 31))", /100 km²/],
      ["POLYGON((0 0,0.04 0.04,0.04 0,0 0.04,0 0))", /crosses itself/],
      ["POINT(1 2)", /POLYGON/],
      [7, /empty|POLYGON/],
    ] as const;
    for (const [wkt, message] of bad) await expect(e.burst({ users: 2, seconds: 1, aoi_wkt: wkt as never })).rejects.toMatchObject({ status: 400, message: expect.stringMatching(message) });
    await expect(e.burst({ users: 2, seconds: 1, aoi_wkt: drawn, aoi_name: "hero" })).rejects.toMatchObject({ status: 400, message: expect.stringMatching(/not both/) });
    expect(rt.calls).toHaveLength(30);
    await expect(e.burst({ users: 2, seconds: 1 })).resolves.toBeTruthy();
  });

  test("users is a whole number from 1 to the cap, and seconds from 1 to its cap: anything else is a 400 and nothing runs", async () => {
    const rt = fakeRt([1]);
    const e = makeEngines({ rt, sleep: instant });
    for (const bad of [{ users: 0 }, { users: 0.5 }, { users: 101 }, { users: -3 }, { users: "50" }, { users: null }, { users: Number.NaN }, { seconds: 0 }, { seconds: 31 }, { seconds: 2.5 }, { seconds: "10" }]) {
      await expect(e.burst(bad as never), JSON.stringify(bad)).rejects.toMatchObject({ status: 400 });
    }
    expect(rt.calls).toHaveLength(0);
    // The edges are fine.
    await expect(e.burst({ users: 1, seconds: 1 })).resolves.toMatchObject({ users: 1, seconds: 1 });
    await expect(e.burst({ users: 100, seconds: 30 })).resolves.toMatchObject({ users: 100, seconds: 30 });
  });

  test("a bad request does not hold the one-at-a-time guard", async () => {
    const e = makeEngines({ rt: fakeRt([1]), sleep: instant });
    await expect(e.burst({ users: 0 })).rejects.toMatchObject({ status: 400 });
    await expect(e.burst({ users: 2, seconds: 1 })).resolves.toBeTruthy();
  });

  test("the caps can be set, and the message names them", async () => {
    const e = makeEngines({ rt: fakeRt([1]), sleep: instant, caps: { users: 4, seconds: 2 } });
    await expect(e.burst({ users: 50, seconds: 1 })).rejects.toThrow(/users must be a whole number from 1 to 4/);
    await expect(e.burst({ users: 4, seconds: 3 })).rejects.toThrow(/seconds must be a whole number from 1 to 2/);
    await expect(e.burst({ users: 4, seconds: 2 })).resolves.toMatchObject({ users: 4, seconds: 2 });
  });

  test("a missing request gets the defaults of 50 users for 10 seconds", async () => {
    const res = await makeEngines({ rt: fakeRt([1]), sleep: instant }).burst({} as never);
    expect(res).toMatchObject({ users: 50, seconds: 10 });
  });

  test("a client that goes away stops the burst: no lookup is issued after the signal", async () => {
    const ac = new AbortController();
    const inner = fakeRt([1]);
    // The browser closes while the 7th lookup is out.
    const rt = {
      calls: inner.calls,
      async lookup(p: { lon: number; lat: number; radiusM: number }) {
        const r = await inner.lookup(p);
        if (inner.calls.length >= 7) ac.abort();
        return r;
      },
    };
    const res = await makeEngines({ rt, sleep: instant }).burst({ users: 5, seconds: 10 }, ac.signal);
    expect(rt.calls.length).toBeGreaterThanOrEqual(7);
    expect(rt.calls.length).toBeLessThan(15);
    expect(res.requests).toBe(rt.calls.length);
  });

  test("an already closed connection runs nothing", async () => {
    const ac = new AbortController();
    ac.abort();
    const rt = fakeRt([1]);
    await makeEngines({ rt }).burst({ users: 3, seconds: 2 }, ac.signal);
    expect(rt.calls).toHaveLength(0);
  });

  test("when every lookup fails there are no percentiles, not zeros", async () => {
    const res = await makeEngines({ rt: fakeRt([1], [0, 1, 2, 3]), sleep: instant }).burst({ users: 4, seconds: 1 });
    expect(res).toMatchObject({ p50: null, p95: null, errors: 4, requests: 4 });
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

  test("a drawn area (no name) must be lease-sized and not cross itself; a bad one never reaches the warehouse", async () => {
    let called = false;
    const e = makeEngines({ dbsql: { screen: async () => ((called = true), []) } });
    await expect(e.screen("POLYGON((-104 31,-103.7 31,-103.7 31.3,-104 31.3,-104 31))")).rejects.toMatchObject({ status: 400, message: expect.stringMatching(/over the 100 km² limit/) });
    await expect(e.screen("POLYGON((0 0,0.04 0.04,0.04 0,0 0.04,0 0))")).rejects.toMatchObject({ status: 400, message: expect.stringMatching(/crosses itself/) });
    expect(called).toBe(false);
  });

  test("without a warehouse the report says so", async () => {
    await expect(makeEngines({}).screen(AOI)).rejects.toThrow(/warehouse/);
  });
});

describe("a screening function that the warehouse does not have or refuses", () => {
  const MISSING = new Error("statement FAILED: BAD_REQUEST ([UNRESOLVED_ROUTINE] Cannot resolve routine `screen_aoi` on search path [`system`.`builtin`, `c`.`s`].)");
  const throwing = (e: Error): SqlRunner => ({ run: async () => Promise.reject(e) });

  test("a missing routine is a 501 with one plain sentence, for a drawn area and for a preset", async () => {
    const e = makeEngines({ dbsql: dbsqlScreen(throwing(MISSING), "c.s") });
    await expect(e.screen(AOI)).rejects.toMatchObject({ status: 501, message: FROMFILE_UNAVAILABLE });
    await expect(e.screen(presetAoiWkt("hero"), "hero")).rejects.toMatchObject({ status: 501, message: FROMFILE_UNAVAILABLE });
    expect(FROMFILE_UNAVAILABLE).toMatch(/2026\.48.*gbx_rst_fromfile.*Known limitations/);
  });

  test("the routine under screen_aoi (aoi_raster_stats, gbx_rst_fromfile) is the same limitation", async () => {
    for (const msg of ["[UNRESOLVED_ROUTINE] Cannot resolve routine `aoi_raster_stats`", "[ROUTINE_NOT_FOUND] The routine c.s.gbx_rst_fromfile cannot be found."]) {
      await expect(makeEngines({ dbsql: dbsqlScreen(throwing(new Error(`statement FAILED: BAD_REQUEST (${msg})`)), "c.s") }).screen(AOI)).rejects.toMatchObject({ status: 501 });
    }
  });

  test("a warehouse on Databricks SQL 2026.49 refuses the call: the same 501 sentence", async () => {
    const REFUSED = new Error(
      "statement FAILED: BAD_REQUEST ([FILE_ACCESS_IN_CATALOG_OBJECT.READ] File access in the view or function `c`.`s`.`gbx_rst_fromfile` is limited to reading BLOBs. SQLSTATE: 0A000)",
    );
    const e = makeEngines({ dbsql: dbsqlScreen(throwing(REFUSED), "c.s") });
    await expect(e.screen(AOI)).rejects.toMatchObject({ status: 501, message: FROMFILE_UNAVAILABLE });
    // the refusal names a helper of gbx_rst_fromfile, or a function of the screening
    for (const name of ["`c`.`s`.`gbx__fromfile_window`", "`c`.`s`.`aoi_raster_stats`"]) {
      expect(isFromfileMissing(new Error(`[FILE_ACCESS_IN_CATALOG_OBJECT.READ] File access in the view or function ${name} is limited to reading BLOBs.`))).toBe(true);
    }
    // a file-access refusal of a function that is not part of the raster screening is not this limitation
    expect(isFromfileMissing(new Error("[FILE_ACCESS_IN_CATALOG_OBJECT.READ] File access in the view or function `c`.`s`.`other_fn` is limited to reading BLOBs."))).toBe(false);
  });

  test("any other failure stays loud: it is not turned into the sentence", async () => {
    for (const msg of [
      "statement FAILED: BAD_REQUEST ([TABLE_OR_VIEW_NOT_FOUND] The table or view `c`.`s`.`wells` cannot be found.)",
      "statement FAILED: PERMISSION_DENIED (User does not have EXECUTE on function screen_aoi)",
      "statement FAILED: BAD_REQUEST ([UNRESOLVED_ROUTINE] Cannot resolve routine `st_area` on search path)",
      "statement API 503",
    ]) {
      const err = new Error(msg);
      await expect(makeEngines({ dbsql: dbsqlScreen(throwing(err), "c.s") }).screen(AOI)).rejects.toBe(err);
      expect(isFromfileMissing(err)).toBe(false);
    }
  });
});

describe("one live read per drawn area", () => {
  const A = "POLYGON((-103.7 31.9,-103.66 31.9,-103.66 31.94,-103.7 31.94,-103.7 31.9))";
  const B = "POLYGON((-103.6 31.9,-103.56 31.9,-103.56 31.94,-103.6 31.94,-103.6 31.9))";

  /** An engine whose reads wait for the test to finish them, one by one. */
  function slow() {
    const reads: { wkt: string; finish: () => void; fail: (e: Error) => void }[] = [];
    const dbsql: ScreenEngine = {
      screen: (wkt) =>
        new Promise((resolve, reject) => {
          reads.push({ wkt, finish: () => resolve([{ metric: "wells_total", value: reads.length, unit: "count", detail: "" }]), fail: reject });
        }),
    };
    return { reads, dbsql };
  }

  test("the same area asked again while it is read joins that read, and a later request reads again", async () => {
    const { reads, dbsql } = slow();
    const e = makeEngines({ dbsql });
    const first = e.screen(A);
    // Spacing in the text does not make it another area.
    const second = e.screen(A.replace(/,/g, ",  "));
    expect(reads).toHaveLength(1);
    reads[0].finish();
    const [a, b] = await Promise.all([first, second]);
    expect(b).toBe(a);
    const third = e.screen(A);
    expect(reads).toHaveLength(2);
    reads[1].finish();
    await third;
  });

  test("different areas read at the same time, up to the limit, and one more is a 429 with a plain message", async () => {
    const { reads, dbsql } = slow();
    const e = makeEngines({ dbsql, maxLiveScreens: 2 });
    const a = e.screen(A);
    const b = e.screen(B);
    expect(reads.map((r) => r.wkt)).toEqual([A, B]);
    const c = "POLYGON((-103.5 31.9,-103.46 31.9,-103.46 31.94,-103.5 31.94,-103.5 31.9))";
    await expect(e.screen(c)).rejects.toMatchObject({ status: 429, message: "2 drawn areas are being read already: wait for one to finish" });
    expect(reads).toHaveLength(2);
    // The area that is read still joins; a finished read makes room.
    const again = e.screen(A);
    expect(reads).toHaveLength(2);
    reads[0].finish();
    await Promise.all([a, again]);
    const third = e.screen(c);
    expect(reads).toHaveLength(3);
    reads[1].finish();
    reads[2].finish();
    await Promise.all([b, third]);
  });

  test("a read that fails frees its area for the next try, and both callers saw the failure", async () => {
    const { reads, dbsql } = slow();
    const e = makeEngines({ dbsql });
    const first = e.screen(A);
    const second = e.screen(A);
    reads[0].fail(new Error("warehouse stopped"));
    await expect(first).rejects.toThrow(/warehouse stopped/);
    await expect(second).rejects.toThrow(/warehouse stopped/);
    const retry = e.screen(A);
    expect(reads).toHaveLength(2);
    reads[1].finish();
    await expect(retry).resolves.toMatchObject({ rows: expect.any(Array) });
  });

  /** An engine that waits until its signal fires, and says it was cancelled. */
  function cancellable() {
    const reads: { wkt: string; cancelled: boolean }[] = [];
    const dbsql: ScreenEngine = {
      screen: (wkt, signal) =>
        new Promise((_resolve, reject) => {
          const read = { wkt, cancelled: false };
          reads.push(read);
          signal?.addEventListener("abort", () => {
            read.cancelled = true;
            reject(new Error("aborted"));
          });
        }),
    };
    return { reads, dbsql };
  }

  test("a read that runs past the timeout is cancelled, says so in a 504, and frees its place", async () => {
    const { reads, dbsql } = cancellable();
    const e = makeEngines({ dbsql, maxLiveScreens: 1, screenTimeoutMs: 30 });
    await expect(e.screen(A)).rejects.toMatchObject({ status: 504, message: expect.stringMatching(/was cancelled/) });
    expect(reads[0].cancelled).toBe(true);
    // The place is free: another area can be read, and so can the same one.
    const next = e.screen(B);
    expect(reads).toHaveLength(2);
    await expect(next).rejects.toMatchObject({ status: 504 });
    await expect(e.screen(A)).rejects.toMatchObject({ status: 504 });
    expect(reads).toHaveLength(3);
  });

  test("the timeout is 120 s by default, and the message names the seconds", async () => {
    vi.useFakeTimers();
    try {
      const { reads, dbsql } = cancellable();
      const e = makeEngines({ dbsql });
      const out = e.screen(A);
      const seen = out.catch((err) => err);
      await vi.advanceTimersByTimeAsync(119_999);
      expect(reads[0].cancelled).toBe(false);
      await vi.advanceTimersByTimeAsync(1);
      expect(reads[0].cancelled).toBe(true);
      expect(await seen).toMatchObject({ status: 504, message: "the report did not finish in 120 s and was cancelled" });
    } finally {
      vi.useRealTimers();
    }
  });

  test("the last caller to go away cancels the read at once and frees its place; one caller of two does not", async () => {
    const { reads, dbsql } = cancellable();
    const e = makeEngines({ dbsql, maxLiveScreens: 1 });
    const one = new AbortController();
    const two = new AbortController();
    const first = e.screen(A, undefined, one.signal);
    const second = e.screen(A, undefined, two.signal);
    first.catch(() => undefined);
    second.catch(() => undefined);
    expect(reads).toHaveLength(1);
    one.abort();
    expect(reads[0].cancelled).toBe(false);
    two.abort();
    expect(reads[0].cancelled).toBe(true);
    await expect(second).rejects.toThrow(/aborted/);
    // Freed at once: another area starts without a 429, though the limit is 1.
    const other = e.screen(B);
    other.catch(() => undefined);
    expect(reads).toHaveLength(2);
    // A request for the area that was cancelled starts a new read, not a join of the dead one.
    const ac = new AbortController();
    const fresh = e.screen(A, undefined, ac.signal).catch((err) => err);
    expect((await fresh).status).toBe(429);
    ac.abort();
  });

  test("a preset answers at once, without the limit, and a bad area never takes a place", async () => {
    const { reads, dbsql } = slow();
    const e = makeEngines({ dbsql, maxLiveScreens: 1 });
    const live = e.screen(A);
    const preset = e.screen(presetAoiWkt("hero"), "hero");
    expect(reads).toHaveLength(2);
    await expect(e.screen("POLYGON((0 0,0.04 0.04,0.04 0,0 0.04,0 0))")).rejects.toMatchObject({ status: 400 });
    reads.forEach((r) => r.finish());
    await Promise.all([live, preset]);
  });
});

describe("the screening report of a preset AOI", () => {
  const HERO = presetAoiWkt("hero");
  const ESCARPMENT = presetAoiWkt("escarpment");

  function seen() {
    const calls: { wkt: string; name: string | undefined }[] = [];
    const dbsql: ScreenEngine = {
      async screen(wkt, _signal, name) {
        calls.push({ wkt, name });
        return [];
      },
    };
    return { calls, engines: makeEngines({ dbsql }) };
  }

  test("a preset name reaches the engine with its own polygon", async () => {
    const { calls, engines } = seen();
    await engines.screen(ESCARPMENT, "escarpment");
    await engines.screen(HERO, "hero");
    expect(calls).toEqual([{ wkt: ESCARPMENT, name: "escarpment" }, { wkt: HERO, name: "hero" }]);
  });

  test("a drawn AOI has no name, and the engine is called with the WKT alone", async () => {
    const { calls, engines } = seen();
    await engines.screen(AOI);
    expect(calls).toEqual([{ wkt: AOI, name: undefined }]);
  });

  test.each([["an unknown name", "mesa"], ["a name from the object prototype", "constructor"], ["a name that is not text", 7 as never]])("%s is refused before the warehouse", async (_t, name) => {
    const { calls, engines } = seen();
    await expect(engines.screen(HERO, name)).rejects.toThrow(/hero or escarpment/);
    expect(calls).toEqual([]);
  });

  test("a preset name with the other lease's polygon is refused: the name cannot pass one area's numbers off for another's", async () => {
    const { calls, engines } = seen();
    await expect(engines.screen(HERO, "escarpment")).rejects.toThrow(/not the escarpment area/);
    await expect(engines.screen(AOI, "hero")).rejects.toThrow(/not the hero area/);
    expect(calls).toEqual([]);
  });

  test("the warehouse call passes the name to screen_aoi for a preset, and the WKT alone for a drawn AOI", async () => {
    const asked: { sql: string; params: SqlParam[] }[] = [];
    const runner: SqlRunner = {
      async run(sql, params) {
        asked.push({ sql, params });
        return { rows: [], columns: [] };
      },
    };
    const screen = dbsqlScreen(runner, "c.s");
    await screen.screen(ESCARPMENT, undefined, "escarpment");
    await screen.screen(AOI);
    expect(asked[0].sql).toBe("SELECT metric, value, unit, detail FROM c.s.screen_aoi(:aoi_wkt, :aoi_name)");
    expect(asked[0].params).toEqual([{ name: "aoi_wkt", value: ESCARPMENT, type: "STRING" }, { name: "aoi_name", value: "escarpment", type: "STRING" }]);
    expect(asked[1].sql).toBe("SELECT metric, value, unit, detail FROM c.s.screen_aoi(:aoi_wkt)");
    expect(asked[1].params).toEqual([{ name: "aoi_wkt", value: AOI, type: "STRING" }]);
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
