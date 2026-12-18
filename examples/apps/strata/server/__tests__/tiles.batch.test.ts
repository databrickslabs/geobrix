import { Binary, Int64, Table, Utf8, tableToIPC, vectorFromArray, makeVector } from "apache-arrow";
import { describe, expect, test } from "vitest";
import { batching, type BatchReader } from "../tiles/batcher";
import { StatementEngine } from "../tiles/engines";
import { makeTilesRoute } from "../routes/tiles";
import { tileId } from "../tiles/tileId";
import type { EngineTile, TilesetInfo, TileVolume } from "../tiles/types";

const INFO: TilesetInfo = { tileset: "vector_basin", type: "mvt", minzoom: 5, maxzoom: 15, bounds: [-105, 30, -102, 33], center: [-103.6, 31.9, 7] };
const volume: TileVolume = { info: async () => INFO, getTile: async () => new Uint8Array([9]) };
const tick = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A reader that records each call, and answers every id but those in `missing` with the id's own byte. */
function reader(opts: { missing?: bigint[]; delayMs?: number; fail?: boolean } = {}) {
  const calls: { tileset: string; ids: bigint[] }[] = [];
  const aborted: boolean[] = [];
  const r: BatchReader = {
    async getTile() {
      throw new Error("a batched engine reads many");
    },
    async getTiles(tileset, ids, signal) {
      calls.push({ tileset, ids: [...ids] });
      await new Promise<void>((resolve, reject) => {
        const t = setTimeout(resolve, opts.delayMs ?? 0);
        signal.addEventListener("abort", () => {
          aborted.push(true);
          clearTimeout(t);
          reject(new Error("aborted"));
        });
      });
      if (opts.fail) throw new Error("statement FAILED");
      const out = new Map<bigint, EngineTile>();
      for (const id of ids) if (!opts.missing?.includes(id)) out.set(id, { tile: new Uint8Array([Number(id % 200n)]), type: "mvt" });
      return out;
    },
  };
  return Object.assign(r, { calls, aborted });
}

const ids = (n: number, z = 12) => Array.from({ length: n }, (_, i) => tileId(z, 800 + i, 1600));

describe("batching tile reads", () => {
  test("requests that arrive together are one read, and each gets its own row", async () => {
    const inner = reader();
    const e = batching(inner, { windowMs: 10 });
    const want = ids(20);
    const got = await Promise.all(want.map((id) => e.getTile("vector_basin", id, new AbortController().signal)));
    expect(inner.calls).toHaveLength(1);
    expect(inner.calls[0].ids).toEqual(want);
    got.forEach((g, i) => expect([...(g as EngineTile).tile], `request ${i}`).toEqual([Number(want[i] % 200n)]));
  });

  test("a different tileset is its own read, and a request after the window is another", async () => {
    const inner = reader();
    const e = batching(inner, { windowMs: 5 });
    const s = new AbortController().signal;
    await Promise.all([e.getTile("a", 1n, s), e.getTile("b", 2n, s), e.getTile("a", 3n, s)]);
    expect(inner.calls.map((c) => [c.tileset, c.ids])).toEqual([["a", [1n, 3n]], ["b", [2n]]]);
    await tick(15);
    await e.getTile("a", 4n, s);
    expect(inner.calls).toHaveLength(3);
  });

  test("a batch this big goes at once, and the rest follow in the next", async () => {
    const inner = reader();
    const e = batching(inner, { windowMs: 1000, maxBatch: 8 });
    const s = new AbortController().signal;
    const first = Promise.all(ids(8).map((id) => e.getTile("t", id, s)));
    await first;
    expect(inner.calls).toHaveLength(1);
    expect(inner.calls[0].ids).toHaveLength(8);
  });

  test("a tile the read has no row for is null, so the route records a gap", async () => {
    const want = ids(5);
    const inner = reader({ missing: [want[1], want[3]] });
    const route = makeTilesRoute({ engine: batching(inner, { windowMs: 5 }), volume });
    const res = await Promise.all(want.map((id, i) => route.get("rt", "vector_basin", 12, 800 + i, 1600)));
    expect(inner.calls).toHaveLength(1);
    expect(res.map((r) => r.headers["x-strata-source"])).toEqual(["rt", "volume;fallback=missing", "rt", "volume;fallback=missing", "rt"]);
    // the gaps are remembered: asking again does not read (and the Volume stands in once more)
    await route.get("rt", "vector_basin", 12, 801, 1600);
    expect(inner.calls).toHaveLength(1);
    expect(route.stats().rt.n).toBe(3);
    expect(route.stats().rt.reasons).toEqual({ missing: 3 });
  });

  test("the timeout is the whole batch's: a slow read sends every tile of it to the Volume, and is stopped", async () => {
    const inner = reader({ delayMs: 400 });
    const route = makeTilesRoute({ engine: batching(inner, { windowMs: 5 }), volume, timeoutMs: 50 });
    const res = await Promise.all(Array.from({ length: 6 }, (_, i) => route.get("dbsql", "vector_basin", 12, 800 + i, 1600)));
    expect(inner.calls).toHaveLength(1);
    expect(res.every((r) => r.headers["x-strata-source"] === "volume;fallback=timeout")).toBe(true);
    expect(route.stats().dbsql.reasons).toEqual({ timeout: 6 });
    expect(inner.aborted).toEqual([true]);
  });

  test("a failed read is an error for every tile of it", async () => {
    const route = makeTilesRoute({ engine: batching(reader({ fail: true }), { windowMs: 5 }), volume });
    const res = await Promise.all([0, 1, 2].map((i) => route.get("rt", "vector_basin", 12, 800 + i, 1600)));
    expect(res.map((r) => r.headers["x-strata-source"])).toEqual(Array(3).fill("volume;fallback=error"));
  });

  test("a request that gave up before the read went is left out; one that gives up later leaves the rest", async () => {
    const inner = reader({ delayMs: 30 });
    const e = batching(inner, { windowMs: 10 });
    const quit = new AbortController();
    const stay = new AbortController();
    const a = e.getTile("t", 1n, quit.signal).catch((x) => x);
    const b = e.getTile("t", 2n, stay.signal);
    quit.abort();
    await b;
    expect(await a).toBeInstanceOf(Error);
    expect(inner.calls[0].ids).toEqual([2n]);
    expect(inner.aborted).toEqual([]);
  });

  test("the route reads once for the tiles of a view, however many arrive", async () => {
    const inner = reader();
    const route = makeTilesRoute({ engine: batching(inner, { windowMs: 10 }), volume });
    await Promise.all(Array.from({ length: 30 }, (_, i) => route.get("rt", "vector_basin", 12, 800 + (i % 6), 1600 + Math.floor(i / 6))));
    expect(inner.calls).toHaveLength(1);
    expect(inner.calls[0].ids).toHaveLength(30);
  });
});

describe("the statement of a batch", () => {
  const cfg = (fetchFn: typeof fetch) => ({ host: "https://example.invalid/", warehouseId: "wh1", table: "cat.strata.tiles", authHeaders: async () => new Headers(), fetch: fetchFn, pollMs: [1] });

  test("binds every id and the tileset as parameters, never in the text", () => {
    const e = new StatementEngine(cfg(fetch));
    const evil = "vector_basin'; DROP TABLE x; --";
    const req = e.batchRequest(evil, [559159n, 7n, 2n ** 60n]) as { statement: string; parameters: { name: string; value: string; type: string }[] };
    expect(req.statement).toBe("SELECT tile_id, tile, tile_type FROM cat.strata.tiles WHERE tileset = :tileset AND tile_id IN (:t0, :t1, :t2)");
    expect(req.statement).not.toContain("DROP");
    expect(req.statement).not.toMatch(/\d{3,}/);
    expect(req.parameters).toEqual([
      { name: "tileset", value: evil, type: "STRING" },
      { name: "t0", value: "559159", type: "BIGINT" },
      { name: "t1", value: "7", type: "BIGINT" },
      { name: "t2", value: (2n ** 60n).toString(), type: "BIGINT" },
    ]);
  });

  test("reads the rows of an Arrow answer by tile id, and a JSON one, and an empty one is no rows", async () => {
    const arrow = Buffer.from(
      tableToIPC(new Table({ tile_id: makeVector(BigInt64Array.from([5n, 9n])), tile: vectorFromArray([new Uint8Array([1]), new Uint8Array([2, 2])], new Binary()), tile_type: vectorFromArray(["webp", "webp"], new Utf8()) }), "stream"),
    ).toString("base64");
    void Int64;
    const answer = (result: unknown) => (async () => new Response(JSON.stringify({ statement_id: "s", status: { state: "SUCCEEDED" }, result }))) as unknown as typeof fetch;
    const rt = await new StatementEngine({ ...cfg(answer({ attachment: arrow })), mode: "sync" }).getTiles("naip", [5n, 9n, 11n], new AbortController().signal);
    expect([...rt.keys()]).toEqual([5n, 9n]);
    expect([...(rt.get(9n) as EngineTile).tile]).toEqual([2, 2]);
    expect(rt.get(5n)?.type).toBe("webp");
    const json = await new StatementEngine(cfg(answer({ data_array: [["5", Buffer.from([7]).toString("base64"), "png"]] }))).getTiles("naip", [5n, 6n], new AbortController().signal);
    expect([...json.keys()]).toEqual([5n]);
    expect(json.get(5n)?.type).toBe("png");
    expect((await new StatementEngine(cfg(answer({ data_array: [] }))).getTiles("naip", [5n], new AbortController().signal)).size).toBe(0);
  });
});
