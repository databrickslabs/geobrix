import { describe, expect, test } from "vitest";
import { batching, type BatchReader } from "../tiles/batcher";
import { makeTilesRoute } from "../routes/tiles";
import { currentPriority, parsePriority, priorityContext } from "../tiles/priority";
import { Limiter } from "../tiles/rangeCache";
import type { EngineTile, TilesetInfo, TileVolume } from "../tiles/types";

const INFO: TilesetInfo = { tileset: "vector_basin", type: "mvt", minzoom: 5, maxzoom: 15, bounds: [-105, 30, -102, 33], center: [-103.6, 31.9, 7] };
const volume: TileVolume = { info: async () => INFO, getTile: async () => new Uint8Array([9]) };
const tick = (ms: number) => new Promise((r) => setTimeout(r, ms));
const live = () => new AbortController().signal;

/** A reader that logs when each read starts and ends, and answers every id with its own byte after `delayMs`. */
function reader(delayMs = 0) {
  const log: { ids: bigint[]; start: number; end: number }[] = [];
  const t0 = Date.now();
  const r: BatchReader = {
    async getTile() {
      throw new Error("a batched engine reads many");
    },
    async getTiles(_tileset, ids, signal) {
      const entry = { ids: [...ids], start: Date.now() - t0, end: -1 };
      log.push(entry);
      await new Promise<void>((resolve, reject) => {
        const t = setTimeout(resolve, delayMs);
        signal.addEventListener("abort", () => (clearTimeout(t), reject(new Error("aborted"))));
      });
      entry.end = Date.now() - t0;
      return new Map(ids.map((id) => [id, { tile: new Uint8Array([Number(id % 200n)]), type: "mvt" } as EngineTile]));
    },
  };
  return Object.assign(r, { log });
}

describe("the priority of a request", () => {
  test("is what the header names, and `view` when it names nothing the server knows", () => {
    expect(["near", "later", "view", "NEAR", " later ", "sideways", "", undefined, null].map((v) => parsePriority(v))).toEqual(["near", "later", "view", "near", "later", "view", "view", "view", "view"]);
  });

  test("reaches the reads deep in a request through the context", async () => {
    expect(currentPriority()).toBe("view");
    expect(await priorityContext.run("later", async () => (await tick(1), currentPriority()))).toBe("later");
  });
});

describe("batching by priority", () => {
  test("tiles in view and tiles that are not never share a statement, whatever order they came in", async () => {
    const inner = reader();
    const e = batching(inner, { windowMs: 10 });
    await Promise.all([e.getTile("t", 1n, live(), undefined, "later"), e.getTile("t", 2n, live(), undefined, "view"), e.getTile("t", 3n, live(), undefined, "near"), e.getTile("t", 4n, live())]);
    expect(inner.log.map((c) => c.ids).sort((a, b) => Number(a[0] - b[0]))).toEqual([[1n], [2n, 4n], [3n]]);
  });

  test("a view request that arrives after the buffer's still goes first", async () => {
    const inner = reader(20);
    const e = batching(inner, { windowMs: 20 });
    const near = [1n, 2n, 3n].map((id) => e.getTile("t", id, live(), undefined, "near"));
    await tick(8);
    const view = [10n, 11n].map((id) => e.getTile("t", id, live(), undefined, "view"));
    await Promise.all([...near, ...view]);
    expect(inner.log.map((c) => c.ids)).toEqual([[10n, 11n], [1n, 2n, 3n]]);
    // and the buffer's read began when the view's was done, not beside it
    expect(inner.log[1].start).toBeGreaterThanOrEqual(inner.log[0].end);
  });

  test("a batch of tiles that are not in view waits for the read of the view, then goes at once", async () => {
    const inner = reader(60);
    const e = batching(inner, { windowMs: 5, holdMs: 1000 });
    const a = e.getTile("t", 1n, live(), undefined, "view");
    await tick(10);
    const b = e.getTile("t", 2n, live(), undefined, "later");
    await Promise.all([a, b]);
    expect(inner.log.map((c) => c.ids)).toEqual([[1n], [2n]]);
    expect(inner.log[1].start).toBeGreaterThanOrEqual(inner.log[0].end);
    expect(inner.log[1].start - inner.log[0].end).toBeLessThan(25);
  });

  test("it is held at most `holdMs`: a slow read of the view cannot starve it", async () => {
    const inner = reader(300);
    const e = batching(inner, { windowMs: 5, holdMs: 60 });
    const a = e.getTile("t", 1n, live(), undefined, "view");
    await tick(10);
    await e.getTile("t", 2n, live(), undefined, "near");
    // the read of the view takes 300 ms; the batch that was held went about 60 ms after its first request, and did not wait for the 300
    expect(inner.log[1].ids).toEqual([2n]);
    expect(inner.log[1].start).toBeGreaterThanOrEqual(inner.log[0].start + 40);
    expect(inner.log[1].start).toBeLessThan(inner.log[0].start + 200);
    expect(inner.log[1].start).toBeLessThan(inner.log[0].end);
    await a;
  });

  test("`later` waits for `near` as well, and a stream of view reads cannot hold either past the cap", async () => {
    const inner = reader(30);
    const e = batching(inner, { windowMs: 5, holdMs: 80 });
    const later = e.getTile("t", 9n, live(), undefined, "later");
    const near = e.getTile("t", 8n, live(), undefined, "near");
    let stop = false;
    const feed = (async () => {
      for (let i = 0n; !stop; i++) {
        void e.getTile("t", 100n + i, live()).catch(() => undefined);
        await tick(12);
      }
    })();
    await Promise.all([near, later]);
    stop = true;
    await feed;
    const at = (id: bigint) => inner.log.find((c) => c.ids.includes(id))!;
    expect(at(8n).start).toBeLessThan(200);
    expect(at(9n).start).toBeLessThan(200);
  });

  test("with nothing in view, tiles that are not go after their window as they always did", async () => {
    const inner = reader();
    const e = batching(inner, { windowMs: 10, holdMs: 1000 });
    const t = Date.now();
    await e.getTile("t", 1n, live(), undefined, "later");
    expect(Date.now() - t).toBeLessThan(80);
    expect(inner.log).toHaveLength(1);
  });

  test("tiles whose requests all gave up while the batch was held are never read", async () => {
    const inner = reader(40);
    const e = batching(inner, { windowMs: 5, holdMs: 60 });
    const a = e.getTile("t", 1n, live(), undefined, "view");
    await tick(8);
    const quit = new AbortController();
    const b = e.getTile("t", 2n, quit.signal, undefined, "later").catch((x) => x);
    await tick(10);
    quit.abort();
    await a;
    expect(await b).toBeInstanceOf(Error);
    await tick(80);
    expect(inner.log.map((c) => c.ids)).toEqual([[1n]]);
  });

  test("the route hands the priority of the request to the engine", async () => {
    const seen: (string | undefined)[] = [];
    const engine = { async getTile(_t: string, _id: bigint, _s: AbortSignal, _at?: unknown, p?: string) { seen.push(p); return new Uint8Array([1]); } };
    const route = makeTilesRoute({ engine: engine as never, volume });
    await route.get("rt", "vector_basin", 12, 800, 1600, { priority: "later" });
    await route.get("rt", "vector_basin", 12, 801, 1600);
    expect(seen).toEqual(["later", undefined]);
  });
});

describe("the queue of reads of the Volume", () => {
  test("serves the tiles of the view first, and a read that has waited long enough is not passed over", async () => {
    let now = 0;
    const limiter = new Limiter(1, 100, () => now);
    const order: string[] = [];
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const job = (name: string, priority: "view" | "near" | "later") => priorityContext.run(priority, () => limiter.run(async () => void order.push(name)));
    const first = priorityContext.run("view", () => limiter.run(() => gate));
    const queued = [job("later-1", "later"), job("near-1", "near")];
    now = 10;
    queued.push(job("view-1", "view"), job("later-2", "later"));
    now = 150;
    // later-1 and near-1 have waited past the aging; view-1 and later-2 have not
    release();
    await first;
    await Promise.all(queued);
    expect(order).toEqual(["later-1", "near-1", "view-1", "later-2"]);
  });

  test("with nothing aged the most wanted goes, the earliest first among equals", async () => {
    const limiter = new Limiter(1, 10_000);
    const order: string[] = [];
    let release!: () => void;
    const gate = new Promise<void>((r) => (release = r));
    const job = (name: string, priority: "view" | "near" | "later") => priorityContext.run(priority, () => limiter.run(async () => void order.push(name)));
    const first = limiter.run(() => gate);
    const rest = [job("later-1", "later"), job("near-1", "near"), job("view-1", "view"), job("view-2", "view"), job("later-2", "later")];
    release();
    await first;
    await Promise.all(rest);
    expect(order).toEqual(["view-1", "view-2", "near-1", "later-1", "later-2"]);
  });
});
