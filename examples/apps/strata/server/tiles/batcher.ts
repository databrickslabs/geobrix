import type { EngineTile, TileAddress, TileEngine } from "./types.js";

/** An engine that can read several tiles of one tileset in one call. */
export interface BatchReader extends TileEngine {
  getTiles(tileset: string, ids: readonly bigint[], signal: AbortSignal): Promise<Map<bigint, EngineTile>>;
}

export interface BatchOptions {
  /** How long the first request of a batch waits for others, in ms. */
  windowMs?: number;
  /** A batch this big goes at once. */
  maxBatch?: number;
}

export const BATCH_WINDOW_MS = 15;
export const BATCH_MAX = 64;

interface Waiter {
  id: bigint;
  signal: AbortSignal;
  resolve: (t: EngineTile | null) => void;
  reject: (e: unknown) => void;
}

/**
 * One statement for the tile requests that arrive together. A map view asks for 15 to 30 tiles in the same moment, and a statement each is what a small
 * warehouse spends its time compiling: here the requests of one tileset that come within a short window become one `IN (...)` read, and each request is
 * given its own row, or null when the engine had none (a tile it lacks, which the route records as a gap).
 *
 * The route's timeout and abort stay per request: a request that gives up leaves the batch, and the statement is stopped when none is left waiting.
 */
export function batching(inner: BatchReader, opts: BatchOptions = {}): TileEngine {
  const windowMs = opts.windowMs ?? BATCH_WINDOW_MS;
  const maxBatch = opts.maxBatch ?? BATCH_MAX;
  const open = new Map<string, { waiters: Waiter[]; timer: ReturnType<typeof setTimeout> }>();

  function fire(tileset: string): void {
    const b = open.get(tileset);
    if (!b) return;
    open.delete(tileset);
    clearTimeout(b.timer);
    void run(tileset, b.waiters);
  }

  async function run(tileset: string, waiters: Waiter[]): Promise<void> {
    const ac = new AbortController();
    let live = waiters.filter((w) => !w.signal.aborted);
    for (const w of waiters) if (w.signal.aborted) w.reject(new Error("aborted"));
    if (live.length === 0) return;
    const leave = () => {
      live = live.filter((w) => !w.signal.aborted);
      if (live.length === 0) ac.abort();
    };
    for (const w of live) w.signal.addEventListener("abort", leave, { once: true });
    const ids = [...new Set(live.map((w) => w.id))];
    try {
      const rows = await inner.getTiles(tileset, ids, ac.signal);
      for (const w of live) w.resolve(rows.get(w.id) ?? null);
    } catch (e) {
      for (const w of live) w.reject(e);
    }
  }

  return {
    getTile(tileset: string, id: bigint, signal: AbortSignal, _at?: TileAddress): Promise<Uint8Array | EngineTile | null> {
      return new Promise((resolve, reject) => {
        let b = open.get(tileset);
        if (!b) {
          b = { waiters: [], timer: setTimeout(() => fire(tileset), windowMs) };
          open.set(tileset, b);
        }
        b.waiters.push({ id, signal, resolve, reject });
        if (b.waiters.length >= maxBatch) fire(tileset);
      });
    },
    batches: true,
    hasTileset: inner.hasTileset?.bind(inner),
    makes: inner.makes?.bind(inner),
  };
}
