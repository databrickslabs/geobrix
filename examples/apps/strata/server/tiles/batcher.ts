import { PRIORITIES, rankOf, type TilePriority } from "./priority.js";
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
  /** How long a batch of tiles that are not in view is held back while a read of tiles in view is on its way, at most. */
  holdMs?: number;
  now?: () => number;
  /** Told of each read as it goes: the tileset, the priority of its tiles and their ids (for a local run to list what each statement carried). */
  onLaunch?: (read: { tileset: string; priority: TilePriority; ids: bigint[] }) => void;
}

export const BATCH_WINDOW_MS = 15;
export const BATCH_MAX = 64;
export const BATCH_HOLD_MS = 150;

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
 * The tiles of the view are read first. A request says how soon its tile is wanted (`view`, `near`, `later`), and the requests of each priority are batched
 * apart, so a tile the viewer cannot see yet never shares a statement with one the viewer is waiting for. A batch that is not `view` waits while a read of an
 * earlier priority is on its way or being gathered, and goes when none is, or after `holdMs` whatever is on its way: it is late, never starved.
 *
 * The route's timeout and abort stay per request: a request that gives up leaves the batch, and the statement is stopped when none is left waiting.
 */
export function batching(inner: BatchReader, opts: BatchOptions = {}): TileEngine {
  const windowMs = opts.windowMs ?? BATCH_WINDOW_MS;
  const maxBatch = opts.maxBatch ?? BATCH_MAX;
  const holdMs = opts.holdMs ?? BATCH_HOLD_MS;
  const now = opts.now ?? (() => Date.now());

  interface Batch {
    tileset: string;
    rank: number;
    waiters: Waiter[];
    born: number;
    /** The window of the batch while it gathers, then its time limit while it is held. */
    timer?: ReturnType<typeof setTimeout>;
  }
  /** The batches still gathering, by priority and tileset. */
  const open = new Map<string, Batch>();
  /** The batches whose window is over and that wait for a read of an earlier priority. */
  const held = new Set<Batch>();
  /** The reads on their way, by priority. */
  const flying = PRIORITIES.map(() => 0);

  /** Whether a read of an earlier priority than `rank` is on its way, or gathering. */
  function earlierBusy(rank: number): boolean {
    for (let r = 0; r < rank; r++) if (flying[r] > 0) return true;
    for (const b of open.values()) if (b.rank < rank) return true;
    return false;
  }

  function launch(b: Batch): void {
    opts.onLaunch?.({ tileset: b.tileset, priority: PRIORITIES[b.rank], ids: [...new Set(b.waiters.map((w) => w.id))] });
    held.delete(b);
    clearTimeout(b.timer);
    flying[b.rank]++;
    void run(b.tileset, b.waiters).finally(() => {
      flying[b.rank]--;
      drain();
    });
  }

  /** A batch whose window is over: it goes, or waits for the earlier priorities (not past `holdMs` from its first request). */
  function ready(b: Batch): void {
    open.delete(`${b.rank}|${b.tileset}`);
    clearTimeout(b.timer);
    if (!earlierBusy(b.rank)) return launch(b);
    held.add(b);
    b.timer = setTimeout(() => launch(b), Math.max(0, holdMs - (now() - b.born)));
  }

  /** What was held goes, the most wanted first, as far as nothing earlier is on its way. */
  function drain(): void {
    for (const b of [...held].sort((x, y) => x.rank - y.rank)) if (held.has(b) && !earlierBusy(b.rank)) launch(b);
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
    getTile(tileset: string, id: bigint, signal: AbortSignal, _at?: TileAddress, priority: TilePriority = "view"): Promise<Uint8Array | EngineTile | null> {
      return new Promise((resolve, reject) => {
        const rank = rankOf(priority);
        const key = `${rank}|${tileset}`;
        let b = open.get(key);
        if (!b) {
          const fresh: Batch = { tileset, rank, waiters: [], born: now() };
          fresh.timer = setTimeout(() => ready(fresh), windowMs);
          open.set(key, (b = fresh));
        }
        b.waiters.push({ id, signal, resolve, reject });
        if (b.waiters.length >= maxBatch) ready(b);
      });
    },
    batches: true,
    hasTileset: inner.hasTileset?.bind(inner),
    makes: inner.makes?.bind(inner),
  };
}
