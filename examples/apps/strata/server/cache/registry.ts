// Every cache the app server keeps is registered here, so one call empties them all and a new cache cannot be left out.
//
// A cache registers itself where it is made: `appCaches.register(name, what, clear)`. `clear` empties it and says how many
// entries it dropped (null when the cache cannot count them). `POST /api/admin/cache/clear` (routes/admin.ts) runs every
// clear and reports each. `__tests__/cache.registry.test.ts` lists the files that hold a cache and fails for one it does
// not know, so a cache added without a registration is a failing test, not a stale tile in the room.

/** Empties a cache. The number is the entries it dropped; null when the cache has no count. */
export type ClearFn = () => number | null | void | Promise<number | null | void>;

export interface ClearedCache {
  name: string;
  /** What the cache holds, in a few words. */
  what: string;
  /** Entries dropped; null when the cache cannot say. */
  cleared: number | null;
  /** Why this cache could not be emptied; the others still were. */
  error?: string;
}

export interface ClearReport {
  caches: ClearedCache[];
  /** The sum of the counts that were known. */
  total: number;
  ms: number;
}

interface Entry {
  what: string;
  clears: Set<ClearFn>;
  /** Registered at module load: it outlives `reset()`. */
  fixed: boolean;
}

/** How long one cache may take to empty before it is reported as failed. */
export const CLEAR_TIMEOUT_MS = 5000;

export class CacheRegistry {
  private entries = new Map<string, Entry>();

  /**
   * Registers a cache under `name`. Several instances may share a name (a test builds many); they are emptied together
   * and counted as one. Returns the function that takes this one out again.
   */
  register(name: string, what: string, clear: ClearFn, opts: { fixed?: boolean } = {}): () => void {
    const e = this.entries.get(name) ?? { what, clears: new Set<ClearFn>(), fixed: false };
    e.fixed ||= opts.fixed === true;
    e.clears.add(clear);
    this.entries.set(name, e);
    return () => {
      e.clears.delete(clear);
      if (e.clears.size === 0 && this.entries.get(name) === e) this.entries.delete(name);
    };
  }

  names(): string[] {
    return [...this.entries.keys()].sort();
  }

  /** Forgets every cache that is not fixed (the ones made by a test's own instances). */
  reset(): void {
    for (const [name, e] of [...this.entries]) if (!e.fixed) this.entries.delete(name);
  }

  /** Empties every cache. One that fails or hangs is reported and does not stop the rest. */
  async clearAll(now: () => number = () => Date.now()): Promise<ClearReport> {
    const t0 = now();
    const caches: ClearedCache[] = [];
    for (const name of this.names()) {
      const e = this.entries.get(name);
      if (!e) continue;
      let sum = 0;
      let counted = false;
      let error: string | undefined;
      for (const clear of [...e.clears]) {
        try {
          const n = await withTimeout(Promise.resolve(clear()), CLEAR_TIMEOUT_MS);
          if (typeof n === "number") {
            sum += n;
            counted = true;
          }
        } catch (err) {
          error = err instanceof Error ? err.message : String(err);
        }
      }
      const cleared = counted ? sum : null;
      caches.push({ name, what: e.what, cleared, ...(error ? { error } : {}) });
    }
    return { caches, total: caches.reduce((s, c) => s + (c.cleared ?? 0), 0), ms: now() - t0 };
  }
}

function withTimeout<T>(p: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`did not finish in ${ms} ms`)), ms);
  });
  return Promise.race([p, late]).finally(() => clearTimeout(timer));
}

/** The registry of this process. */
export const appCaches = new CacheRegistry();
