// The caches of the page, registered where they are made, so "Clear cache" empties each one and a new one cannot be missed
// (`__tests__/cache.client.test.ts` fails for a file that keeps state and is not classified). The server has the same, in server/cache/registry.ts.

export type ClearFn = () => number | null | void;

export interface ClearedClientCache {
  name: string;
  what: string;
  /** Entries dropped; null when the cache cannot say. */
  cleared: number | null;
  error?: string;
}

interface Entry {
  what: string;
  clears: Set<ClearFn>;
  fixed: boolean;
}

export class ClientCacheRegistry {
  private entries = new Map<string, Entry>();

  /** Registers a cache. Several instances may share a name (a map made again after a reload of the stage); they are emptied together. Returns the way to take this one out. */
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

  /** Forgets the caches that are not fixed. For tests. */
  reset(): void {
    for (const [name, e] of [...this.entries]) if (!e.fixed) this.entries.delete(name);
  }

  /** Empties every cache; one that fails is reported and the rest are still emptied. */
  clearAll(): ClearedClientCache[] {
    const out: ClearedClientCache[] = [];
    for (const name of this.names()) {
      const e = this.entries.get(name);
      if (!e) continue;
      let sum = 0;
      let counted = false;
      let error: string | undefined;
      for (const clear of [...e.clears]) {
        try {
          const n = clear();
          if (typeof n === "number") {
            sum += n;
            counted = true;
          }
        } catch (err) {
          error = err instanceof Error ? err.message : String(err);
        }
      }
      out.push({ name, what: e.what, cleared: counted ? sum : null, ...(error ? { error } : {}) });
    }
    return out;
  }
}

export const clientCaches = new ClientCacheRegistry();
