import type { TileSourceName } from "./types.js";

export interface SourceStats {
  n: number;
  p50: number | null;
  p95: number | null;
  /** Tiles asked of this engine that were served from the Volume instead. */
  fallbacks: number;
}

/** The latency of the last `window` uncached tile reads per source, and the engine fallbacks. */
export class TileStats {
  private samples: Record<TileSourceName, number[]> = { volume: [], dbsql: [], rt: [] };
  private fallbacks: Record<TileSourceName, number> = { volume: 0, dbsql: 0, rt: 0 };
  constructor(private window = 200) {}

  record(source: TileSourceName, ms: number): void {
    const s = this.samples[source];
    s.push(ms);
    if (s.length > this.window) s.shift();
  }

  fallback(source: TileSourceName): void {
    this.fallbacks[source] += 1;
  }

  snapshot(): Record<TileSourceName, SourceStats> {
    const out = {} as Record<TileSourceName, SourceStats>;
    for (const k of Object.keys(this.samples) as TileSourceName[]) {
      const sorted = [...this.samples[k]].sort((a, b) => a - b);
      const at = (q: number) => (sorted.length ? Math.round(sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] * 10) / 10 : null);
      out[k] = { n: sorted.length, p50: at(0.5), p95: at(0.95), fallbacks: this.fallbacks[k] };
    }
    return out;
  }
}
