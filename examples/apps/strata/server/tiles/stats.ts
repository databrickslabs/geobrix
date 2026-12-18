import { TILE_SOURCES, type TileSourceName } from "./types.js";

export interface SourceStats {
  n: number;
  p50: number | null;
  p95: number | null;
  /** Tiles asked of this engine that the Volume served instead (an empty tile is not one). */
  fallbacks: number;
  /** The same fallbacks by why: timeout, error, missing, unsupported, unconfigured. */
  reasons: Record<string, number>;
}

const zero = <T>(make: () => T): Record<TileSourceName, T> => Object.fromEntries(TILE_SOURCES.map((s) => [s, make()])) as Record<TileSourceName, T>;

/** The latency of the last `window` uncached tile reads per source, and the engine fallbacks. */
export class TileStats {
  private samples = zero<number[]>(() => []);
  private reasons = zero<Record<string, number>>(() => ({}));
  constructor(private window = 200) {}

  record(source: TileSourceName, ms: number): void {
    const s = this.samples[source];
    s.push(ms);
    if (s.length > this.window) s.shift();
  }

  fallback(source: TileSourceName, reason = "unknown"): void {
    this.reasons[source][reason] = (this.reasons[source][reason] ?? 0) + 1;
  }

  snapshot(): Record<TileSourceName, SourceStats> {
    const out = {} as Record<TileSourceName, SourceStats>;
    for (const k of TILE_SOURCES) {
      const sorted = [...this.samples[k]].sort((a, b) => a - b);
      const at = (q: number) => (sorted.length ? Math.round(sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] * 10) / 10 : null);
      const reasons = { ...this.reasons[k] };
      out[k] = { n: sorted.length, p50: at(0.5), p95: at(0.95), fallbacks: Object.values(reasons).reduce((a, b) => a + b, 0), reasons };
    }
    return out;
  }
}
