import type { TileSource } from "../shell/Footer";

export interface TileSample {
  requested: TileSource;
  /** The source that answered: the requested one, or the Volume after a fallback. */
  servedBy: string;
  fallback: string | null;
  ms: number;
}

/** `volume;fallback=timeout` -> { servedBy: "volume", fallback: "timeout" } */
export function parseSourceHeader(value: string | null): { servedBy: string; fallback: string | null } {
  if (!value) return { servedBy: "unknown", fallback: null };
  const [servedBy, ...rest] = value.split(";");
  const fb = rest.map((p) => p.trim()).find((p) => p.startsWith("fallback="));
  return { servedBy: servedBy.trim(), fallback: fb ? fb.slice("fallback=".length) : null };
}

/** What the viewer saw: the latency of the tiles the map asked for, per source, and the latest fallback. */
export class TileTelemetry {
  private samples: Record<TileSource, number[]> = { volume: [], dbsql: [], rt: [] };
  private last: Partial<Record<TileSource, TileSample>> = {};
  private listeners = new Set<() => void>();
  private version = 0;

  constructor(private window = 200) {}

  record(sample: TileSample): void {
    const s = this.samples[sample.requested];
    s.push(sample.ms);
    if (s.length > this.window) s.shift();
    this.last[sample.requested] = sample;
    this.version += 1;
    for (const l of this.listeners) l();
  }

  count(source: TileSource): number {
    return this.samples[source].length;
  }

  p50(source: TileSource): number | null {
    const s = [...this.samples[source]].sort((a, b) => a - b);
    if (!s.length) return null;
    return s.length % 2 ? s[(s.length - 1) / 2] : (s[s.length / 2 - 1] + s[s.length / 2]) / 2;
  }

  /** The reason the latest tile of this source was served from the Volume, or null. */
  fallback(source: TileSource): string | null {
    return this.last[source]?.fallback ?? null;
  }

  reset(): void {
    this.samples = { volume: [], dbsql: [], rt: [] };
    this.last = {};
    this.version += 1;
    for (const l of this.listeners) l();
  }

  subscribe = (cb: () => void): (() => void) => {
    this.listeners.add(cb);
    return () => {
      this.listeners.delete(cb);
    };
  };

  getVersion = (): number => this.version;
}

export const telemetry = new TileTelemetry();
