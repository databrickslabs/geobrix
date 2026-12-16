import { clientCaches } from "../cache/registry";
import type { TileSource } from "../shell/Footer";
import type { TilePriority } from "./tilePriority";

export interface TileSample {
  requested: TileSource;
  /** The source that answered: the requested one, or the Volume after a fallback. */
  servedBy: string;
  fallback: string | null;
  ms: number;
  /** The tileset of the tile, when the caller knows it. */
  tileset?: string;
  /** The tile's address `z/x/y`: a tile asked again and served stops being missing. */
  key?: string;
  /** With the fallback off: why the engine gave nothing (`timeout`, `error`, `missing`, `unsupported`), and the Volume did not stand in. */
  failed?: string | null;
  /** The layers the engine made of the tile, when it makes some (the Volume's tile has the rest). */
  layers?: string[] | null;
  /** The answer came from a recording, not from the engine. */
  recorded?: boolean;
  /** How soon the map wanted the tile when it asked: in the view it shows, or around it (the neighbours, other zooms). Absent: in view. */
  priority?: TilePriority;
  /**
   * The tile was not read from the serving system: this page held it (`client`, see tileCache.ts) or the app server answered from its own cache (`server`, the
   * `x-strata-cache: hit` header). It is counted as a tile and shown apart, and it is never in the p50: that is the speed of the system, not of a cache.
   */
  cache?: "client" | "server";
}

export interface ParsedSource {
  servedBy: string;
  fallback: string | null;
  failed: string | null;
  layers: string[] | null;
}

/** `volume;fallback=timeout` -> { servedBy: "volume", fallback: "timeout" }; `lakebase;layers=wells+watersheds`; `rt;failed=timeout` */
export function parseSourceHeader(value: string | null): ParsedSource {
  if (!value) return { servedBy: "unknown", fallback: null, failed: null, layers: null };
  const [servedBy, ...rest] = value.split(";").map((p) => p.trim());
  const get = (k: string) => rest.find((p) => p.startsWith(`${k}=`))?.slice(k.length + 1) ?? null;
  const layers = get("layers");
  return { servedBy: servedBy.trim(), fallback: get("fallback"), failed: get("failed"), layers: layers ? layers.split("+") : null };
}

/** What the page has seen since the counts were last reset: how many tiles each engine served, and how many the Volume stood in for. */
export interface ViewCounts {
  /** Tiles asked of the selected source, and by whom they were served (`volume` includes the fallbacks). */
  asked: number;
  servedBy: Record<string, number>;
  fallbacks: number;
  failed: number;
  reasons: Record<string, number>;
  /** Tilesets that fell back or failed, with the reason of the latest. */
  tilesets: Record<string, string>;
  recorded: number;
  /** Of the tiles asked for: those held by this page or answered from the server's cache, not read from the serving system. */
  cached: number;
  /** Of the tiles asked for: those of the view the map shows, and those around it (the neighbours past the edge, other zooms) that are read after them. */
  inView: number;
  around: number;
}

const emptyCounts = (): ViewCounts => ({ asked: 0, servedBy: {}, fallbacks: 0, failed: 0, reasons: {}, tilesets: {}, recorded: 0, cached: 0, inView: 0, around: 0 });

/** A tile of the selected source that was not served by it: the tileset and why (`timeout`, `error`, `missing`, `unsupported`, `unconfigured`). */
export interface Unserved {
  key: string;
  tileset: string;
  reason: string;
}

/** How long the fallback strip stays after the last tile that needed it. */
export const STRIP_HOLD_MS = 10_000;

export interface TilesetSource {
  requested: TileSource;
  servedBy: string;
  fallback: string | null;
  failed: string | null;
  layers: string[] | null;
  recorded: boolean;
}

/** What the viewer saw: the latency of the tiles the map asked for, per source, the counts since the last reset, and the latest fallback. */
export class TileTelemetry {
  /** The time of each tile the serving system itself read (a network read that was no cache's answer): what the p50 is of. */
  private samples: Record<TileSource, number[]> = { volume: [], dbsql: [], rt: [], lakebase: [] };
  /** The tiles answered from a cache since the samples were last reset: said beside the p50, never in it. */
  private cachedSince: Record<TileSource, number> = { volume: 0, dbsql: 0, rt: 0, lakebase: 0 };
  private last: Partial<Record<TileSource, TileSample>> = {};
  private counts: Record<TileSource, ViewCounts> = { volume: emptyCounts(), dbsql: emptyCounts(), rt: emptyCounts(), lakebase: emptyCounts() };
  private byTileset = new Map<string, TilesetSource>();
  /** The tiles each source was asked for and did not serve (the fallback off), until a later read of the same tile is served. */
  private unservedBy: Record<TileSource, Map<string, Unserved>> = { volume: new Map(), dbsql: new Map(), rt: new Map(), lakebase: new Map() };
  /** With the fallback on: the tiles the Volume stood in for after a timeout, until the engine serves them. */
  private timedOutBy: Record<TileSource, Map<string, Unserved>> = { volume: new Map(), dbsql: new Map(), rt: new Map(), lakebase: new Map() };
  /** When the counts of each source began (the switch to it, the fallback setting, a step): what the wait is timed from. */
  private countsAt: Record<TileSource, number>;
  private stripAt: Partial<Record<TileSource, number>> = {};
  private listeners = new Set<() => void>();
  private version = 0;

  constructor(private window = 200, private now: () => number = () => Date.now()) {
    const t = now();
    this.countsAt = { volume: t, dbsql: t, rt: t, lakebase: t };
  }

  record(sample: TileSample): void {
    const s = this.samples[sample.requested];
    const c = this.counts[sample.requested];
    if (sample.cache) {
      this.cachedSince[sample.requested] += 1;
      c.cached += 1;
    } else if (!sample.failed) s.push(sample.ms);
    if (s.length > this.window) s.shift();
    this.last[sample.requested] = sample;
    c.asked += 1;
    const by = sample.failed ? "none" : sample.servedBy;
    c.servedBy[by] = (c.servedBy[by] ?? 0) + 1;
    if (sample.recorded) c.recorded += 1;
    if (sample.priority && sample.priority !== "view") c.around += 1;
    else c.inView += 1;
    const why = sample.failed ?? sample.fallback;
    if (why) {
      if (sample.failed) c.failed += 1;
      else c.fallbacks += 1;
      c.reasons[why] = (c.reasons[why] ?? 0) + 1;
      if (sample.tileset) c.tilesets[sample.tileset] = why;
      this.stripAt[sample.requested] = this.now();
    }
    if (sample.key && sample.tileset) {
      const gaps = this.unservedBy[sample.requested];
      if (sample.failed) gaps.set(`${sample.tileset}/${sample.key}`, { key: sample.key, tileset: sample.tileset, reason: sample.failed });
      else gaps.delete(`${sample.tileset}/${sample.key}`);
      const waiting = this.timedOutBy[sample.requested];
      if (sample.fallback === "timeout") waiting.set(`${sample.tileset}/${sample.key}`, { key: sample.key, tileset: sample.tileset, reason: "timeout" });
      else waiting.delete(`${sample.tileset}/${sample.key}`);
    }
    if (sample.tileset) {
      this.byTileset.set(`${sample.requested}/${sample.tileset}`, { requested: sample.requested, servedBy: sample.servedBy, fallback: sample.fallback, failed: sample.failed ?? null, layers: sample.layers ?? null, recorded: !!sample.recorded });
    }
    this.version += 1;
    for (const l of this.listeners) l();
  }

  /** How many tiles the p50 of the source is of: the ones the serving system read. */
  count(source: TileSource): number {
    return this.samples[source].length;
  }

  /** How many tiles of the source were answered from a cache (this page's, or the server's) since its times were last reset. */
  cached(source: TileSource): number {
    return this.cachedSince[source];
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

  /** The counts of the source since the last `resetCounts` (the switch of source, the fallback setting, a new step). */
  view(source: TileSource): ViewCounts {
    return this.counts[source];
  }

  /**
   * The fallback strip: the reasons and tilesets since the reset, while a tile needed it in the last `STRIP_HOLD_MS`. A later tile that
   * the engine served does not clear it; only quiet does.
   */
  strip(source: TileSource): { fallbacks: number; failed: number; reasons: Record<string, number>; tilesets: string[]; worst: string } | null {
    const at = this.stripAt[source];
    if (at === undefined || this.now() - at > STRIP_HOLD_MS) return null;
    const c = this.counts[source];
    if (c.fallbacks + c.failed === 0) return null;
    const worst = Object.entries(c.reasons).sort((a, b) => b[1] - a[1])[0]?.[0] ?? "";
    return { fallbacks: c.fallbacks, failed: c.failed, reasons: c.reasons, tilesets: Object.keys(c.tilesets).sort(), worst };
  }

  /** The tiles of the source that no engine served and nothing stood in for, now: what the prompt says and the retries are for. */
  unserved(source: TileSource): Unserved[] {
    return [...this.unservedBy[source].values()];
  }

  /** With the fallback on: the tiles of the source that the Volume stood in for after a timeout, and the engine has not served since. */
  timedOut(source: TileSource): Unserved[] {
    return [...this.timedOutBy[source].values()];
  }

  /**
   * Drops from the waiting sets the tiles the map no longer covers: the presenter panned or zoomed away, and what was slow there is not waited on any more. `wanted`
   * says, for a tileset, the `z/x/y` the camera covers now (null: the map has no such source, and nothing of it is dropped). Only the sets of unserved and timed-out
   * tiles shrink: the counts, the failures and the times are what the engine did, and stay. A dropped tile that is asked for again and fails again is waiting again.
   * Returns how many were dropped.
   */
  pruneUnserved(wanted: (tileset: string) => ReadonlySet<string> | null): number {
    let dropped = 0;
    for (const sets of [this.unservedBy, this.timedOutBy]) {
      for (const map of Object.values(sets)) {
        for (const [id, g] of map) {
          const covered = wanted(g.tileset);
          if (covered && !covered.has(g.key)) {
            map.delete(id);
            dropped += 1;
          }
        }
      }
    }
    if (dropped > 0) {
      this.version += 1;
      for (const l of this.listeners) l();
    }
    return dropped;
  }

  /** How long ago the counts of the source began, in ms: the time the page has been reading from it. */
  since(source: TileSource): number {
    return this.now() - this.countsAt[source];
  }

  /** How `tileset` was last served when the map asked `source` for it; null before a tile of it was read. */
  forTileset(source: TileSource, tileset: string): TilesetSource | null {
    return this.byTileset.get(`${source}/${tileset}`) ?? null;
  }

  resetCounts(source?: TileSource): void {
    for (const k of Object.keys(this.counts) as TileSource[]) {
      if (source && k !== source) continue;
      this.counts[k] = emptyCounts();
      this.unservedBy[k].clear();
      this.timedOutBy[k].clear();
      this.countsAt[k] = this.now();
      delete this.stripAt[k];
    }
    if (!source) this.byTileset.clear();
    else for (const k of [...this.byTileset.keys()]) if (k.startsWith(`${source}/`)) this.byTileset.delete(k);
    this.version += 1;
    for (const l of this.listeners) l();
  }

  /** Starts the times of a source (all, without one) again: a new selection of the serving system is timed from its first tile. */
  resetSamples(source?: TileSource): number {
    let n = 0;
    for (const k of Object.keys(this.samples) as TileSource[]) {
      if (source && k !== source) continue;
      n += this.samples[k].length + this.cachedSince[k];
      this.samples[k] = [];
      this.cachedSince[k] = 0;
      delete this.last[k];
    }
    this.version += 1;
    for (const l of this.listeners) l();
    return n;
  }

  reset(): void {
    this.resetSamples();
    this.resetCounts();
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

// A handle for the end-to-end tests, which set the times and counts the badge reads (never present in a build the audience sees).
if (typeof window !== "undefined" && (import.meta.env?.DEV || /[?&]e2e=1\b/.test(window.location.search))) {
  Object.defineProperty(window, "__strataTelemetry", { get: () => telemetry, configurable: true });
}

// "Clear cache" starts the times again too: the p50 after it is of the tiles read after it.
clientCaches.register("map.tile-timings", "the tile times the footer's p50 is of, and the count of tiles answered from a cache", () => telemetry.resetSamples(), { fixed: true });
