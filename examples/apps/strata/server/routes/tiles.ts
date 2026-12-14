import type express from "express";
import { maybeGunzip } from "../tiles/gzip.js";
import { appCaches } from "../cache/registry.js";
import { Lru } from "../tiles/lru.js";
import { TileStats } from "../tiles/stats.js";
import { tileId } from "../tiles/tileId.js";
import {
  CONTENT_TYPES,
  TILE_SOURCES,
  type EngineSource,
  type EngineTile,
  type TileEngine,
  type TileSourceName,
  type TileType,
  type TilesetInfo,
  type TileVolume,
} from "../tiles/types.js";

export const FALLBACK_TIMEOUT_MS = 1500;
export const CACHE_TILES = 2000;
export const CACHE_TTL_MS = 10 * 60 * 1000;
const TILESET = /^[a-z0-9_]+$/;

export interface TilesRouteConfig {
  volume: TileVolume;
  /** One engine for both warehouses, or one per source. A source with no engine falls back to the Volume. */
  engine?: TileEngine;
  engines?: Partial<Record<EngineSource, TileEngine>>;
  /** An engine slower than this is given up on and the tile comes from the Volume. */
  timeoutMs?: number;
  /** After an engine fails or times out, skip it for this long so a cold warehouse cannot stall every tile. */
  cooldownMs?: number;
  /** An engine that answered stays "warm" for this long; after it, the next request is a probe again. */
  warmMs?: number;
  cacheTiles?: number;
  /** A cached tile is dropped after this long, so a rebuilt tile table shows up without a restart. */
  cacheTtlMs?: number;
  /** The tile type of a tileset, for when the Volume cannot say (its archive header cannot be read). */
  typeHints?: Record<string, TileType>;
  now?: () => number;
  stats?: TileStats;
}

export interface TileResponse {
  status: number;
  headers: Record<string, string>;
  body: Uint8Array;
}

const EMPTY = new Uint8Array(0);

function reply(status: number, headers: Record<string, string> = {}, body: Uint8Array = EMPTY): TileResponse {
  return { status, headers, body };
}

/** A cached tile: its bytes, and the type the engine row named (absent: the Volume's archive says). null: a known-empty tile. */
type CacheEntry = { bytes: Uint8Array; type?: TileType } | null;

type EngineResult = { ok: true; tile: CacheEntry; ms: number } | { ok: false; reason: string };

interface EngineState {
  /** Until this time the engine is known to answer, so tiles go straight to it. */
  warmUntil: number;
  /** The one call in flight while the engine is cold: the other tiles wait for it instead of each sending their own. */
  probe?: Promise<EngineResult>;
  /** Until this time the engine is skipped, for the reason it was given up on. */
  penalty?: { until: number; reason: string };
}

/** An engine's answer as a cache entry. A gzip tile is served uncompressed, whatever its type. */
function decoded(won: Uint8Array | EngineTile): CacheEntry {
  const { tile, type } = won instanceof Uint8Array ? { tile: won, type: undefined } : won;
  return { bytes: maybeGunzip(tile), type };
}

export function makeTilesRoute(cfg: TilesRouteConfig) {
  const timeoutMs = cfg.timeoutMs ?? FALLBACK_TIMEOUT_MS;
  const cooldownMs = cfg.cooldownMs ?? 5000;
  const warmMs = cfg.warmMs ?? 120_000;
  const now = cfg.now ?? (() => performance.now());
  const wall = cfg.now ?? (() => Date.now());
  const stats = cfg.stats ?? new TileStats();
  const lru = (): Lru<CacheEntry> => new Lru<CacheEntry>(cfg.cacheTiles ?? CACHE_TILES, cfg.cacheTtlMs ?? CACHE_TTL_MS, wall);
  const caches: Record<TileSourceName, Lru<CacheEntry>> = { volume: lru(), dbsql: lru(), rt: lru() };
  const engineFor = (s: EngineSource): TileEngine | undefined => cfg.engines?.[s] ?? cfg.engine;
  const state: Record<EngineSource, EngineState> = { dbsql: { warmUntil: 0 }, rt: { warmUntil: 0 } };
  appCaches.register("tiles.volume", "tiles read from the Volume archives (what x-strata-cache: hit serves)", () => caches.volume.clear());
  appCaches.register("tiles.dbsql", "tiles read from the SQL warehouse (what x-strata-cache: hit serves)", () => caches.dbsql.clear());
  appCaches.register("tiles.rt", "tiles read from Lakehouse RT (what x-strata-cache: hit serves)", () => caches.rt.clear());
  appCaches.register("tiles.engine-state", "which engine is warm and which is skipped after a slow answer", () => {
    let n = 0;
    for (const s of Object.values(state)) {
      if (s.warmUntil > 0 || s.penalty) n++;
      s.warmUntil = 0;
      s.penalty = undefined;
    }
    return n;
  });

  async function fromVolume(tileset: string, z: number, x: number, y: number): Promise<{ tile: CacheEntry; ms: number; cached: boolean }> {
    const key = `${tileset}/${z}/${x}/${y}`;
    if (caches.volume.has(key)) return { tile: caches.volume.get(key) ?? null, ms: 0, cached: true };
    const t0 = now();
    const bytes = await cfg.volume.getTile(tileset, z, x, y);
    const tile: CacheEntry = bytes ? { bytes } : null;
    const ms = now() - t0;
    caches.volume.set(key, tile);
    stats.record("volume", ms);
    return { tile, ms, cached: false };
  }

  /** One engine call, raced against the timeout. A call that loses is aborted. */
  async function attempt(engine: TileEngine, tileset: string, z: number, x: number, y: number): Promise<EngineResult> {
    const ac = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const t0 = now();
    try {
      const timeout = new Promise<"timeout">((resolve) => {
        timer = setTimeout(() => resolve("timeout"), timeoutMs);
      });
      const call = engine.getTile(tileset, tileId(z, x, y), ac.signal);
      // A call that loses the race must not leave an unhandled rejection behind.
      call.catch(() => undefined);
      const won = await Promise.race([call, timeout]);
      if (won === "timeout") {
        ac.abort();
        return { ok: false, reason: "timeout" };
      }
      return { ok: true, tile: won === null ? null : decoded(won), ms: now() - t0 };
    } catch {
      return { ok: false, reason: "error" };
    } finally {
      clearTimeout(timer);
    }
  }

  /**
   * The engine's answer, or the reason it was given up on.
   * A cold engine gets one probe at a time: the tiles that arrive meanwhile wait for it, then go to the engine if it
   * answered or to the Volume if not. So a cold warehouse is asked once, not once for every tile of a view.
   */
  async function fromEngine(source: EngineSource, tileset: string, z: number, x: number, y: number): Promise<EngineResult> {
    const engine = engineFor(source);
    if (!engine) return { ok: false, reason: "unconfigured" };
    const st = state[source];
    const t = now();
    if (st.penalty && t < st.penalty.until) return { ok: false, reason: st.penalty.reason };

    const fail = (r: { ok: false; reason: string }): EngineResult => {
      st.penalty = { until: now() + cooldownMs, reason: r.reason };
      st.warmUntil = 0;
      return r;
    };

    if (t < st.warmUntil) {
      const r = await attempt(engine, tileset, z, x, y);
      if (r.ok) st.warmUntil = now() + warmMs;
      return r.ok ? r : fail(r);
    }

    if (st.probe) {
      const probed = await st.probe;
      if (!probed.ok) return { ok: false, reason: probed.reason };
      // The engine answered the probe: this tile asks for itself.
      const r = await attempt(engine, tileset, z, x, y);
      return r.ok ? r : fail(r);
    }

    const probe = attempt(engine, tileset, z, x, y);
    st.probe = probe;
    try {
      const r = await probe;
      if (r.ok) st.warmUntil = now() + warmMs;
      return r.ok ? r : fail(r);
    } finally {
      st.probe = undefined;
    }
  }

  async function get(source: string, tileset: string, z: number, x: number, y: number): Promise<TileResponse> {
    if (!(TILE_SOURCES as readonly string[]).includes(source)) return reply(404, { "x-strata-source": "none" });
    if (!TILESET.test(tileset)) return reply(400);
    if (![z, x, y].every(Number.isInteger) || z < 0 || z > 24 || x < 0 || y < 0 || x >= 2 ** z || y >= 2 ** z) return reply(400);
    const src = source as TileSourceName;

    // The Volume says what a tileset is. When it cannot be read, an engine can still serve with the type it was told.
    let type: TileType | undefined;
    try {
      const info: TilesetInfo | null = await cfg.volume.info(tileset);
      if (!info) return reply(404, { "x-strata-source": "none" });
      type = info.type;
      // A zoom the archive does not hold is empty, and says so at once: no directory read, no engine statement.
      if (z < info.minzoom || z > info.maxzoom) return reply(204, { "x-strata-source": src, "x-strata-cache": "miss", "x-strata-ms": "0.0", "access-control-expose-headers": "x-strata-source, x-strata-cache, x-strata-ms" });
    } catch (e) {
      type = src === "volume" ? undefined : cfg.typeHints?.[tileset];
      if (!type) throw e;
    }

    let served: TileSourceName = src;
    let fallback: string | null = null;
    let tile: CacheEntry;
    let ms = 0;
    let cached = false;

    const key = `${tileset}/${z}/${x}/${y}`;
    if (src === "volume") {
      ({ tile, ms, cached } = await fromVolume(tileset, z, x, y));
    } else if (caches[src].has(key)) {
      tile = caches[src].get(key) ?? null;
      cached = true;
    } else {
      const r = await fromEngine(src, tileset, z, x, y);
      if (r.ok && r.tile !== null) {
        tile = r.tile;
        ms = r.ms;
        caches[src].set(key, tile);
        stats.record(src, ms);
      } else {
        // The engine did not answer, or has no row for the tile: the Volume has it, or says it is empty.
        const reason = r.ok ? "missing" : r.reason;
        stats.fallback(src);
        const v = await fromVolume(tileset, z, x, y);
        if (r.ok && v.tile === null) {
          // Empty in both places: an empty tile the engine confirmed.
          served = src;
          tile = null;
          ms = r.ms;
          caches[src].set(key, null);
        } else {
          served = "volume";
          fallback = reason;
          ({ tile, ms, cached } = v);
        }
      }
    }

    const headers: Record<string, string> = {
      "x-strata-source": fallback ? `${served};fallback=${fallback}` : served,
      "x-strata-cache": cached ? "hit" : "miss",
      "x-strata-ms": ms.toFixed(1),
      "access-control-expose-headers": "x-strata-source, x-strata-cache, x-strata-ms",
    };
    if (!tile || tile.bytes.length === 0) return reply(204, headers);
    // The row names its own type (the engine tiles may be webp where the archive holds jpeg); the archive says otherwise.
    return reply(200, { ...headers, "content-type": CONTENT_TYPES[tile.type ?? type], "cache-control": "private, no-cache" }, tile.bytes);
  }

  return { get, stats: () => stats.snapshot(), info: (tileset: string) => cfg.volume.info(tileset) };
}

export type TilesRoute = ReturnType<typeof makeTilesRoute>;

/** Mounts the tile routes on an Express app. */
export function registerTilesRoutes(app: express.Application, route: TilesRoute, tilesets: string[]): void {
  app.get("/api/tiles/stats", (_req, res) => {
    res.json(route.stats());
  });
  app.get("/api/tiles/info", async (_req, res) => {
    const infos = await Promise.all(tilesets.map((t) => route.info(t).catch(() => null)));
    res.json(Object.fromEntries(tilesets.flatMap((t, i) => (infos[i] ? [[t, infos[i]]] : []))));
  });
  app.get("/api/tiles/:source/:tileset/:z/:x/:y", async (req, res) => {
    const { source, tileset } = req.params;
    const [z, x, y] = [req.params.z, req.params.x, req.params.y].map((v) => (/^\d+$/.test(v) ? Number(v) : NaN));
    try {
      const r = await route.get(source, tileset, z, x, y);
      res.status(r.status);
      for (const [k, v] of Object.entries(r.headers)) res.setHeader(k, v);
      res.end(r.status === 200 ? Buffer.from(r.body) : undefined);
    } catch (e) {
      console.error("[tiles]", e instanceof Error ? e.message : e);
      res.status(502).setHeader("x-strata-source", "none").end();
    }
  });
}
