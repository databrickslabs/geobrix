import type express from "express";
import { maybeGunzip } from "../tiles/gzip.js";
import { overlayLayers } from "../tiles/mvt.js";
import { appCaches } from "../cache/registry.js";
import { Lru } from "../tiles/lru.js";
import { TileStats } from "../tiles/stats.js";
import { tileId } from "../tiles/tileId.js";
import { parsePriority, priorityContext, PRIORITY_HEADER, type TilePriority } from "../tiles/priority.js";
import {
  CONTENT_TYPES,
  ENGINE_SOURCES,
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
/** `POST /api/admin/serving/<source>/evict`: the page calls it when the serving system changes (see `evict` in makeTilesRoute). */
export const SERVING_EVICT_PATH = "/api/admin/serving/:source/evict";
export const CACHE_TILES = 2000;
export const CACHE_TTL_MS = 10 * 60 * 1000;
const TILESET = /^[a-z0-9_]+$/;
const EXPOSE = "x-strata-source, x-strata-cache, x-strata-ms";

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

/** A cached tile: its bytes, the type the engine row named (absent: the Volume's archive says), and the layers it made when the engine makes only some. null: a known-empty tile. */
type CacheEntry = { bytes: Uint8Array; type?: TileType; layers?: string[] } | null;

type EngineResult = { ok: true; tile: CacheEntry; ms: number } | { ok: false; reason: string };

/** What asking an engine for a tile comes to: its tile, a tileset it has but no row for this tile, or the reason it cannot serve (the Volume does, or nobody). */
type Asked = { kind: "tile"; tile: NonNullable<CacheEntry>; ms: number } | { kind: "norow"; ms: number } | { kind: "miss"; reason: string };

/** Per request: the toggle of the footer. With the fallback off a tile the engine cannot give is not replaced by the Volume's. */
export interface TileRequestOptions {
  fallback?: boolean;
  /** How soon the page wants the tile (`x-strata-priority`): the batched engines read the tiles in view first. Absent: `view`. */
  priority?: TilePriority;
}

/** The request header that turns the fallback off: `x-strata-fallback: off`. */
export const FALLBACK_HEADER = "x-strata-fallback";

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
  const { tile, type, layers } = won instanceof Uint8Array ? { tile: won, type: undefined, layers: undefined } : won;
  return { bytes: maybeGunzip(tile), type, ...(layers ? { layers } : {}) };
}

/**
 * The status a tile that no source served answers with when the fallback is off: a gap is an empty tile, a failure is an error the map can show.
 * Not 502 to 504: the page tries those again (a busy hop), and an engine that already waited its time is not asked three more times.
 */
const FAILED_STATUS: Record<string, number> = { timeout: 408, error: 424, unconfigured: 424 };

export function makeTilesRoute(cfg: TilesRouteConfig) {
  const timeoutMs = cfg.timeoutMs ?? FALLBACK_TIMEOUT_MS;
  const cooldownMs = cfg.cooldownMs ?? 5000;
  const warmMs = cfg.warmMs ?? 120_000;
  const now = cfg.now ?? (() => performance.now());
  const wall = cfg.now ?? (() => Date.now());
  const stats = cfg.stats ?? new TileStats();
  const lru = (): Lru<CacheEntry> => new Lru<CacheEntry>(cfg.cacheTiles ?? CACHE_TILES, cfg.cacheTtlMs ?? CACHE_TTL_MS, wall);
  const caches = Object.fromEntries(TILE_SOURCES.map((t) => [t, lru()])) as Record<TileSourceName, Lru<CacheEntry>>;
  // What an engine does not have, learned once: a whole tileset (key `tileset`) or one tile of a tileset it has (key `tileset/z/x/y`); and which tilesets it has.
  const absent = Object.fromEntries(ENGINE_SOURCES.map((t) => [t, new Lru<true>(cfg.cacheTiles ?? CACHE_TILES, cfg.cacheTtlMs ?? CACHE_TTL_MS, wall)])) as Record<EngineSource, Lru<true>>;
  const held = Object.fromEntries(ENGINE_SOURCES.map((t) => [t, new Lru<boolean>(256, cfg.cacheTtlMs ?? CACHE_TTL_MS, wall)])) as Record<EngineSource, Lru<boolean>>;
  const engineFor = (s: EngineSource): TileEngine | undefined => cfg.engines?.[s] ?? cfg.engine;
  const state = Object.fromEntries(ENGINE_SOURCES.map((t) => [t, { warmUntil: 0 } as EngineState])) as Record<EngineSource, EngineState>;
  appCaches.register("tiles.volume", "tiles read from the Volume archives (what x-strata-cache: hit serves)", () => caches.volume.clear());
  appCaches.register("tiles.dbsql", "tiles read from the SQL warehouse (what x-strata-cache: hit serves)", () => caches.dbsql.clear());
  appCaches.register("tiles.rt", "tiles read from Lakehouse RT (what x-strata-cache: hit serves)", () => caches.rt.clear());
  appCaches.register("tiles.lakebase", "tiles made by Lakebase (what x-strata-cache: hit serves)", () => caches.lakebase.clear());
  appCaches.register("tiles.engine-gaps", "which tilesets and tiles an engine was found not to have", () => ENGINE_SOURCES.reduce((n, e) => n + absent[e].clear() + held[e].clear(), 0));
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
  async function attempt(engine: TileEngine, tileset: string, z: number, x: number, y: number, priority?: TilePriority): Promise<EngineResult> {
    const ac = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    const t0 = now();
    try {
      const timeout = new Promise<"timeout">((resolve) => {
        timer = setTimeout(() => resolve("timeout"), timeoutMs);
      });
      const call = engine.getTile(tileset, tileId(z, x, y), ac.signal, { z, x, y }, priority);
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
  async function fromEngine(source: EngineSource, tileset: string, z: number, x: number, y: number, priority?: TilePriority): Promise<EngineResult> {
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

    if (engine.batches) {
      // Its tiles are one read for the whole view: no probe first. A failure still skips the engine for the cool-down.
      const r = await attempt(engine, tileset, z, x, y, priority);
      if (r.ok) st.warmUntil = now() + warmMs;
      return r.ok ? r : fail(r);
    }

    if (t < st.warmUntil) {
      const r = await attempt(engine, tileset, z, x, y, priority);
      if (r.ok) st.warmUntil = now() + warmMs;
      return r.ok ? r : fail(r);
    }

    if (st.probe) {
      const probed = await st.probe;
      if (!probed.ok) return { ok: false, reason: probed.reason };
      // The engine answered the probe: this tile asks for itself.
      const r = await attempt(engine, tileset, z, x, y, priority);
      return r.ok ? r : fail(r);
    }

    const probe = attempt(engine, tileset, z, x, y, priority);
    st.probe = probe;
    try {
      const r = await probe;
      if (r.ok) st.warmUntil = now() + warmMs;
      return r.ok ? r : fail(r);
    } finally {
      st.probe = undefined;
    }
  }

  /** Whether the engine has the tileset at all; unknown (the engine cannot say, or did not answer) counts as yes, so a slow answer never hides a tileset. */
  async function engineHas(source: EngineSource, engine: TileEngine, tileset: string): Promise<boolean> {
    if (!engine.hasTileset) return true;
    const known = held[source].get(tileset);
    if (known !== undefined) return known;
    const ac = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const timeout = new Promise<"timeout">((resolve) => {
        timer = setTimeout(() => resolve("timeout"), timeoutMs);
      });
      const call = engine.hasTileset(tileset, ac.signal);
      call.catch(() => undefined);
      const won = await Promise.race([call, timeout]);
      if (won === "timeout") {
        ac.abort();
        return true;
      }
      held[source].set(tileset, won);
      return won;
    } catch {
      return true;
    } finally {
      clearTimeout(timer);
    }
  }

  /** One engine's answer for a tile: what it has, or why it does not serve. A tileset or tile it was found not to have is not asked again until the cache expires. */
  async function ask(source: EngineSource, tileset: string, z: number, x: number, y: number, priority?: TilePriority): Promise<Asked> {
    const engine = engineFor(source);
    if (!engine) return { kind: "miss", reason: "unconfigured" };
    if (engine.makes && engine.makes(tileset, z) === null) return { kind: "miss", reason: "unsupported" };
    const key = `${tileset}/${z}/${x}/${y}`;
    if (absent[source].has(tileset) || absent[source].has(key)) return { kind: "miss", reason: "missing" };
    const r = await fromEngine(source, tileset, z, x, y, priority);
    if (!r.ok) return { kind: "miss", reason: r.reason };
    if (r.tile !== null) return { kind: "tile", tile: r.tile, ms: r.ms };
    if (!(await engineHas(source, engine, tileset))) {
      absent[source].set(tileset, true);
      return { kind: "miss", reason: "missing" };
    }
    return { kind: "norow", ms: r.ms };
  }

  async function get(source: string, tileset: string, z: number, x: number, y: number, opts: TileRequestOptions = {}): Promise<TileResponse> {
    if (!(TILE_SOURCES as readonly string[]).includes(source)) return reply(404, { "x-strata-source": "none" });
    if (!TILESET.test(tileset)) return reply(400);
    if (![z, x, y].every(Number.isInteger) || z < 0 || z > 24 || x < 0 || y < 0 || x >= 2 ** z || y >= 2 ** z) return reply(400);
    const src = source as TileSourceName;
    const fallbackOn = opts.fallback !== false;

    // The Volume says what a tileset is. When it cannot be read, an engine can still serve with the type it was told.
    let type: TileType | undefined;
    try {
      const info: TilesetInfo | null = await cfg.volume.info(tileset);
      if (!info) return reply(404, { "x-strata-source": "none" });
      type = info.type;
      // A zoom the archive does not hold is empty, and says so at once: no directory read, no engine statement.
      if (z < info.minzoom || z > info.maxzoom) return reply(204, { "x-strata-source": src, "x-strata-cache": "miss", "x-strata-ms": "0.0", "access-control-expose-headers": EXPOSE });
    } catch (e) {
      type = src === "volume" ? undefined : cfg.typeHints?.[tileset];
      if (!type) throw e;
    }

    let served: TileSourceName = src;
    let fallback: string | null = null;
    let failed: string | null = null;
    let tile: CacheEntry;
    let ms = 0;
    let cached = false;

    const key = `${tileset}/${z}/${x}/${y}`;
    // With the fallback off a tile holds only what the engine made, so it is kept apart from the tile the Volume completed.
    const ckey = fallbackOn ? key : `${key}|engine-only`;
    if (src === "volume") {
      ({ tile, ms, cached } = await fromVolume(tileset, z, x, y));
    } else if (caches[src].has(ckey)) {
      tile = caches[src].get(ckey) ?? null;
      cached = true;
    } else {
      const a = await ask(src, tileset, z, x, y, opts.priority);
      if (a.kind === "tile") {
        tile = a.tile;
        ms = a.ms;
        if (tile.layers) {
          // The engine made some layers of the tile: the others are the Volume's own tile, unless the fallback is off and the map shows only what the engine made.
          if (fallbackOn) {
            const v = await fromVolume(tileset, z, x, y);
            tile = { bytes: overlayLayers(v.tile?.bytes ?? null, tile.bytes), type: tile.type, layers: tile.layers };
          }
        }
        stats.record(src, ms);
        caches[src].set(ckey, tile.bytes.length ? tile : null);
        if (!tile.bytes.length) tile = null;
      } else if (a.kind === "norow") {
        // The engine has the tileset and no row for the tile.
        const v = fallbackOn ? await fromVolume(tileset, z, x, y) : { tile: null, ms: 0, cached: false };
        if (v.tile === null) {
          // Empty in the engine, and the Volume has none either (or is not asked): an empty tile the engine confirmed.
          tile = null;
          ms = a.ms;
          caches[src].set(ckey, null);
        } else {
          stats.fallback(src, "missing");
          absent[src as EngineSource].set(key, true);
          served = "volume";
          fallback = "missing";
          ({ tile, ms, cached } = v);
        }
      } else if (fallbackOn) {
        stats.fallback(src, a.reason);
        served = "volume";
        fallback = a.reason;
        ({ tile, ms, cached } = await fromVolume(tileset, z, x, y));
      } else {
        // The fallback is off: nothing stands in for the engine. A gap is an empty tile, a failure an error, and the header says which.
        tile = null;
        failed = a.reason;
      }
    }

    const headers: Record<string, string> = {
      "x-strata-source": [served, tile?.layers ? `layers=${tile.layers.join("+")}` : "", fallback ? `fallback=${fallback}` : "", failed ? `failed=${failed}` : ""].filter(Boolean).join(";"),
      "x-strata-cache": cached ? "hit" : "miss",
      "x-strata-ms": ms.toFixed(1),
      "access-control-expose-headers": EXPOSE,
    };
    if (failed && FAILED_STATUS[failed]) return reply(FAILED_STATUS[failed], headers);
    if (!tile || tile.bytes.length === 0) return reply(204, headers);
    // The row names its own type (the engine tiles may be webp where the archive holds jpeg); the archive says otherwise.
    return reply(200, { ...headers, "content-type": CONTENT_TYPES[tile.type ?? type], "cache-control": "private, no-cache" }, tile.bytes);
  }

  /**
   * A change of serving system (the footer's Tiles source, or the fallback switch): empties the tiles this server holds for the source now selected, so the first tiles
   * after the change are read from it and the time the page shows is the source's own. For the Volume that is its tile LRU and the tile bytes of its range cache; the
   * archives' headers and directories stay (they are how PMTiles reads, not tiles). What an engine was found not to have, and which engine is warm, stay too.
   *
   * It empties a cache the whole server shares, not a browser's: this is a single-presenter demo app, so one presenter's switch is the only reader to disturb. A
   * server with several presenters would need the cache per session.
   */
  function evict(source: string): number | null {
    if (!(TILE_SOURCES as readonly string[]).includes(source)) return null;
    const src = source as TileSourceName;
    return caches[src].clear() + (src === "volume" ? (cfg.volume.dropTiles?.() ?? 0) : 0);
  }

  return { get, evict, stats: () => stats.snapshot(), info: (tileset: string) => cfg.volume.info(tileset) };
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
      const priority = parsePriority(req.get(PRIORITY_HEADER));
      // The context carries it to the reads the route does not hand it to (the Volume's queue of Files API calls).
      const r = await priorityContext.run(priority, () => route.get(source, tileset, z, x, y, { fallback: req.get(FALLBACK_HEADER)?.toLowerCase() !== "off", priority }));
      res.status(r.status);
      for (const [k, v] of Object.entries(r.headers)) res.setHeader(k, v);
      res.end(r.status === 200 ? Buffer.from(r.body) : undefined);
    } catch (e) {
      console.error("[tiles]", e instanceof Error ? e.message : e);
      res.status(502).setHeader("x-strata-source", "none").end();
    }
  });
}

/**
 * Mounts `POST /api/admin/serving/:source/evict`, which the page calls when the serving system changes. Part of the app's admin routes: a recording never plays it, and
 * recorded mode lets it through (it changes only the server's memory). See `evict` in makeTilesRoute.
 */
export function registerServingRoute(app: express.Application, route: Pick<TilesRoute, "evict">): void {
  app.post(SERVING_EVICT_PATH, (req, res) => {
    const n = route.evict(req.params.source);
    res.setHeader("Cache-Control", "no-store");
    if (n === null) return void res.status(404).json({ ok: false, error: "no such tile source" });
    res.json({ ok: true, source: req.params.source, evicted: n });
  });
}
