import type express from "express";
import { maybeGunzip } from "../tiles/gzip";
import { Lru } from "../tiles/lru";
import { TileStats } from "../tiles/stats";
import { tileId } from "../tiles/tileId";
import {
  CONTENT_TYPES,
  TILE_SOURCES,
  type EngineSource,
  type TileEngine,
  type TileSourceName,
  type TilesetInfo,
  type TileVolume,
} from "../tiles/types";

export const FALLBACK_TIMEOUT_MS = 1500;
export const CACHE_TILES = 2000;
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
  cacheTiles?: number;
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

type CacheEntry = Uint8Array | null; // null: a known-empty tile

export function makeTilesRoute(cfg: TilesRouteConfig) {
  const timeoutMs = cfg.timeoutMs ?? FALLBACK_TIMEOUT_MS;
  const cooldownMs = cfg.cooldownMs ?? 5000;
  const now = cfg.now ?? (() => performance.now());
  const stats = cfg.stats ?? new TileStats();
  const caches: Record<TileSourceName, Lru<CacheEntry>> = {
    volume: new Lru(cfg.cacheTiles ?? CACHE_TILES),
    dbsql: new Lru(cfg.cacheTiles ?? CACHE_TILES),
    rt: new Lru(cfg.cacheTiles ?? CACHE_TILES),
  };
  const engineFor = (s: EngineSource): TileEngine | undefined => cfg.engines?.[s] ?? cfg.engine;
  const penalty: Partial<Record<EngineSource, { until: number; reason: string }>> = {};

  async function fromVolume(tileset: string, z: number, x: number, y: number): Promise<{ tile: CacheEntry; ms: number; cached: boolean }> {
    const key = `${tileset}/${z}/${x}/${y}`;
    if (caches.volume.has(key)) return { tile: caches.volume.get(key) ?? null, ms: 0, cached: true };
    const t0 = now();
    const tile = await cfg.volume.getTile(tileset, z, x, y);
    const ms = now() - t0;
    caches.volume.set(key, tile);
    stats.record("volume", ms);
    return { tile, ms, cached: false };
  }

  /** The engine's answer, or the reason it was given up on. */
  async function fromEngine(
    source: EngineSource,
    tileset: string,
    z: number,
    x: number,
    y: number,
  ): Promise<{ ok: true; tile: CacheEntry; ms: number } | { ok: false; reason: string }> {
    const engine = engineFor(source);
    if (!engine) return { ok: false, reason: "unconfigured" };
    const p = penalty[source];
    if (p && now() < p.until) return { ok: false, reason: p.reason };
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
        penalty[source] = { until: now() + cooldownMs, reason: "timeout" };
        return { ok: false, reason: "timeout" };
      }
      return { ok: true, tile: won === null ? null : maybeGunzip(won), ms: now() - t0 };
    } catch {
      penalty[source] = { until: now() + cooldownMs, reason: "error" };
      return { ok: false, reason: "error" };
    } finally {
      clearTimeout(timer);
    }
  }

  async function get(source: string, tileset: string, z: number, x: number, y: number): Promise<TileResponse> {
    if (!(TILE_SOURCES as readonly string[]).includes(source)) return reply(404, { "x-strata-source": "none" });
    if (!TILESET.test(tileset)) return reply(400);
    if (![z, x, y].every(Number.isInteger) || z < 0 || z > 24 || x < 0 || y < 0 || x >= 2 ** z || y >= 2 ** z) return reply(400);
    const src = source as TileSourceName;
    const info: TilesetInfo | null = await cfg.volume.info(tileset);
    if (!info) return reply(404, { "x-strata-source": "none" });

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
      if (r.ok) {
        tile = r.tile;
        ms = r.ms;
        caches[src].set(key, tile);
        stats.record(src, ms);
      } else {
        stats.fallback(src);
        served = "volume";
        fallback = r.reason;
        ({ tile, ms, cached } = await fromVolume(tileset, z, x, y));
      }
    }

    const headers: Record<string, string> = {
      "x-strata-source": fallback ? `${served};fallback=${fallback}` : served,
      "x-strata-cache": cached ? "hit" : "miss",
      "x-strata-ms": ms.toFixed(1),
      "access-control-expose-headers": "x-strata-source, x-strata-cache, x-strata-ms",
    };
    if (!tile || tile.length === 0) return reply(204, headers);
    return reply(200, { ...headers, "content-type": CONTENT_TYPES[info.type], "cache-control": "private, max-age=60" }, tile);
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
