// The tiles of the page, kept in memory while one serving system reads them. MapLibre drops the tiles of a source that a step does not draw, so going back to a
// step (or on to one that reads the same tileset through a source made again) used to read every tile again. The tile protocols keep what they read here, by the
// bytes, and answer a second ask from it.
//
// What this is not: it is never written anywhere (no IndexedDB, Cache API, localStorage or HTTP cache), so a reload starts empty, and it is emptied whenever the
// serving system changes (the footer's Tiles source, or the fallback switch) and by "Clear cache". A tile held here is never counted as a read of an engine (see
// telemetry.ts): the speed the footer shows is the speed of the system that was selected, not of this cache.
import { clientCaches } from "../cache/registry";
import type { TileSource } from "../shell/Footer";

/** What a page may hold of tiles, in bytes: a presenter's laptop has room, and a walk of the whole talk comes to a fraction of it. */
export const TILE_CACHE_BYTES = 200 * 1024 * 1024;

/** What an entry costs beside its bytes (the key, the object, the map's slot). */
const ENTRY_OVERHEAD = 256;

/** How a held tile was served, so a read of it again says the same thing to the footer (the engine that made it, or the Volume's fallback for it). */
export interface TileMeta {
  servedBy: string;
  fallback: string | null;
  layers: string[] | null;
  recorded: boolean;
  tileset?: string;
  key?: string;
}

export interface HeldTile {
  /** The tile's bytes; null for a tile the source answers with nothing (an image tileset's empty tile). */
  data: ArrayBuffer | null;
  meta: TileMeta;
}

/** A map from a key to a tile, bounded by the bytes it holds: a read keeps a tile, an insert past the budget drops the least recently used. */
export class TileLru {
  private map = new Map<string, HeldTile>();
  private used = 0;

  constructor(readonly maxBytes: number = TILE_CACHE_BYTES) {}

  private cost(t: HeldTile): number {
    return (t.data?.byteLength ?? 0) + ENTRY_OVERHEAD;
  }

  get size(): number {
    return this.map.size;
  }

  /** The bytes held, with each entry's overhead. */
  get bytes(): number {
    return this.used;
  }

  has(key: string): boolean {
    return this.map.has(key);
  }

  get(key: string): HeldTile | undefined {
    const t = this.map.get(key);
    if (!t) return undefined;
    this.map.delete(key);
    this.map.set(key, t);
    return t;
  }

  /** Keeps a tile. One bigger than the whole budget is not kept. Returns how many entries it pushed out. */
  set(key: string, tile: HeldTile): number {
    const old = this.map.get(key);
    if (old) {
      this.used -= this.cost(old);
      this.map.delete(key);
    }
    const c = this.cost(tile);
    if (c > this.maxBytes) return 0;
    this.map.set(key, tile);
    this.used += c;
    let dropped = 0;
    for (const [k, t] of this.map) {
      if (this.used <= this.maxBytes) break;
      this.map.delete(k);
      this.used -= this.cost(t);
      dropped++;
    }
    return dropped;
  }

  /** Drops every entry; returns how many there were. */
  clear(): number {
    const n = this.map.size;
    this.map.clear();
    this.used = 0;
    return n;
  }
}

/**
 * The key of a tile: the serving system, the fallback setting, the tile, and the cache epoch of its URL (a read that was on its way when "Clear cache" ran
 * lands under the old epoch and is never answered for the new). A tile read one way is never answered for another.
 */
export function tileKey(source: TileSource, fallbackOn: boolean, tileset: string, z: number | string, x: number | string, y: number | string, epoch = ""): string {
  return `${source}|${fallbackOn ? "fb" : "nofb"}|${epoch}|${tileset}/${z}/${x}/${y}`;
}

/** A copy of a protocol's tile data that the cache owns: MapLibre may hand the buffer it was given to a worker, which leaves it empty here. */
export function copyData(data: ArrayBuffer | ArrayBufferView | null | undefined): ArrayBuffer | null {
  if (!data) return null;
  if (data instanceof ArrayBuffer) return data.slice(0);
  return data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength) as ArrayBuffer;
}

/** The cache the tile protocols share. */
export const tileCache = new TileLru();

clientCaches.register("map.tile-lru", "the tiles the map read, held by the bytes while one serving system reads them (never written anywhere)", () => tileCache.clear(), { fixed: true });

// A handle for checking the cache in the browser while developing and in the end-to-end tests.
if (typeof window !== "undefined" && (import.meta.env?.DEV || /[?&]e2e=1\b/.test(window.location.search))) {
  Object.defineProperty(window, "__strataTileCache", { get: () => ({ bytes: tileCache.bytes, size: tileCache.size, maxBytes: tileCache.maxBytes }), configurable: true });
}
