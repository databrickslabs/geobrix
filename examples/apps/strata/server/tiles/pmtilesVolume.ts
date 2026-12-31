import { open, stat } from "node:fs/promises";
import path from "node:path";
import { PMTiles, TileType as PmTileType, type RangeResponse, type Source } from "pmtiles";
import { ArchiveMissing, CachedSource, etagOf, Limiter, type ArchiveVersion, type VersionedSource } from "./rangeCache.js";
export { ArchiveMissing };
import { TOKEN, type TileTarget } from "./catalog.js";
import type { TilesetInfo, TileType, TileVolume } from "./types.js";
import { appCaches } from "../cache/registry.js";

const TILESET = /^[a-z0-9_]+$/;
export const TTL_MS = 10 * 60 * 1000;
/** The first read of an archive, as the PMTiles reader makes it: the header and the root directory. */
export const HEADER_READ = 16384;

/** A PMTiles archive on the local disk, read with positioned reads (fixtures and local runs). */
export class FileSource implements VersionedSource {
  constructor(private file: string) {}
  getKey(): string {
    return this.file;
  }
  async version(): Promise<ArchiveVersion> {
    const st = await stat(this.file).catch((e: NodeJS.ErrnoException) => {
      throw e.code === "ENOENT" ? new ArchiveMissing(this.file) : e;
    });
    return { etag: etagOf(String(st.mtimeMs), st.size), total: st.size };
  }
  async getBytes(offset: number, length: number): Promise<RangeResponse> {
    const fh = await open(this.file, "r").catch((e: NodeJS.ErrnoException) => {
      throw e.code === "ENOENT" ? new ArchiveMissing(this.file) : e;
    });
    try {
      const buf = Buffer.alloc(length);
      const { bytesRead } = await fh.read(buf, 0, length, offset);
      const data = buf.buffer.slice(buf.byteOffset, buf.byteOffset + bytesRead) as ArrayBuffer;
      return { data };
    } finally {
      await fh.close();
    }
  }
}

export interface FilesApiConfig {
  host: string;
  /** Headers that authenticate the app's identity (the service principal on Databricks Apps). */
  authHeaders: () => Promise<Headers>;
  fetch?: typeof fetch;
  /** Waits between tries of a read that was refused or dropped; for a test. */
  sleep?: (ms: number) => Promise<void>;
}

/** The Files API answers these when it is busy or a hop dropped the call: a moment later the same read works. */
const BUSY = new Set([429, 500, 502, 503, 504]);
/** At most this many reads of the Files API run at once in this process: a room of browsers asks in bursts, and a flood is answered with 429 and 502. */
export const FILES_API_AT_ONCE = 12;
const FILES_API = new Limiter(FILES_API_AT_ONCE);

/**
 * A PMTiles archive on a Unity Catalog Volume, read with HTTP range requests on the Files API.
 * The archive is never downloaded whole: PMTiles asks for the header, a directory, then one tile.
 * A busy answer is tried again (three tries, jittered), a 404 or any other answer is not.
 */
export class FilesApiSource implements VersionedSource {
  constructor(private cfg: FilesApiConfig, private volumePath: string) {}
  getKey(): string {
    return this.volumePath;
  }
  private get url(): string {
    return `${this.cfg.host.replace(/\/$/, "")}/api/2.0/fs/files${encodeURI(this.volumePath)}`;
  }
  private async call(method: "GET" | "HEAD", range: string | null, signal?: AbortSignal): Promise<Response> {
    const doFetch = this.cfg.fetch ?? fetch;
    const sleep = this.cfg.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
    let res!: Response;
    for (let attempt = 0; attempt < 3; attempt++) {
      if (attempt > 0) await sleep(150 * 2 ** (attempt - 1) * (0.7 + Math.random() * 0.6));
      const headers = await this.cfg.authHeaders();
      if (range) headers.set("Range", range);
      try {
        res = await FILES_API.run(() => doFetch(this.url, { method, headers, signal }));
      } catch (e) {
        if (signal?.aborted || attempt === 2) throw e;
        continue;
      }
      if (!BUSY.has(res.status)) return res;
      await res.arrayBuffer().catch(() => undefined);
    }
    return res;
  }
  /** Which bytes the archive holds now: its last-modified time and size are the version. */
  async version(signal?: AbortSignal): Promise<ArchiveVersion> {
    const res = await this.call("HEAD", null, signal);
    if (res.status === 404) throw new ArchiveMissing(this.volumePath);
    if (!res.ok) throw new Error(`Files API ${res.status} for ${this.volumePath}`);
    const total = Number(res.headers.get("content-length"));
    return { etag: etagOf(res.headers.get("last-modified") ?? "", total), total };
  }
  async getBytes(offset: number, length: number, signal?: AbortSignal): Promise<RangeResponse> {
    const res = await this.call("GET", `bytes=${offset}-${offset + length - 1}`, signal);
    if (res.status === 404) throw new ArchiveMissing(this.volumePath);
    if (res.status !== 206 && res.status !== 200) throw new Error(`Files API ${res.status} for ${this.volumePath}`);
    const full = await res.arrayBuffer();
    // A server that ignores Range answers 200 with the whole file; slice it.
    const data = res.status === 200 && full.byteLength > length ? full.slice(offset, offset + length) : full;
    return { data };
  }
}

const TYPE_NAMES: Record<number, TileType | undefined> = {
  [PmTileType.Mvt]: "mvt",
  [PmTileType.Png]: "png",
  [PmTileType.Jpeg]: "jpeg",
  [PmTileType.Webp]: "webp",
  [PmTileType.Avif]: "avif",
};

/** The path of a tileset's archive in the tiles folder: a step of a tile series is `<series>/<token>.pmtiles`, any other tileset `<tileset>.pmtiles`. */
export function stepPath(target: TileTarget | undefined, tileset: string): string {
  return target?.timeCol && target.token ? `${target.tileset}/${target.token}.pmtiles` : `${tileset}.pmtiles`;
}

const SERIES = /^[a-z0-9_]+$/;

/** A folder of `<tileset>.pmtiles` archives, one source per tileset, and the tile series in it (`<series>/series.json` and `<series>/<token>.pmtiles`). */
export class PmtilesVolume implements TileVolume {
  private archives = new Map<string, { at: number; archive: PMTiles }>();
  private infos = new Map<string, { at: number; info: Promise<TilesetInfo | null> }>();

  /**
   * An archive's header and directories are kept for `ttlMs`, then read again, so a tileset that the pipeline
   * rebuilt is picked up without a restart.
   */
  constructor(
    private sourceFor: (tileset: string) => Source | null,
    private ttlMs = TTL_MS,
    private now: () => number = () => Date.now(),
  ) {
    appCaches.register("pmtiles.range-cache", "byte ranges of the PMTiles archives (headers, directories, tiles) and the version of each archive", () => this.clearRanges());
    appCaches.register("pmtiles.source-handles", "the read handle of each archive on the Volume", () => this.clearSources());
    appCaches.register("pmtiles.archive-handles", "the opened archives, with the directories the reader keeps", () => this.clearArchives());
    appCaches.register("pmtiles.tileset-info", "the header summary of each tileset (zoom range, bounds, type)", () => this.clearInfos());
  }

  /** Drops the kept ranges of every archive. Returns how many ranges were kept. */
  clearRanges(): number {
    let n = 0;
    for (const s of [...this.sources.values(), ...this.seriesSources.values()]) n += s.clear();
    return n;
  }

  /**
   * Drops the kept tile bytes of every archive and keeps the headers and directories: the next tile of any tileset is read from the Volume. Returns how many ranges
   * went. A change of serving system asks for it, so the Volume's speed is the Volume's (see the evict route in routes/tiles.ts).
   */
  dropTiles(): number {
    let n = 0;
    for (const s of [...this.sources.values(), ...this.seriesSources.values()]) n += s.dropTiles();
    return n;
  }

  /** Drops the read handle of each archive; the next read makes a new one. */
  clearSources(): number {
    const n = this.sources.size + this.seriesSources.size;
    this.sources.clear();
    this.seriesSources.clear();
    return n;
  }

  /** Drops the opened archives (and the directories each holds); the next read opens them again. */
  clearArchives(): number {
    const n = this.archives.size;
    this.archives.clear();
    return n;
  }

  /** Drops the tileset summaries; the next ask reads the header again. */
  clearInfos(): number {
    const n = this.infos.size;
    this.infos.clear();
    return n;
  }

  /**
   * Archives in a local folder. `pathOf` says where a tileset's archive is below the folder (default `<tileset>.pmtiles`); the steps of a tile series are
   * `<series>/<token>.pmtiles` (see `stepPath`).
   */
  static fromDir(dir: string, pathOf: (tileset: string) => string = (t) => `${t}.pmtiles`): PmtilesVolume {
    const at = (rel: string) => new FileSource(path.join(dir, rel));
    const v = new PmtilesVolume((t) => at(pathOf(t)));
    v.at = at;
    v.pathOf = pathOf;
    return v;
  }

  /** Archives in a Volume folder, read through the Files API. */
  static fromVolume(cfg: FilesApiConfig, volumeDir: string, pathOf: (tileset: string) => string = (t) => `${t}.pmtiles`): PmtilesVolume {
    const dir = volumeDir.replace(/\/$/, "");
    const at = (rel: string) => new FilesApiSource(cfg, `${dir}/${rel}`);
    const v = new PmtilesVolume((t) => at(pathOf(t)));
    v.at = at;
    v.pathOf = pathOf;
    return v;
  }

  private sources = new Map<string, CachedSource>();
  private seriesSources = new Map<string, CachedSource>();
  private series: Set<string> | null = null;
  /** The most files of tile series this volume keeps a source for: the route is reachable with any plain name, so the table is bounded. */
  static readonly MAX_SERIES_FILES = 64;

  /** Serve only these series (the ones the tile catalog names). Without a call, any plain name is a series. */
  allowSeries(names: Iterable<string>): void {
    this.series = new Set(names);
  }
  /** The source of a file below the tiles folder, when the volume has a folder (a series is read from it). */
  private at?: (rel: string) => Source;
  /** Where a tileset's archive is below the tiles folder, when the volume has a folder. */
  private pathOf?: (tileset: string) => string;

  /** The kept source of a file of a tile series, by its path below the tiles folder: one for a step whether it is asked for by its flight's name or by its series and token. */
  private kept(rel: string, bounded: boolean): CachedSource | null {
    const held = this.seriesSources.get(rel);
    if (held) return held;
    if (!this.at || (bounded && this.seriesSources.size >= PmtilesVolume.MAX_SERIES_FILES)) return null;
    const cached = new CachedSource(this.at(rel) as VersionedSource, { ttlMs: this.ttlMs, now: this.now });
    this.seriesSources.set(rel, cached);
    return cached;
  }

  /**
   * A file of a tile series: its root (`series.json`) or one step (`<token>.pmtiles`), kept like the archives are. The names are checked here: a series is a plain
   * lower-case name, a token digits (with `T`, `.` and `Z` for a finer unit), the file one of the two.
   */
  seriesFile(series: string, file: string): CachedSource | null {
    if (!this.at || !SERIES.test(series) || (this.series && !this.series.has(series))) return null;
    const m = /^(.+)\.pmtiles$/.exec(file);
    if (file !== "series.json" && !(m && TOKEN.test(m[1]))) return null;
    return this.kept(`${series}/${file}`, true);
  }

  /**
   * The source of an archive, for the range route and for the archive handle alike: one for each tileset, kept, with its ranges and its version, so the Volume is read
   * once for a header, a directory or a tile that every browser asks for.
   */
  source(tileset: string): CachedSource | null {
    if (!TILESET.test(tileset)) return null;
    // a step of a tile series is one kept source, whether it is asked for as a flight (`naip_lease_a_2012`) or by its series and token (`naip_lease_a/2012.pmtiles`)
    const rel = this.pathOf && this.at ? this.pathOf(tileset) : "";
    if (rel.includes("/")) return this.kept(rel, false);
    const held = this.sources.get(tileset);
    if (held) return held;
    const raw = this.sourceFor(tileset);
    if (!raw) return null;
    const cached = new CachedSource(raw as VersionedSource, { ttlMs: this.ttlMs, now: this.now });
    this.sources.set(tileset, cached);
    return cached;
  }

  private archive(tileset: string): PMTiles | null {
    if (!TILESET.test(tileset)) return null;
    const held = this.archives.get(tileset);
    if (held && this.now() - held.at < this.ttlMs) return held.archive;
    const src = this.source(tileset);
    if (!src) return null;
    const archive = new PMTiles(src);
    this.archives.set(tileset, { at: this.now(), archive });
    return archive;
  }

  /**
   * Keeps the header of every archive of the catalog read: once now, and again before the kept copy expires, so the first browser to ask for a tileset after a quiet
   * time finds its header (and the metadata that says what it is) here instead of waiting for the Volume. An archive that is not there is skipped. Returns a stop.
   */
  warm(tilesets: readonly string[], everyMs: number = Math.floor(this.ttlMs * 0.8)): () => void {
    const once = async (refresh: boolean): Promise<void> => {
      await Promise.allSettled(
        tilesets.map(async (t) => {
          const src = this.source(t);
          if (!src) return;
          if (refresh) {
            await src.refresh(0, HEADER_READ);
            this.infos.delete(t);
          }
          await this.info(t);
        }),
      );
    };
    void once(false);
    const timer = setInterval(() => void once(true), everyMs);
    timer.unref();
    return () => clearInterval(timer);
  }

  info(tileset: string): Promise<TilesetInfo | null> {
    const held = this.infos.get(tileset);
    if (held && this.now() - held.at < this.ttlMs) return held.info;
    const p = this.readInfo(tileset);
    this.infos.set(tileset, { at: this.now(), info: p });
    // A failed read is retried on the next request instead of being cached.
    p.then((v) => v ?? this.infos.delete(tileset), () => this.infos.delete(tileset));
    return p;
  }

  private async readInfo(tileset: string): Promise<TilesetInfo | null> {
    const a = this.archive(tileset);
    if (!a) return null;
    const h = await a.getHeader().catch((e: unknown) => {
      if (e instanceof ArchiveMissing) return null;
      throw e;
    });
    if (!h) return null;
    const type = TYPE_NAMES[h.tileType];
    if (!type) return null;
    const meta = (await a.getMetadata().catch(() => null)) as { encoding?: unknown; strata_window?: unknown; strata_window_tiles?: unknown } | null;
    const encoding = meta?.encoding === "mapbox" || meta?.encoding === "terrarium" ? meta.encoding : undefined;
    return {
      ...(encoding ? { encoding } : {}),
      ...(meta?.strata_window === "1" || meta?.strata_window === 1 ? { window: true } : {}),
      ...(meta?.strata_window_tiles && typeof meta.strata_window_tiles === "object" ? { windowTiles: meta.strata_window_tiles as NonNullable<TilesetInfo["windowTiles"]> } : {}),
      tileset,
      type,
      minzoom: h.minZoom,
      maxzoom: h.maxZoom,
      bounds: [h.minLon, h.minLat, h.maxLon, h.maxLat],
      center: [h.centerLon, h.centerLat, h.centerZoom],
    };
  }

  async getTile(tileset: string, z: number, x: number, y: number): Promise<Uint8Array | null> {
    const a = this.archive(tileset);
    if (!a) return null;
    // PMTiles decompresses the tile by the header's tile compression.
    const t = await a.getZxy(z, x, y).catch((e: unknown) => {
      if (e instanceof ArchiveMissing) return null;
      throw e;
    });
    if (!t) return null;
    return new Uint8Array(t.data);
  }
}
