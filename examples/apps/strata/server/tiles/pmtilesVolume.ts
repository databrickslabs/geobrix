import { open } from "node:fs/promises";
import path from "node:path";
import { PMTiles, TileType as PmTileType, type RangeResponse, type Source } from "pmtiles";
import type { TilesetInfo, TileType, TileVolume } from "./types.js";

const TILESET = /^[a-z0-9_]+$/;
export const TTL_MS = 10 * 60 * 1000;

/** The archive does not exist: the tileset is unknown, which is not an error of the source. */
export class ArchiveMissing extends Error {}

/** A PMTiles archive on the local disk, read with positioned reads (fixtures and local runs). */
export class FileSource implements Source {
  constructor(private file: string) {}
  getKey(): string {
    return this.file;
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
}

/**
 * A PMTiles archive on a Unity Catalog Volume, read with HTTP range requests on the Files API.
 * The archive is never downloaded whole: PMTiles asks for the header, a directory, then one tile.
 */
export class FilesApiSource implements Source {
  constructor(private cfg: FilesApiConfig, private volumePath: string) {}
  getKey(): string {
    return this.volumePath;
  }
  async getBytes(offset: number, length: number, signal?: AbortSignal): Promise<RangeResponse> {
    const doFetch = this.cfg.fetch ?? fetch;
    const headers = await this.cfg.authHeaders();
    headers.set("Range", `bytes=${offset}-${offset + length - 1}`);
    const url = `${this.cfg.host.replace(/\/$/, "")}/api/2.0/fs/files${encodeURI(this.volumePath)}`;
    const res = await doFetch(url, { headers, signal });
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

/** A folder of `<tileset>.pmtiles` archives, one source per tileset. */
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
  ) {}

  /** Archives in a local folder. */
  static fromDir(dir: string): PmtilesVolume {
    return new PmtilesVolume((t) => new FileSource(path.join(dir, `${t}.pmtiles`)));
  }

  /** Archives in a Volume folder, read through the Files API. */
  static fromVolume(cfg: FilesApiConfig, volumeDir: string): PmtilesVolume {
    const dir = volumeDir.replace(/\/$/, "");
    return new PmtilesVolume((t) => new FilesApiSource(cfg, `${dir}/${t}.pmtiles`));
  }

  /** The raw source of an archive, for the range route. */
  source(tileset: string): Source | null {
    return TILESET.test(tileset) ? this.sourceFor(tileset) : null;
  }

  private archive(tileset: string): PMTiles | null {
    if (!TILESET.test(tileset)) return null;
    const held = this.archives.get(tileset);
    if (held && this.now() - held.at < this.ttlMs) return held.archive;
    const src = this.sourceFor(tileset);
    if (!src) return null;
    const archive = new PMTiles(src);
    this.archives.set(tileset, { at: this.now(), archive });
    return archive;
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
    const meta = (await a.getMetadata().catch(() => null)) as { encoding?: unknown; strata_window?: unknown } | null;
    const encoding = meta?.encoding === "mapbox" || meta?.encoding === "terrarium" ? meta.encoding : undefined;
    return {
      ...(encoding ? { encoding } : {}),
      ...(meta?.strata_window === "1" || meta?.strata_window === 1 ? { window: true } : {}),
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
