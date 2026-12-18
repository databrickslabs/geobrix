// The range reads of a PMTiles archive, kept and shared. The map asks the same header, directories and popular tiles again and again, from every browser that has the
// app open, and each ask was a Files API call of its own. A read is kept by archive version (the file's own `last-modified` and size), so a republished archive is
// never served from the old bytes: the version is looked at again every `versionTtlMs`, and a new one starts a new set of entries.
import { createHash } from "node:crypto";
import type { RangeResponse, Source } from "pmtiles";
import { currentPriority, rankOf } from "./priority.js";

/** The archive does not exist: the tileset is unknown, which is not an error of the source. */
export class ArchiveMissing extends Error {}

export interface ArchiveVersion {
  /** A strong validator that names these bytes (quotes included): the same for every range of the archive. */
  etag: string;
  /** The archive's size in bytes. */
  total: number;
}

/** A source that can say which version of the archive it reads. */
export interface VersionedSource extends Source {
  version?(signal?: AbortSignal): Promise<ArchiveVersion>;
}

/** The validator of a file from what identifies its bytes: when it was last written and how long it is. */
export function etagOf(lastModified: string, size: number): string {
  return `"${createHash("sha1").update(`${lastModified}|${size}`).digest("hex").slice(0, 20)}"`;
}

export interface RangeCacheOptions {
  /** How long an entry is kept at most: the same bound as the archive's header (a rebuilt tileset shows up within it). */
  ttlMs: number;
  /** How long a version is trusted before the archive is looked at again. */
  versionTtlMs?: number;
  maxBytes?: number;
  now?: () => number;
}

const MAX_ENTRY_BYTES = 8 * 1024 * 1024;
/** The bytes of ranges kept for one archive unless `maxBytes` says otherwise; the oldest go first. */
export const RANGE_CACHE_BYTES = 64 * 1024 * 1024;

export class CachedSource implements Source {
  private entries = new Map<string, { data: ArrayBuffer; at: number; offset: number }>();
  /** Where the archive's tile data begins, from the header the first read returned; the header and the directories lie before it. Null until a header is read. */
  private tileDataOffset: number | null = null;
  private bytes = 0;
  private inflight = new Map<string, Promise<ArrayBuffer>>();
  private known: { v: ArchiveVersion | null; at: number } | null = null;
  private asking: Promise<ArchiveVersion | null> | null = null;
  /** How many reads went to the archive, for the log and the tests. */
  reads = 0;

  constructor(
    private inner: VersionedSource,
    private opt: RangeCacheOptions,
  ) {}

  getKey(): string {
    return this.inner.getKey();
  }

  private get now(): number {
    return (this.opt.now ?? Date.now)();
  }

  /** The version of the archive now, looked at once for every `versionTtlMs`; null when the source cannot say. */
  async version(signal?: AbortSignal): Promise<ArchiveVersion | null> {
    if (!this.inner.version) return null;
    if (this.known && this.now - this.known.at < (this.opt.versionTtlMs ?? 30_000)) return this.known.v;
    if (!this.asking) {
      this.asking = this.inner.version(signal).then(
        (v) => {
          this.known = { v, at: this.now };
          this.asking = null;
          return v;
        },
        (e) => {
          this.asking = null;
          throw e;
        },
      );
    }
    return this.asking;
  }

  async getBytes(offset: number, length: number, signal?: AbortSignal): Promise<RangeResponse> {
    // A version that cannot be had (the archive could not be looked at) is not a reason to refuse a read: it is read, and kept for the time-to-live alone.
    const v = await this.version(signal).catch((e: unknown) => {
      if (e instanceof ArchiveMissing) throw e;
      return null;
    });
    const key = `${v?.etag ?? ""}|${offset}|${length}`;
    const held = this.entries.get(key);
    if (held && this.now - held.at < this.opt.ttlMs) {
      this.entries.delete(key);
      this.entries.set(key, held);
      return { data: held.data, etag: v?.etag };
    }
    let p = this.inflight.get(key);
    if (!p) {
      p = this.inner.getBytes(offset, length).then((r) => {
        this.reads++;
        if (offset === 0) this.learnHeader(r.data);
        return r.data;
      });
      this.inflight.set(key, p);
      const done = () => this.inflight.delete(key);
      p.then(done, done);
      void p.then((data) => this.keep(key, data, offset), () => undefined);
    }
    return { data: await p, etag: v?.etag };
  }

  /** Reads a range from the archive whatever is kept, and keeps it afresh: what a warm-up does before the kept copy expires. */
  async refresh(offset: number, length: number): Promise<void> {
    this.known = null;
    const v = await this.version().catch((e: unknown) => {
      if (e instanceof ArchiveMissing) throw e;
      return null;
    });
    const r = await this.inner.getBytes(offset, length);
    this.reads++;
    if (offset === 0) this.learnHeader(r.data);
    this.keep(`${v?.etag ?? ""}|${offset}|${length}`, r.data, offset);
  }

  /** The tile data offset of a PMTiles v3 header (bytes 56 to 63, little-endian), from the bytes of a read at offset 0. */
  private learnHeader(data: ArrayBuffer): void {
    if (data.byteLength < 64 || Buffer.from(data, 0, 7).toString("latin1") !== "PMTiles" || new DataView(data).getUint8(7) !== 3) return;
    this.tileDataOffset = Number(new DataView(data).getBigUint64(56, true));
  }

  /**
   * Drops the kept tile bytes and keeps the header and the directories. Returns how many ranges went. Before the header has been read nothing says where the tiles
   * begin, so every range goes. This is what a change of serving system asks of the Volume: the next tile is read from it, and the reader's directories stay.
   */
  dropTiles(): number {
    let n = 0;
    for (const [k, e] of [...this.entries]) {
      if (this.tileDataOffset !== null && e.offset < this.tileDataOffset) continue;
      this.entries.delete(k);
      this.bytes -= e.data.byteLength;
      n++;
    }
    return n;
  }

  /** Drops the kept ranges and the version, so the next read asks the archive again. Returns how many ranges were kept. A read already on its way still lands. */
  clear(): number {
    const n = this.entries.size;
    this.entries.clear();
    this.bytes = 0;
    this.tileDataOffset = null;
    this.known = null;
    this.asking = null;
    return n;
  }

  private keep(key: string, data: ArrayBuffer, offset: number): void {
    if (data.byteLength > MAX_ENTRY_BYTES) return;
    const old = this.entries.get(key);
    if (old) this.bytes -= old.data.byteLength;
    this.entries.delete(key);
    this.entries.set(key, { data, at: this.now, offset });
    this.bytes += data.byteLength;
    const cap = this.opt.maxBytes ?? RANGE_CACHE_BYTES;
    for (const [k, e] of this.entries) {
      if (this.bytes <= cap) break;
      this.entries.delete(k);
      this.bytes -= e.data.byteLength;
    }
  }
}

/**
 * Runs at most `limit` calls at a time; the rest wait their turn. The turn goes to the call of the most wanted priority (see priority.ts, taken from the
 * request being served), the earliest first among equals; a call that has waited `agingMs` counts as the most wanted, so none is starved.
 */
export class Limiter {
  private active = 0;
  private waiting: { go: () => void; rank: number; since: number }[] = [];
  constructor(private limit: number, private agingMs = 300, private now: () => number = () => Date.now()) {}
  async run<T>(fn: () => Promise<T>): Promise<T> {
    if (this.active >= this.limit) await new Promise<void>((go) => this.waiting.push({ go, rank: rankOf(currentPriority()), since: this.now() }));
    this.active++;
    try {
      return await fn();
    } finally {
      this.active--;
      this.next();
    }
  }
  private next(): void {
    if (this.waiting.length === 0) return;
    const t = this.now();
    const eff = (w: { rank: number; since: number }) => (t - w.since >= this.agingMs ? 0 : w.rank);
    let best = 0;
    for (let i = 1; i < this.waiting.length; i++) if (eff(this.waiting[i]) < eff(this.waiting[best])) best = i;
    this.waiting.splice(best, 1)[0].go();
  }
}
