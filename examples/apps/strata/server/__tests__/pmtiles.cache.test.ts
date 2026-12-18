import { mkdtempSync, writeFileSync, utimesSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import { afterEach, describe, expect, test } from "vitest";
import { registerPmtilesRange, RANGE_MAX_AGE_S } from "../routes/pmtilesRange";
import { FileSource, FilesApiSource, PmtilesVolume } from "../tiles/pmtilesVolume";
import { ArchiveMissing, CachedSource, etagOf, type VersionedSource } from "../tiles/rangeCache";

const servers: { close(): void }[] = [];
afterEach(() => servers.splice(0).forEach((s) => s.close()));

/** An archive in memory whose version and bytes can be changed (a republish), counting the reads that reach it. */
function archive(bytes: number[]) {
  const a: { bytes: number[]; stamp: string; reads: number; heads: number; src: VersionedSource } = {
    bytes,
    stamp: "v1",
    reads: 0,
    heads: 0,
    src: {
      getKey: () => "mem",
      version: async () => (a.heads++, { etag: etagOf(a.stamp, a.bytes.length), total: a.bytes.length }),
      getBytes: async (offset: number, length: number) => {
        a.reads++;
        return { data: new Uint8Array(a.bytes.slice(offset, offset + length)).buffer };
      },
    },
  };
  return a;
}
const u8 = (d: ArrayBuffer) => [...new Uint8Array(d)];

describe("the kept ranges of an archive", () => {
  test("a range asked again, by one browser or many at once, is read from the archive once", async () => {
    const a = archive([0, 1, 2, 3, 4, 5, 6, 7]);
    const c = new CachedSource(a.src, { ttlMs: 600_000 });
    const [x, y, z] = await Promise.all([c.getBytes(2, 3), c.getBytes(2, 3), c.getBytes(2, 3)]);
    expect(u8(x.data)).toEqual([2, 3, 4]);
    expect(u8(y.data)).toEqual([2, 3, 4]);
    expect(z.etag).toBe(etagOf("v1", 8));
    await c.getBytes(2, 3);
    expect(a.reads).toBe(1);
    await c.getBytes(0, 3);
    expect(a.reads).toBe(2);
  });

  test("the version is looked at once for 30 s, not for every range", async () => {
    let t = 0;
    const a = archive([1, 2, 3, 4]);
    const c = new CachedSource(a.src, { ttlMs: 600_000, now: () => t });
    await c.getBytes(0, 1);
    await c.getBytes(1, 1);
    await c.getBytes(2, 1);
    expect(a.heads).toBe(1);
    t = 31_000;
    await c.getBytes(3, 1);
    expect(a.heads).toBe(2);
  });

  test("a republished archive is never served from the old bytes: the new version starts a new set", async () => {
    let t = 0;
    const a = archive([1, 1, 1, 1]);
    const c = new CachedSource(a.src, { ttlMs: 600_000, now: () => t });
    expect(u8((await c.getBytes(0, 4)).data)).toEqual([1, 1, 1, 1]);
    a.bytes = [2, 2, 2, 2];
    a.stamp = "v2";
    // Inside the 30 s the old version still stands, as a whole (header and tiles alike).
    expect(u8((await c.getBytes(0, 4)).data)).toEqual([1, 1, 1, 1]);
    t = 31_000;
    const fresh = await c.getBytes(0, 4);
    expect(u8(fresh.data)).toEqual([2, 2, 2, 2]);
    expect(fresh.etag).toBe(etagOf("v2", 4));
  });

  test("an entry older than the time-to-live is read again, and the cache is bounded by bytes", async () => {
    let t = 0;
    const a = archive(Array.from({ length: 100 }, (_v, i) => i));
    const c = new CachedSource(a.src, { ttlMs: 1000, versionTtlMs: 10_000_000, now: () => t, maxBytes: 25 });
    await c.getBytes(0, 10);
    t = 1500;
    await c.getBytes(0, 10);
    expect(a.reads).toBe(2);
    await c.getBytes(10, 10);
    await c.getBytes(20, 10);
    await c.getBytes(0, 10);
    expect(a.reads).toBe(5);
  });

  test("a version that cannot be had does not stop a read, and a missing archive is the missing archive", async () => {
    const a = archive([5, 6, 7]);
    a.src.version = async () => {
      throw new Error("Files API 500");
    };
    expect(u8((await new CachedSource(a.src, { ttlMs: 1000 }).getBytes(1, 2)).data)).toEqual([6, 7]);
    a.src.version = async () => {
      throw new ArchiveMissing("x");
    };
    await expect(new CachedSource(a.src, { ttlMs: 1000 }).getBytes(0, 1)).rejects.toThrow(ArchiveMissing);
  });

  test("the volume keeps one source for each tileset, so the header and every range are shared", () => {
    const v = new PmtilesVolume(() => archive([1]).src, 1000);
    expect(v.source("a")).toBe(v.source("a"));
    expect(v.source("a")).not.toBe(v.source("b"));
    expect(v.source("../x")).toBeNull();
  });
});

describe("the Files API read", () => {
  const cfg = (responses: (Response | Error)[], calls: { method?: string }[] = []) => ({
    host: "https://h.invalid",
    authHeaders: async () => new Headers(),
    sleep: async () => undefined,
    fetch: (async (_u: string, init: RequestInit) => {
      calls.push({ method: init.method });
      const r = responses.shift()!;
      if (r instanceof Error) throw r;
      return r;
    }) as never,
  });

  test("a busy answer (429, 502, 503, 504) is tried again, three tries in all; a 403 is not", async () => {
    for (const status of [429, 502, 503, 504]) {
      const calls: { method?: string }[] = [];
      const src = new FilesApiSource(cfg([new Response("", { status }), new Response("", { status }), new Response(new Uint8Array([1, 2]), { status: 206 })], calls), "/Volumes/c/s/v/a.pmtiles");
      expect([...new Uint8Array((await src.getBytes(0, 2)).data)], String(status)).toEqual([1, 2]);
      expect(calls).toHaveLength(3);
    }
    const calls: { method?: string }[] = [];
    await expect(new FilesApiSource(cfg([new Response("", { status: 403 })], calls), "/Volumes/c/s/v/a.pmtiles").getBytes(0, 2)).rejects.toThrow(/403/);
    expect(calls).toHaveLength(1);
    const busy = [new Response("", { status: 502 }), new Response("", { status: 502 }), new Response("", { status: 502 })];
    await expect(new FilesApiSource(cfg(busy), "/Volumes/c/s/v/a.pmtiles").getBytes(0, 2)).rejects.toThrow(/502/);
  });

  test("its version is the file's last-modified time and size, from a HEAD", async () => {
    const calls: { method?: string }[] = [];
    const head = (lm: string, size: number) => new Response(null, { status: 200, headers: { "last-modified": lm, "content-length": String(size) } });
    const src = new FilesApiSource(cfg([head("Sun, 13 Dec 2026 08:56:16 GMT", 100), head("Mon, 14 Dec 2026 01:00:00 GMT", 100)], calls), "/Volumes/c/s/v/a.pmtiles");
    const v1 = await src.version();
    const v2 = await src.version();
    expect(calls.map((c) => c.method)).toEqual(["HEAD", "HEAD"]);
    expect(v1).toEqual({ etag: etagOf("Sun, 13 Dec 2026 08:56:16 GMT", 100), total: 100 });
    expect(v2.etag).not.toBe(v1.etag);
    await expect(new FilesApiSource(cfg([new Response("", { status: 404 })]), "/Volumes/c/s/v/a.pmtiles").version()).rejects.toThrow(ArchiveMissing);
  });
});

describe("the range route", () => {
  function setup() {
    const dir = mkdtempSync(path.join(tmpdir(), "pm-"));
    const file = path.join(dir, "demo.pmtiles");
    writeFileSync(file, Buffer.from(Array.from({ length: 64 }, (_v, i) => i)));
    const volume = PmtilesVolume.fromDir(dir);
    const app = express();
    registerPmtilesRange(app, volume);
    const server = app.listen(0);
    servers.push(server);
    const base = `http://localhost:${(server.address() as AddressInfo).port}`;
    return { file, base, volume };
  }
  const get = (base: string, name: string, range: string | null, extra: Record<string, string> = {}) => fetch(`${base}/api/pmtiles/${name}.pmtiles`, { headers: { ...(range ? { Range: range } : {}), ...extra } });

  test("a range has the archive's ETag, a ten-minute private Cache-Control and the real total", async () => {
    const { base } = setup();
    const res = await get(base, "demo", "bytes=4-7");
    expect(res.status).toBe(206);
    expect([...new Uint8Array(await res.arrayBuffer())]).toEqual([4, 5, 6, 7]);
    expect(res.headers.get("cache-control")).toBe(`private, max-age=${RANGE_MAX_AGE_S}`);
    expect(res.headers.get("etag")).toMatch(/^"[0-9a-f]{20}"$/);
    expect(res.headers.get("content-range")).toBe("bytes 4-7/64");
    // The same validator on every range of the one archive: the reader checks the tiles against the header with it.
    expect((await get(base, "demo", "bytes=0-3")).headers.get("etag")).toBe(res.headers.get("etag"));
  });

  test("a browser that holds the range and asks if it changed gets a 304 with no read of the archive", async () => {
    const { base, volume } = setup();
    const first = await get(base, "demo", "bytes=0-3");
    const etag = first.headers.get("etag")!;
    const reads = () => volume.source("demo")!["reads" as never] as number;
    const before = reads();
    const again = await get(base, "demo", "bytes=8-11", { "If-None-Match": etag });
    expect(again.status).toBe(304);
    expect(reads()).toBe(before);
    expect((await get(base, "demo", "bytes=8-11", { "If-None-Match": '"other"' })).status).toBe(206);
  });

  test("a republished archive has a new ETag after the version is looked at again, so nothing stale is served as current", async () => {
    const dir = mkdtempSync(path.join(tmpdir(), "pm-"));
    const file = path.join(dir, "demo.pmtiles");
    writeFileSync(file, Buffer.from([1, 1, 1, 1]));
    let t = 0;
    const volume = new PmtilesVolume((name) => new FileSource(path.join(dir, `${name}.pmtiles`)), 600_000, () => t);
    const app = express();
    registerPmtilesRange(app, volume);
    const server = app.listen(0);
    servers.push(server);
    const base = `http://localhost:${(server.address() as AddressInfo).port}`;
    const a = await get(base, "demo", "bytes=0-3");
    const etagA = a.headers.get("etag");
    writeFileSync(file, Buffer.from([2, 2, 2, 2, 2]));
    utimesSync(file, new Date(), new Date(Date.now() + 5000));
    t = 31_000;
    const b = await get(base, "demo", "bytes=0-3");
    expect(b.headers.get("etag")).not.toBe(etagA);
    expect([...new Uint8Array(await b.arrayBuffer())]).toEqual([2, 2, 2, 2]);
  });

  test("an unknown archive is a 404 with no cache headers, a bad range a 416", async () => {
    const { base } = setup();
    const gone = await get(base, "nothing", "bytes=0-3");
    expect(gone.status).toBe(404);
    expect(gone.headers.get("cache-control")).toBeNull();
    expect((await get(base, "demo", null)).status).toBe(416);
    expect((await get(base, "demo", "bytes=9-3")).status).toBe(416);
  });
});
