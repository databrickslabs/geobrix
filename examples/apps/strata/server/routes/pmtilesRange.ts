import type express from "express";
import type { PmtilesVolume } from "../tiles/pmtilesVolume.js";
import { ArchiveMissing, type CachedSource } from "../tiles/rangeCache.js";
import { parsePriority, priorityContext, PRIORITY_HEADER } from "../tiles/priority.js";

const TILESET = /^[a-z0-9_]+$/;

/** How long a browser may keep a range without asking: the same bound as the server's own hold of an archive, so a rebuilt tileset shows up within it. */
export const RANGE_MAX_AGE_S = 600;

/**
 * Serves a tileset's PMTiles archive with HTTP range requests, so the map's pmtiles protocol reads the
 * Volume copy directly: the header, one directory, then the tiles in view.
 *
 * Every range of an archive carries the archive's own validator as its ETag (its last-modified time and size, hashed), so the pmtiles reader in the browser can tell a
 * republished archive from the one it opened, and a browser that holds a range asks "has it changed" and gets a 304 without a read of the Volume. The ranges are kept
 * on the server by that version, so a room of browsers reads the Volume once for each header, directory and tile.
 */
export function registerPmtilesRange(app: express.Application, volume: PmtilesVolume): void {
  // A tile series: its root, and the archive of one of its steps (`<series>/<token>.pmtiles`).
  app.get("/api/pmtiles/:series/series.json", async (req, res) => {
    const source = volume.seriesFile(req.params.series, "series.json");
    if (!source) return void res.status(404).end();
    try {
      const version = await source.version();
      if (!version) throw new Error("the size of series.json cannot be had");
      const { data } = await source.getBytes(0, version.total);
      res.setHeader("Cache-Control", `private, max-age=${RANGE_MAX_AGE_S}`);
      res.type("application/json").end(Buffer.from(data));
    } catch (e) {
      if (!(e instanceof ArchiveMissing)) console.error("[pmtiles]", e instanceof Error ? e.message : e);
      res.status(e instanceof ArchiveMissing ? 404 : 502).end();
    }
  });
  app.get("/api/pmtiles/:series/:file", (req, res) => serve(volume.seriesFile(req.params.series, req.params.file), req, res));
  app.get("/api/pmtiles/:file", async (req, res) => {
    const m = /^([a-z0-9_]+)\.pmtiles$/.exec(req.params.file);
    await serve(m && TILESET.test(m[1]) ? volume.source(m[1]) : null, req, res);
  });
}

/** One range of an archive, with its validator; `source` is null for a name that is not an archive. */
async function serve(source: CachedSource | null, req: express.Request, res: express.Response): Promise<void> {
  const range = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range ?? "");
  if (!source || !range) {
    res.status(source ? 416 : 404).end();
    return;
  }
  const start = Number(range[1]);
  const length = Number(range[2]) - start + 1;
  if (!(length > 0) || length > 16 * 1024 * 1024) {
    res.status(416).end();
    return;
  }
  try {
    const version = await source.version().catch((e: unknown) => {
      if (e instanceof ArchiveMissing) throw e;
      return null;
    });
    res.setHeader("Cache-Control", `private, max-age=${RANGE_MAX_AGE_S}`);
    if (version) {
      res.setHeader("ETag", version.etag);
      if (req.headers["if-none-match"]?.split(",").some((t) => t.trim() === version.etag)) {
        res.status(304).end();
        return;
      }
    }
    // The page says how soon it wants the tile this range is of; the Volume's queue of reads serves the tiles in view first.
    const { data } = await priorityContext.run(parsePriority(req.get(PRIORITY_HEADER)), () => source.getBytes(start, length));
    res.status(206);
    res.setHeader("Content-Type", "application/octet-stream");
    res.setHeader("Accept-Ranges", "bytes");
    res.setHeader("Content-Range", `bytes ${start}-${start + data.byteLength - 1}/${version?.total ?? "*"}`);
    res.end(Buffer.from(data));
  } catch (e) {
    if (e instanceof ArchiveMissing) {
      res.removeHeader("Cache-Control");
      res.status(404).end();
      return;
    }
    console.error("[pmtiles]", e instanceof Error ? e.message : e);
    res.removeHeader("Cache-Control");
    res.removeHeader("ETag");
    res.status(502).end();
  }

}
