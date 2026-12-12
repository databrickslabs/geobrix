import type express from "express";
import type { PmtilesVolume } from "../tiles/pmtilesVolume.js";

const TILESET = /^[a-z0-9_]+$/;

/**
 * Serves a tileset's PMTiles archive with HTTP range requests, so the map's pmtiles protocol reads the
 * Volume copy directly: the header, one directory, then the tiles in view.
 * The archive size is not known up front, so the reply states `*` for the total length.
 */
export function registerPmtilesRange(app: express.Application, volume: PmtilesVolume): void {
  app.get("/api/pmtiles/:file", async (req, res) => {
    const m = /^([a-z0-9_]+)\.pmtiles$/.exec(req.params.file);
    const source = m && TILESET.test(m[1]) ? volume.source(m[1]) : null;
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
      const { data } = await source.getBytes(start, length);
      res.status(206);
      res.setHeader("Content-Type", "application/octet-stream");
      res.setHeader("Accept-Ranges", "bytes");
      res.setHeader("Content-Range", `bytes ${start}-${start + data.byteLength - 1}/*`);
      res.setHeader("Cache-Control", "private, max-age=60");
      res.end(Buffer.from(data));
    } catch (e) {
      console.error("[pmtiles]", e instanceof Error ? e.message : e);
      res.status(502).end();
    }
  });
}
