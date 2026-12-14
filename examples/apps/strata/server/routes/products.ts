// The AOI products: the COG of a lease (its elevation, its aerial photo) as a download. The file is never named by the client. A request names a lease and a
// kind (`/api/products/hero/dem`); the route finds that pair in the `aoi_products` table and streams the file the table names, from the Volume, as the app.
// A path that is not the table's, or that the table holds outside the products Volume, is never opened. GET only: it changes nothing, and it is not recorded
// (the bytes stay live, as the tiles of the Volume do).
import { Readable } from "node:stream";
import type express from "express";
import { HttpError, sendError } from "../http.js";
import { appCaches } from "../cache/registry.js";
import type { SqlRunner } from "../sql/runner.js";

/** A lease name and a product kind in a URL: lower-case words, nothing else. They are looked up, never joined into a path. */
export const PRODUCT_NAME = /^[a-z][a-z0-9_]{0,31}$/;
/** What a product path of the table must be: a file of the products Volume, `/Volumes/<catalog>/<schema>/products/<lease>/<kind>.tif`, in plain segments. */
export const PRODUCT_PATH = /^\/Volumes\/[A-Za-z0-9_-]+\/[A-Za-z0-9_-]+\/products\/[a-z][a-z0-9_]{0,31}\/[a-z][a-z0-9_]{0,31}\.tif$/;
const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$/;

export interface ProductRow {
  aoi: string;
  kind: string;
  /** The Volume path the table holds. */
  path: string;
  bytes: number | null;
}

/** The products the table lists. */
export type ProductTable = (signal?: AbortSignal) => Promise<ProductRow[]>;

/** Where the bytes come from: the Volume's Files API, or a stand-in in a fixture run. */
export interface ProductSource {
  open(path: string, signal?: AbortSignal): Promise<{ body: Readable; length: number | null }>;
  /** The size of the file and nothing more: a HEAD never pulls the bytes. */
  head(path: string, signal?: AbortSignal): Promise<{ length: number | null }>;
}

export interface ProductsDeps {
  table: ProductTable;
  source: ProductSource;
  /** The folder the files must be in, `/Volumes/<catalog>/<schema>/products/`: the schema is the app's own, so a row cannot reach into another. */
  root?: string;
}

/** The table of products on a SQL runner (`schema` is `catalog.schema`), read once a minute: it is a handful of rows. */
export function sqlProductTable(runner: SqlRunner, schema: string, ttlMs = 60_000, now: () => number = () => Date.now()): ProductTable {
  if (!IDENT.test(schema)) throw new Error(`schema "${schema}" is not a plain name`);
  let held: { at: number; rows: Promise<ProductRow[]> } | null = null;
  appCaches.register("products.table", "the aoi_products table that names each lease's downloads (kept a minute)", () => {
    const n = held ? 1 : 0;
    held = null;
    return n;
  });
  return (signal) => {
    if (held && now() - held.at < ttlMs) return held.rows;
    // strata:snippet products-sql
    const rows = runner.run(`SELECT aoi_name, kind, path, bytes FROM ${schema}.aoi_products`, [], signal).then((r) =>
      r.rows.map((x) => ({ aoi: String(x.aoi_name), kind: String(x.kind), path: String(x.path), bytes: x.bytes === null || x.bytes === undefined ? null : Number(x.bytes) })),
    );
    // strata:end
    held = { at: now(), rows };
    rows.catch(() => {
      held = null;
    });
    return rows;
  };
}

export interface FilesApiAuth {
  host: string;
  authHeaders: () => Promise<Headers>;
  fetch?: typeof fetch;
}

function lengthOf(res: Response): number | null {
  const len = Number(res.headers.get("content-length"));
  return Number.isFinite(len) && len > 0 ? len : null;
}

/** Streams a Volume file with the Files API as the app's own identity: the bytes are passed on as they arrive, never held whole. */
export function filesApiSource(cfg: FilesApiAuth): ProductSource {
  return {
    async open(path, signal) {
      const doFetch = cfg.fetch ?? fetch;
      const res = await doFetch(`${cfg.host.replace(/\/$/, "")}/api/2.0/fs/files${encodeURI(path)}`, { headers: await cfg.authHeaders(), signal });
      if (res.status === 404) throw new HttpError("the file the table names is not on the Volume", 404);
      if (!res.ok || !res.body) throw new HttpError(`the Volume answered ${res.status}`, 502);
      return { body: Readable.fromWeb(res.body as never), length: lengthOf(res) };
    },
    async head(path, signal) {
      const doFetch = cfg.fetch ?? fetch;
      const res = await doFetch(`${cfg.host.replace(/\/$/, "")}/api/2.0/fs/files${encodeURI(path)}`, { method: "HEAD", headers: await cfg.authHeaders(), signal });
      if (res.status === 404) throw new HttpError("the file the table names is not on the Volume", 404);
      if (!res.ok) throw new HttpError(`the Volume answered ${res.status}`, 502);
      return { length: lengthOf(res) };
    },
  };
}

export interface Products {
  /** The row of the table for a lease and a kind: null when there is none. Throws 400 for a name that is not a plain word. */
  find(aoi: string, kind: string, signal?: AbortSignal): Promise<ProductRow | null>;
  open(row: ProductRow, signal?: AbortSignal): Promise<{ body: Readable; length: number | null }>;
  /** What a HEAD says: the file is there and how big it is, without reading it. */
  head(row: ProductRow, signal?: AbortSignal): Promise<{ length: number | null }>;
}

/** Whether a row may be opened: its path is a file of the products Volume, in the app's own folder, and it is the very file of its lease and kind. */
export function openable(row: ProductRow, root?: string): boolean {
  return PRODUCT_PATH.test(row.path) && row.path.endsWith(`/products/${row.aoi}/${row.kind}.tif`) && (root === undefined || row.path.startsWith(root));
}

export function makeProducts(deps: ProductsDeps): Products {
  return {
    async find(aoi, kind, signal) {
      if (!PRODUCT_NAME.test(aoi) || !PRODUCT_NAME.test(kind)) throw new HttpError("a product is named by a lease and a kind, in lower-case words", 400);
      const rows = await deps.table(signal);
      return rows.find((r) => r.aoi === aoi && r.kind === kind) ?? null;
    },
    async open(row, signal) {
      // Whatever the table holds, only the file of that lease and kind, in the products Volume, is opened.
      if (!openable(row, deps.root)) throw new HttpError("the table names a file outside the products Volume: it is not opened", 403);
      return deps.source.open(row.path, signal);
    },
    async head(row, signal) {
      if (!openable(row, deps.root)) throw new HttpError("the table names a file outside the products Volume: it is not opened", 403);
      return deps.source.head(row.path, signal);
    },
  };
}

export function registerProductRoutes(app: express.Application, products: Products): void {
  // A HEAD answers whether the download would work, and how big it is: the card asks before it offers a link. It reads no bytes.
  app.head("/api/products/:aoi/:kind", async (req, res) => {
    const ac = new AbortController();
    res.on("close", () => ac.abort());
    try {
      const row = await products.find(req.params.aoi, req.params.kind, ac.signal);
      if (!row) throw new HttpError("no such product", 404);
      const { length } = await products.head(row, ac.signal);
      res.status(200);
      res.setHeader("Content-Type", "image/tiff");
      res.setHeader("Cache-Control", "private, no-store");
      if (length !== null) res.setHeader("Content-Length", String(length));
      res.end();
    } catch (e) {
      sendError(res, e);
    }
  });
  app.get("/api/products/:aoi/:kind", async (req, res) => {
    const ac = new AbortController();
    res.on("close", () => {
      if (!res.writableEnded) ac.abort();
    });
    try {
      const row = await products.find(req.params.aoi, req.params.kind, ac.signal);
      if (!row) throw new HttpError("no such product", 404);
      const { body, length } = await products.open(row, ac.signal);
      res.status(200);
      res.setHeader("Content-Type", "image/tiff");
      // The name is built from the two checked words, not from the path of the table.
      res.setHeader("Content-Disposition", `attachment; filename="${row.aoi}_${row.kind}.tif"`);
      res.setHeader("Cache-Control", "private, no-store");
      if (length !== null) res.setHeader("Content-Length", String(length));
      res.on("close", () => body.destroy());
      body.on("error", () => res.destroy());
      body.pipe(res);
    } catch (e) {
      if (res.headersSent) return res.destroy();
      sendError(res, e);
    }
  });
}
