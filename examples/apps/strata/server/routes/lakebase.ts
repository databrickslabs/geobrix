// Act 4, the third engine: Lakebase. A saved AOI is a row in a Postgres table, and PostGIS answers a spatial question about it.
//
// The synced wells table carries WKB (a synced table cannot hold GEOMETRY), so the geometry is rebuilt in the query
// with the same expression the table's GiST index is built on. Every value goes in as a bind parameter.
import type express from "express";
import { validateSavedAoi } from "../aoi.js";
import { HttpError, sendError } from "../http.js";
import { readOnlyError } from "../mode.js";

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/;
const MAX_NAME = 120;
const MAX_NOTE = 2000;

/** The slice of a pg pool the routes use: AppKit's Lakebase plugin has it, and so does `pg`. */
export interface PgLike {
  query(text: string, values?: unknown[]): Promise<{ rows: Record<string, unknown>[] }>;
}

export interface LakebaseDeps {
  /** Null when the app has no Lakebase connection: every call answers 503. */
  pg: PgLike | null;
  /** The synced wells table (WKB). */
  wellsTable?: string;
  /** Its WKB column. */
  wkbColumn?: string;
  /** The Postgres schema of saved_aoi and the synced tables: public under a Lakebase catalog, else the bundle's lakebase_schema. */
  schema?: string;
  now?: () => number;
  /** A read-only local live run: saving an AOI is refused here, behind the route guard. */
  readOnly?: boolean;
}

export interface SaveAoiRequest {
  name: string;
  note?: string;
  wkt: string;
}

export interface Lakebase {
  saveAoi(req: SaveAoiRequest): Promise<{ id: number }>;
  listAois(): Promise<Record<string, unknown>[]>;
  postgis(req: { aoi_id: number }): Promise<{ count: number; ms: number }>;
}

/** What the database says, as what the presenter should read. */
function explain(e: unknown): HttpError {
  if (e instanceof HttpError) return e;
  const code = (e as { code?: string } | null)?.code;
  const msg = e instanceof Error ? e.message : String(e);
  if (code === "42P01") return new HttpError(`a Lakebase table is missing: ${msg}. The serving task creates saved_aoi and the synced wells table`, 503);
  if (code === "42501") return new HttpError(`the app is not allowed to do that in Lakebase (${msg})`, 503);
  return new HttpError(`Lakebase: ${msg}`, 502);
}

export function makeLakebase(deps: LakebaseDeps): Lakebase {
  // the Postgres schema (named pgs, not schema: the grant test reads `schema}.<name>` as a Unity Catalog object)
  const pgs = deps.schema ?? "public";
  if (!IDENT.test(pgs)) throw new Error(`schema "${pgs}" is not a plain name`);
  const named = deps.wellsTable ?? "wells_sync";
  if (!IDENT.test(named)) throw new Error(`wells table "${named}" is not a plain table name`);
  // a name with its own schema (public.wells_geo) is kept as it is; a bare one is in the schema of the Lakebase objects
  const table = named.includes(".") ? named : `${pgs}.${named}`;
  const aoi = `${pgs}.saved_aoi`;
  const wkb = deps.wkbColumn ?? "wkb";
  if (!IDENT.test(wkb)) throw new Error(`WKB column "${wkb}" is not a plain column name`);
  const now = deps.now ?? (() => performance.now());

  const need = (): PgLike => {
    if (!deps.pg) throw new HttpError("Lakebase is not connected: the app needs the postgres resource and LAKEBASE_ENDPOINT", 503);
    return deps.pg;
  };

  return {
    async saveAoi(req) {
      if (deps.readOnly) throw readOnlyError("Saving an AOI to Lakebase");
      const name = typeof req?.name === "string" ? req.name.trim() : "";
      const note = typeof req?.note === "string" ? req.note : "";
      if (!name) throw new HttpError("give the AOI a name", 400);
      if (name.length > MAX_NAME) throw new HttpError(`the name is over ${MAX_NAME} characters`, 400);
      if (note.length > MAX_NOTE) throw new HttpError(`the note is over ${MAX_NOTE} characters`, 400);
      const check = validateSavedAoi(req?.wkt);
      if (!check.ok) throw new HttpError(check.error, 400);
      const pg = need();
      try {
        // strata:snippet save-aoi
        const { rows } = await pg.query(`INSERT INTO ${aoi} (name, note, geom) VALUES ($1, $2, ST_GeomFromText($3, 4326)) RETURNING id`, [name, note, check.wkt]);
        // strata:end
        return { id: Number(rows[0]?.id) };
      } catch (e) {
        throw explain(e);
      }
    },

    async listAois() {
      const pg = need();
      try {
        const { rows } = await pg.query(`SELECT id, name, note, created_at FROM ${aoi} ORDER BY created_at DESC LIMIT 50`);
        return rows;
      } catch (e) {
        throw explain(e);
      }
    },

    async postgis(req) {
      const id = req?.aoi_id;
      if (typeof id !== "number" || !Number.isInteger(id) || id < 1) throw new HttpError("aoi_id must be the id of a saved AOI", 400);
      const pg = need();
      try {
        const found = await pg.query(`SELECT 1 FROM ${aoi} WHERE id = $1`, [id]);
        if (found.rows.length === 0) throw new HttpError(`no saved AOI ${id}`, 404);
        const t0 = now();
        // strata:snippet postgis-count
        const { rows } = await pg.query(
          `SELECT count(*)::int AS count FROM ${table} w, ${aoi} a WHERE a.id = $1 AND ST_Intersects(ST_SetSRID(ST_GeomFromWKB(w.${wkb}), 4326), a.geom)`,
          [id],
        );
        // strata:end
        return { count: Number(rows[0]?.count ?? 0), ms: Math.round((now() - t0) * 10) / 10 };
      } catch (e) {
        throw explain(e);
      }
    },
  };
}

export function registerLakebaseRoutes(app: express.Application, lakebase: Lakebase): void {
  app.post("/api/lakebase/aoi", async (req, res) => {
    try {
      res.json(await lakebase.saveAoi(req.body as SaveAoiRequest));
    } catch (e) {
      sendError(res, e);
    }
  });
  app.get("/api/lakebase/aoi", async (_req, res) => {
    try {
      res.json(await lakebase.listAois());
    } catch (e) {
      sendError(res, e);
    }
  });
  app.post("/api/lakebase/postgis", async (req, res) => {
    try {
      res.json(await lakebase.postgis(req.body as { aoi_id: number }));
    } catch (e) {
      sendError(res, e);
    }
  });
}
