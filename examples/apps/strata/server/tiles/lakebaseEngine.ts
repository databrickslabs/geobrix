import type { PgLike } from "../routes/lakebase.js";
import type { EngineTile, TileAddress, TileEngine } from "./types.js";

/** One layer of a tile that Postgres makes with PostGIS from a synced WKB table: the tile layer's name, where it starts, and its SQL. */
interface PgLayer {
  name: string;
  /** The first zoom the pipeline's tiles draw the layer from the full table: below it the tiles hold thinned or coarser features Postgres does not make. */
  minzoom: number;
}

/**
 * Which layers of `vector_basin` Postgres makes, from the tables that are already synced to Lakebase (the wells and the HUC-12 watersheds):
 * wells from z10 (every well, and the id from z12, as the pipeline's tiles carry them) and the HUC-12 watersheds from z11 (the level the
 * pipeline draws from there). The other layers (land, roads, pipelines) and the zooms below these are not made here.
 */
export const LAKEBASE_LAYERS: Record<string, PgLayer[]> = {
  vector_basin: [
    { name: "wells", minzoom: 10 },
    { name: "watersheds", minzoom: 11 },
  ],
};

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$/;
const EXTENT = 4096;
const BUFFER = 64;

export interface LakebaseTileConfig {
  pg: PgLike | null;
  /** The Postgres schema of the synced tables. */
  schema: string;
  wellsTable: string;
  watershedsTable: string;
  wkbColumn?: string;
}

/** The layers made at zoom `z` of a tileset, in the order they are made. */
export function layersAt(tileset: string, z: number): string[] {
  return (LAKEBASE_LAYERS[tileset] ?? []).filter((l) => z >= l.minzoom).map((l) => l.name);
}

/**
 * Vector tiles made by Postgres: `ST_AsMVT` over the synced tables of Lakebase, the tile cut from the rows in view with the same
 * expression index the app's other PostGIS query uses. It makes only some layers of a tileset; the route puts the rest of the tile from the Volume.
 */
export class LakebaseTileEngine implements TileEngine {
  constructor(private cfg: LakebaseTileConfig) {
    for (const [what, v] of [["schema", cfg.schema], ["wells table", cfg.wellsTable], ["watersheds table", cfg.watershedsTable], ["WKB column", cfg.wkbColumn ?? "wkb"]] as const) {
      if (!IDENT.test(v)) throw new Error(`${what} "${v}" is not a plain name`);
    }
  }

  makes(tileset: string, z: number): string[] | null {
    const l = layersAt(tileset, z);
    return l.length ? l : null;
  }

  async hasTileset(tileset: string): Promise<boolean> {
    return tileset in LAKEBASE_LAYERS;
  }

  private table(t: string): string {
    return t.includes(".") ? t : `${this.cfg.schema}.${t}`;
  }

  /** The statement for one tile: each layer is a sub-select, joined end to end, so the whole tile is one round trip. The address is bound, never spliced in. */
  statement(tileset: string, z: number): string {
    const wkb = this.cfg.wkbColumn ?? "wkb";
    const geom = `ST_SetSRID(ST_GeomFromWKB(t.${wkb}), 4326)`;
    // strata:snippet lakebase-tile
    const sql: Record<string, string> = {
      wells: `SELECT ST_AsMVT(q, 'wells', ${EXTENT}, 'geom') FROM (
  SELECT ST_AsMVTGeom(ST_Transform(${geom}, 3857), ST_TileEnvelope($1, $2, $3), ${EXTENT}, ${BUFFER}, true) AS geom,
         t.status, t.operator, t.state, EXTRACT(YEAR FROM t.spud_date)::int AS spud_year${z >= 12 ? ", t.well_id" : ""}
  FROM ${this.table(this.cfg.wellsTable)} t
  WHERE ${geom} && ST_Transform(ST_TileEnvelope($1, $2, $3), 4326)) q`,
      watersheds: `SELECT ST_AsMVT(q, 'watersheds', ${EXTENT}, 'geom') FROM (
  SELECT ST_AsMVTGeom(ST_Transform(${geom}, 3857), ST_TileEnvelope($1, $2, $3), ${EXTENT}, ${BUFFER}, true) AS geom,
         t.huc_level, t.huc, t.name
  FROM ${this.table(this.cfg.watershedsTable)} t
  WHERE t.huc_level = 12 AND ${geom} && ST_Transform(ST_TileEnvelope($1, $2, $3), 4326)) q`,
    };
    // strata:end
    const parts = layersAt(tileset, z).map((l) => `(${sql[l]})`);
    return `SELECT ${parts.map((p, i) => `coalesce(${p}, ''::bytea) AS l${i}`).join(", ")}`;
  }

  async getTile(tileset: string, _id: bigint, signal: AbortSignal, at?: TileAddress): Promise<EngineTile | null> {
    if (!this.cfg.pg) throw new Error("Lakebase is not connected");
    if (!at) throw new Error("the Lakebase engine needs the tile address");
    const layers = layersAt(tileset, at.z);
    if (layers.length === 0) return null;
    if (signal.aborted) throw new Error("aborted");
    const { rows } = await this.cfg.pg.query(this.statement(tileset, at.z), [at.z, at.x, at.y]);
    const row = rows[0] ?? {};
    const parts = layers.map((_, i) => row[`l${i}`] as Uint8Array | null | undefined).filter((b): b is Uint8Array => !!b && b.length > 0);
    const bytes = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
    let o = 0;
    for (const p of parts) {
      bytes.set(p, o);
      o += p.length;
    }
    return { tile: bytes, type: "mvt", layers };
  }
}
