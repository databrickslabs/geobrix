import type { PgLike } from "../routes/lakebase.js";
import type { BatchReader } from "./batcher.js";
import type { TileTarget } from "./catalog.js";
import type { EngineTile, TileAddress } from "./types.js";

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*$/;

export interface LakebaseTilesConfig {
  pg: PgLike | null;
  /** The Postgres schema of the synced tables. */
  schema: string;
  /** Where a tileset's rows are: the catalog's base table (synced to Lakebase as `<table>_sync`) and the tileset's rows in it. */
  target: (tileset: string) => TileTarget | null | undefined;
}

/** The name the synced copy of a Delta tile table has in Postgres. */
export const syncedName = (table: string): string => `${table}_sync`;

/**
 * Tiles read from Lakebase by key, as the SQL engines read them: the tile tables are synced to Postgres byte for byte (`tiles_mvt_sync`, `scale_tiles_naip_sync`...),
 * so the bytes are the ones DBSQL and Lakehouse//RT answer. One statement for a batch of tiles of a tileset: `tileset = $1 AND tile_id = ANY($2)`, every
 * value a parameter. The tile type is the catalog's.
 */
export class LakebaseTileReader implements BatchReader {
  constructor(private cfg: LakebaseTilesConfig) {
    if (!IDENT.test(cfg.schema)) throw new Error(`schema "${cfg.schema}" is not a plain name`);
  }

  private target(tileset: string): TileTarget {
    const t = this.cfg.target(tileset);
    if (!t) throw new Error(`no table is known for tileset ${tileset}`);
    if (!IDENT.test(t.table) || (t.timeCol && !IDENT.test(t.timeCol))) throw new Error(`the table of ${tileset} is not a plain name`);
    return t;
  }

  /** The statement and values for several tiles. */
  statement(tileset: string, ids: readonly bigint[]): { text: string; values: unknown[] } {
    const t = this.target(tileset);
    const from = `${this.cfg.schema}.${syncedName(t.table)}`;
    const values: unknown[] = [t.tileset];
    let where = "tileset = $1";
    if (t.timeCol) {
      values.push(t.time);
      where += ` AND ${t.timeCol} = $2`;
    }
    values.push(ids.map((i) => i.toString()));
    return { text: `SELECT tile_id, tile FROM ${from} WHERE ${where} AND tile_id = ANY($${values.length}::bigint[])`, values };
  }

  async getTiles(tileset: string, ids: readonly bigint[], signal: AbortSignal): Promise<Map<bigint, EngineTile>> {
    if (!this.cfg.pg) throw new Error("Lakebase is not connected");
    if (signal.aborted) throw new Error("aborted");
    const t = this.target(tileset);
    const { text, values } = this.statement(tileset, ids);
    const { rows } = await this.cfg.pg.query(text, values);
    const out = new Map<bigint, EngineTile>();
    for (const r of rows) {
      const bytes = r.tile as Uint8Array | null;
      if (bytes && bytes.length > 0) out.set(BigInt(r.tile_id as string | number | bigint), { tile: new Uint8Array(bytes), type: t.type });
    }
    return out;
  }

  async getTile(tileset: string, id: bigint, signal: AbortSignal, _at?: TileAddress): Promise<EngineTile | null> {
    return (await this.getTiles(tileset, [id], signal)).get(id) ?? null;
  }

  async hasTileset(tileset: string): Promise<boolean> {
    if (!this.cfg.pg) throw new Error("Lakebase is not connected");
    const t = this.cfg.target(tileset);
    if (!t) return false;
    const target = this.target(tileset);
    const from = `${this.cfg.schema}.${syncedName(target.table)}`;
    const values: unknown[] = [target.tileset];
    let where = "tileset = $1";
    if (target.timeCol) {
      values.push(target.time);
      where += ` AND ${target.timeCol} = $2`;
    }
    try {
      const { rows } = await this.cfg.pg.query(`SELECT 1 AS present FROM ${from} WHERE ${where} LIMIT 1`, values);
      return rows.length > 0;
    } catch (e) {
      // the table is not synced to this database: the engine does not have the tileset
      if ((e as { code?: string } | null)?.code === "42P01") return false;
      throw e;
    }
  }
}
