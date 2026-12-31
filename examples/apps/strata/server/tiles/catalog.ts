import { readFileSync } from "node:fs";
import { isTileType, type TileType } from "./types.js";

/** Where one tileset's engine copy is: the base table of its tile type, and the rows of the tileset in it. */
export interface TileTarget {
  /** The table, a plain name in the schema of the tiles. */
  table: string;
  /** The tileset as the table names it (a time-keyed table holds one tileset for every year). */
  tileset: string;
  /** The tile type of every row of the tileset: a constant, so the read selects only the bytes. */
  type: TileType;
  /**
   * A time-keyed table: its column and the value of this tileset's slice. The value is a whole number for an integer column, or an ISO date (`2018-01-01`) for a DATE column.
   * `token` is the slice's name in the series on the Volume (`<tileset>/<token>.pmtiles`).
   */
  timeCol?: string;
  time?: number | string;
  token?: string;
}

const PLAIN = /^[A-Za-z_][A-Za-z0-9_]*$/;
const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;
/** The token of a step in a tile series (`2018`, `20260601T12Z`): digits, then an optional time. */
export const TOKEN = /^[0-9]+(?:T[0-9.]+Z?)?$/;
/** A tileset, which names the folder of its series on the Volume. */
const SERIES_NAME = /^[a-z0-9_]+$/;

interface Entry {
  type?: unknown;
  table?: unknown;
  tileset?: unknown;
  time_col?: unknown;
  time?: unknown;
  token?: unknown;
}

/** `config/tile_catalog.json` as targets by the tileset's archive name. A row that is not usable is left out, so that tileset reads through the view. */
export function tileTargets(json: unknown): Map<string, TileTarget> {
  const out = new Map<string, TileTarget>();
  const sets = (json as { tilesets?: Record<string, Entry> } | null)?.tilesets ?? {};
  for (const [name, e] of Object.entries(sets)) {
    if (!isTileType(e.type) || typeof e.table !== "string" || !PLAIN.test(e.table)) continue;
    if (e.tileset !== undefined && (typeof e.tileset !== "string" || !SERIES_NAME.test(e.tileset))) continue;
    const t: TileTarget = { table: e.table, tileset: typeof e.tileset === "string" ? e.tileset : name, type: e.type };
    if (e.time_col !== undefined) {
      const dated = typeof e.time === "string" && ISO_DATE.test(e.time) && !Number.isNaN(Date.parse(e.time));
      if (typeof e.time_col !== "string" || !PLAIN.test(e.time_col) || !(Number.isInteger(e.time) || dated)) continue;
      if (e.token !== undefined && (typeof e.token !== "string" || !TOKEN.test(e.token))) continue;
      t.timeCol = e.time_col;
      t.time = e.time as number | string;
      if (e.token !== undefined) t.token = e.token;
    }
    out.set(name, t);
  }
  return out;
}

/** Reads the catalog file; null when it is not there or not JSON (the engine then reads every tileset through the view). */
export function readTileTargets(file: string): Map<string, TileTarget> | null {
  try {
    return tileTargets(JSON.parse(readFileSync(file, "utf8")));
  } catch {
    return null;
  }
}
