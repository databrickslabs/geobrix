// The basin screening beat: one screened cell (a 0.04 degree square of the basin) read three ways, so the presenter can set the latency of a SQL
// warehouse against Lakehouse//RT and against Lakebase beside each other. All three read the same table: the warehouse and RT the Delta table
// `scale_screening`, Lakebase its synced copy. Each answers with its own time, measured here from the request to the answer.
import type express from "express";
import { HttpError, sendError } from "../http.js";
import type { SqlRunner } from "../sql/runner.js";
import type { PgLike } from "./lakebase.js";

export const SCREENING_ENGINES = ["dbsql", "rt", "lakebase"] as const;
export type ScreeningEngine = (typeof SCREENING_ENGINES)[number];

/** A cell id is `c<i>_<j>`: the cell's column and row of the grid, whole numbers (they are negative west of Greenwich). */
export const CELL_ID = /^c-?\d{1,6}_-?\d{1,6}$/;
const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$/;
/** What a read returns of a cell: the counts the card shows. */
export const CELL_COLUMNS = "cell_id, county, state, classes_hit, wells, wells_active, buildings, storage_tanks, pipeline_km, roads_km";

/** The columns of a cell that are text; every other column of CELL_COLUMNS is a count or a length. */
const TEXT_COLUMNS = new Set(["cell_id", "county", "state"]);

/**
 * A row as Lakebase returns it, with the counts as numbers. The Postgres driver returns a bigint (int8) or a numeric as text, because a
 * JavaScript number cannot hold every one; the warehouse and RT answer the same counts as numbers. A count that is a whole number a number
 * holds exactly, or a decimal, becomes a number; one that is too large to hold exactly stays text, so no digit is lost.
 */
export function numbersOf(row: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(row)) {
    if (typeof v === "string" && !TEXT_COLUMNS.has(k) && /^-?\d+(\.\d+)?$/.test(v)) {
      const x = Number(v);
      const exact = v.includes(".") ? Number.isFinite(x) : Number.isSafeInteger(x);
      out[k] = exact ? x : v;
    } else out[k] = v;
  }
  return out;
}

export interface ScreeningRead {
  engine: ScreeningEngine;
  cell_id: string;
  /** Request to answer, in milliseconds, at the app server. Null where there is no time to show: a recording that holds none for the engine (live only). */
  ms: number | null;
  /** Where a recording's times came from (the dev server's recorded answers only). */
  note?: string;
  /** The cell's row; null when the table has no such cell. */
  row: Record<string, unknown> | null;
}

/** One way of reading a cell: the engine's own call. */
export type CellReader = (cellId: string, signal?: AbortSignal) => Promise<Record<string, unknown> | null>;

/** Times that were measured elsewhere and are told instead of timed here: the recording the dev server plays. A null is an engine with no measured time. */
export interface MeasuredTimes {
  ms: Partial<Record<ScreeningEngine, number | null>>;
  note?: string;
}

export interface ScreeningDeps {
  readers: Partial<Record<ScreeningEngine, CellReader>>;
  /** Only the dev server and its recording pass this: the app server times each read itself. */
  measured?: MeasuredTimes;
  now?: () => number;
}

/** Reads on a SQL runner (a warehouse, or Lakehouse//RT): `schema` is `catalog.schema`. */
export function sqlCellReader(runner: SqlRunner, schema: string): CellReader {
  if (!IDENT.test(schema)) throw new Error(`schema "${schema}" is not a plain name`);
  return async (cellId, signal) => {
    // strata:snippet screening-sql
    const { rows } = await runner.run(`SELECT ${CELL_COLUMNS} FROM ${schema}.scale_screening WHERE cell_id = :cell_id`, [{ name: "cell_id", value: cellId, type: "STRING" }], signal);
    // strata:end
    return rows[0] ?? null;
  };
}

/** Reads in Lakebase: the synced copy of the table, by its key. */
export function lakebaseCellReader(pg: PgLike | null, table = "scale_screening_sync", schema = "public"): CellReader {
  if (!IDENT.test(table)) throw new Error(`table "${table}" is not a plain table name`);
  if (!IDENT.test(schema)) throw new Error(`schema "${schema}" is not a plain name`);
  return async (cellId) => {
    if (!pg) throw new HttpError("Lakebase is not connected: the app needs the postgres resource and LAKEBASE_ENDPOINT", 503);
    // strata:snippet screening-lakebase
    const { rows } = await pg.query(`SELECT ${CELL_COLUMNS} FROM ${schema}.${table} WHERE cell_id = $1`, [cellId]);
    // strata:end
    return rows[0] ? numbersOf(rows[0]) : null;
  };
}

export interface Screening {
  read(req: { engine?: unknown; cell_id?: unknown }, signal?: AbortSignal): Promise<ScreeningRead>;
}

export function makeScreening(deps: ScreeningDeps): Screening {
  const now = deps.now ?? (() => performance.now());
  return {
    async read(req, signal) {
      // Checked before anything runs: the engine is one of three, and the cell id is a plain id, never text that goes into a statement.
      const engine = SCREENING_ENGINES.find((e) => e === req?.engine);
      if (!engine) throw new HttpError(`engine must be one of ${SCREENING_ENGINES.join(", ")}`, 400);
      const cell = typeof req?.cell_id === "string" ? req.cell_id : "";
      if (!CELL_ID.test(cell)) throw new HttpError("cell_id must be a cell id such as c-2591_798", 400);
      const reader = deps.readers[engine];
      if (!reader) throw new HttpError(`the ${engine} engine is not configured`, 503);
      const t0 = now();
      let row: Record<string, unknown> | null;
      try {
        row = await reader(cell, signal);
      } catch (e) {
        if (e instanceof HttpError) throw e;
        const code = (e as { code?: string } | null)?.code;
        if (code === "42P01") throw new HttpError(`the synced table is missing in Lakebase: ${(e as Error).message}`, 503);
        throw new HttpError(`${engine}: ${e instanceof Error ? e.message : String(e)}`, 502);
      }
      const told = deps.measured?.ms[engine];
      const ms = told !== undefined ? told : Math.round((now() - t0) * 10) / 10;
      return { engine, cell_id: cell, ms, row, ...(deps.measured?.note ? { note: deps.measured.note } : {}) };
    },
  };
}

export function registerScreeningRoutes(app: express.Application, screening: Screening): void {
  app.post("/api/screening/read", async (req, res) => {
    const ac = new AbortController();
    res.on("close", () => {
      if (!res.writableEnded) ac.abort();
    });
    try {
      res.json(await screening.read((req.body as { engine?: unknown; cell_id?: unknown } | undefined) ?? {}, ac.signal));
    } catch (e) {
      sendError(res, e);
    }
  });
}
