// The queries the screen asks again and again while an act is live: the latest reading of every gauge (from the Zerobus
// table in the telemetry act, from the serving table on the basin and agent steps) and the newest payloads. They run on
// their own route because the analytics route keeps a result for an hour, and a dot that pulses has to come from the
// last two seconds. The SQL is the file in config/queries, so the drawer shows what runs. The schema is the server's:
// a request cannot choose which schema is read.
import { readFileSync } from "node:fs";
import path from "node:path";
import { tableFromJSON, tableToIPC } from "apache-arrow";
import type express from "express";
import { HttpError, sendError } from "../http.js";
import { appCaches } from "../cache/registry.js";
import type { Row, SqlParam, SqlRunner } from "../sql/runner.js";

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$/;

/**
 * The queries that run here, and where each runs first. Anything with a VARIANT path goes to the SQL warehouse first:
 * whether RT accepts VARIANT is not confirmed. The serving-table dots have no VARIANT and are an RT lookup.
 */
const LIVE: Record<string, ("rt" | "dbsql")[]> = {
  latest_readings: ["dbsql", "rt"],
  gauges_latest_dots: ["rt", "dbsql"],
  payload_sample: ["dbsql", "rt"],
};

/** `IDENTIFIER(:strata_schema || '.t')` as `catalog.schema.t`, with the schema checked as a plain name. */
export function inlineSchema(sql: string, schema: string): string {
  if (!IDENT.test(schema)) throw new HttpError(`schema "${schema}" is not a plain name`, 400);
  return sql.replace(/IDENTIFIER\(\s*:strata_schema\s*\|\|\s*'\.([A-Za-z_][A-Za-z0-9_]*)'\s*\)/g, `${schema}.$1`);
}

/**
 * The named parameter markers of a statement, in order of first use. A colon that follows a name or another colon is
 * not a marker: it is the VARIANT path operator (`payload:value::double`) or a cast.
 */
export function namedParameters(sql: string): string[] {
  const code = sql.replace(/--.*$/gm, "");
  return [...new Set([...code.matchAll(/(?<![\w:]):([A-Za-z_]\w*)/g)].map((m) => m[1]))];
}

export function toArrow(rows: Row[]): Uint8Array {
  return tableToIPC(tableFromJSON(rows), "stream");
}

export interface LiveDeps {
  /** The folder of the .sql files (config/queries). */
  dir: string;
  /** `catalog.schema` of the Strata tables: the server's setting. A `strata_schema` in a request is ignored. */
  schema: string;
  rt?: SqlRunner;
  dbsql?: SqlRunner;
}

export interface LiveResult {
  rows: Row[];
  columns: string[];
  engine: "rt" | "dbsql";
  ms: number;
}

/** The value of a parameter as the analytics client sends it (`{__sql_type, value}`) or as plain text. */
function valueOf(p: unknown): string | undefined {
  if (typeof p === "string" || typeof p === "number") return String(p);
  const v = (p as { value?: unknown } | null)?.value;
  return typeof v === "string" || typeof v === "number" ? String(v) : undefined;
}

/** The engine a request may name: the one that runs the query, with no fallback. Absent is the query's own order. */
export type LiveEngine = "dbsql" | "rt";
export function parseEngine(v: unknown): LiveEngine | undefined {
  if (v === undefined || v === null) return undefined;
  if (v === "dbsql" || v === "rt") return v;
  throw new HttpError(`engine must be "dbsql" or "rt", not ${JSON.stringify(v)}`, 400);
}

export function makeLive(deps: LiveDeps) {
  // Checked once, here: a schema that is not a plain name is a configuration error, not a request error.
  inlineSchema("", deps.schema);
  const files = new Map<string, string>();
  appCaches.register("live.sql-files", "the SQL text of the live queries, read once from config/queries", () => {
    const n = files.size;
    files.clear();
    return n;
  });
  const sqlOf = (key: string): string => {
    let sql = files.get(key);
    if (sql === undefined) {
      sql = readFileSync(path.join(deps.dir, `${key}.sql`), "utf8");
      files.set(key, sql);
    }
    return sql;
  };

  return {
    async query(key: string, parameters: Record<string, unknown> | undefined, signal?: AbortSignal, engine?: LiveEngine): Promise<LiveResult> {
      const known = Object.hasOwn(LIVE, key) ? LIVE[key] : undefined;
      if (!known) throw new HttpError(`no live query ${key}`, 404);
      // A named engine runs alone: a timing of one engine must not be the other's answer after a fallback.
      const order = engine ? known.filter((e) => e === engine) : known;
      if (engine && order.length === 0) throw new HttpError(`the query ${key} does not run on ${engine}`, 400);
      if (engine && !deps[engine]) throw new HttpError(`no ${engine} warehouse is configured for the live queries`, 503);
      const engines = order.flatMap((e) => (deps[e] ? [{ name: e, runner: deps[e] as SqlRunner }] : []));
      if (engines.length === 0) throw new HttpError("no warehouse is configured for the live queries", 503);

      const sql = inlineSchema(sqlOf(key), deps.schema);
      const params: SqlParam[] = namedParameters(sql).map((name) => {
        const value = valueOf(parameters?.[name]);
        if (value === undefined) throw new HttpError(`the query needs ${name}`, 400);
        return { name, value, type: "STRING" as const };
      });

      let last: unknown;
      for (const { name, runner } of engines) {
        const t0 = performance.now();
        try {
          const r = await runner.run(sql, params, signal);
          return { ...r, engine: name, ms: Math.round(performance.now() - t0) };
        } catch (e) {
          if (signal?.aborted) throw e;
          last = e;
        }
      }
      throw new HttpError(last instanceof Error ? last.message : String(last), 502);
    },
  };
}

export function registerLiveRoutes(app: express.Application, live: ReturnType<typeof makeLive>): void {
  app.post("/api/live/query/:key", async (req, res) => {
    const ac = new AbortController();
    res.on("close", () => {
      if (!res.writableEnded) ac.abort();
    });
    try {
      const body = req.body as { parameters?: Record<string, unknown>; engine?: unknown } | undefined;
      const r = await live.query(req.params.key as string, body?.parameters, ac.signal, parseEngine(body?.engine));
      res.setHeader("Content-Type", "application/vnd.apache.arrow.stream");
      res.setHeader("Cache-Control", "no-store");
      res.setHeader("X-Appkit-Arrow-Columns", encodeURIComponent(JSON.stringify(r.columns)));
      res.setHeader("X-Strata-Engine", r.engine);
      res.setHeader("X-Strata-Ms", String(r.ms));
      res.end(Buffer.from(toArrow(r.rows)));
    } catch (e) {
      sendError(res, e);
    }
  });
}
