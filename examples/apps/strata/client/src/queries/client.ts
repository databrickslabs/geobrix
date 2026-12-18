import { DataType, TimeUnit, tableFromIPC } from "apache-arrow";
import { inRings, wktRings } from "../../../server/aoiGeometry";

export type Row = Record<string, unknown>;
export type ResultSource = "live" | "recorded";
export interface QueryResult {
  rows: Row[];
  source: ResultSource;
  /** The server's reason when the query reads a table this workspace has not made yet: no rows, and it is "building", not a fault. */
  unavailable?: string;
}

export const ANALYTICS_BASE = "/api/analytics/query";
/** The route for queries that are asked again every few seconds: it never caches an answer. */
export const LIVE_BASE = "/api/live/query";
/** The queries that run on the live route. */
export const LIVE_KEYS: ReadonlySet<string> = new Set(["latest_readings", "gauges_latest_dots", "payload_sample"]);

/** Runs a named query of config/queries/*.sql and returns its rows. */
export interface QueryClient {
  run(key: string, params?: Record<string, string | number>, signal?: AbortSignal): Promise<QueryResult>;
}

/** The typed parameter AppKit's analytics route expects (what `sql.string` and `sql.number` build). */
export function typed(value: string | number): { __sql_type: string; value: string } {
  if (typeof value === "string") return { __sql_type: "STRING", value };
  if (!Number.isFinite(value)) throw new Error(`parameter is not finite: ${value}`);
  return { __sql_type: Number.isInteger(value) ? "INT" : "DOUBLE", value: String(value) };
}

/** Ticks in one millisecond for the sub-second Arrow time units (a SECOND tick is a thousand milliseconds, handled apart). */
const TICKS_PER_MS: Record<number, bigint> = { [TimeUnit.MILLISECOND]: 1n, [TimeUnit.MICROSECOND]: 1000n, [TimeUnit.NANOSECOND]: 1000000n };

/**
 * A Timestamp or Date cell as ISO-8601 text in UTC; null when it is not a time. apache-arrow's `get` hands a Timestamp or Date back as epoch
 * milliseconds whatever the field's unit (a Databricks TIMESTAMP is MICROSECOND, a DATE is DAY), so a number is milliseconds; a bigint (a raw
 * tick count) is scaled by the field's unit.
 */
function timeText(v: unknown, unit: number): string | null {
  const ms = typeof v === "bigint" ? (unit === TimeUnit.SECOND ? Number(v) * 1000 : Number(v / (TICKS_PER_MS[unit] ?? 1n))) : v instanceof Date ? v.getTime() : typeof v === "number" ? v : NaN;
  const d = new Date(ms);
  return Number.isNaN(d.getTime()) ? null : d.toISOString();
}

/** Arrow cells to plain values: BIGINT to number, Timestamp and Date to ISO-8601 text (UTC), nulls kept. */
export function arrowRows(ipc: Uint8Array, columnNames?: string[]): Row[] {
  const table = tableFromIPC(ipc);
  const names = columnNames && columnNames.length === table.schema.fields.length ? columnNames : table.schema.fields.map((f) => f.name);
  const cols = table.schema.fields.map((_f, i) => table.getChildAt(i));
  // The fields that carry a time, with the unit of each (a DATE has none: its cells are milliseconds).
  const units = table.schema.fields.map((f) => (DataType.isTimestamp(f.type) ? (f.type as { unit: number }).unit : DataType.isDate(f.type) ? TimeUnit.MILLISECOND : null));
  const rows: Row[] = [];
  for (let r = 0; r < table.numRows; r++) {
    const row: Row = {};
    names.forEach((n, i) => {
      const v = cols[i]?.get(r);
      const unit = units[i];
      row[n] = v == null ? null : unit !== null ? (timeText(v, unit) ?? null) : typeof v === "bigint" ? Number(v) : v instanceof Date ? v.toISOString() : v;
    });
    rows.push(row);
  }
  return rows;
}

/**
 * The AppKit analytics route: POST /api/analytics/query/:key with `{ parameters, format }`.
 * ARROW_STREAM comes back as raw Arrow IPC in the response body, with no 1 MiB event cap.
 */
export function analyticsClient(fetchFn: typeof fetch = fetch, base = ANALYTICS_BASE): QueryClient {
  return {
    async run(key, params = {}, signal) {
      const parameters = Object.fromEntries(Object.entries(params).map(([k, v]) => [k, typed(v)]));
      const res = await fetchFn(`${base}/${encodeURIComponent(key)}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ parameters, format: "ARROW_STREAM" }),
        signal,
      });
      if (!res.ok) throw new Error(`query ${key} failed: ${res.status}`);
      // A table that is not made here yet is a 200 with no rows and the reason: nothing to draw, and nothing failed.
      const unavailable = res.headers.get("x-strata-unavailable");
      if (unavailable) return { rows: [], source: "live", unavailable };
      let names: string[] | undefined;
      const header = res.headers.get("X-Appkit-Arrow-Columns");
      if (header) {
        try {
          names = JSON.parse(decodeURIComponent(header));
        } catch {
          names = undefined;
        }
      }
      // A server in recorded mode says the answer came from the recording.
      const source: ResultSource = res.headers.get("x-strata-recorded") === "hit" ? "recorded" : "live";
      return { rows: arrowRows(new Uint8Array(await res.arrayBuffer()), names), source };
    },
  };
}

/** The wells (rows with `lon` and `lat`) inside the polygon of an AOI's WKT: what `aoi_wells.sql` returns for that AOI. */
export function wellsInAoi(rows: Row[], wkt: unknown): Row[] {
  if (typeof wkt !== "string") return rows;
  const rings = wktRings(wkt);
  if (rings.length === 0) return rows;
  return rows.filter((r) => inRings(rings, Number(r.lon), Number(r.lat)));
}

/** The recorded results of each query, for the Recorded switch and for a live query that fails. The wells are cut to the AOI asked for. */
export function recordedClient(recorded: Record<string, Row[]>): QueryClient {
  return {
    async run(key, params) {
      const rows = recorded[key];
      if (!rows) throw new Error(`no recorded result for ${key}`);
      return { rows: key === "aoi_wells" ? wellsInAoi(rows, params?.aoi_wkt) : rows, source: "recorded" };
    },
  };
}

/** Live when the switch says so; a failed live query is answered from the recording, marked as recorded. */
export function switchingClient(isLive: () => boolean, live: QueryClient, recorded: QueryClient): QueryClient {
  return {
    async run(key, params, signal) {
      if (!isLive()) return recorded.run(key, params, signal);
      try {
        return await live.run(key, params, signal);
      } catch (e) {
        if (signal?.aborted) throw e;
        return recorded.run(key, params, signal);
      }
    },
  };
}

/** Adds parameters every query takes (the schema), resolved once and shared. */
export function withDefaults(client: QueryClient, defaults: () => Promise<Record<string, string | number>>): QueryClient {
  return {
    async run(key, params, signal) {
      return client.run(key, { ...(await defaults()), ...params }, signal);
    },
  };
}

/** Sends the queries named in `keys` to `live` and every other to `other`. */
export function routedClient(keys: ReadonlySet<string>, live: QueryClient, other: QueryClient): QueryClient {
  return { run: (key, params, signal) => (keys.has(key) ? live : other).run(key, params, signal) };
}
