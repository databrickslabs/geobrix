// Runs one parameterised SQL statement on a warehouse with the Statement Execution API and returns its rows.
//
// The same two ways of waiting as the tile engine: `sync` (Lakehouse//RT) is one call, and the server cancels what it
// is still running after the wait; `poll` (a SQL warehouse) starts the statement, polls it, and cancels it by id
// when the caller gives up. Values are bound, never spliced into the text.
import { tableFromIPC } from "apache-arrow";
import { fromBase64, inlineFormat, sleep } from "../tiles/engines.js";

export type Row = Record<string, unknown>;

export interface SqlParam {
  name: string;
  value: string;
  type: "STRING" | "DOUBLE" | "INT" | "BIGINT";
}

export interface SqlResult {
  rows: Row[];
  columns: string[];
}

/** What the engines and routes need from a runner: a seam, so a test can stand in a fake. */
export interface SqlRunner {
  run(sql: string, params: SqlParam[], signal?: AbortSignal): Promise<SqlResult>;
}

export interface StatementRunnerConfig {
  /** `https://<workspace host>` */
  host: string;
  warehouseId: string;
  authHeaders: () => Promise<Headers>;
  mode: "sync" | "poll";
  fetch?: typeof fetch;
  /** The wait of a `sync` call, 5s to 50s. */
  waitTimeout?: string;
  pollMs?: number[];
}

interface StatementResponse {
  statement_id?: string;
  status?: { state?: string; error?: { error_code?: string; message?: string } };
  manifest?: { schema?: { columns?: { name: string; type_name?: string }[] } };
  result?: { attachment?: string; data_array?: unknown[][]; external_links?: { external_link: string }[] };
}

const RUNNING = new Set(["PENDING", "RUNNING"]);

const NUMERIC = new Set(["TINYINT", "BYTE", "SHORT", "SMALLINT", "INT", "INTEGER", "LONG", "BIGINT", "FLOAT", "DOUBLE", "DECIMAL"]);

/** A JSON_ARRAY cell (always text, or null) as the value an Arrow reply of the same column would give. */
export function jsonCell(v: unknown, typeName: string | undefined): unknown {
  if (v === null || v === undefined) return null;
  const t = (typeName ?? "").toUpperCase();
  if (NUMERIC.has(t)) return Number(v);
  if (t === "BOOLEAN") return v === true || v === "true";
  return v;
}

/** One Arrow cell as a value JSON can carry. */
function cell(v: unknown): unknown {
  if (typeof v === "bigint") return Number(v);
  if (v instanceof Date) return v.toISOString();
  if (v instanceof Uint8Array) return Buffer.from(v).toString("base64");
  if (v && typeof v === "object" && "toJSON" in v && typeof (v as { toJSON: unknown }).toJSON === "function") return (v as { toJSON: () => unknown }).toJSON();
  return v ?? null;
}

export function rowsFromArrow(ipc: Uint8Array): SqlResult {
  const table = tableFromIPC(ipc);
  const columns = table.schema.fields.map((f) => f.name);
  const cols = columns.map((_n, i) => table.getChildAt(i));
  const rows: Row[] = [];
  for (let r = 0; r < table.numRows; r++) {
    const row: Row = {};
    columns.forEach((n, i) => {
      row[n] = cell(cols[i]?.get(r));
    });
    rows.push(row);
  }
  return { rows, columns };
}

export class StatementRunner implements SqlRunner {
  constructor(private cfg: StatementRunnerConfig) {}

  private get sync(): boolean {
    return this.cfg.mode === "sync";
  }

  private get base(): string {
    return `${this.cfg.host.replace(/\/$/, "")}/api/2.0/sql/statements`;
  }

  request(sql: string, params: SqlParam[]): Record<string, unknown> {
    return {
      warehouse_id: this.cfg.warehouseId,
      statement: sql,
      parameters: params.map((p) => ({ name: p.name, value: p.value, type: p.type })),
      wait_timeout: this.sync ? (this.cfg.waitTimeout ?? "5s") : "0s",
      on_wait_timeout: this.sync ? "CANCEL" : "CONTINUE",
      disposition: "INLINE",
      format: inlineFormat(this.cfg.mode),
    };
  }

  private cancel(id: string): void {
    const doFetch = this.cfg.fetch ?? fetch;
    void this.cfg
      .authHeaders()
      .then((headers) => doFetch(`${this.base}/${encodeURIComponent(id)}/cancel`, { method: "POST", headers }))
      .catch(() => undefined);
  }

  async run(sql: string, params: SqlParam[], signal: AbortSignal = new AbortController().signal): Promise<SqlResult> {
    const doFetch = this.cfg.fetch ?? fetch;
    const headers = await this.cfg.authHeaders();
    headers.set("Content-Type", "application/json");
    const first = await doFetch(`${this.base}/`, { method: "POST", headers, body: JSON.stringify(this.request(sql, params)), signal });
    if (!first.ok) throw new Error(`statement API ${first.status}`);
    let body = (await first.json()) as StatementResponse;
    const statementId = body.statement_id;
    const gaps = this.cfg.pollMs?.length ? this.cfg.pollMs : [25, 50, 100, 200];
    let polls = 0;
    try {
      while (!this.sync && body.status?.state && RUNNING.has(body.status.state)) {
        if (!statementId) throw new Error("statement has no id to poll");
        await sleep(gaps[Math.min(polls++, gaps.length - 1)], signal);
        const res = await doFetch(`${this.base}/${encodeURIComponent(statementId)}`, { headers: await this.cfg.authHeaders(), signal });
        if (!res.ok) throw new Error(`statement API ${res.status}`);
        body = (await res.json()) as StatementResponse;
      }
      if (signal.aborted) throw new Error("aborted");
    } catch (e) {
      if (statementId) this.cancel(statementId);
      throw e;
    }
    const state = body.status?.state;
    if (state && state !== "SUCCEEDED") {
      const err = body.status?.error;
      throw new Error(`statement ${state}${err?.error_code ? `: ${err.error_code}` : ""}${err?.message ? ` (${err.message.split("\n")[0]})` : ""}`);
    }
    const r = body.result;
    if (r?.attachment) return rowsFromArrow(fromBase64(r.attachment));
    if (r?.external_links?.length) {
      // Pre-signed links carry their own credentials: send none of ours.
      const ext = await doFetch(r.external_links[0].external_link, { signal });
      if (!ext.ok) throw new Error(`result link ${ext.status}`);
      return rowsFromArrow(new Uint8Array(await ext.arrayBuffer()));
    }
    if (r?.data_array) {
      const cols = body.manifest?.schema?.columns ?? [];
      const columns = cols.map((c) => c.name);
      const rows = r.data_array.map((vals) => Object.fromEntries(cols.map((c, i) => [c.name, jsonCell(vals[i], c.type_name)])) as Row);
      return { rows, columns };
    }
    return { rows: [], columns: body.manifest?.schema?.columns?.map((c) => c.name) ?? [] };
  }
}
