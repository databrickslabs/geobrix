import { tableFromIPC } from "apache-arrow";
import type { TileEngine } from "./types";

export interface StatementEngineConfig {
  /** `https://<workspace host>` */
  host: string;
  warehouseId: string;
  /** `catalog.schema.tiles`: each part is a plain identifier. */
  table: string;
  authHeaders: () => Promise<Headers>;
  fetch?: typeof fetch;
  /**
   * How long the first call waits for the result. The default, "0s", returns the statement id at once and the
   * engine polls, so an abandoned statement can be cancelled by id. A longer wait ("5s" is the least the API
   * takes besides 0) saves a round trip, but an abandoned statement then runs until that wait ends.
   */
  waitTimeout?: string;
  /** The gaps between polls, in ms; the last one repeats. */
  pollMs?: number[];
}

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$/;

interface StatementResponse {
  statement_id?: string;
  status?: { state?: string; error?: { error_code?: string; message?: string } };
  manifest?: { schema?: { columns?: { name: string; type_name?: string }[] } };
  result?: { attachment?: string; data_array?: (string | null)[][]; external_links?: { external_link: string }[] };
}

const RUNNING = new Set(["PENDING", "RUNNING"]);

function fromBase64(b64: string): Uint8Array {
  return new Uint8Array(Buffer.from(b64, "base64"));
}

/** The first cell of the first row of an Arrow IPC stream, as bytes (null for no row or a null cell). */
export function firstBinaryCell(ipc: Uint8Array): Uint8Array | null {
  const table = tableFromIPC(ipc);
  if (table.numRows === 0) return null;
  const col = table.getChildAt(0);
  const v = col?.get(0) as Uint8Array | string | null | undefined;
  if (v === null || v === undefined) return null;
  return typeof v === "string" ? fromBase64(v) : new Uint8Array(v);
}

/** Waits `ms`, or rejects at once when the signal fires. */
function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) return reject(new Error("aborted"));
    const t = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(t);
      reject(new Error("aborted"));
    };
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

/**
 * Looks a tile up by key with the Statement Execution API on a SQL warehouse (DBSQL) or a Lakehouse//RT warehouse.
 * The query is one parameterised SELECT. The result is Arrow: on RT it is an inline base64 `result.attachment`
 * and `data_array` is empty, so the attachment is decoded. A JSON_ARRAY reply (base64 text cells) and an
 * external link are read as well, so a warehouse that answers differently still serves the tile.
 *
 * The statement is started without waiting, then polled. When the caller gives up (the route's timeout aborts the
 * signal) the statement is cancelled by id, so a cold warehouse is not left with a queue of tile lookups nobody wants.
 */
export class StatementEngine implements TileEngine {
  constructor(private cfg: StatementEngineConfig) {
    if (!IDENT.test(cfg.table)) throw new Error(`tiles table "${cfg.table}" is not a plain table name`);
  }

  private get base(): string {
    return `${this.cfg.host.replace(/\/$/, "")}/api/2.0/sql/statements`;
  }

  /** The statement and parameters for one tile. The id and tileset are bound, never spliced into the text. */
  request(tileset: string, id: bigint): Record<string, unknown> {
    return {
      warehouse_id: this.cfg.warehouseId,
      statement: `SELECT tile FROM ${this.cfg.table} WHERE tile_id = :tile_id AND tileset = :tileset`,
      parameters: [
        { name: "tile_id", value: id.toString(), type: "BIGINT" },
        { name: "tileset", value: tileset, type: "STRING" },
      ],
      wait_timeout: this.cfg.waitTimeout ?? "0s",
      on_wait_timeout: "CONTINUE",
      disposition: "INLINE",
      format: "ARROW_STREAM",
    };
  }

  /** Best effort: a statement that is already done, or a request that fails, is of no concern. */
  private cancel(id: string): void {
    const doFetch = this.cfg.fetch ?? fetch;
    void this.cfg
      .authHeaders()
      .then((headers) => doFetch(`${this.base}/${encodeURIComponent(id)}/cancel`, { method: "POST", headers }))
      .catch(() => undefined);
  }

  async getTile(tileset: string, id: bigint, signal: AbortSignal): Promise<Uint8Array | null> {
    const doFetch = this.cfg.fetch ?? fetch;
    const headers = await this.cfg.authHeaders();
    headers.set("Content-Type", "application/json");
    const first = await doFetch(`${this.base}/`, { method: "POST", headers, body: JSON.stringify(this.request(tileset, id)), signal });
    if (!first.ok) throw new Error(`statement API ${first.status}`);
    let body = (await first.json()) as StatementResponse;
    const statementId = body.statement_id;
    const gaps = this.cfg.pollMs?.length ? this.cfg.pollMs : [25, 50, 100];
    let polls = 0;
    try {
      while (body.status?.state && RUNNING.has(body.status.state)) {
        if (!statementId) throw new Error("statement has no id to poll");
        await sleep(gaps[Math.min(polls++, gaps.length - 1)], signal);
        const res = await doFetch(`${this.base}/${encodeURIComponent(statementId)}`, { headers: await this.cfg.authHeaders(), signal });
        if (!res.ok) throw new Error(`statement API ${res.status}`);
        body = (await res.json()) as StatementResponse;
      }
      if (signal.aborted) throw new Error("aborted");
    } catch (e) {
      // The caller gave up, or the poll failed: stop the statement on the warehouse.
      if (statementId) this.cancel(statementId);
      throw e;
    }
    const state = body.status?.state;
    if (state && state !== "SUCCEEDED") {
      throw new Error(`statement ${state}${body.status?.error?.error_code ? `: ${body.status.error.error_code}` : ""}`);
    }
    const r = body.result;
    if (r?.attachment) return firstBinaryCell(fromBase64(r.attachment));
    if (r?.data_array) {
      const cell = r.data_array[0]?.[0];
      return cell ? fromBase64(cell) : null;
    }
    if (r?.external_links?.length) {
      // Pre-signed links carry their own credentials: send none of ours.
      const ext = await doFetch(r.external_links[0].external_link, { signal });
      if (!ext.ok) throw new Error(`result link ${ext.status}`);
      return firstBinaryCell(new Uint8Array(await ext.arrayBuffer()));
    }
    return null;
  }
}

/** Waits `delayMs`, then answers with `tile` (or aborts when the signal fires). For local runs and tests. */
export function delayedEngine(delayMs: number, tile: (tileset: string, id: bigint) => Uint8Array | null): TileEngine {
  return {
    getTile(tileset, id, signal) {
      return new Promise((resolve, reject) => {
        const t = setTimeout(() => resolve(tile(tileset, id)), delayMs);
        signal.addEventListener("abort", () => {
          clearTimeout(t);
          reject(new Error("aborted"));
        });
      });
    },
  };
}
