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
}

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$/;

interface StatementResponse {
  statement_id?: string;
  status?: { state?: string; error?: { error_code?: string; message?: string } };
  manifest?: { schema?: { columns?: { name: string; type_name?: string }[] } };
  result?: { attachment?: string; data_array?: (string | null)[][]; external_links?: { external_link: string }[] };
}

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

/**
 * Looks a tile up by key with the Statement Execution API on a SQL warehouse (DBSQL) or a Lakehouse//RT warehouse.
 * The query is one parameterised SELECT. The result is Arrow: on RT it is an inline base64 `result.attachment`
 * and `data_array` is empty, so the attachment is decoded. A JSON_ARRAY reply (base64 text cells) and an
 * external link are read as well, so a warehouse that answers differently still serves the tile.
 */
export class StatementEngine implements TileEngine {
  constructor(private cfg: StatementEngineConfig) {
    if (!IDENT.test(cfg.table)) throw new Error(`tiles table "${cfg.table}" is not a plain table name`);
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
      wait_timeout: "5s",
      on_wait_timeout: "CANCEL",
      disposition: "INLINE",
      format: "ARROW_STREAM",
    };
  }

  async getTile(tileset: string, id: bigint, signal: AbortSignal): Promise<Uint8Array | null> {
    const doFetch = this.cfg.fetch ?? fetch;
    const headers = await this.cfg.authHeaders();
    headers.set("Content-Type", "application/json");
    const res = await doFetch(`${this.cfg.host.replace(/\/$/, "")}/api/2.0/sql/statements/`, {
      method: "POST",
      headers,
      body: JSON.stringify(this.request(tileset, id)),
      signal,
    });
    if (!res.ok) throw new Error(`statement API ${res.status}`);
    const body = (await res.json()) as StatementResponse;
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
