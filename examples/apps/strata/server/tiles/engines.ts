import { tableFromIPC } from "apache-arrow";
import type { TileTarget } from "./catalog.js";
import { isTileType, type EngineTile, type TileEngine } from "./types.js";

export interface StatementEngineConfig {
  /** `https://<workspace host>` */
  host: string;
  warehouseId: string;
  /** `catalog.schema.tiles`: each part is a plain identifier. The view of every tile table: what a tileset with no `target` is read from. */
  table: string;
  /**
   * Where a tileset's own base table is (config/tile_catalog.json). With it a tile is read from that table, which needs no union of nine tables to
   * compile, and its type is the catalog's. A tileset it does not name is read through the view.
   */
  target?: (tileset: string) => TileTarget | null | undefined;
  authHeaders: () => Promise<Headers>;
  fetch?: typeof fetch;
  /**
   * How a tile is run. `sync` (Lakehouse//RT): one call that waits for the result, so a lookup costs one round trip;
   * the server cancels a statement still running after `waitTimeout` (`on_wait_timeout: CANCEL`), so nothing is polled
   * or cancelled by hand. `poll` (SQL warehouses): the call returns the statement id at once and the result is
   * polled, so a statement the caller gives up on is cancelled by id at that moment, not when the wait ends.
   */
  mode?: "sync" | "poll";
  /** The wait of a `sync` call: 5s to 50s, or 0s for none (the API takes nothing between). Default "5s". */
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

export function fromBase64(b64: string): Uint8Array {
  return new Uint8Array(Buffer.from(b64, "base64"));
}

/** The `tile_type` of a row, when it is one the route knows how to label. */
function typeOf(v: unknown): EngineTile["type"] {
  return isTileType(v) ? v : undefined;
}

/** The first row of an Arrow IPC stream as a tile: `tile` (bytes) and `tile_type` (text). Null for no row or a null tile. */
export function firstTileRow(ipc: Uint8Array): EngineTile | null {
  const table = tableFromIPC(ipc);
  if (table.numRows === 0) return null;
  const v = table.getChildAt(0)?.get(0) as Uint8Array | string | null | undefined;
  if (v === null || v === undefined) return null;
  const type = typeOf(table.getChildAt(1)?.get(0));
  return { tile: typeof v === "string" ? fromBase64(v) : new Uint8Array(v), type };
}

/** Every row of an Arrow IPC stream of `tile_id`, `tile`, `tile_type` as tiles by id. A null tile is no tile. */
export function tileRows(ipc: Uint8Array): Map<bigint, EngineTile> {
  const out = new Map<bigint, EngineTile>();
  const table = tableFromIPC(ipc);
  for (let i = 0; i < table.numRows; i++) {
    const id = table.getChildAt(0)?.get(i) as bigint | number | string | null | undefined;
    const v = table.getChildAt(1)?.get(i) as Uint8Array | string | null | undefined;
    if (id === null || id === undefined || v === null || v === undefined) continue;
    out.set(BigInt(id), { tile: typeof v === "string" ? fromBase64(v) : new Uint8Array(v), type: typeOf(table.getChildAt(2)?.get(i)) });
  }
  return out;
}

/** Waits `ms`, or rejects at once when the signal fires. */
export function sleep(ms: number, signal: AbortSignal): Promise<void> {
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
 * The inline result format of each engine. Lakehouse//RT answers Arrow inline (`result.attachment`); a SQL warehouse
 * refuses Arrow with the INLINE disposition ("The format field must be JSON_ARRAY when the disposition field is INLINE"),
 * so it answers JSON_ARRAY, whose cells are text and are typed again from the manifest.
 */
export function inlineFormat(mode: "sync" | "poll"): "ARROW_STREAM" | "JSON_ARRAY" {
  return mode === "sync" ? "ARROW_STREAM" : "JSON_ARRAY";
}

/**
 * Looks a tile up by key in `strata.tiles` (a view over the three tile tables, with a `tile_type` column) with the Statement Execution API on a SQL warehouse (DBSQL) or a Lakehouse//RT warehouse.
 * The query is one parameterised SELECT. The result is Arrow: on RT it is an inline base64 `result.attachment`
 * and `data_array` is empty, so the attachment is decoded. A JSON_ARRAY reply (base64 text cells) and an
 * external link are read as well, so a warehouse that answers differently still serves the tile.
 *
 * In `poll` mode the statement is started without waiting, then polled. When the caller gives up (the route's timeout
 * aborts the signal) the statement is cancelled by id, so a cold warehouse is not left with a queue of tile lookups
 * nobody wants. In `sync` mode (the RT default of the app) it is one call and the server cancels on its own.
 */
export class StatementEngine implements TileEngine {
  constructor(private cfg: StatementEngineConfig) {
    if (!IDENT.test(cfg.table)) throw new Error(`tiles table "${cfg.table}" is not a plain table name`);
  }

  /** Tilesets whose own table the app could not read (not granted yet, or not made): read through the view, which is read with its owner's rights. */
  private viaView = new Set<string>();

  /** Runs a read from the tileset's own table; when the table refuses the app, the same read goes through the view, and the tileset stays on it. */
  private async tableOrView<T>(tileset: string, read: () => Promise<T>): Promise<T> {
    try {
      return await read();
    } catch (e) {
      if (this.viaView.has(tileset) || !this.cfg.target?.(tileset) || !/PERMISSION|DENIED|UNAUTHORIZED|TABLE_OR_VIEW_NOT_FOUND|UNRESOLVED/i.test(e instanceof Error ? e.message : String(e))) throw e;
      this.viaView.add(tileset);
      return read();
    }
  }

  private get sync(): boolean {
    return this.cfg.mode === "sync";
  }

  private get base(): string {
    return `${this.cfg.host.replace(/\/$/, "")}/api/2.0/sql/statements`;
  }

  /**
   * What a tileset is read from: its own base table (a type of its own, the rows of its tileset, and a time filter when the table holds a slice for each
   * year), or the view of every tile table. A base table has no `tile_type` column: the read takes the bytes only, and the type is the catalog's.
   */
  private source(tileset: string): { from: string; where: string; params: { name: string; value: string; type: string }[]; type?: TileTarget["type"] } {
    const t = this.viaView.has(tileset) ? undefined : this.cfg.target?.(tileset);
    if (!t) return { from: this.cfg.table, where: "tileset = :tileset", params: [{ name: "tileset", value: tileset, type: "STRING" }] };
    const prefix = this.cfg.table.replace(/[^.]+$/, "");
    const time = t.timeCol && t.time !== undefined ? { where: ` AND ${t.timeCol} = :time`, params: [{ name: "time", value: String(t.time), type: typeof t.time === "string" ? "DATE" : "INT" }] } : { where: "", params: [] };
    return { from: `${prefix}${t.table}`, where: `tileset = :tileset${time.where}`, params: [{ name: "tileset", value: t.tileset, type: "STRING" }, ...time.params], type: t.type };
  }

  /** The statement and parameters for one tile. The id and tileset are bound, never spliced into the text. */
  request(tileset: string, id: bigint): Record<string, unknown> {
    const s = this.source(tileset);
    const cols = s.type ? "tile" : "tile, tile_type";
    return this.body(`SELECT ${cols} FROM ${s.from} WHERE tile_id = :tile_id AND ${s.where}`, [{ name: "tile_id", value: id.toString(), type: "BIGINT" }, ...s.params]);
  }

  /** The statement that says whether the table holds a tileset at all. */
  presenceRequest(tileset: string): Record<string, unknown> {
    const s = this.source(tileset);
    return this.body(`SELECT 1 AS present FROM ${s.from} WHERE ${s.where} LIMIT 1`, s.params);
  }

  /** The statement for several tiles of one tileset: every id is its own bound parameter, never part of the text. */
  batchRequest(tileset: string, ids: readonly bigint[]): Record<string, unknown> {
    const s = this.source(tileset);
    const names = ids.map((_, i) => `:t${i}`).join(", ");
    const cols = s.type ? "tile_id, tile" : "tile_id, tile, tile_type";
    return this.body(`SELECT ${cols} FROM ${s.from} WHERE ${s.where} AND tile_id IN (${names})`, [...s.params, ...ids.map((id, i) => ({ name: `t${i}`, value: id.toString(), type: "BIGINT" }))]);
  }

  private body(statement: string, parameters: Record<string, string>[]): Record<string, unknown> {
    return {
      warehouse_id: this.cfg.warehouseId,
      statement,
      parameters,
      // `sync`: the server waits, then cancels what is still running. `poll`: no wait, the statement id comes back at once.
      wait_timeout: this.sync ? (this.cfg.waitTimeout ?? "5s") : "0s",
      on_wait_timeout: this.sync ? "CANCEL" : "CONTINUE",
      disposition: "INLINE",
      // RT answers Arrow inline; a SQL warehouse answers INLINE only as JSON_ARRAY (the tile is a base64 cell).
      format: inlineFormat(this.sync ? "sync" : "poll"),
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

  /** One statement to its end: started, polled (a SQL warehouse) and checked, so what comes back has succeeded. */
  private async execute(request: Record<string, unknown>, signal: AbortSignal): Promise<StatementResponse> {
    const doFetch = this.cfg.fetch ?? fetch;
    const headers = await this.cfg.authHeaders();
    headers.set("Content-Type", "application/json");
    const first = await doFetch(`${this.base}/`, { method: "POST", headers, body: JSON.stringify(request), signal });
    if (!first.ok) throw new Error(`statement API ${first.status}`);
    let body = (await first.json()) as StatementResponse;
    const statementId = body.statement_id;
    const gaps = this.cfg.pollMs?.length ? this.cfg.pollMs : [25, 50, 100];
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
      // The caller gave up, or the poll failed: stop the statement on the warehouse.
      if (statementId) this.cancel(statementId);
      throw e;
    }
    const state = body.status?.state;
    // A sync call that comes back still running was cancelled by the server's wait: it is not a result.
    if (state && state !== "SUCCEEDED") {
      throw new Error(`statement ${state}${body.status?.error?.error_code ? `: ${body.status.error.error_code}` : ""}`);
    }
    return body;
  }

  getTile(tileset: string, id: bigint, signal: AbortSignal): Promise<EngineTile | null> {
    return this.tableOrView(tileset, () => this.readTile(tileset, id, signal));
  }

  getTiles(tileset: string, ids: readonly bigint[], signal: AbortSignal): Promise<Map<bigint, EngineTile>> {
    return this.tableOrView(tileset, () => this.readTiles(tileset, ids, signal));
  }

  hasTileset(tileset: string, signal: AbortSignal): Promise<boolean> {
    return this.tableOrView(tileset, () => this.readHas(tileset, signal));
  }

  private async readTile(tileset: string, id: bigint, signal: AbortSignal): Promise<EngineTile | null> {
    const doFetch = this.cfg.fetch ?? fetch;
    const r = (await this.execute(this.request(tileset, id), signal)).result;
    const type = this.source(tileset).type;
    // a tileset read from its own table has a type of its own: the catalog's, not a column
    const typed = (t: EngineTile | null): EngineTile | null => (t && type ? { ...t, type } : t);
    if (r?.attachment) return typed(firstTileRow(fromBase64(r.attachment)));
    if (r?.data_array) {
      const row = r.data_array[0];
      return typed(row?.[0] ? { tile: fromBase64(row[0]), type: typeOf(row[1]) } : null);
    }
    if (r?.external_links?.length) {
      // Pre-signed links carry their own credentials: send none of ours.
      const ext = await doFetch(r.external_links[0].external_link, { signal });
      if (!ext.ok) throw new Error(`result link ${ext.status}`);
      return typed(firstTileRow(new Uint8Array(await ext.arrayBuffer())));
    }
    return null;
  }

  /** Several tiles of one tileset in one statement; an id with no row is absent from the map. */
  private async readTiles(tileset: string, ids: readonly bigint[], signal: AbortSignal): Promise<Map<bigint, EngineTile>> {
    const doFetch = this.cfg.fetch ?? fetch;
    const r = (await this.execute(this.batchRequest(tileset, ids), signal)).result;
    const type = this.source(tileset).type;
    const typed = (m: Map<bigint, EngineTile>): Map<bigint, EngineTile> => {
      if (type) for (const [k, v] of m) m.set(k, { ...v, type });
      return m;
    };
    if (r?.attachment) return typed(tileRows(fromBase64(r.attachment)));
    if (r?.data_array) {
      const out = new Map<bigint, EngineTile>();
      for (const row of r.data_array) if (row?.[0] && row[1]) out.set(BigInt(row[0]), { tile: fromBase64(row[1]), type: typeOf(row[2]) });
      return typed(out);
    }
    if (r?.external_links?.length) {
      const ext = await doFetch(r.external_links[0].external_link, { signal });
      if (!ext.ok) throw new Error(`result link ${ext.status}`);
      return typed(tileRows(new Uint8Array(await ext.arrayBuffer())));
    }
    return new Map();
  }

  private async readHas(tileset: string, signal: AbortSignal): Promise<boolean> {
    const r = (await this.execute(this.presenceRequest(tileset), signal)).result;
    if (r?.attachment) return tableFromIPC(fromBase64(r.attachment)).numRows > 0;
    return (r?.data_array?.length ?? 0) > 0;
  }
}

/** Waits `delayMs`, then answers with `tile` (or aborts when the signal fires). For local runs and tests. */
export function delayedEngine(delayMs: number, tile: (tileset: string, id: bigint) => Uint8Array | EngineTile | null): TileEngine {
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
