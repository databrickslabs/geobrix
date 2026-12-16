// What it takes to connect to each tile engine, from the app's own configuration: the endpoint or object, the identity, the grants, the protocol, the
// query, a snippet, and the live state of what can be asked cheaply. Nothing here is a secret: a token, a client secret and a password are never read,
// and the service principal is shown by the start of its application id.
import type express from "express";
import { HttpError, sendError } from "../http.js";
import { appCaches } from "../cache/registry.js";
import type { StrataConfig } from "../config.js";
import type { TileSourceName } from "../tiles/types.js";

export interface LiveFact {
  label: string;
  value: string;
  /** true: fine, false: a problem, absent: just a fact. */
  ok?: boolean;
}

export interface EngineConnect {
  id: TileSourceName;
  title: string;
  summary: string;
  /** What it connects to, from the app's configuration. */
  endpoint: { label: string; value: string }[];
  /** Who connects, and how the credential is made. */
  identity: string[];
  /** What the identity needs. */
  grants: string[];
  /** The client and protocol. */
  protocol: string[];
  /** What the engine runs for a tile. */
  query: string;
  snippet: { lang: string; code: string };
  live: LiveFact[];
  /** A line about what this engine does not do. */
  limits?: string;
}

/** The sources that have a state to ask: the Volume has none. */
export const STATE_SOURCES = ["dbsql", "rt", "lakebase"] as const;
export type StateSource = (typeof STATE_SOURCES)[number];

/** What an engine is doing, in the words the badge reads: a warehouse is starting or stopped, a Lakebase compute is waking or idle, and either is running. */
export type EngineStateName = "starting" | "running" | "stopped" | "waking" | "idle" | "unknown" | "unconfigured";

export interface EngineState {
  source: StateSource;
  state: EngineStateName;
  /** It answers a query now, without waking: only `running`. */
  ready: boolean;
}

/** What one read of a warehouse or a compute came to: the body, or why there is none. */
type Read<T> = { kind: "ok"; body: T } | { kind: "unset" } | { kind: "noauth" } | { kind: "http"; status: number } | { kind: "error"; message: string };

interface WarehouseBody {
  state?: string;
  name?: string;
  cluster_size?: string;
  warehouse_type?: string;
  enable_serverless_compute?: boolean;
}
interface LakebaseBody {
  status?: { current_state?: string; suspend_timeout_duration?: string; autoscaling_limit_min_cu?: number; autoscaling_limit_max_cu?: number };
}

/** A warehouse's own state as the badge says it. */
export function warehouseWord(raw: string | undefined): EngineStateName {
  switch ((raw ?? "").toUpperCase()) {
    case "RUNNING":
      return "running";
    case "STARTING":
      return "starting";
    case "STOPPED":
    case "STOPPING":
    case "DELETING":
    case "DELETED":
      return "stopped";
    default:
      return "unknown";
  }
}

/** A Lakebase compute's own state as the badge says it: suspended is idle, and one coming up is waking. */
export function lakebaseWord(raw: string | undefined): EngineStateName {
  const s = (raw ?? "").toUpperCase();
  if (s === "ACTIVE" || s === "RUNNING" || s === "READY") return "running";
  if (/IDLE|SUSPEND/.test(s)) return "idle";
  if (/INIT|START|RESUM|PROVISION|WAK|UPDAT|SCALING/.test(s)) return "waking";
  return "unknown";
}

export interface ConnectDeps {
  cfg: StrataConfig;
  /** The workspace host and the app's identity; absent without a workspace (a local run). */
  auth?: () => { host: string; authHeaders: () => Promise<Headers> };
  env: Record<string, string | undefined>;
  /** A short fact about the Volume archive, read with the app's own route (the header of one archive). */
  volumeFact?: () => Promise<string>;
  fetch?: typeof fetch;
  now?: () => number;
}

/** The start of an id, never the whole of it. */
export function redactId(id: string | undefined): string {
  return id ? `${id.slice(0, 8)}...` : "(set by Databricks Apps)";
}

const LIVE_TTL_MS = 15_000;
/** An engine's state is kept this long, for each source: the badge asks every few seconds, and the workspace is asked once in that time. */
const STATE_TTL_MS = 5_000;

async function withTimeout<T>(p: Promise<T>, ms: number): Promise<T> {
  let t: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([p, new Promise<never>((_, rej) => (t = setTimeout(() => rej(new Error("timed out")), ms)))]);
  } finally {
    clearTimeout(t);
  }
}

export function makeEngineConnect(deps: ConnectDeps) {
  const { cfg, env } = deps;
  const doFetch = deps.fetch ?? fetch;
  const now = deps.now ?? (() => Date.now());
  let held: { at: number; value: EngineConnect[] } | null = null;
  appCaches.register("engines.connect-live", "the live state shown on the engine cards (warehouse state, kept 15 seconds)", () => {
    const n = held ? 1 : 0;
    held = null;
    return n;
  });

  const states = new Map<StateSource, { at: number; value: EngineState }>();
  appCaches.register("engines.state", "what each engine is doing, for the badge's waiting words (kept 5 seconds)", () => {
    const n = states.size;
    states.clear();
    return n;
  });

  const host = (): string => {
    try {
      return deps.auth?.().host ?? "https://<workspace>";
    } catch {
      return "https://<workspace>";
    }
  };

  /** One read of a warehouse (`GET /api/2.0/sql/warehouses/{id}`): what both the engine card and the state route say is made from it. */
  async function readWarehouse(id: string | undefined): Promise<Read<WarehouseBody>> {
    if (!id) return { kind: "unset" };
    if (!deps.auth) return { kind: "noauth" };
    try {
      const a = deps.auth();
      const res = await withTimeout(doFetch(`${a.host.replace(/\/$/, "")}/api/2.0/sql/warehouses/${encodeURIComponent(id)}`, { headers: await a.authHeaders() }), 4000);
      if (!res.ok) return { kind: "http", status: res.status };
      return { kind: "ok", body: (await res.json()) as WarehouseBody };
    } catch (e) {
      return { kind: "error", message: e instanceof Error ? e.message : String(e) };
    }
  }

  /** One read of the Lakebase compute (`GET /api/2.0/postgres/{endpoint}`). */
  async function readLakebase(): Promise<Read<LakebaseBody>> {
    const ep = cfg.lakebaseEndpoint;
    if (!ep) return { kind: "unset" };
    if (!deps.auth) return { kind: "noauth" };
    try {
      const a = deps.auth();
      const res = await withTimeout(doFetch(`${a.host.replace(/\/$/, "")}/api/2.0/postgres/${ep.replace(/^\//, "")}`, { headers: await a.authHeaders() }), 4000);
      if (!res.ok) return { kind: "http", status: res.status };
      return { kind: "ok", body: (await res.json()) as LakebaseBody };
    } catch (e) {
      return { kind: "error", message: e instanceof Error ? e.message : String(e) };
    }
  }

  async function warehouseFact(id: string | undefined, what: string): Promise<LiveFact[]> {
    const r = await readWarehouse(id);
    switch (r.kind) {
      case "unset":
        return [{ label: what, value: "not set in this app", ok: false }];
      case "noauth":
        return [{ label: what, value: `${id} (no workspace to ask)` }];
      case "http":
        return [{ label: what, value: `${id}, state unknown (${r.status})` }];
      case "error":
        return [{ label: what, value: `${id}, state unknown (${r.message})` }];
      case "ok": {
        const w = r.body;
        const kind = [w.warehouse_type, w.cluster_size, w.enable_serverless_compute ? "serverless" : ""].filter(Boolean).join(", ");
        return [{ label: what, value: `${w.name ?? id} (${kind}) is ${w.state ?? "unknown"}`, ok: w.state === "RUNNING" }];
      }
    }
  }

  async function lakebaseFact(): Promise<LiveFact[]> {
    const r = await readLakebase();
    switch (r.kind) {
      case "unset":
        return [{ label: "Lakebase", value: "the app has no postgres resource", ok: false }];
      case "noauth":
        return [{ label: "Lakebase endpoint", value: cfg.lakebaseEndpoint ?? "" }];
      case "http":
        return [{ label: "Lakebase compute", value: `state unknown (${r.status})` }];
      case "error":
        return [{ label: "Lakebase compute", value: `state unknown (${r.message})` }];
      case "ok": {
        const s = r.body.status ?? {};
        const cu = s.autoscaling_limit_min_cu !== undefined ? `${s.autoscaling_limit_min_cu}-${s.autoscaling_limit_max_cu} CU` : "";
        return [{ label: "Lakebase compute", value: [s.current_state ?? "unknown", cu, s.suspend_timeout_duration ? `suspends after ${s.suspend_timeout_duration} idle` : ""].filter(Boolean).join(", "), ok: s.current_state === "ACTIVE" || s.current_state === "IDLE" }];
      }
    }
  }

  /** What one engine is doing now, from the same reads as the cards. Nothing here throws: a state that cannot be read is `unknown`. */
  async function readState(source: StateSource): Promise<EngineState> {
    let state: EngineStateName;
    if (source === "lakebase") {
      const r = await readLakebase();
      state = r.kind === "unset" ? "unconfigured" : r.kind === "ok" ? lakebaseWord(r.body.status?.current_state) : "unknown";
    } else {
      const r = await readWarehouse(source === "rt" ? cfg.rtWarehouseId : cfg.warehouseId);
      state = r.kind === "unset" ? "unconfigured" : r.kind === "ok" ? warehouseWord(r.body.state) : "unknown";
    }
    return { source, state, ready: state === "running" };
  }

  async function build(): Promise<EngineConnect[]> {
    const h = host();
    const tiles = `${cfg.schemaFqn}.tiles`;
    const sp = redactId(env.DATABRICKS_CLIENT_ID);
    const catalog = cfg.catalog ?? "<catalog>";
    const tileSql = `SELECT tile, tile_type FROM ${tiles} WHERE tile_id = :tile_id AND tileset = :tileset`;
    const [dbsql, rt, lake, vol] = await Promise.all([
      warehouseFact(cfg.warehouseId, "SQL warehouse"),
      warehouseFact(cfg.rtWarehouseId, "Lakehouse//RT warehouse"),
      lakebaseFact(),
      deps.volumeFact ? deps.volumeFact().then((v): LiveFact[] => [{ label: "Archive read", value: v, ok: true }]).catch((e): LiveFact[] => [{ label: "Archive read", value: `failed (${e instanceof Error ? e.message : String(e)})`, ok: false }]) : Promise.resolve<LiveFact[]>([]),
    ]);
    const rtLive: LiveFact[] = cfg.rtRecording ? [...rt, { label: "RT answers", value: `from the recording ${cfg.rtRecording}, not a live warehouse`, ok: false }] : rt;
    const pgHost = env.PGHOST ?? "<endpoint host>";
    const db = env.PGDATABASE ?? "databricks_postgres";
    const wells = `${cfg.lakebaseSchema}.${cfg.lakebaseWellsTable ?? "wells_sync"}`;
    const sheds = `${cfg.lakebaseSchema}.${cfg.lakebaseWatershedsTable ?? "aoi_watersheds_sync"}`;
    return [
      {
        id: "volume",
        title: "Volume PMTiles",
        summary: "The reference copy: a PMTiles archive for each tileset on a Unity Catalog Volume, read by range requests. No warehouse.",
        endpoint: [
          { label: "Folder", value: cfg.tilesDir ?? "(no tiles folder set)" },
          { label: "Object", value: `${cfg.tilesDir ?? "<tiles folder>"}/<tileset>.pmtiles` },
          { label: "API", value: `${h}/api/2.0/fs/files/...` },
        ],
        identity: [`The app's service principal (${sp}), signed in by Databricks Apps; the server reads the Files API for the browser (the browser never holds a token).`],
        grants: [`READ VOLUME on the data volume${cfg.volumeDir ? ` (${cfg.volumeDir})` : ""}: the bundle's data-volume resource gives it`],
        protocol: ["Files API GET with a Range header: the header, one directory, then the tiles in view", "the pmtiles reader in the browser asks the app's /api/pmtiles route, which the app serves from a range cache"],
        query: "(none: a byte range of the archive)",
        snippet: { lang: "bash", code: `curl -H "Authorization: Bearer $TOKEN" -H "Range: bytes=0-16383" \\\n  "${h}/api/2.0/fs/files${cfg.tilesDir ?? "/Volumes/<catalog>/<schema>/<volume>/tiles"}/vector_basin.pmtiles"` },
        live: vol,
        limits: "Serves every tileset; the archive's header is also where the tile type and zoom range of every engine come from.",
      },
      {
        id: "dbsql",
        title: "DBSQL warehouse",
        summary: "A statement for each tile on a SQL warehouse, over the view of every tile table.",
        endpoint: [
          { label: "Warehouse id", value: cfg.warehouseId ?? "(not set)" },
          { label: "View", value: tiles },
          { label: "API", value: `${h}/api/2.0/sql/statements` },
        ],
        identity: [`The app's service principal (${sp}); the Statement Execution API call carries its OAuth token (the app never stores one)`],
        grants: ["CAN USE on the warehouse (the bundle's sql-warehouse-id resource)", `USE CATALOG on ${catalog} and USE SCHEMA on ${cfg.schemaFqn}`, `SELECT on ${tiles}`],
        protocol: ["Statement Execution API, JSON_ARRAY inline", "the statement starts with no wait and is polled; one the route gives up on is cancelled by its id", "the tile comes back as a base64 cell"],
        query: tileSql,
        snippet: {
          lang: "bash",
          code: `curl -X POST "${h}/api/2.0/sql/statements/" -H "Authorization: Bearer $TOKEN" -d '{\n  "warehouse_id": "${cfg.warehouseId ?? "<id>"}",\n  "statement": "${tileSql}",\n  "parameters": [{"name":"tile_id","value":"123","type":"BIGINT"},{"name":"tileset","value":"naip","type":"STRING"}],\n  "wait_timeout": "0s", "format": "JSON_ARRAY", "disposition": "INLINE"\n}'`,
        },
        live: dbsql,
        limits: "A cold warehouse takes longer than the 1.5 s the route waits, so the Volume serves until it is up.",
      },
      {
        id: "rt",
        title: "Lakehouse RT",
        summary: "The same lookup on a Lakehouse//RT warehouse: one synchronous call that waits for the row.",
        endpoint: [
          { label: "Warehouse id", value: cfg.rtWarehouseId ?? "(not set)" },
          { label: "View", value: tiles },
          { label: "API", value: `${h}/api/2.0/sql/statements` },
        ],
        identity: [`The app's service principal (${sp}), as for the SQL warehouse`],
        grants: ["CAN USE on the RT warehouse (the rt-warehouse-id resource)", `USE CATALOG on ${catalog} and USE SCHEMA on ${cfg.schemaFqn}`, `SELECT on ${tiles}; every table under the view must be one RT can read (no FILE column)`],
        protocol: ["Statement Execution API, ARROW_STREAM inline", "wait_timeout 5s with on_wait_timeout CANCEL: one round trip, and the server cancels what it waited on"],
        query: tileSql,
        snippet: {
          lang: "bash",
          code: `curl -X POST "${h}/api/2.0/sql/statements/" -H "Authorization: Bearer $TOKEN" -d '{\n  "warehouse_id": "${cfg.rtWarehouseId ?? "<id>"}",\n  "statement": "${tileSql}",\n  "parameters": [{"name":"tile_id","value":"123","type":"BIGINT"},{"name":"tileset","value":"naip","type":"STRING"}],\n  "wait_timeout": "5s", "on_wait_timeout": "CANCEL", "format": "ARROW_STREAM", "disposition": "INLINE"\n}'`,
        },
        live: rtLive,
      },
      {
        id: "lakebase",
        title: "Lakebase (Postgres)",
        summary:
          cfg.lakebaseTiles === "postgis"
            ? "Postgres makes the tile: ST_AsMVT over the synced WKB tables, with the Volume's tile for the layers it does not make."
            : "The tile tables synced to Postgres, byte for byte: a tile is a read by key, as on DBSQL and Lakehouse//RT, and the bytes are the same.",
        endpoint: [
          { label: "Endpoint", value: cfg.lakebaseEndpoint ?? "(the app has no postgres resource)" },
          { label: "Host", value: pgHost },
          { label: "Database", value: db },
          { label: "Tables", value: cfg.lakebaseTiles === "postgis" ? `${wells}, ${sheds}` : `${cfg.lakebaseSchema}.<tile table>_sync, one for each table of the tile catalog (tiles_mvt_sync, scale_tiles_naip_sync ...)` },
          { label: "Mode", value: cfg.lakebaseTiles === "postgis" ? "PostGIS makes the tiles (STRATA_LAKEBASE_TILES=postgis)" : "synced bytes (STRATA_LAKEBASE_TILES=postgis makes the wells and watersheds with PostGIS instead)" },
        ],
        identity: [`The app's service principal (${sp}) is the Postgres role`, "the password is a short-lived OAuth database credential, made from the app's token and refreshed by AppKit's Lakebase plugin"],
        grants: ["CAN CONNECT AND CREATE on the postgres resource (the bundle's postgres resource)", `USAGE on schema ${cfg.lakebaseSchema}`, cfg.lakebaseTiles === "postgis" ? `SELECT on ${wells} and ${sheds}` : `SELECT on each <tile table>_sync (the serving grant job)`],
        protocol: ["Postgres wire protocol over TLS (pg)", cfg.lakebaseTiles === "postgis" ? "one statement for each tile; the address is bound as $1 $2 $3, and the layers' bytes come back as bytea" : "one statement for the tiles of a view that arrive together: the ids are one bigint[] parameter, and the tiles come back as bytea"],
        query:
          cfg.lakebaseTiles === "postgis"
            ? `SELECT ST_AsMVT(q, 'wells', 4096, 'geom') FROM (\n  SELECT ST_AsMVTGeom(ST_Transform(geom, 3857), ST_TileEnvelope($1, $2, $3), 4096, 64, true) AS geom, status, operator, state, ...\n  FROM ${wells} WHERE ST_SetSRID(ST_GeomFromWKB(wkb), 4326) && ST_Transform(ST_TileEnvelope($1, $2, $3), 4326)) q`
            : `SELECT tile_id, tile FROM ${cfg.lakebaseSchema}.tiles_mvt_sync WHERE tileset = $1 AND tile_id = ANY($2::bigint[])`,
        snippet: { lang: "bash", code: `psql "host=${pgHost} dbname=${db} user=<service principal application id> sslmode=require" \\\n  -W   # the password: databricks postgres generate-database-credential ${cfg.lakebaseEndpoint ?? "<endpoint>"}` },
        live: lake,
        limits: cfg.lakebaseTiles === "postgis" ? "Makes the wells from zoom 10 and the HUC-12 watersheds from zoom 11 of the basin tiles; the other layers and tilesets are the Volume's." : "Serves every tileset of the catalog whose table is synced; one that is not synced is a gap, said by the message on the map.",
      },
    ];
  }

  return {
    async all(): Promise<EngineConnect[]> {
      if (held && now() - held.at < LIVE_TTL_MS) return held.value;
      const value = await build();
      held = { at: now(), value };
      return value;
    },
    /** What `source` is doing: kept 5 s, so a badge that asks every few seconds costs the workspace one read. */
    async state(source: StateSource): Promise<EngineState> {
      const kept = states.get(source);
      if (kept && now() - kept.at < STATE_TTL_MS) return kept.value;
      const value = await readState(source);
      states.set(source, { at: now(), value });
      return value;
    },
  };
}

export function registerEngineConnect(app: express.Application, deps: ConnectDeps): void {
  const connect = makeEngineConnect(deps);
  app.get("/api/engines/connect", async (_req, res) => {
    try {
      res.json({ engines: await connect.all() });
    } catch (e) {
      sendError(res, e);
    }
  });
  // What an engine is doing now, for the badge's words while tiles are slow: `starting`, `waking` ... A recorded page never reaches the workspace.
  app.get("/api/engines/state", async (req, res) => {
    try {
      const source = STATE_SOURCES.find((s) => s === req.query.source);
      if (!source) throw new HttpError(`source must be one of ${STATE_SOURCES.join(", ")}`, 400);
      if (req.get("x-strata-recorded") !== undefined) {
        res.json({ source, state: "unknown", ready: false } satisfies EngineState);
        return;
      }
      res.json(await connect.state(source));
    } catch (e) {
      sendError(res, e);
    }
  });
}
