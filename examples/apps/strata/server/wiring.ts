// Puts the live routes together from the configuration: the replay, the two SQL engines, Lakebase and the live queries.
// Each one that lacks something it needs stays off and says what is missing, so the rest of the app still runs.
import type express from "express";
import { ENGINE_MODES, type StrataConfig } from "./config.js";
import { volumeReplaySource, parseReplayJsonl } from "./replay/source.js";
import { realZerobus, resolveZerobusEndpoint, type ZerobusLike } from "./replay/zerobus.js";
import { dbsqlScreen, makeEngines, registerEngineRoutes, rtLookup } from "./routes/engines.js";
import { makeLakebase, registerLakebaseRoutes, type PgLike } from "./routes/lakebase.js";
import { makeLive, registerLiveRoutes } from "./routes/live.js";
import { filesApiSource, makeProducts, registerProductRoutes, sqlProductTable, type ProductTable } from "./routes/products.js";
import { lakebaseCellReader, makeScreening, registerScreeningRoutes, sqlCellReader } from "./routes/screening.js";
import { HttpError } from "./http.js";
import { makeReplay, registerReplayRoutes, type Replay } from "./routes/replay.js";
import { StatementRunner, type SqlRunner } from "./sql/runner.js";
import { filesApiRoot } from "./recordingFs.js";
import { makeRehearsal, type Rehearsal } from "./routes/rehearse.js";

/** The app's own identity: the workspace host and the headers that sign a call. */
export interface WorkspaceAuth {
  host: string;
  authHeaders: () => Promise<Headers>;
}

export interface LiveWiringDeps {
  cfg: StrataConfig;
  /** Undefined when there is no workspace to call (nothing here works then). */
  auth?: () => WorkspaceAuth;
  /** The Lakebase connection of the AppKit plugin, when the app has one. */
  pg?: PgLike | null;
  /** Replaceable, for tests. */
  zerobus?: ZerobusLike;
}

export function runnerFor(warehouseId: string | undefined, mode: "sync" | "poll", auth: (() => WorkspaceAuth) | undefined): SqlRunner | undefined {
  if (!warehouseId || !auth) return undefined;
  return new StatementRunner({ ...auth(), warehouseId, mode });
}

/** The replay, or why there is none. */
export function buildReplay(d: LiveWiringDeps): { replay: Replay | null; unavailable?: string } {
  const { cfg, auth } = d;
  if (!auth) return { replay: null, unavailable: "no workspace credentials" };
  if (!cfg.catalog) return { replay: null, unavailable: "no catalog: set STRATA_DATA_VOLUME or STRATA_CATALOG" };
  if (!d.zerobus && (!cfg.zerobusClientId || !cfg.zerobusClientSecret)) {
    return { replay: null, unavailable: "no service principal credentials for Zerobus (DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET)" };
  }
  if (!cfg.replayFile && !cfg.volumeDir) return { replay: null, unavailable: "no replay file: set STRATA_REPLAY_FILE or STRATA_DATA_VOLUME" };

  const source = volumeReplaySource({ file: cfg.replayFile, volumeDir: cfg.volumeDir, api: auth() });
  let endpoint: string | undefined;
  const zerobus: ZerobusLike = d.zerobus ?? {
    async open() {
      const a = auth();
      endpoint ??= await resolveZerobusEndpoint({ ...a, override: cfg.zerobusEndpoint });
      return realZerobus({
        endpoint,
        workspaceUrl: a.host,
        table: `${cfg.schemaFqn}.telemetry_raw`,
        clientId: cfg.zerobusClientId as string,
        clientSecret: cfg.zerobusClientSecret as string,
      }).open();
    },
  };
  const replay = makeReplay({
    zerobus,
    describe: () => source.describe(),
    lines: async () => {
      const { lines, skipped } = parseReplayJsonl(await source.read());
      if (skipped > 0) console.warn(`[replay] skipped ${skipped} lines of ${source.describe()} that are not readings`);
      return lines;
    },
  });
  return { replay };
}

/** Mounts the replay, engine, Lakebase and live-query routes. Returns the replay, so the server can stop it on exit. */
export function registerLiveRoutesFor(app: express.Application, d: LiveWiringDeps): Replay | null {
  const { cfg } = d;
  const { replay, unavailable } = buildReplay(d);
  registerReplayRoutes(app, { replay, unavailable });

  const dbsql = runnerFor(cfg.warehouseId, ENGINE_MODES.dbsql, d.auth);
  const rt = runnerFor(cfg.rtWarehouseId, ENGINE_MODES.rt, d.auth);
  registerEngineRoutes(
    app,
    makeEngines({
      dbsql: dbsql && cfg.catalog ? dbsqlScreen(dbsql, cfg.schemaFqn) : undefined,
      rt: rt && cfg.catalog ? rtLookup(rt, cfg.schemaFqn) : undefined,
      caps: cfg.burstCaps,
    }),
  );
  registerLakebaseRoutes(app, makeLakebase({ pg: d.pg ?? null, wellsTable: cfg.lakebaseWellsTable, wkbColumn: cfg.lakebaseWkbColumn, schema: cfg.lakebaseSchema }));
  // The AOI products: a lease's COG, found in the aoi_products table and streamed from the Volume as the app. GET only, and never recorded.
  const noProducts: ProductTable = async () => {
    throw new HttpError("the products are not available: the app needs a SQL warehouse (STRATA_WAREHOUSE_ID) and a catalog", 503);
  };
  const authFor = d.auth;
  const noCredentials = async () => {
    throw new HttpError("the products are not available: the app has no workspace credentials", 503);
  };
  const noSource = { open: noCredentials, head: noCredentials };
  registerProductRoutes(
    app,
    makeProducts({
      table: dbsql && cfg.catalog ? sqlProductTable(dbsql, cfg.schemaFqn) : noProducts,
      root: cfg.catalog ? `/Volumes/${cfg.schemaFqn.split(".").join("/")}/products/` : undefined,
      source: authFor
        ? filesApiSource({
            get host() {
              return authFor().host;
            },
            authHeaders: () => authFor().authHeaders(),
          })
        : noSource,
    }),
  );
  registerScreeningRoutes(
    app,
    makeScreening({
      readers: {
        dbsql: dbsql && cfg.catalog ? sqlCellReader(dbsql, cfg.schemaFqn) : undefined,
        rt: rt && cfg.catalog ? sqlCellReader(rt, cfg.schemaFqn) : undefined,
        lakebase: lakebaseCellReader(d.pg ?? null, cfg.lakebaseScreeningTable, cfg.lakebaseSchema),
      },
    }),
  );
  registerLiveRoutes(app, makeLive({ dir: cfg.queriesDir, schema: cfg.schemaFqn, rt, dbsql }));
  return replay;
}

/**
 * The rehearsal: recordings on a Volume (the Files API, as the app's own identity). Without a place
 * for them it still exists, and its status says what to set.
 */
export function buildRehearsal(cfg: StrataConfig, auth?: () => WorkspaceAuth): Rehearsal {
  // Recordings are kept on a Volume (readConfig drops any other folder), written with the Files API as the app's identity.
  const dir = cfg.recordingsDir;
  const root = dir && auth ? filesApiRoot(auth(), dir) : undefined;
  return makeRehearsal({ root, rehearsal: cfg.rehearsal });
}
