// Act 4: the same AOI on three engines. This file holds the two that run SQL over the Statement Execution API:
// the full screening report on a SQL warehouse, and point lookups under a burst of simulated users on Lakehouse//RT.
// The third engine, Lakebase, is in lakebase.ts.
import type express from "express";
import { heroAoiWkt, randomPointIn, validateAoiWkt } from "../aoi.js";
import { HttpError as EngineError, sendError } from "../http.js";
import type { Row, SqlRunner } from "../sql/runner.js";

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$/;

/** Runs the screening report for an AOI and returns its rows. */
export interface ScreenEngine {
  screen(aoiWkt: string, signal?: AbortSignal): Promise<Row[]>;
}

/** One click lookup: the assets near a point. It reports its own latency, which is the number the panel is about. */
export interface RtLookup {
  lookup(p: { lon: number; lat: number; radiusM: number }, signal?: AbortSignal): Promise<{ ms: number }>;
}

/** The screening report: the UC function `screen_aoi`, run on a SQL warehouse. `schema` is `catalog.schema`. */
export function dbsqlScreen(runner: SqlRunner, schema: string): ScreenEngine {
  if (!IDENT.test(schema)) throw new Error(`schema "${schema}" is not a plain name`);
  return {
    async screen(aoiWkt, signal) {
      // strata:snippet screen-sql
      const statement = `SELECT metric, value, unit, detail FROM ${schema}.screen_aoi(:aoi_wkt)`;
      const { rows } = await runner.run(statement, [{ name: "aoi_wkt", value: aoiWkt, type: "STRING" }], signal);
      // strata:end
      return rows;
    },
  };
}

/** A click lookup: the UC function `assets_near`, run on Lakehouse//RT in one call. */
export function rtLookup(runner: SqlRunner, schema: string, now: () => number = () => performance.now()): RtLookup {
  if (!IDENT.test(schema)) throw new Error(`schema "${schema}" is not a plain name`);
  return {
    async lookup({ lon, lat, radiusM }, signal) {
      const t0 = now();
      // strata:snippet lookup-sql
      const statement = `SELECT * FROM ${schema}.assets_near(:lon, :lat, :radius_m)`;
      await runner.run(
        statement,
        [
          { name: "lon", value: String(lon), type: "DOUBLE" },
          { name: "lat", value: String(lat), type: "DOUBLE" },
          { name: "radius_m", value: String(radiusM), type: "DOUBLE" },
        ],
        signal,
      );
      // strata:end
      return { ms: now() - t0 };
    },
  };
}

/** Nearest-rank percentile of a list (0 for an empty one). */
export function percentile(values: number[], p: number): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))];
}

export interface BurstRequest {
  users?: number;
  seconds?: number;
}

export interface BurstResult {
  p50: number;
  p95: number;
  qps: number;
  errors: number;
  requests: number;
  users: number;
  seconds: number;
  /** The request asked for more than the caps allow. */
  capped: boolean;
  elapsedMs: number;
}

export interface EnginesDeps {
  dbsql?: ScreenEngine;
  rt?: RtLookup;
  /** The AOI the clicks fall in. Default: the hero AOI. */
  aoi?: string;
  /** So that a misclick cannot hammer a warehouse. */
  caps?: { users: number; seconds: number };
  /** How often a simulated user clicks. Default: once a second. */
  intervalMs?: number;
  radiusM?: number;
  rng?: () => number;
  sleep?: (ms: number) => Promise<void>;
  now?: () => number;
}

export const DEFAULT_BURST = { users: 50, seconds: 10 };
export const DEFAULT_CAPS = { users: 100, seconds: 30 };
const DEFAULT_RADIUS_M = 500;

function pick(v: unknown, fallback: number): number {
  return typeof v === "number" && Number.isFinite(v) && v > 0 ? Math.floor(v) : fallback;
}

export interface Engines {
  screen(aoiWkt: string): Promise<{ rows: Row[]; ms: number }>;
  burst(req: BurstRequest): Promise<BurstResult>;
}

export function makeEngines(deps: EnginesDeps): Engines {
  const caps = deps.caps ?? DEFAULT_CAPS;
  const interval = deps.intervalMs ?? 1000;
  const rng = deps.rng ?? Math.random;
  const sleep = deps.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
  const now = deps.now ?? (() => performance.now());
  let bursting = false;

  return {
    async screen(aoiWkt) {
      const check = validateAoiWkt(aoiWkt);
      if (!check.ok) throw new EngineError(check.error, 400);
      if (!deps.dbsql) throw new EngineError("no SQL warehouse is configured: set STRATA_WAREHOUSE_ID", 503);
      const t0 = now();
      const rows = await deps.dbsql.screen(check.wkt);
      return { rows, ms: Math.round(now() - t0) };
    },

    async burst(req) {
      if (!deps.rt) throw new EngineError("Lakehouse//RT is not configured: set STRATA_RT_WAREHOUSE_ID", 503);
      if (bursting) throw new EngineError("a burst is already running", 409);
      const askedUsers = pick(req?.users, DEFAULT_BURST.users);
      const askedSeconds = pick(req?.seconds, DEFAULT_BURST.seconds);
      const users = Math.min(askedUsers, caps.users);
      const seconds = Math.min(askedSeconds, caps.seconds);
      const rt = deps.rt;
      const aoi = deps.aoi ?? heroAoiWkt();
      const radiusM = deps.radiusM ?? DEFAULT_RADIUS_M;
      bursting = true;
      try {
        const latencies: number[] = [];
        let errors = 0;
        let requests = 0;
        const t0 = now();
        const horizon = seconds * 1000;
        // Each user clicks once an interval, from an offset of their own, so the load is steady and not a wave.
        const user = async (u: number) => {
          const offset = (u / users) * interval;
          for (let at = offset; at < horizon; at += interval) {
            const wait = at - (now() - t0);
            if (wait > 0) await sleep(wait);
            const [lon, lat] = randomPointIn(aoi, rng);
            requests++;
            try {
              latencies.push((await rt.lookup({ lon, lat, radiusM })).ms);
            } catch {
              errors++;
            }
          }
        };
        await Promise.all(Array.from({ length: users }, (_v, u) => user(u)));
        const elapsedMs = Math.max(1, now() - t0);
        return {
          p50: percentile(latencies, 50),
          p95: percentile(latencies, 95),
          qps: Math.round((requests / (elapsedMs / 1000)) * 10) / 10,
          errors,
          requests,
          users,
          seconds,
          capped: askedUsers > users || askedSeconds > seconds,
          elapsedMs: Math.round(elapsedMs),
        };
      } finally {
        bursting = false;
      }
    },
  };
}

export function registerEngineRoutes(app: express.Application, engines: Engines): void {
  app.post("/api/engines/screen", async (req, res) => {
    try {
      res.json(await engines.screen((req.body as { aoi_wkt?: string } | undefined)?.aoi_wkt as string));
    } catch (e) {
      sendError(res, e);
    }
  });
  app.post("/api/engines/burst", async (req, res) => {
    try {
      res.json(await engines.burst((req.body as BurstRequest | undefined) ?? {}));
    } catch (e) {
      sendError(res, e);
    }
  });
}
