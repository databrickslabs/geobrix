// Act 4: the same AOI on three engines. This file holds the two that run SQL over the Statement Execution API:
// the full screening report on a SQL warehouse, and point lookups under a burst of simulated users on Lakehouse//RT.
// The third engine, Lakebase, is in lakebase.ts.
import type express from "express";
import { heroAoiWkt, presetAoiName, presetAoiWkt, randomPointIn, validateAoiWkt, validateDrawnAoi, type PresetAoiName } from "../aoi.js";
import { HttpError as EngineError, sendError } from "../http.js";
import type { Row, SqlRunner } from "../sql/runner.js";

const IDENT = /^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$/;

/** Runs the screening report for an AOI and returns its rows. */
export interface ScreenEngine {
  /** `aoiName` names a preset AOI (`hero`, `escarpment`): the report then reads its raster metrics from a table and returns at once. */
  screen(aoiWkt: string, signal?: AbortSignal, aoiName?: string): Promise<Row[]>;
}

/** One click lookup: the assets near a point. It reports its own latency, which is the number the panel is about. */
export interface RtLookup {
  lookup(p: { lon: number; lat: number; radiusM: number }, signal?: AbortSignal): Promise<{ ms: number }>;
}

// `screen_aoi` reads rasters through the Unity Catalog function `gbx_rst_fromfile`, which Databricks SQL 2026.49 and later refuse. On such a warehouse the
// function is missing (a missing-routine error) or its call is refused (FILE_ACCESS_IN_CATALOG_OBJECT). Either is turned into one plain sentence (a 501) the
// card shows as it is: it needs a warehouse pinned to 2026.48. Only those errors are: any other failure stays loud.
// The check reads the error's code and the name of the routine it names. The runner keeps the first line of the message only, so the statement is not in it.
const MISSING_ROUTINE = /UNRESOLVED_ROUTINE|ROUTINE_NOT_FOUND|FUNCTION_NOT_FOUND|FILE_ACCESS_IN_CATALOG_OBJECT|\broutines?\b.*\bcannot be found/i;
const FROMFILE_ROUTINES = /\b(screen_aoi|aoi_raster_stats|raster_values_at_points|wells_on_slope|gbx_rst_fromfile|gbx__fromfile_\w+)\b/i;
export const FROMFILE_UNAVAILABLE =
  "Needs a SQL warehouse pinned to Databricks SQL 2026.48: screen_aoi reads rasters through gbx_rst_fromfile, which Databricks SQL 2026.49 and later refuse in a Unity Catalog function. See Known limitations in the 0.6.1 release notes.";

/** True when `e` is a warehouse error that a routine of the raster screening (or `gbx_rst_fromfile`) is not there, or that its call is refused. */
export function isFromfileMissing(e: unknown): boolean {
  const text = e instanceof Error ? e.message : String(e);
  return MISSING_ROUTINE.test(text) && FROMFILE_ROUTINES.test(text);
}

/** The screening report: the UC function `screen_aoi`, run on a SQL warehouse. `schema` is `catalog.schema`. */
export function dbsqlScreen(runner: SqlRunner, schema: string): ScreenEngine {
  if (!IDENT.test(schema)) throw new Error(`schema "${schema}" is not a plain name`);
  return {
    async screen(aoiWkt, signal, aoiName) {
      // strata:snippet screen-sql
      // A preset area passes its name, so the raster metrics come from a precomputed table; a drawn area passes the WKT alone.
      const params = [{ name: "aoi_wkt", value: aoiWkt, type: "STRING" as const }];
      if (aoiName) params.push({ name: "aoi_name", value: aoiName, type: "STRING" as const });
      const call = aoiName ? "screen_aoi(:aoi_wkt, :aoi_name)" : "screen_aoi(:aoi_wkt)";
      const { rows } = await runner.run(`SELECT metric, value, unit, detail FROM ${schema}.${call}`, params, signal);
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
  /** The preset area the clicks fall in (`hero`, `escarpment`): the lease the presenter chose. Without it they fall in the hero. */
  aoi_name?: string;
  /** An area the presenter drew, as WKT: checked like any drawn area. The clicks fall in it. Not together with `aoi_name`. */
  aoi_wkt?: string;
}

export interface BurstResult {
  /** Of the lookups that answered; null when none did. */
  p50: number | null;
  p95: number | null;
  qps: number;
  errors: number;
  requests: number;
  users: number;
  seconds: number;
  elapsedMs: number;
}

export interface EnginesDeps {
  dbsql?: ScreenEngine;
  rt?: RtLookup;
  /** The AOI the clicks fall in when the request names none. Default: the hero AOI. */
  aoi?: string;
  /** How many drawn areas may be read live at once; one more is a 429. Default 4. */
  maxLiveScreens?: number;
  /** A report that has not finished by then is cancelled and its place freed (a 504). Default 120 s. */
  screenTimeoutMs?: number;
  /** So that a misclick cannot hammer a warehouse. */
  caps?: { users: number; seconds: number };
  /** How often a simulated user clicks. Default: once a second. */
  intervalMs?: number;
  radiusM?: number;
  rng?: () => number;
  /** Waits `ms`, or ends early when the signal fires. */
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  now?: () => number;
}

export const DEFAULT_BURST = { users: 50, seconds: 10 };
export const DEFAULT_CAPS = { users: 100, seconds: 30 };
const DEFAULT_RADIUS_M = 500;

/** A request value: missing is the default, anything else must be a whole number from 1 to the cap. */
function wholeNumber(v: unknown, name: string, fallback: number, cap: number): number {
  if (v === undefined) return fallback;
  if (typeof v !== "number" || !Number.isInteger(v) || v < 1 || v > cap) throw new EngineError(`${name} must be a whole number from 1 to ${cap}`, 400);
  return v;
}

export interface Engines {
  /** `aoiName` is a preset (`hero`, `escarpment`) and must go with that preset's own polygon; a drawn AOI has no name. */
  screen(aoiWkt: string, aoiName?: string, signal?: AbortSignal): Promise<{ rows: Row[]; ms: number }>;
  /** Runs the burst; it stops issuing lookups when `signal` fires (the client went away). */
  burst(req: BurstRequest, signal?: AbortSignal): Promise<BurstResult>;
}

export function makeEngines(deps: EnginesDeps): Engines {
  const caps = deps.caps ?? DEFAULT_CAPS;
  const interval = deps.intervalMs ?? 1000;
  const rng = deps.rng ?? Math.random;
  const sleep =
    deps.sleep ??
    ((ms: number, signal?: AbortSignal) =>
      new Promise<void>((resolve) => {
        if (signal?.aborted) return resolve();
        const t = setTimeout(done, ms);
        function done() {
          clearTimeout(t);
          signal?.removeEventListener("abort", done);
          resolve();
        }
        signal?.addEventListener("abort", done, { once: true });
      }));
  const now = deps.now ?? (() => performance.now());
  let bursting = false;
  // A drawn area is a raster read of about 15 s. The same area asked again while it runs (a double click, a second tab)
  // joins the read in flight instead of starting another, and only a few different areas read at once.
  // The read is cancelled (the statement too) when it has run too long, or when every caller waiting for it has gone away.
  interface Read {
    promise: Promise<{ rows: Row[]; ms: number }>;
    ac: AbortController;
    waiting: number;
  }
  const inflight = new Map<string, Read>();
  const maxLive = deps.maxLiveScreens ?? 4;
  const screenTimeoutMs = deps.screenTimeoutMs ?? 120_000;

  return {
    async screen(aoiWkt, aoiName, signal) {
      // With no name the area is one the presenter drew, and the report reads its rasters live: it must be lease-sized.
      const check = aoiName === undefined || aoiName === null ? validateDrawnAoi(aoiWkt) : validateAoiWkt(aoiWkt);
      if (!check.ok) throw new EngineError(check.error, 400);
      // A name is only a way to read a table: it must be a preset, and the polygon must be that preset's, so a name cannot
      // pass the numbers of one area off for another.
      let preset: string | undefined;
      if (aoiName !== undefined && aoiName !== null) {
        preset = presetAoiName(aoiName);
        if (!preset) throw new EngineError("aoi_name must be hero or escarpment", 400);
        const norm = (w: string) => w.replace(/\s+/g, " ").trim();
        if (norm(check.wkt) !== norm(presetAoiWkt(preset as PresetAoiName))) throw new EngineError(`aoi_wkt is not the ${preset} area`, 400);
      }
      if (!deps.dbsql) throw new EngineError("no SQL warehouse is configured: set STRATA_WAREHOUSE_ID", 503);
      const dbsql = deps.dbsql;
      const start = (ac: AbortController) => async () => {
        const t0 = now();
        let timedOut = false;
        const timer = setTimeout(() => {
          timedOut = true;
          ac.abort();
        }, screenTimeoutMs);
        try {
          const rows = await dbsql.screen(check.wkt, ac.signal, preset);
          return { rows, ms: Math.round(now() - t0) };
        } catch (e) {
          if (timedOut) throw new EngineError(`the report did not finish in ${Math.round(screenTimeoutMs / 1000)} s and was cancelled`, 504);
          if (isFromfileMissing(e)) throw new EngineError(FROMFILE_UNAVAILABLE, 501);
          throw e;
        } finally {
          clearTimeout(timer);
        }
      };
      // A preset reads a table and answers at once: only a drawn area (no name) is held to one read at a time.
      if (preset) {
        const ac = new AbortController();
        signal?.addEventListener("abort", () => ac.abort(), { once: true });
        return start(ac)();
      }
      const key = check.wkt.replace(/\s*,\s*/g, ",").replace(/\s+/g, " ");
      let read = inflight.get(key);
      if (!read) {
        if (inflight.size >= maxLive) throw new EngineError(`${maxLive} drawn areas are being read already: wait for one to finish`, 429);
        const ac = new AbortController();
        const created: Read = { ac, waiting: 0, promise: undefined as never };
        created.promise = start(ac)().finally(() => {
          if (inflight.get(key) === created) inflight.delete(key);
        });
        // Nobody may be left to hear a read that was cancelled for having no one waiting.
        created.promise.catch(() => undefined);
        inflight.set(key, created);
        read = created;
      }
      // The read is cancelled, and its place freed at once, when the last caller waiting for it goes away.
      const mine = read;
      mine.waiting++;
      signal?.addEventListener(
        "abort",
        () => {
          if (--mine.waiting > 0) return;
          if (inflight.get(key) === mine) inflight.delete(key);
          mine.ac.abort();
        },
        { once: true },
      );
      return mine.promise;
    },

    async burst(req, signal) {
      if (!deps.rt) throw new EngineError("Lakehouse//RT is not configured: set STRATA_RT_WAREHOUSE_ID", 503);
      // A request is checked before anything runs, and before the guard: a bad one must not start or block a burst.
      const users = wholeNumber(req?.users, "users", DEFAULT_BURST.users, caps.users);
      const seconds = wholeNumber(req?.seconds, "seconds", DEFAULT_BURST.seconds, caps.seconds);
      // The clicks fall in the lease the request names, or in the area it draws: Lease B must not be probed with points of Lease A.
      let named: string | undefined;
      const hasName = req?.aoi_name !== undefined && req.aoi_name !== null;
      const hasWkt = req?.aoi_wkt !== undefined && req.aoi_wkt !== null;
      if (hasName && hasWkt) throw new EngineError("send aoi_name or aoi_wkt, not both", 400);
      if (hasName) {
        const preset = presetAoiName(req.aoi_name);
        if (!preset) throw new EngineError("aoi_name must be hero or escarpment", 400);
        named = presetAoiWkt(preset);
      } else if (hasWkt) {
        const drawn = validateDrawnAoi(req.aoi_wkt);
        if (!drawn.ok) throw new EngineError(drawn.error, 400);
        named = drawn.wkt;
      }
      if (bursting) throw new EngineError("a burst is already running", 409);
      const rt = deps.rt;
      const aoi = named ?? deps.aoi ?? heroAoiWkt();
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
            if (wait > 0) await sleep(wait, signal);
            if (signal?.aborted) return;
            const [lon, lat] = randomPointIn(aoi, rng);
            requests++;
            try {
              latencies.push((await rt.lookup({ lon, lat, radiusM }, signal)).ms);
            } catch {
              errors++;
            }
          }
        };
        await Promise.all(Array.from({ length: users }, (_v, u) => user(u)));
        const elapsedMs = Math.max(1, now() - t0);
        return {
          p50: latencies.length ? percentile(latencies, 50) : null,
          p95: latencies.length ? percentile(latencies, 95) : null,
          qps: Math.round((requests / (elapsedMs / 1000)) * 10) / 10,
          errors,
          requests,
          users,
          seconds,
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
    // A browser that goes away stops waiting for the report: the last one to go cancels the read and frees its place.
    const ac = new AbortController();
    res.on("close", () => {
      if (!res.writableEnded) ac.abort();
    });
    try {
      const body = req.body as { aoi_wkt?: string; aoi_name?: string } | undefined;
      res.json(await engines.screen(body?.aoi_wkt as string, body?.aoi_name, ac.signal));
    } catch (e) {
      sendError(res, e);
    }
  });
  app.post("/api/engines/burst", async (req, res) => {
    // A browser that goes away stops the burst: nobody is waiting for its numbers.
    const ac = new AbortController();
    res.on("close", () => {
      if (!res.writableEnded) ac.abort();
    });
    try {
      res.json(await engines.burst((req.body as BurstRequest | undefined) ?? {}, ac.signal));
    } catch (e) {
      sendError(res, e);
    }
  });
}
