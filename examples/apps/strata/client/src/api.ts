// The calls the Act 3 to 5 panels make to the app server. Each throws an Error with the server's own sentence.
import { announceBlocked } from "./readOnly";

export interface ReplayStatus {
  running: boolean;
  starting: boolean;
  finished: boolean;
  sent: number;
  total: number;
  intervalMs: number;
  startedAt: number | null;
  lastSentAt: number | null;
  error: string | null;
  file: string | null;
  /** False when the server has no replay set up; `reason` says what is missing. */
  available?: boolean;
  reason?: string;
}

export interface ScreenResult {
  rows: { metric: string; value: number; unit: string; detail: string }[];
  ms: number;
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

/** One screened cell read from one engine: the engine's own time (request to answer, at the app server) and the cell's row, or null when the table has none. */
export interface ScreeningRead {
  engine: "dbsql" | "rt" | "lakebase";
  cell_id: string;
  ms: number | null;
  /** Where a recorded time came from, when the answer is a recording's. */
  note?: string;
  row: Record<string, unknown> | null;
}

export interface SavedAoi {
  id: number;
  name: string;
  note: string;
  created_at: string;
}

export interface RehearsalStatus {
  /** There is a place to keep recordings. */
  enabled: boolean;
  reason?: string;
  root: string | null;
  recording: string | null;
  captured: number;
  /** Responses left out because the recording was full. */
  skipped: number;
  /** Responses that could not be written; `error` says why. */
  failed: number;
  bytes: number;
  maxBytes: number;
  full: boolean;
  error: string | null;
}

/** What `POST /api/admin/cache/clear` answers: each server cache and how many entries it dropped. */
export interface ServerCacheReport {
  ok: boolean;
  clearedAt: string;
  total: number;
  ms: number;
  caches: { name: string; what: string; cleared: number | null; error?: string }[];
}

type Fetch = typeof fetch;

async function call<T>(fetchFn: Fetch, method: "GET" | "POST", path: string, body?: unknown, signal?: AbortSignal): Promise<T> {
  let res: Response;
  try {
    res = await fetchFn(path, {
      method,
      headers: body === undefined ? undefined : { "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal,
    });
  } catch (e) {
    if (signal?.aborted) throw e;
    throw new Error("the app server did not answer");
  }
  const text = await res.text();
  let json: unknown;
  try {
    json = text ? JSON.parse(text) : undefined;
  } catch {
    json = undefined;
  }
  if (!res.ok) {
    const j = json as { error?: string; recorded?: boolean; sent?: boolean; readOnly?: boolean } | undefined;
    // A read-only local live run refused a write: the sentence is also a toast, wherever the panel shows it.
    if (res.status === 403 && j?.readOnly && j.error) announceBlocked(j.error);
    // Recorded mode does not send what changes something: say so, and how to send it.
    if (j?.recorded && j.sent === false) throw new Error("Recorded mode: this was not sent. Press R to go live.");
    throw new Error(j?.error ?? `the app server answered ${res.status}`);
  }
  return json as T;
}

export function makeApi(fetchFn: Fetch = (...a) => fetch(...a)) {
  return {
    replay: {
      status: (signal?: AbortSignal) => call<ReplayStatus>(fetchFn, "GET", "/api/replay/status", undefined, signal),
      start: (speed?: number) => call<ReplayStatus>(fetchFn, "POST", "/api/replay/start", speed === undefined ? {} : { speed }),
      stop: () => call<ReplayStatus>(fetchFn, "POST", "/api/replay/stop", {}),
    },
    engines: {
      // A preset area sends its name too, so the report reads its raster metrics from a table; a drawn area sends the WKT alone.
      screen: (aoi_wkt: string, aoi_name?: string) => call<ScreenResult>(fetchFn, "POST", "/api/engines/screen", aoi_name === undefined ? { aoi_wkt } : { aoi_wkt, aoi_name }),
      // The clicks fall in the preset area named (the lease chosen on the switch), or in the area drawn (`{ wkt }`); with neither they fall in the hero area.
      burst: (users: number, seconds: number, aoi?: string | { wkt: string }) =>
        call<BurstResult>(fetchFn, "POST", "/api/engines/burst", aoi === undefined ? { users, seconds } : typeof aoi === "string" ? { users, seconds, aoi_name: aoi } : { users, seconds, aoi_wkt: aoi.wkt }),
    },
    screening: {
      read: (engine: ScreeningRead["engine"], cell_id: string, signal?: AbortSignal) => call<ScreeningRead>(fetchFn, "POST", "/api/screening/read", { engine, cell_id }, signal),
    },
    lakebase: {
      save: (name: string, note: string, wkt: string) => call<{ id: number }>(fetchFn, "POST", "/api/lakebase/aoi", { name, note, wkt }),
      list: () => call<SavedAoi[]>(fetchFn, "GET", "/api/lakebase/aoi"),
      postgis: (aoi_id: number) => call<{ count: number; ms: number }>(fetchFn, "POST", "/api/lakebase/postgis", { aoi_id }),
    },
  };
}

export type Api = ReturnType<typeof makeApi>;
export const api: Api = makeApi();

/** The presenter menu's calls: kept apart from the panels' `Api`, because only the menu makes them. */
export function makeRehearseApi(fetchFn: Fetch = (...a) => fetch(...a)) {
  return {
    status: (signal?: AbortSignal) => call<RehearsalStatus>(fetchFn, "GET", "/api/rehearse/status", undefined, signal),
    start: (name: string, replace = false) => call<RehearsalStatus>(fetchFn, "POST", "/api/rehearse/start", { name, replace }),
    stop: () => call<RehearsalStatus>(fetchFn, "POST", "/api/rehearse/stop", {}),
    /** Says which step is in view, so a rehearsal can keep how long each step was on screen. A failure is not the presenter's concern. */
    step: (act: string, step: string) => call<void>(fetchFn, "POST", "/api/rehearse/step", { act, step }).catch(() => undefined),
    /** The recordings that can be played, and whether this app can also record (STRATA_REHEARSAL=1). */
    recordings: (signal?: AbortSignal) => call<{ names: string[]; rehearsal: boolean; reason?: string }>(fetchFn, "GET", "/api/recordings", undefined, signal),
  };
}

export type RehearseApi = ReturnType<typeof makeRehearseApi>;
export const rehearseApi: RehearseApi = makeRehearseApi();

/** The cache control's call, apart from the panels' `Api`: only the footer's menu makes it. */
export function makeCacheApi(fetchFn: Fetch = (...a) => fetch(...a)) {
  return {
    /** Empties every cache the app server keeps. */
    clear: (signal?: AbortSignal) => call<ServerCacheReport>(fetchFn, "POST", "/api/admin/cache/clear", {}, signal),
  };
}

export type CacheApi = ReturnType<typeof makeCacheApi>;
export const cacheApi: CacheApi = makeCacheApi();

/** The serving system's call, apart from the panels' `Api`: made when the footer's Tiles source or the fallback switch changes (see map/serving.ts). */
export function makeServingApi(fetchFn: Fetch = (...a) => fetch(...a)) {
  return {
    /** Empties the tiles the app server holds for one source, so its next tiles are read from it. The archives' headers and directories are kept. */
    evict: (source: string, signal?: AbortSignal) => call<{ ok: boolean; source: string; evicted: number }>(fetchFn, "POST", `/api/admin/serving/${source}/evict`, {}, signal),
  };
}

export type ServingApi = ReturnType<typeof makeServingApi>;
export const servingApi: ServingApi = makeServingApi();
