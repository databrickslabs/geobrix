// Rehearsal and recorded mode.
//
// Rehearsal: every /api response is captured into a recording while the presenter runs the talk (STRATA_RECORD=1, or
// the presenter menu through /api/rehearse/start). Recorded mode: a request that carries the `x-strata-recorded` header
// (value 1, with the recording's name in `x-strata-recording`; a name as the value works too) is answered from the
// recording, after the time it took. A request the recording lacks goes to the live route and the answer says
// `x-strata-recorded: miss`, but only if it is a read: a request that is not a GET or HEAD is never sent live from
// recorded mode unless its path is on `READ_POSTS` or `ADMIN_POSTS`. It gets its recorded answer, else a 409 saying it was not sent. So a
// new POST route is refused until someone adds it to the list. The rehearsal itself (capture, and the /api/rehearse
// routes) exists only where STRATA_REHEARSAL=1. The tiles of the Volume are never recorded, and in recorded mode a tile
// of an engine that was not recorded comes from the Volume, marked.
import type express from "express";
import { HttpError, sendError } from "../http.js";
import { appCaches } from "../cache/registry.js";
import type { RecRoot } from "../recordingFs.js";
import { DWELL_ROUTE } from "../timing.js";
import { COUNT_ROUTE, makeRecorder, playChunks, RecordingFull, MAX_RECORDING_BYTES, type RecEntry, type RecordedResponse, type Recorder } from "../recorder.js";

export const RECORDED_HEADER = "x-strata-recorded";
export const RECORDING_HEADER = "x-strata-recording";
export const SESSION_HEADER = "x-strata-session";
const NAME = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;
/** The response headers worth keeping: the rest (cookies, lengths, encodings, dates) belong to the connection. */
const KEEP_HEADER = /^(content-type|cache-control|x-strata-.+|x-appkit-.+|access-control-expose-headers)$/;
/**
 * Not recorded: the Volume's bytes (the tiles, and a lease's product files) stay live, the tile counters are the current process's,
 * the menu is the app's own, and so are the admin routes (emptying the caches). The private content is never recorded either: whether it is shown is the switch of the deployment
 * that plays (STRATA_PRIVATE_CONTENT), so a recording carried to another workspace can neither show it there nor hide it.
 */
const SKIP = /^\/api\/(rehearse(\/|$)|recordings(\/|$)|admin\/|pmtiles\/|products\/|tiles\/(volume\/|stats)|strata\/private\/)/;
const ENGINE_TILE = /^\/api\/tiles\/(dbsql|rt|lakebase)\//i;
/** The route a Genie question is asked on, and the most questions one `asked` call looks up. */
export const GENIE_ROUTE = "/api/genie/default/messages";
const MAX_ASKED = 40;
/** Recorders kept in memory, and how long an index is trusted before the folder is read again. */
const MAX_RECORDERS = 8;
const REFRESH_MS = 30_000;

/** What a request that must not go live answers in recorded mode when the recording lacks it. */
export const NOT_SENT = { recorded: true, sent: false, message: "recorded mode: not sent" } as const;

/**
 * The POSTs that only read, and so may go live from recorded mode when the recording lacks them: the screening, the
 * analytics and live queries and the PostGIS count. Every other request that is not a GET or HEAD is refused. Genie is
 * not on the list: a question it is asked live starts a new conversation in the space, which is a write, so a question
 * the recording lacks is refused ("not sent"), and one it holds plays back.
 */
export const READ_POSTS: readonly RegExp[] = [
  /^\/api\/engines\/screen$/,
  /^\/api\/analytics\/query\/[^/]+$/,
  /^\/api\/live\/query\/[^/]+$/,
  /^\/api\/lakebase\/postgis$/,
];

/**
 * The POSTs that recorded mode lets through although they are not reads: they change nothing that is shown or kept, only the server's own memory. Today that is
 * emptying the caches (`/api/admin/cache/clear`) and emptying the tiles held for the source just selected (`/api/admin/serving/<source>/evict`). Each one is named
 * here on purpose; every other POST stays refused until someone adds it.
 */
export const ADMIN_POSTS: readonly RegExp[] = [/^\/api\/admin\/cache\/clear$/, /^\/api\/admin\/serving\/(volume|dbsql|rt|lakebase)\/evict$/];

/** A path as the routes see it: decoded, lower-cased, `//` collapsed, no trailing slash. Express matches case-insensitively and ignores a trailing slash. */
export function normalisePath(path: string): string {
  let p = path;
  try {
    p = decodeURIComponent(p);
  } catch {
    // an invalid escape stays as it is
  }
  p = p.toLowerCase().replace(/\/{2,}/g, "/");
  return p.length > 1 ? p.replace(/\/+$/, "") : p;
}

/**
 * Whether recorded mode refuses this request unless the recording holds it: anything that is not a GET or HEAD, bar the
 * read POSTs. The guarantee is for the client this app ships, which sends `x-strata-recorded` on every call in recorded
 * mode. The server reads that header and nothing else (not a query parameter, not a cookie), so a request made without
 * it is not in recorded mode, and nothing here stops it.
 */
export function mustNotSend(method: string, path: string): boolean {
  const m = method.toUpperCase();
  if (m === "GET" || m === "HEAD") return false;
  return !(m === "POST" && [...READ_POSTS, ...ADMIN_POSTS].some((r) => r.test(normalisePath(path))));
}

export interface RehearsalStatus {
  /** The rehearsal is switched on (STRATA_REHEARSAL=1) and there is a place to keep recordings. */
  enabled: boolean;
  reason?: string;
  root: string | null;
  recording: string | null;
  captured: number;
  /** Responses not kept because the recording was full. */
  skipped: number;
  /** Responses that could not be written (the Volume refused, for one): `error` says why. */
  failed: number;
  bytes: number;
  maxBytes: number;
  full: boolean;
  error: string | null;
}

export interface RehearsalDeps {
  /** STRATA_REHEARSAL=1: without it nothing is captured and the /api/rehearse routes answer 404. Playback needs no switch. */
  rehearsal?: boolean;
  /** Where recordings are kept; undefined when nothing is set up. */
  root?: RecRoot;
  maxBytes?: number;
  log?: (msg: string) => void;
  now?: () => number;
}

export function makeRehearsal(deps: RehearsalDeps) {
  const maxBytes = deps.maxBytes ?? MAX_RECORDING_BYTES;
  const log = deps.log ?? ((m: string) => console.log(`[rehearse] ${m}`));
  const now = deps.now ?? Date.now;
  /** Least recently used first. The one being recorded is never dropped. */
  const recorders = new Map<string, { rec: Recorder; at: number }>();
  let lastNames = "";
  let active: { name: string; recorder: Recorder } | null = null;
  let captured = 0;
  let skipped = 0;
  let failed = 0;
  let bytes = 0;
  let full = false;
  let error: string | null = null;
  /** The step in view, as the client last said (kept whether or not a rehearsal is running), and the dwell now open on it. */
  let current: { act: string; step: string } | null = null;
  let open: { act: string; step: string; entered: number } | null = null;

  /** Keeps how long a step was on screen as one entry of the recording: `act`, `step`, `entered`, `left` (epoch ms). */
  async function closeDwell(left: number): Promise<void> {
    const d = open;
    open = null;
    const a = active;
    if (!d || !a) return;
    const rec = { act: d.act, step: d.step, entered: d.entered, left };
    try {
      await a.recorder.capture({ route: DWELL_ROUTE, params: rec, status: 200, headers: {}, body: Buffer.from(JSON.stringify(rec)).toString("base64"), ms: left - d.entered });
      bytes = (await a.recorder.stats()).bytes;
    } catch (e) {
      if (e instanceof RecordingFull) {
        if (!full) log(e.message);
        full = true;
      } else {
        failed++;
        error = e instanceof Error ? e.message : String(e);
        log(`could not keep the dwell of ${d.step}: ${error}`);
      }
    }
  }

  const need = (): RecRoot => {
    if (!deps.root) throw new HttpError("no place for recordings: set STRATA_RECORDINGS_DIR (or STRATA_DATA_VOLUME)", 503);
    return deps.root;
  };
  const checked = (name: unknown): string => {
    if (typeof name !== "string" || !NAME.test(name)) throw new HttpError("a recording name is letters, digits, - and _ (up to 64)", 400);
    return name;
  };

  // The recorders kept for playback: each holds its recording's index and the place every session has reached in it. The one being recorded stays.
  appCaches.register("rehearse.recorders", "the recordings opened for playback, with each one's index and playback position", () => {
    let n = 0;
    for (const [k] of recorders) {
      if (k === active?.name) continue;
      recorders.delete(k);
      n++;
    }
    lastNames = "";
    return n;
  });

  function remember(name: string, rec: Recorder): void {
    recorders.delete(name);
    recorders.set(name, { rec, at: now() });
    for (const [k] of recorders) {
      if (recorders.size <= MAX_RECORDERS) break;
      if (k !== active?.name) recorders.delete(k);
    }
  }

  function recorderFor(name: string): Recorder {
    const have = recorders.get(name);
    if (have) {
      remember(name, have.rec);
      return have.rec;
    }
    const rec = makeRecorder(need().open(name), { maxBytes });
    remember(name, rec);
    return rec;
  }

  return {
    /**
     * The client says which step is in view. While a rehearsal runs, the step that was in view is closed as one dwell entry
     * (entered, left) and the new one is opened. Without a rehearsal it only remembers the step.
     */
    async enter(act: unknown, step: unknown): Promise<void> {
      const ok = (v: unknown): v is string => typeof v === "string" && /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/.test(v);
      if (!ok(act) || !ok(step)) throw new HttpError("a step is named by its act and its id", 400);
      if (current?.act === act && current.step === step) return;
      const t = now();
      current = { act, step };
      if (!active) return;
      await closeDwell(t);
      open = { act, step, entered: t };
    },

    /** Whether the rehearsal is switched on. */
    allowed: () => !!deps.rehearsal,

    status(): RehearsalStatus {
      return {
        enabled: !!deps.rehearsal && !!deps.root,
        reason: deps.root ? undefined : "no place for recordings: set STRATA_RECORDINGS_DIR (or STRATA_DATA_VOLUME)",
        root: deps.root?.describe() ?? null,
        recording: active?.name ?? null,
        captured,
        skipped,
        failed,
        bytes,
        maxBytes,
        full,
        error,
      };
    },

    /** Starts capturing into `name`. A name that holds a recording is refused unless `replace` says to start it again. */
    async start(nameIn: unknown, o: { replace?: boolean } = {}): Promise<RehearsalStatus> {
      if (!deps.rehearsal) throw new HttpError("the rehearsal is not switched on (STRATA_REHEARSAL=1)", 404);
      const name = checked(nameIn);
      if (active) throw new HttpError(`already recording ${active.name}: stop it first`, 409);
      const recorder = recorderFor(name);
      const have = await recorder.stats();
      if (have.count > 0) {
        if (!o.replace) throw new HttpError(`the recording ${name} exists: choose another name`, 409);
        await recorder.clear();
      }
      active = { name, recorder };
      // When it was started: the recording's details say so. A manifest that cannot be written does not stop the rehearsal; its date reads as unknown.
      await recorder.setManifest({ startedAt: new Date(now()).toISOString() }).catch((e: unknown) => log(`could not write the manifest of ${name}: ${e instanceof Error ? e.message : String(e)}`));
      // The step in view when the rehearsal starts is the first one timed.
      open = current ? { ...current, entered: now() } : null;
      captured = 0;
      skipped = 0;
      failed = 0;
      bytes = 0;
      full = false;
      error = null;
      log(`recording ${name} into ${need().describe()}`);
      return this.status();
    },

    async stop(): Promise<RehearsalStatus> {
      if (active) {
        await closeDwell(now());
        log(`stopped ${active.name}: ${captured} responses, ${(bytes / 1024).toFixed(0)} KB${skipped ? `, ${skipped} not kept` : ""}`);
        active = null;
      }
      return this.status();
    },

    /** The recordings there are. When the list has changed since it was last read, the recorders kept for playback are dropped. */
    async names(): Promise<string[]> {
      const names = await need().names();
      const key = names.join("\n");
      if (key !== lastNames) {
        lastNames = key;
        for (const [k] of recorders) if (k !== active?.name) recorders.delete(k);
      }
      return names;
    },

    /**
     * The recorder of an existing recording, or null when the name is not a recording. A name that is not one is not
     * kept, so a client cannot fill the cache with names; a recording is read again after a while, so one written by
     * another instance is found.
     */
    async playback(nameIn: unknown): Promise<Recorder | null> {
      if (typeof nameIn !== "string" || !NAME.test(nameIn) || !deps.root) return null;
      const have = recorders.get(nameIn);
      if (have && (active?.name === nameIn || now() - have.at < REFRESH_MS)) {
        remember(nameIn, have.rec);
        return (await have.rec.stats()).count > 0 ? have.rec : null;
      }
      recorders.delete(nameIn);
      const rec = makeRecorder(need().open(nameIn), { maxBytes });
      if ((await rec.stats()).count === 0) return null;
      remember(nameIn, rec);
      return rec;
    },

    active: () => active,

    async keep(entry: Omit<RecEntry, "body"> & { body: Buffer }): Promise<void> {
      const a = active;
      if (!a) return;
      const { body, route } = entry;
      try {
        await a.recorder.capture({ ...entry, body: body.toString("base64") });
        captured++;
        bytes = (await a.recorder.stats()).bytes;
      } catch (e) {
        if (e instanceof RecordingFull) {
          skipped++;
          if (!full) log(e.message);
          full = true;
        } else {
          // A write that failed is an error, not a response left out: the menu shows it.
          failed++;
          error = e instanceof Error ? e.message : String(e);
          log(`could not keep ${route}: ${error}`);
        }
      }
    },
  };
}

export type Rehearsal = ReturnType<typeof makeRehearsal>;

/** The request's own parameters: its query and, for a POST, its JSON body. */
export function paramsOf(req: express.Request): Record<string, unknown> {
  const out: Record<string, unknown> = { ...(req.query as Record<string, unknown>) };
  const body = req.body as unknown;
  if (body && typeof body === "object" && !Array.isArray(body)) Object.assign(out, body);
  else if (body !== undefined && body !== null && !(typeof body === "object" && Object.keys(body).length === 0)) out._body = body;
  return out;
}

function keptHeaders(res: express.Response): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(res.getHeaders())) {
    if (v !== undefined && KEEP_HEADER.test(k.toLowerCase())) out[k.toLowerCase()] = Array.isArray(v) ? v.join(", ") : String(v);
  }
  return out;
}

/** Collects what the route writes, and when each piece was written, without changing it. */
function tee(res: express.Response, t0: number): () => { body: Buffer; chunks?: { at: number; length: number }[] } {
  const pieces: { at: number; data: Buffer }[] = [];
  const add = (c: unknown, enc?: unknown) => {
    if (c === undefined || c === null || typeof c === "function") return;
    const data = Buffer.isBuffer(c) ? Buffer.from(c) : typeof c === "string" ? Buffer.from(c, typeof enc === "string" ? (enc as BufferEncoding) : "utf8") : Buffer.from(c as Uint8Array);
    if (data.length > 0) pieces.push({ at: Date.now() - t0, data });
  };
  const write = res.write.bind(res) as (...a: unknown[]) => boolean;
  const end = res.end.bind(res) as (...a: unknown[]) => express.Response;
  res.write = ((c: unknown, enc?: unknown, ...rest: unknown[]) => {
    add(c, enc);
    return write(c, enc, ...rest);
  }) as typeof res.write;
  res.end = ((c?: unknown, enc?: unknown, ...rest: unknown[]) => {
    add(c, enc);
    return end(c, enc, ...rest);
  }) as typeof res.end;
  return () => ({
    body: Buffer.concat(pieces.map((p) => p.data)),
    // Only a response written in several pieces needs its times (a Genie stream); one written once is one wait.
    chunks: pieces.length > 1 ? pieces.map((p) => ({ at: p.at, length: p.data.length })) : undefined,
  });
}

function refuse(res: express.Response): void {
  res.setHeader(RECORDED_HEADER, "miss");
  res.status(409).json(NOT_SENT);
}

/** The recording a request names: `x-strata-recording`, or the value of `x-strata-recorded` when that is a name and not `1`. */
function namedRecording(req: express.Request): string | undefined {
  const v = req.get(RECORDED_HEADER);
  return req.get(RECORDING_HEADER) ?? (v && v !== "1" ? v : undefined);
}

/**
 * The calls the Lakehouse//RT beat makes: the lookup burst, a tile read from RT, and a screening cell read on RT. With an RT
 * recording configured (STRATA_RT_RECORDING, on a workspace without RT), these are answered from that recording in live mode
 * too, so the rest of the talk stays live.
 */
export function isRtCall(route: string, params: unknown): boolean {
  if (route === "/api/engines/burst" || /^\/api\/tiles\/rt\//.test(route)) return true;
  return route === "/api/screening/read" && (params as { engine?: unknown } | null)?.engine === "rt";
}

/**
 * A query names its schema (`strata_schema`, catalog.schema). A recording keeps the schema of the workspace it was made on, and a
 * query sent here names this workspace's. Swapping one for the other before the lookup lets a recording made on one workspace play
 * on another; a request the recording lacks gets this workspace's schema back before it goes live.
 */
export function withSchema<T>(params: T, from: string | undefined, to: string | undefined): T {
  if (!from || !to || from === to) return params;
  const swap = (v: unknown, key?: string): unknown => {
    if (Array.isArray(v)) return v.map((x) => swap(x));
    if (v && typeof v === "object") {
      const o = v as Record<string, unknown>;
      if (key === "strata_schema" && o.value === from) return { ...o, value: to };
      return Object.fromEntries(Object.entries(o).map(([k, x]) => [k, swap(x, k)]));
    }
    return key === "strata_schema" && v === from ? to : v;
  };
  return swap(params) as T;
}

/** The schema a recording's queries name: its own recorded answer to /api/strata/config. Asked once per recording, in a session of its own. */
const recordedSchemas = new WeakMap<object, Promise<string | undefined>>();
function recordedSchema(playback: Recorder): Promise<string | undefined> {
  let p = recordedSchemas.get(playback);
  if (!p) {
    p = playback
      .serve("/api/strata/config", {}, { session: "strata-schema" })
      .then((hit) => (hit ? (JSON.parse(hit.body.toString("utf8")) as { strata_schema?: string }).strata_schema : undefined))
      .catch(() => undefined);
    recordedSchemas.set(playback, p);
  }
  return p;
}

/** Sends a recorded answer: its status and headers, marked `hit`, and a stream at its recorded times. */
async function sendHit(res: express.Response, hit: RecordedResponse, signal: AbortSignal): Promise<void> {
  res.status(hit.status);
  for (const [k, v] of Object.entries(hit.headers)) res.setHeader(k, v);
  res.setHeader(RECORDED_HEADER, "hit");
  res.setHeader("access-control-expose-headers", [res.getHeader("access-control-expose-headers"), RECORDED_HEADER].filter(Boolean).join(", "));
  if (hit.chunks) {
    // A stream plays as it was: each piece at its recorded time.
    res.flushHeaders();
    await playChunks(hit.chunks, (d) => void res.write(d), { signal });
    if (!signal.aborted) res.end();
    return;
  }
  res.end(hit.status === 204 || hit.status === 304 ? undefined : hit.body);
}

/** An engine tile that is not in the recording is read from the Volume, and its source header says so. */
function tileFromVolume(req: express.Request, res: express.Response): void {
  req.url = req.url.replace(ENGINE_TILE, "/api/tiles/volume/");
  const set = res.setHeader.bind(res);
  res.setHeader = ((k: string, v: unknown) => set(k, k.toLowerCase() === "x-strata-source" ? "volume;fallback=not-recorded" : (v as string))) as typeof res.setHeader;
}

export function recordingMiddleware(rehearsal: Rehearsal, opts: { rtRecording?: string; schema?: string } = {}): express.RequestHandler {
  const liveSchema = opts.schema;
  return async (req, res, next) => {
    try {
      // Everything below is decided on the path as the routes read it, not as it was typed.
      const route = normalisePath(req.path);
      // The header says recorded mode, with a recording named or not.
      const recordedMode = req.get(RECORDED_HEADER) !== undefined;

      // Live mode on a workspace whose RT beat plays from a recording: the RT calls are answered from it, the rest stays live.
      if (!recordedMode && opts.rtRecording && isRtCall(route, paramsOf(req))) {
        const playback = await rehearsal.playback(opts.rtRecording);
        const ac = new AbortController();
        res.on("close", () => ac.abort());
        const from = playback ? await recordedSchema(playback) : undefined;
        const hit = playback ? await playback.serve(route, withSchema(paramsOf(req), liveSchema, from), { session: req.get(SESSION_HEADER) ?? undefined, signal: ac.signal }) : null;
        if (res.destroyed || ac.signal.aborted) return;
        if (hit) return void (await sendHit(res, hit, ac.signal));
        res.setHeader(RECORDED_HEADER, "miss");
        if (ENGINE_TILE.test(route)) tileFromVolume(req, res);
        return next();
      }

      if (recordedMode) {
        const refused = mustNotSend(req.method, route);
        const playable = route.startsWith("/api/") && !SKIP.test(route);
        if (playable || refused) {
          const playback = playable ? await rehearsal.playback(namedRecording(req)) : null;
          const recorded = playback ? await recordedSchema(playback) : undefined;
          if (playback) {
            const ac = new AbortController();
            res.on("close", () => ac.abort());
            const opts = { session: req.get(SESSION_HEADER) ?? undefined, signal: ac.signal };
            const params = withSchema(paramsOf(req), liveSchema, recorded);
            let hit = await playback.serve(route, params, opts);
            // A PostGIS count of an AOI the recording saved, asked as the live database would never have it: the save and
            // its count play from the recording as the pair they were.
            const aoi = (params as { aoi_id?: unknown }).aoi_id;
            if (!hit && route === COUNT_ROUTE && typeof aoi === "number") {
              hit = await playback.serveFollowing((saved) => (saved as { id?: unknown } | null)?.id === aoi, opts);
            }
            if (res.destroyed || ac.signal.aborted) return;
            if (hit) return void (await sendHit(res, hit, ac.signal));
          }
          // Not in the recording. What could change something is not sent; the rest goes live, marked.
          if (refused) return refuse(res);
          if (!playable) return next();
          res.setHeader(RECORDED_HEADER, "miss");
          // An engine tile then comes from the Volume.
          if (ENGINE_TILE.test(route)) tileFromVolume(req, res);
          // A query that names the recording's workspace (a client that took its schema from the recording) asks this one's.
          if (req.body && typeof req.body === "object") req.body = withSchema(req.body, recorded, liveSchema);
          return next();
        }
        return next();
      }

      if (!route.startsWith("/api/") || SKIP.test(route) || !rehearsal.active()) return next();
      // A 304 has no body to play back: a rehearsal asks for the whole answer every time.
      delete req.headers["if-none-match"];
      delete req.headers["if-modified-since"];
      const t0 = Date.now();
      const collected = tee(res, t0);
      res.on("finish", () => {
        const { body, chunks } = collected();
        void rehearsal.keep({ route, params: paramsOf(req), status: res.statusCode, headers: keptHeaders(res), body, ms: Date.now() - t0, chunks });
      });
      next();
    } catch (e) {
      next(e);
    }
  };
}

/**
 * Mounts `mw` in front of the routes already on the app, just after the JSON body parser. AppKit mounts its own routes
 * (the analytics and Genie routers) before an extension runs, so a plain `app.use` would never see their requests.
 * Returns where it went, for the log. Works on Express 4 (`_router`) and 5 (`router`).
 */
export function mountFirst(app: express.Application, mw: express.RequestHandler): string {
  app.use(mw);
  const a = app as unknown as { _router?: { stack: { name?: string; handle?: unknown }[] }; router?: { stack: { name?: string; handle?: unknown }[] } };
  const stack = (a._router ?? a.router)?.stack;
  if (!stack) return "end of the stack";
  const layer = stack.pop() as { name?: string };
  let at = stack.map((l) => l.name).lastIndexOf("jsonParser");
  let where = "after the JSON parser";
  if (at < 0) {
    at = stack.map((l) => l.name).lastIndexOf("expressInit");
    where = at < 0 ? "first" : "after the request setup";
  }
  stack.splice(at + 1, 0, layer as never);
  return where;
}

export function registerRehearseRoutes(app: express.Application, rehearsal: Rehearsal): void {
  app.get("/api/rehearse/status", (_req, res) => {
    res.json(rehearsal.status());
  });
  app.post("/api/rehearse/start", async (req, res) => {
    try {
      const b = (req.body ?? {}) as { name?: unknown; replace?: unknown };
      res.json(await rehearsal.start(b.name, { replace: b.replace === true }));
    } catch (e) {
      sendError(res, e, 500);
    }
  });
  app.post("/api/rehearse/step", async (req, res) => {
    try {
      const b = (req.body ?? {}) as { act?: unknown; step?: unknown };
      await rehearsal.enter(b.act, b.step);
      res.status(204).end();
    } catch (e) {
      sendError(res, e, 500);
    }
  });
  app.post("/api/rehearse/stop", async (_req, res) => {
    res.json(await rehearsal.stop());
  });
}

/**
 * Mounts the capture and playback middleware and the routes. `GET /api/recordings` (the recordings that can be played, and
 * whether this app can also record) is always there. The /api/rehearse routes exist only when the rehearsal is switched
 * on; otherwise they answer 404.
 */
export function installRehearsal(app: express.Application, rehearsal: Rehearsal, opts: { rtRecording?: string; schema?: string } = {}): string {
  app.get("/api/recordings", async (_req, res) => {
    const rehearsalOn = rehearsal.allowed();
    try {
      res.json({ names: await rehearsal.names(), rehearsal: rehearsalOn });
    } catch (e) {
      // No place for recordings is not an error of the menu: it just has none to offer.
      if (e instanceof HttpError && e.status === 503) res.json({ names: [], rehearsal: rehearsalOn, reason: e.message });
      else sendError(res, e);
    }
  });
  // One recording's details, for the footer: when it was made, and how many steps and calls it holds.
  app.get("/api/recordings/:name", async (req, res) => {
    try {
      const rec = await rehearsal.playback(req.params.name);
      if (!rec) throw new HttpError("no such recording", 404);
      res.json({ name: req.params.name, ...(await rec.info()) });
    } catch (e) {
      sendError(res, e);
    }
  });
  // Which of these questions the recording holds, for the Agent dock's Suggestions: a recording offers only the questions it can play. A question is held when its
  // request (a new conversation: the words alone) is in the index; nothing is read from the recording's files, so this is cheap.
  app.get("/api/recordings/:name/asked", async (req, res) => {
    try {
      const rec = await rehearsal.playback(req.params.name);
      if (!rec) throw new HttpError("no such recording", 404);
      const q = req.query.content;
      const asked = (Array.isArray(q) ? q : q === undefined ? [] : [q]).filter((c): c is string => typeof c === "string").slice(0, MAX_ASKED);
      const held: string[] = [];
      for (const content of asked) if (await rec.has(GENIE_ROUTE, { content })) held.push(content);
      res.json({ name: req.params.name, asked: held });
    } catch (e) {
      sendError(res, e);
    }
  });
  if (rehearsal.allowed()) registerRehearseRoutes(app, rehearsal);
  else {
    // The client says which step is in view on every step; with the rehearsal off that is nothing to keep, and not an error.
    app.post("/api/rehearse/step", (_req, res) => void res.status(204).end());
    app.use("/api/rehearse", (_req, res) => void res.status(404).json({ error: "the rehearsal is not switched on" }));
  }
  return mountFirst(app, recordingMiddleware(rehearsal, opts));
}
