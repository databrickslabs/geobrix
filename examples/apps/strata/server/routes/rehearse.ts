// Rehearsal and recorded mode.
//
// Rehearsal: every /api response is captured into a recording while the presenter runs the talk (STRATA_RECORD=1, or
// the presenter menu through /api/rehearse/start). Recorded mode: a request that names a recording in the
// `x-strata-recorded` header is answered from it, after the time it took. A request the recording lacks goes to the live
// route and the answer says `x-strata-recorded: miss`; a request that changes something (see `isMutating`) is never
// sent live from recorded mode: it gets its recorded answer, else a 409 saying it was not sent. The rehearsal itself
// (capture, and the /api/rehearse routes) exists only where STRATA_REHEARSAL=1. The tiles of the Volume are never recorded, and in recorded mode a
// tile of an engine that was not recorded comes from the Volume, marked.
import type express from "express";
import { HttpError, sendError } from "../http.js";
import type { RecRoot } from "../recordingFs.js";
import { makeRecorder, playChunks, RecordingFull, MAX_RECORDING_BYTES, type RecEntry, type Recorder } from "../recorder.js";

export const RECORDED_HEADER = "x-strata-recorded";
export const SESSION_HEADER = "x-strata-session";
const NAME = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;
/** The response headers worth keeping: the rest (cookies, lengths, encodings, dates) belong to the connection. */
const KEEP_HEADER = /^(content-type|cache-control|x-strata-.+|x-appkit-.+|access-control-expose-headers)$/;
/** Not recorded: the Volume's bytes stay live, the tile counters are the current process's, and the menu is the app's own. */
const SKIP = /^\/api\/(rehearse(\/|$)|recordings$|pmtiles\/|tiles\/(volume\/|stats))/;
const ENGINE_TILE = /^\/api\/tiles\/(dbsql|rt)\//;

/** What a request that must not go live answers in recorded mode when the recording lacks it. */
export const NOT_SENT = { recorded: true, sent: false, message: "recorded mode: not sent" } as const;

/**
 * A request that changes something: the replay's start and stop, a saved AOI, the engine burst, and the rehearsal's own
 * controls. In recorded mode these never reach the live route. The screening, the PostGIS count, the analytics queries
 * and Genie only read, so a missing recording lets them through, marked.
 */
export function isMutating(method: string, route: string): boolean {
  const m = method.toUpperCase();
  if (m === "GET" || m === "HEAD" || m === "OPTIONS") return false;
  if (route === "/api/replay/start" || route === "/api/replay/stop" || route === "/api/engines/burst") return true;
  if (route.startsWith("/api/rehearse/")) return true;
  if (route.startsWith("/api/lakebase/")) return route !== "/api/lakebase/postgis";
  return false;
}

export interface RehearsalStatus {
  /** The rehearsal is switched on (STRATA_REHEARSAL=1) and there is a place to keep recordings. */
  enabled: boolean;
  reason?: string;
  root: string | null;
  recording: string | null;
  captured: number;
  /** Responses not kept because the recording was full or a write failed. */
  skipped: number;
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
}

export function makeRehearsal(deps: RehearsalDeps) {
  const maxBytes = deps.maxBytes ?? MAX_RECORDING_BYTES;
  const log = deps.log ?? ((m: string) => console.log(`[rehearse] ${m}`));
  const recorders = new Map<string, Recorder>();
  let active: { name: string; recorder: Recorder } | null = null;
  let captured = 0;
  let skipped = 0;
  let bytes = 0;
  let full = false;
  let error: string | null = null;

  const need = (): RecRoot => {
    if (!deps.root) throw new HttpError("no place for recordings: set STRATA_RECORDINGS_DIR (or STRATA_DATA_VOLUME)", 503);
    return deps.root;
  };
  const checked = (name: unknown): string => {
    if (typeof name !== "string" || !NAME.test(name)) throw new HttpError("a recording name is letters, digits, - and _ (up to 64)", 400);
    return name;
  };

  function recorderFor(name: string): Recorder {
    let r = recorders.get(name);
    if (!r) {
      r = makeRecorder(need().open(name), { maxBytes });
      recorders.set(name, r);
    }
    return r;
  }

  return {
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
      captured = 0;
      skipped = 0;
      bytes = 0;
      full = false;
      error = null;
      log(`recording ${name} into ${need().describe()}`);
      return this.status();
    },

    async stop(): Promise<RehearsalStatus> {
      if (active) {
        log(`stopped ${active.name}: ${captured} responses, ${(bytes / 1024).toFixed(0)} KB${skipped ? `, ${skipped} not kept` : ""}`);
        active = null;
      }
      return this.status();
    },

    async names(): Promise<string[]> {
      return need().names();
    },

    /** The recorder of an existing recording, or null when the name is not a recording. */
    async playback(nameIn: unknown): Promise<Recorder | null> {
      if (typeof nameIn !== "string" || !NAME.test(nameIn) || !deps.root) return null;
      const r = recorderFor(nameIn);
      return (await r.stats()).count > 0 ? r : null;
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
        skipped++;
        if (e instanceof RecordingFull) {
          if (!full) log(e.message);
          full = true;
        } else {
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

export function recordingMiddleware(rehearsal: Rehearsal): express.RequestHandler {
  return async (req, res, next) => {
    try {
      const route = req.path;
      if (!route.startsWith("/api/")) return next();
      const named = req.get(RECORDED_HEADER);
      const mutating = isMutating(req.method, route);

      // The rehearsal's own controls are never recorded, and in recorded mode they are never sent either.
      if (route.startsWith("/api/rehearse/")) {
        if (named && mutating) return refuse(res);
        return next();
      }
      if (SKIP.test(route)) return next();

      if (named) {
        const playback = await rehearsal.playback(named);
        if (playback) {
          const ac = new AbortController();
          res.on("close", () => ac.abort());
          const hit = await playback.serve(route, paramsOf(req), { session: req.get(SESSION_HEADER) ?? undefined, signal: ac.signal });
          if (res.destroyed || ac.signal.aborted) return;
          if (hit) {
            res.status(hit.status);
            for (const [k, v] of Object.entries(hit.headers)) res.setHeader(k, v);
            res.setHeader(RECORDED_HEADER, "hit");
            res.setHeader("access-control-expose-headers", [res.getHeader("access-control-expose-headers"), RECORDED_HEADER].filter(Boolean).join(", "));
            if (hit.chunks) {
              // A stream plays as it was: each piece at its recorded time.
              res.flushHeaders();
              await playChunks(hit.chunks, (d) => void res.write(d), { signal: ac.signal });
              if (!ac.signal.aborted) res.end();
              return;
            }
            res.end(hit.status === 204 || hit.status === 304 ? undefined : hit.body);
            return;
          }
        }
        // Not in the recording. A request that changes something is not sent; the others go live, marked.
        if (mutating) return refuse(res);
        res.setHeader(RECORDED_HEADER, "miss");
        // An engine tile then comes from the Volume.
        if (ENGINE_TILE.test(route)) {
          req.url = req.url.replace(ENGINE_TILE, "/api/tiles/volume/");
          const set = res.setHeader.bind(res);
          res.setHeader = ((k: string, v: unknown) => set(k, k.toLowerCase() === "x-strata-source" ? "volume;fallback=not-recorded" : (v as string))) as typeof res.setHeader;
        }
        return next();
      }

      if (!rehearsal.active()) return next();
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
  app.post("/api/rehearse/stop", async (_req, res) => {
    res.json(await rehearsal.stop());
  });
}

/**
 * Mounts the capture and playback middleware and the routes. `GET /api/recordings` (the recordings that can be played, and
 * whether this app can also record) is always there. The /api/rehearse routes exist only when the rehearsal is switched
 * on; otherwise they answer 404.
 */
export function installRehearsal(app: express.Application, rehearsal: Rehearsal): string {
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
  if (rehearsal.allowed()) registerRehearseRoutes(app, rehearsal);
  else app.use("/api/rehearse", (_req, res) => void res.status(404).json({ error: "the rehearsal is not switched on" }));
  return mountFirst(app, recordingMiddleware(rehearsal));
}
