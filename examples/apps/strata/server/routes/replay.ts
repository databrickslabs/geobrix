// The replay: recorded gauge readings pushed into Delta through Zerobus, so the map shows data arriving.
//
// One replay per app process. A second start while it runs returns the running status and opens nothing; stop is
// idempotent and closes the stream once; a stop that lands while the stream is still opening closes it on arrival.
// A restart of the app leaves it stopped, because nothing here is kept outside the process.
import type express from "express";
import type { ReplayLine } from "../replay/source.js";
import { toRecord, type ZerobusLike, type ZerobusStreamLike } from "../replay/zerobus.js";

/** One reading per 300 ms at speed 1. */
export const DEFAULT_INTERVAL_MS = 300;
const MIN_INTERVAL_MS = 15;
const MAX_INTERVAL_MS = 3000;

export interface ReplayStatus {
  running: boolean;
  /** The stream is being opened. */
  starting: boolean;
  /** The last replay reached the end of the file by itself. */
  finished: boolean;
  sent: number;
  total: number;
  intervalMs: number;
  startedAt: number | null;
  lastSentAt: number | null;
  error: string | null;
  file: string | null;
}

export interface ReplayDeps {
  zerobus: ZerobusLike;
  /** The readings, or a function that reads them when a replay starts. */
  lines: ReplayLine[] | (() => Promise<ReplayLine[]>);
  /** The file the readings come from, for the status line. */
  describe?: () => string;
  /** Waits `ms`; ends early when the signal fires. Replaceable, so a test does not wait. */
  sleep?: (ms: number, signal: AbortSignal) => Promise<void>;
  now?: () => number;
}

export interface Replay {
  start(opts?: { speed?: number }): Promise<ReplayStatus>;
  stop(): Promise<ReplayStatus>;
  status(): Promise<ReplayStatus>;
  /** Resolves when the replay in progress has ended and its stream is closed. For tests. */
  done(): Promise<void>;
}

interface Run {
  stream: ZerobusStreamLike;
  abort: AbortController;
  /** The loop is over and the stream is being closed: a new start may begin once `loop` settles. */
  ended: boolean;
  loop: Promise<void>;
}

function abortableSleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const t = setTimeout(done, ms);
    function done() {
      clearTimeout(t);
      signal.removeEventListener("abort", done);
      resolve();
    }
    signal.addEventListener("abort", done, { once: true });
  });
}

export function intervalFor(speed: unknown): number {
  const s = typeof speed === "number" && !Number.isNaN(speed) ? speed : 1;
  const ms = s > 0 ? DEFAULT_INTERVAL_MS / s : MAX_INTERVAL_MS;
  return Math.round(Math.min(MAX_INTERVAL_MS, Math.max(MIN_INTERVAL_MS, ms)));
}

const message = (e: unknown) => (e instanceof Error ? e.message : String(e));

export function makeReplay(deps: ReplayDeps): Replay {
  const sleep = deps.sleep ?? abortableSleep;
  const now = deps.now ?? (() => Date.now());
  const st = { sent: 0, total: 0, intervalMs: DEFAULT_INTERVAL_MS, startedAt: null as number | null, lastSentAt: null as number | null, error: null as string | null, finished: false };
  let opening: Promise<ReplayStatus> | null = null;
  let run: Run | null = null;

  const snapshot = (): ReplayStatus => ({
    running: run !== null && !run.ended,
    starting: opening !== null,
    finished: st.finished,
    sent: st.sent,
    total: st.total,
    intervalMs: st.intervalMs,
    startedAt: st.startedAt,
    lastSentAt: st.lastSentAt,
    error: st.error,
    file: deps.describe?.() ?? null,
  });

  /**
   * Flushes and closes the stream. A send is queued, not acknowledged: the acknowledgements, and the errors of
   * records the table refused, come with flush and close. At the end of a replay they are the replay's error;
   * after a stop nobody is waiting for them.
   */
  async function closeRun(r: Run, reportFailure: boolean): Promise<void> {
    let failure: unknown;
    try {
      await r.stream.flush?.();
    } catch (e) {
      failure = e;
    }
    try {
      await r.stream.close();
    } catch (e) {
      failure ??= e;
    }
    if (reportFailure && failure) st.error = message(failure);
    st.finished = reportFailure && !failure;
  }

  async function play(r: Run, all: ReplayLine[], intervalMs: number): Promise<void> {
    let reachedEnd = false;
    try {
      for (let i = 0; i < all.length; i++) {
        if (r.abort.signal.aborted) break;
        await r.stream.send(toRecord(all[i], now()));
        st.sent++;
        st.lastSentAt = now();
        if (i < all.length - 1) await sleep(intervalMs, r.abort.signal);
      }
      reachedEnd = !r.abort.signal.aborted;
    } catch (e) {
      st.error = message(e);
    } finally {
      r.ended = true;
      await closeRun(r, reachedEnd);
    }
  }

  async function begin(speed: unknown): Promise<void> {
    // A replay that has just ended may still be closing its stream: let it finish, so two streams never overlap.
    await run?.loop;
    st.error = null;
    st.finished = false;
    try {
      const all = typeof deps.lines === "function" ? await deps.lines() : deps.lines;
      if (all.length === 0) throw new Error("the replay file has no readings");
      const stream = await deps.zerobus.open();
      const r: Run = { stream, abort: new AbortController(), ended: false, loop: Promise.resolve() };
      st.sent = 0;
      st.total = all.length;
      st.intervalMs = intervalFor(speed);
      st.startedAt = now();
      st.lastSentAt = null;
      run = r;
      r.loop = play(r, all, st.intervalMs).finally(() => {
        if (run === r) run = null;
      });
    } catch (e) {
      st.error = message(e);
      throw e;
    }
  }

  return {
    async start(opts) {
      if (opening) return opening;
      if (run && !run.ended) return snapshot();
      // The status is read once `opening` is cleared, so a stream that is up does not report "starting".
      const p = begin(opts?.speed)
        .finally(() => {
          opening = null;
        })
        .then(snapshot);
      opening = p;
      return p;
    },
    async stop() {
      // A stop that lands while the stream is opening waits for it, then stops the replay it started.
      if (opening) await opening.catch(() => undefined);
      const r = run;
      if (r) {
        r.abort.abort();
        await r.loop;
      }
      return snapshot();
    },
    async status() {
      return snapshot();
    },
    async done() {
      if (opening) await opening.catch(() => undefined);
      await run?.loop;
    },
  };
}

/** What the routes tell a caller when the replay is not set up: no catalog, no credentials, no file. */
export interface ReplayRouteDeps {
  replay: Replay | null;
  /** Why there is no replay, shown to the presenter. */
  unavailable?: string;
}

export function registerReplayRoutes(app: express.Application, deps: ReplayRouteDeps): void {
  const off = (res: express.Response) => res.status(503).json({ error: `the replay is not available: ${deps.unavailable ?? "not configured"}` });
  app.get("/api/replay/status", async (_req, res) => {
    if (!deps.replay) {
      res.json({ running: false, starting: false, finished: false, sent: 0, total: 0, intervalMs: DEFAULT_INTERVAL_MS, startedAt: null, lastSentAt: null, error: null, file: null, available: false, reason: deps.unavailable ?? "not configured" });
      return;
    }
    res.json({ ...(await deps.replay.status()), available: true });
  });
  app.post("/api/replay/start", async (req, res) => {
    if (!deps.replay) return off(res);
    try {
      const speed = (req.body as { speed?: unknown } | undefined)?.speed;
      res.json({ ...(await deps.replay.start({ speed: typeof speed === "number" ? speed : undefined })), available: true });
    } catch (e) {
      res.status(502).json({ error: message(e) });
    }
  });
  app.post("/api/replay/stop", async (_req, res) => {
    if (!deps.replay) return off(res);
    res.json({ ...(await deps.replay.stop()), available: true });
  });
}
