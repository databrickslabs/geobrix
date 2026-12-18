// The recorder: every /api response of a rehearsal, kept as small JSON files, and served back with the time it took.
//
// A recording is a folder of files named `<seq>-<hash>[.b|.s|.p].json`, one per response:
//   { route, params, status, headers, body (base64), ms }
// `seq` orders the captures, `hash` is the route plus its parameters, and the tag marks a barrier (`.b`, the replay's
// start and stop), a saved AOI (`.s`), a PostGIS count (`.p`) or a step's dwell (`.d`: how long a step was on screen, kept for
// `pnpm timing`; it is never played back). The same request asked again gets the next capture of it, so the polled live queries replay the sequence the
// rehearsal saw. A barrier moves the playback to the next phase: what was polled before the replay started cannot
// answer after it, however long the presenter waited.
import { createHash } from "node:crypto";
import { DWELL_ROUTE } from "./timing.js";

/** The most a recording may hold; a capture that would pass it is refused. */
export const MAX_RECORDING_BYTES = 50 * 1024 * 1024;
/** A recorded wait longer than this is cut, so a stuck rehearsal call cannot stall a talk. */
export const MAX_WAIT_MS = 120_000;
/** Routes that move the playback to its next phase when served. */
export const BARRIER_ROUTES: readonly string[] = ["/api/replay/start", "/api/replay/stop"];
/** The file beside a recording's captures that says when it was made. It is not a capture: the index skips it. Recordings made before it existed have none. */
export const MANIFEST_FILE = "manifest.json";
/** A saved AOI and the PostGIS count that follows it are a pair: see `serveFollowing`. */
export const SAVE_ROUTE = "/api/lakebase/aoi";
export const COUNT_ROUTE = "/api/lakebase/postgis";

type Kind = "b" | "s" | "p" | "d" | "";
function kindOf(route: string): Kind {
  if (BARRIER_ROUTES.includes(route)) return "b";
  if (route === SAVE_ROUTE) return "s";
  if (route === COUNT_ROUTE) return "p";
  if (route === DWELL_ROUTE) return "d";
  return "";
}

export interface RecEntry {
  route: string;
  params: unknown;
  status: number;
  headers: Record<string, string>;
  /** The response body, base64. */
  body: string;
  /** How long the answer took, in ms. */
  ms: number;
  /**
   * A response written in several pieces (a Genie stream): when each piece was written, ms after the request, and its
   * length in bytes. The pieces are the body cut at those lengths. Absent for a response written once.
   */
  chunks?: { at: number; length: number }[];
}

/** What a recording holds, for the footer's details: when it was started (null for one made before the manifest), the steps it timed and the calls it kept. */
export interface RecordingInfo {
  startedAt: string | null;
  /** The steps that were on screen while it ran (the distinct steps of its dwell entries); 0 when none was timed. */
  steps: number;
  /** The responses it holds, not counting the step timings. */
  calls: number;
}

export interface RecordedResponse {
  status: number;
  headers: Record<string, string>;
  body: Buffer;
  ms: number;
  /** The body in its recorded pieces and times: the caller plays them (see `playChunks`) instead of waiting `ms` first. */
  chunks?: { at: number; data: Buffer }[];
}

/** A folder of files: a recording on a Volume, on a local disk, or in memory for a test. */
export interface RecFs {
  list(): Promise<{ name: string; size: number }[]>;
  read(name: string): Promise<string | null>;
  write(name: string, data: string): Promise<void>;
  /** Removes every file (a recording started again under the same name replaces the old one). */
  clear(): Promise<void>;
}

export function memFs(): RecFs & { files: Map<string, string> } {
  const files = new Map<string, string>();
  return {
    files,
    async list() {
      return [...files].map(([name, data]) => ({ name, size: Buffer.byteLength(data) }));
    },
    async read(name) {
      return files.get(name) ?? null;
    },
    async write(name, data) {
      files.set(name, data);
    },
    async clear() {
      files.clear();
    },
  };
}

export class RecordingFull extends Error {
  constructor(readonly maxBytes: number) {
    super(`the recording is full (${Math.round(maxBytes / 1024 / 1024)} MB): nothing more is captured`);
  }
}

function canonical(v: unknown): unknown {
  if (Array.isArray(v)) return v.map(canonical);
  if (v && typeof v === "object") {
    return Object.fromEntries(
      Object.entries(v as Record<string, unknown>)
        .filter(([, x]) => x !== undefined)
        .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
        .map(([k, x]) => [k, canonical(x)]),
    );
  }
  return v;
}

/** The same request gives the same key, whatever order its parameters came in. */
export function requestHash(route: string, params: unknown): string {
  return createHash("sha1")
    .update(`${route}\n${JSON.stringify(canonical(params ?? {}))}`)
    .digest("hex")
    .slice(0, 12);
}

const FILE = /^(\d{6})-([0-9a-f]{12})(?:\.([bspd]))?\.json$/;

interface Indexed {
  seq: number;
  hash: string;
  kind: Kind;
  /** A barrier: the replay's start or stop. */
  barrier: boolean;
  file: string;
}

interface Session {
  phase: number;
  cursors: Map<string, number>;
}

export interface RecorderOptions {
  maxBytes?: number;
  /** Waits `ms`; ends early when the signal fires. Replaceable for tests. */
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
}

function realSleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve();
    const t = setTimeout(done, ms);
    function done() {
      clearTimeout(t);
      signal?.removeEventListener("abort", done);
      resolve();
    }
    signal?.addEventListener("abort", done, { once: true });
  });
}

/**
 * Writes a recorded stream's pieces, each when its time comes (ms after the start), so a timed stream plays as it was.
 * Stops when the signal fires.
 */
export async function playChunks(
  chunks: { at: number; data: Buffer }[],
  write: (data: Buffer) => void,
  o: { signal?: AbortSignal; sleep?: (ms: number, signal?: AbortSignal) => Promise<void>; now?: () => number } = {},
): Promise<void> {
  const sleep = o.sleep ?? realSleep;
  const now = o.now ?? Date.now;
  const t0 = now();
  for (const c of chunks) {
    const wait = c.at - (now() - t0);
    if (wait > 0) await sleep(wait, o.signal);
    if (o.signal?.aborted) return;
    write(c.data);
  }
}

const MAX_SESSIONS = 50;

export function makeRecorder(fs: RecFs, opts: RecorderOptions = {}) {
  const maxBytes = opts.maxBytes ?? MAX_RECORDING_BYTES;
  const sleep = opts.sleep ?? realSleep;
  let loaded: Promise<void> | undefined;
  let entries: Indexed[] = [];
  let byHash = new Map<string, Indexed[]>();
  let barriers: number[] = [];
  let bytes = 0;
  let nextSeq = 0;
  const sessions = new Map<string, Session>();

  /** The writes in flight, so a capture that follows another sees the size the first added. */
  let chain: Promise<unknown> = Promise.resolve();

  function index(list: Indexed[]) {
    entries = list.sort((a, b) => a.seq - b.seq);
    byHash = new Map();
    for (const e of entries) byHash.set(e.hash, [...(byHash.get(e.hash) ?? []), e]);
    barriers = entries.filter((e) => e.barrier).map((e) => e.seq);
    nextSeq = entries.length ? entries[entries.length - 1].seq + 1 : 0;
  }

  function load(): Promise<void> {
    loaded ??= (async () => {
      const files = await fs.list();
      const list: Indexed[] = [];
      bytes = 0;
      for (const f of files) {
        const m = FILE.exec(f.name);
        if (!m) continue;
        bytes += f.size;
        const kind = (m[3] ?? "") as Kind;
        list.push({ seq: Number(m[1]), hash: m[2], kind, barrier: kind === "b", file: f.name });
      }
      index(list);
    })();
    return loaded;
  }

  async function captureNow(entry: RecEntry): Promise<void> {
    await load();
    const data = JSON.stringify(entry);
    const size = Buffer.byteLength(data);
    if (bytes + size > maxBytes) throw new RecordingFull(maxBytes);
    const seq = nextSeq++;
    const hash = requestHash(entry.route, entry.params);
    const kind = kindOf(entry.route);
    const file = `${String(seq).padStart(6, "0")}-${hash}${kind ? `.${kind}` : ""}.json`;
    bytes += size;
    try {
      await fs.write(file, data);
    } catch (e) {
      bytes -= size;
      throw e;
    }
    index([...entries, { seq, hash, kind, barrier: kind === "b", file }]);
  }

  function session(id: string): Session {
    let s = sessions.get(id);
    if (!s) {
      if (sessions.size >= MAX_SESSIONS) sessions.delete(sessions.keys().next().value as string);
      s = { phase: 0, cursors: new Map() };
      sessions.set(id, s);
    }
    return s;
  }

  /** The capture of this request that this session is due, and the barrier it is, if it is one. */
  function pick(hash: string, s: Session): Indexed | undefined {
    const all = byHash.get(hash);
    if (!all?.length) return undefined;
    const take = (list: Indexed[], cursorKey: string): Indexed => {
      const n = s.cursors.get(cursorKey) ?? 0;
      s.cursors.set(cursorKey, n + 1);
      return list[Math.min(n, list.length - 1)];
    };
    // A barrier is asked in order, whatever the phase.
    if (all[0].barrier) return take(all, `all:${hash}`);
    const lo = s.phase > 0 ? barriers[s.phase - 1] : -1;
    const hi = barriers[s.phase] ?? Infinity;
    const here = all.filter((e) => e.seq > lo && e.seq < hi);
    if (here.length) return take(here, `${s.phase}:${hash}`);
    // Not asked in this phase of the rehearsal: the nearest earlier answer, else the first later one.
    const before = all.filter((e) => e.seq <= lo);
    return before.length ? before[before.length - 1] : all[0];
  }

  /** Reads a capture and answers it: a stream in its pieces, anything else after the time it took, less the time to read it. */
  async function play(hit: Indexed, s: Session, o: { signal?: AbortSignal }): Promise<RecordedResponse | null> {
    const t0 = Date.now();
    const raw = await fs.read(hit.file);
    if (raw === null) return null;
    const rec = JSON.parse(raw) as RecEntry;
    if (hit.barrier) s.phase = barriers.indexOf(hit.seq) + 1;
    const body = Buffer.from(rec.body, "base64");
    if (rec.chunks && rec.chunks.length > 1) {
      // A stream: the caller writes each piece at its own time, so nothing is waited for here.
      let at = 0;
      const chunks = rec.chunks.map((c) => {
        const data = body.subarray(at, at + c.length);
        at += c.length;
        return { at: Math.min(Math.max(0, c.at), MAX_WAIT_MS), data };
      });
      return { status: rec.status, headers: rec.headers, body, ms: rec.ms, chunks };
    }
    // The recorded time is the whole answer: what reading it from the Volume took is part of it, not on top of it.
    const wait = Math.min(Math.max(0, rec.ms), MAX_WAIT_MS) - (Date.now() - t0);
    if (wait > 0) await sleep(wait, o.signal);
    return { status: rec.status, headers: rec.headers, body, ms: rec.ms };
  }

  return {
    /** Keeps a response. Refused (RecordingFull) when it would take the recording past its cap. */
    capture(entry: RecEntry): Promise<void> {
      const run = chain.then(() => captureNow(entry));
      chain = run.catch(() => undefined);
      return run;
    },

    /**
     * The recorded answer to this request, after the time it took, or null when it was not recorded (the caller
     * then goes to the live route). `session` keeps one viewer's place in the sequences apart from another's.
     */
    async serve(route: string, params: unknown, o: { session?: string; signal?: AbortSignal } = {}): Promise<RecordedResponse | null> {
      await load();
      const s = session(o.session ?? "default");
      const hit = pick(requestHash(route, params), s);
      return hit ? play(hit, s, o) : null;
    },

    /**
     * The answer recorded for `to` after the saved AOI whose answer `match` accepts, for a request the recording does not
     * hold as asked: the PostGIS count of an AOI the live database never saved. The save and its count then play from
     * the recording as the pair they were. Null when the recording has no such pair.
     */
    async serveFollowing(match: (savedBody: unknown) => boolean, o: { session?: string; signal?: AbortSignal } = {}): Promise<RecordedResponse | null> {
      await load();
      for (const e of entries) {
        if (e.kind !== "s") continue;
        const raw = await fs.read(e.file);
        if (raw === null) continue;
        let saved: unknown;
        try {
          saved = JSON.parse(Buffer.from((JSON.parse(raw) as RecEntry).body, "base64").toString("utf8"));
        } catch {
          continue;
        }
        if (!match(saved)) continue;
        const next = entries.find((x) => x.kind === "p" && x.seq > e.seq);
        if (next) return play(next, session(o.session ?? "default"), o);
      }
      return null;
    },

    async has(route: string, params: unknown): Promise<boolean> {
      await load();
      return byHash.has(requestHash(route, params));
    },

    /** Writes the manifest, the file that says when the recording was started. */
    async setManifest(m: { startedAt: string }): Promise<void> {
      await fs.write(MANIFEST_FILE, JSON.stringify(m));
    },

    /** When it was started (from the manifest, null without one), the steps it timed and the calls it holds. */
    async info(): Promise<RecordingInfo> {
      await load();
      const seen = new Set<string>();
      for (const e of entries) {
        if (e.kind !== "d") continue;
        try {
          const raw = await fs.read(e.file);
          const p = raw === null ? null : ((JSON.parse(raw) as RecEntry).params as { act?: unknown; step?: unknown } | null);
          if (p && typeof p.act === "string" && typeof p.step === "string") seen.add(`${p.act}/${p.step}`);
        } catch {
          // an unreadable timing is not a step
        }
      }
      let startedAt: string | null = null;
      try {
        const raw = await fs.read(MANIFEST_FILE);
        const at = raw === null ? undefined : (JSON.parse(raw) as { startedAt?: unknown }).startedAt;
        if (typeof at === "string" && !Number.isNaN(Date.parse(at))) startedAt = at;
      } catch {
        // a manifest that cannot be read is no date
      }
      return { startedAt, steps: seen.size, calls: entries.filter((e) => e.kind !== "d").length };
    },

    async stats(): Promise<{ count: number; bytes: number; maxBytes: number }> {
      await load();
      return { count: entries.length, bytes, maxBytes };
    },

    /** Removes the recording's files, so the same name can be recorded again. */
    async clear(): Promise<void> {
      await chain;
      await fs.clear();
      loaded = undefined;
      sessions.clear();
      entries = [];
      byHash = new Map();
      barriers = [];
      bytes = 0;
      nextSeq = 0;
    },
  };
}

export type Recorder = ReturnType<typeof makeRecorder>;
