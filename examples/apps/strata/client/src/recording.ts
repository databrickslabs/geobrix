// Live or recorded, and which recording. In recorded mode every call to the app server says so in a header, and names the
// recording in another when there is one; the server answers from it, and never sends a change live (see
// server/routes/rehearse.ts). With no recording to name, the results bundled with the client answer the queries, and the
// header still goes, so a change is refused rather than made.
/** `1` on every call to /api in recorded mode, with a recording named or not: the server then never sends a change live. */
export const RECORDED_HEADER = "x-strata-recorded";
/** The recording that answers, when there is one. */
export const RECORDING_HEADER = "x-strata-recording";
export const SESSION_HEADER = "x-strata-session";
export const RECORDING_KEY = "strata-recording";

/** What this session has had from the server in recorded mode: answers played from the recording, reads that went live because it lacked them, and calls refused as not sent. */
export interface RecordedCounts {
  played: number;
  live: number;
  refused: number;
}
const NO_COUNTS: RecordedCounts = { played: 0, live: 0, refused: 0 };

/** The part of a response the counts read. */
export interface Answered {
  status: number;
  headers: { get(name: string): string | null };
}

/** What the server says about one recording (`GET /api/recordings/<name>`). */
export interface RecordingInfo {
  name: string;
  /** When it was started, ISO; null for a recording made before the server kept it. */
  startedAt: string | null;
  /** The steps that were timed while it was made; 0 when none was. */
  steps: number;
  calls: number;
}

export interface RecordingState {
  mode: "live" | "recorded";
  /** The recording that answers in recorded mode; null when there is none and the bundled results stand in. */
  name: string | null;
}

interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}

const NAME = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

/** `?recorded=<name>` opens in recorded mode on that recording. */
export function stateFromSearch(search: string, remembered: string | null = null): RecordingState {
  const asked = new URLSearchParams(search).get("recorded");
  if (asked !== null && NAME.test(asked)) return { mode: "recorded", name: asked };
  return { mode: "live", name: remembered && NAME.test(remembered) ? remembered : null };
}

function safeStorage(): StorageLike | undefined {
  try {
    return window.localStorage;
  } catch {
    return undefined;
  }
}

export type Recordings = () => Promise<string[]>;

/** The recording the R key turns on: the newest by name (the names carry their date), none when there are none. */
export function newest(names: string[]): string | null {
  return [...names].sort().pop() ?? null;
}

export function makeRecordingStore(init: RecordingState, opts: { storage?: StorageLike; names?: Recordings } = {}) {
  let state = init;
  let session = newSession();
  let counts = NO_COUNTS;
  const listeners = new Set<() => void>();
  const countListeners = new Set<() => void>();
  const set = (next: RecordingState) => {
    state = next;
    // A new choice starts the recording over: the polled sequences begin again, and so do the counts.
    session = newSession();
    counts = NO_COUNTS;
    for (const l of countListeners) l();
    if (next.name) {
      try {
        opts.storage?.setItem(RECORDING_KEY, next.name);
      } catch {
        // Storage is blocked: the choice lasts for this page only.
      }
    }
    for (const l of listeners) l();
  };
  return {
    get: () => state,
    subscribe: (cb: () => void) => {
      listeners.add(cb);
      return () => {
        listeners.delete(cb);
      };
    },
    session: () => session,
    /** What this session has had so far; a new object each time it changes. */
    counts: () => counts,
    subscribeCounts: (cb: () => void) => {
      countListeners.add(cb);
      return () => {
        countListeners.delete(cb);
      };
    },
    /**
     * Counts an answer to a call made in recorded mode, from the header the server marks it with: `hit` is played from the recording; `miss`
     * is a read it lacked, sent live, unless it is a 409, which is a call refused as not sent. An answer to a call of an earlier session is not counted.
     */
    note(res: Answered, sess: string): void {
      if (sess !== session) return;
      const mark = res.headers.get(RECORDED_HEADER);
      if (mark === "hit") counts = { ...counts, played: counts.played + 1 };
      else if (mark === "miss") counts = res.status === 409 ? { ...counts, refused: counts.refused + 1 } : { ...counts, live: counts.live + 1 };
      else return;
      for (const l of countListeners) l();
    },
    /** The recording is named, or the bundled results are used when `name` is null. */
    setRecorded: (name: string | null) => set({ mode: "recorded", name }),
    setLive: () => set({ mode: "live", name: state.name }),
    /** Picks the recording to play without leaving live mode. */
    choose: (name: string) => set({ mode: state.mode, name }),
    /** The R key: live to recorded on the chosen recording (else the newest on the server), recorded to live. */
    async toggle(): Promise<void> {
      if (state.mode === "recorded") return set({ mode: "live", name: state.name });
      let name = state.name;
      if (!name && opts.names) name = newest(await opts.names().catch(() => []));
      set({ mode: "recorded", name });
    },
  };
}

export type RecordingStore = ReturnType<typeof makeRecordingStore>;

function newSession(): string {
  return Math.random().toString(36).slice(2, 12);
}

async function listNames(): Promise<string[]> {
  const res = await fetch("/api/recordings");
  if (!res.ok) return [];
  return ((await res.json()) as { names?: string[] }).names ?? [];
}

export const recording = makeRecordingStore(
  stateFromSearch(typeof window === "undefined" ? "" : window.location.search, null),
  typeof window === "undefined" ? {} : { storage: safeStorage(), names: listNames },
);

/** The path of a request, when it is a call to the app server. */
function apiPath(input: RequestInfo | URL): string | null {
  const raw = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
  try {
    const u = new URL(raw, "http://x");
    if (u.origin !== "http://x" && (typeof window === "undefined" || u.origin !== window.location.origin)) return null;
    return u.pathname.startsWith("/api/") ? u.pathname : null;
  } catch {
    return null;
  }
}

/** Not asked of a recording: the Volume's archives stay live, and the list of recordings is the app's own. */
const NOT_RECORDED = /^\/api\/(pmtiles\/|recordings(\/|$))/;
/** The rehearsal's controls: asked of a recording only when they would change something, which recorded mode refuses. */
const REHEARSE = /^\/api\/rehearse\//;

/** Wraps `fetch` so that, in recorded mode, a call to /api carries the recording's name and this page's session. */
export function recordedFetch(inner: typeof fetch, store: Pick<RecordingStore, "get" | "session"> & Partial<Pick<RecordingStore, "note">> = recording): typeof fetch {
  return ((input: RequestInfo | URL, init?: RequestInit) => {
    const s = store.get();
    const path = apiPath(input);
    const method = (init?.method ?? (input instanceof Request ? input.method : "GET")).toUpperCase();
    const reads = method === "GET" || method === "HEAD";
    if (s.mode !== "recorded" || !path || NOT_RECORDED.test(path) || (REHEARSE.test(path) && reads)) return inner(input, init);
    const headers = new Headers(init?.headers ?? (input instanceof Request ? input.headers : undefined));
    headers.set(RECORDED_HEADER, "1");
    if (s.name) headers.set(RECORDING_HEADER, s.name);
    const sess = store.session();
    headers.set(SESSION_HEADER, sess);
    const answer = inner(input, { ...init, headers });
    // The answer's header says whether it was played, sent live or refused; the footer's details count them.
    return store.note ? answer.then((res) => (store.note?.(res, sess), res)) : answer;
  }) as typeof fetch;
}

/** One recording's details, or null when the server has none to give (no such recording, or no answer). */
export async function fetchRecordingInfo(name: string, doFetch: typeof fetch = (...a) => fetch(...a)): Promise<RecordingInfo | null> {
  try {
    const res = await doFetch(`/api/recordings/${encodeURIComponent(name)}`);
    if (!res.ok) return null;
    const j = (await res.json()) as Partial<RecordingInfo>;
    return { name, startedAt: typeof j.startedAt === "string" ? j.startedAt : null, steps: Number(j.steps) || 0, calls: Number(j.calls) || 0 };
  } catch {
    return null;
  }
}

/** Which of these questions the recording holds (the words, as asked of a new conversation), or null when the server cannot say (no such recording, or no answer). */
export async function fetchAskedQuestions(name: string, questions: string[], doFetch: typeof fetch = (...a) => fetch(...a)): Promise<Set<string> | null> {
  if (questions.length === 0) return new Set();
  try {
    const res = await doFetch(`/api/recordings/${encodeURIComponent(name)}/asked?${questions.map((q) => `content=${encodeURIComponent(q)}`).join("&")}`);
    if (!res.ok) return null;
    const j = (await res.json()) as { asked?: unknown };
    return new Set(Array.isArray(j.asked) ? j.asked.filter((x): x is string => typeof x === "string") : []);
  } catch {
    return null;
  }
}

/** Called once, before the app renders. */
export function installRecordedFetch(target: { fetch: typeof fetch } = window): void {
  target.fetch = recordedFetch(target.fetch.bind(target));
}
