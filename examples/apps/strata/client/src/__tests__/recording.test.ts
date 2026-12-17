import { expect, test } from "vitest";
import { fetchAskedQuestions, fetchRecordingInfo, makeRecordingStore, newest, recordedFetch, RECORDED_HEADER, RECORDING_HEADER, SESSION_HEADER, stateFromSearch } from "../recording";

test("?recorded=<name> opens in recorded mode; anything else is live", () => {
  expect(stateFromSearch("?recorded=rehearsal-dev")).toEqual({ mode: "recorded", name: "rehearsal-dev" });
  expect(stateFromSearch("")).toEqual({ mode: "live", name: null });
  expect(stateFromSearch("?recorded=../x")).toEqual({ mode: "live", name: null });
  expect(stateFromSearch("", "last")).toEqual({ mode: "live", name: "last" });
});

test("the R key turns recorded mode on with the chosen recording, else the newest the server has", async () => {
  const s = makeRecordingStore({ mode: "live", name: null }, { names: async () => ["rehearsal-20261210", "rehearsal-20261212", "a"] });
  await s.toggle();
  expect(s.get()).toEqual({ mode: "recorded", name: "rehearsal-20261212" });
  await s.toggle();
  expect(s.get()).toEqual({ mode: "live", name: "rehearsal-20261212" });
  s.choose("a");
  await s.toggle();
  expect(s.get()).toEqual({ mode: "recorded", name: "a" });
});

test("with no recording on the server, recorded mode stands on the bundled results", async () => {
  const s = makeRecordingStore({ mode: "live", name: null }, { names: async () => [] });
  await s.toggle();
  expect(s.get()).toEqual({ mode: "recorded", name: null });
  const failing = makeRecordingStore({ mode: "live", name: null }, { names: async () => Promise.reject(new Error("down")) });
  await failing.toggle();
  expect(failing.get()).toEqual({ mode: "recorded", name: null });
});

test("a new choice starts a new session, so the sequences begin again; listeners hear of it", () => {
  const s = makeRecordingStore({ mode: "recorded", name: "a" });
  const first = s.session();
  let heard = 0;
  s.subscribe(() => heard++);
  s.choose("b");
  expect(s.session()).not.toBe(first);
  expect(heard).toBe(1);
});

test("the chosen recording is remembered", () => {
  const kept: Record<string, string> = {};
  const s = makeRecordingStore({ mode: "live", name: null }, { storage: { getItem: (k) => kept[k] ?? null, setItem: (k, v) => void (kept[k] = v) } });
  s.setRecorded("x");
  expect(kept["strata-recording"]).toBe("x");
});

function spy() {
  const seen: { url: string; headers: Headers }[] = [];
  const inner = (async (input: RequestInfo | URL, init?: RequestInit) => {
    seen.push({ url: String(input), headers: new Headers(init?.headers) });
    return new Response("{}");
  }) as typeof fetch;
  return { seen, inner };
}

test("in recorded mode a call to /api names the recording and the session; nothing else does", async () => {
  const { seen, inner } = spy();
  const f = recordedFetch(inner, { get: () => ({ mode: "recorded", name: "r" }), session: () => "sess" });
  await f("/api/analytics/query/x", { method: "POST", headers: { "Content-Type": "application/json" } });
  await f("/api/pmtiles/naip.pmtiles");
  await f("/somewhere/else");
  await f("https://elsewhere.example/api/x");
  expect(seen[0].headers.get(RECORDED_HEADER)).toBe("1");
  expect(seen[0].headers.get(RECORDING_HEADER)).toBe("r");
  expect(seen[0].headers.get(SESSION_HEADER)).toBe("sess");
  expect(seen[0].headers.get("content-type")).toBe("application/json");
  for (const s of seen.slice(1)) expect(s.headers.has(RECORDED_HEADER)).toBe(false);
});

test("in recorded mode the rehearsal's controls carry the name too, so the server refuses them; reading its status does not", async () => {
  const { seen, inner } = spy();
  const f = recordedFetch(inner, { get: () => ({ mode: "recorded", name: "r" }), session: () => "s" });
  await f("/api/rehearse/start", { method: "POST" });
  await f("/api/rehearse/status");
  await f("/api/recordings");
  expect(seen[0].headers.get(RECORDED_HEADER)).toBe("1");
  expect(seen[1].headers.has(RECORDED_HEADER)).toBe(false);
  expect(seen[2].headers.has(RECORDED_HEADER)).toBe(false);
});

test("in recorded mode with no recording named the header still goes, so a change is refused and not made", async () => {
  const { seen, inner } = spy();
  const f = recordedFetch(inner, { get: () => ({ mode: "recorded", name: null }), session: () => "s" });
  for (const path of ["/api/replay/start", "/api/engines/burst", "/api/lakebase/aoi"]) await f(path, { method: "POST" });
  await f("/api/analytics/query/x", { method: "POST" });
  expect(seen).toHaveLength(4);
  for (const s of seen) {
    expect(s.headers.get(RECORDED_HEADER), s.url).toBe("1");
    expect(s.headers.has(RECORDING_HEADER), s.url).toBe(false);
  }
});

test("in live mode the call is left alone", async () => {
  const { seen, inner } = spy();
  await recordedFetch(inner, { get: () => ({ mode: "live", name: "r" }), session: () => "s" })("/api/x");
  expect(seen[0].headers.has(RECORDED_HEADER)).toBe(false);
});

test("newest picks the last name", () => {
  expect(newest(["b", "a", "c"])).toBe("c");
  expect(newest([])).toBeNull();
});

function answers(...marks: { mark?: string; status?: number }[]) {
  const queue = [...marks];
  return (async () => {
    const m = queue.shift() ?? {};
    return new Response("{}", { status: m.status ?? 200, headers: m.mark ? { [RECORDED_HEADER]: m.mark } : {} });
  }) as typeof fetch;
}

test("the counts read the header of each answer: played, a read that went live, a call refused as not sent", async () => {
  const s = makeRecordingStore({ mode: "recorded", name: "r" });
  const f = recordedFetch(answers({ mark: "hit" }, { mark: "hit" }, { mark: "miss" }, { mark: "miss", status: 409 }, {}), s);
  for (let i = 0; i < 5; i++) await f("/api/analytics/query/x");
  // the last answer carries no mark (a route the recording does not cover): it is none of the three
  expect(s.counts()).toEqual({ played: 2, live: 1, refused: 1 });
});

test("a call that is not asked of the recording is not counted, nor is one made in live mode", async () => {
  const recorded = makeRecordingStore({ mode: "recorded", name: "r" });
  const tile = recordedFetch(answers({ mark: "hit" }), recorded);
  await tile("/api/pmtiles/x.pmtiles");
  await tile("/api/recordings/r");
  expect(recorded.counts()).toEqual({ played: 0, live: 0, refused: 0 });
  const live = makeRecordingStore({ mode: "live", name: "r" });
  await recordedFetch(answers({ mark: "hit" }), live)("/api/x");
  expect(live.counts()).toEqual({ played: 0, live: 0, refused: 0 });
});

test("a new choice starts the counts again, and an answer that comes after it is not counted; listeners hear of each change", async () => {
  const s = makeRecordingStore({ mode: "recorded", name: "a" });
  let heard = 0;
  s.subscribeCounts(() => heard++);
  const slow = recordedFetch(answers({ mark: "hit" }), s);
  const pending = slow("/api/x");
  s.choose("b");
  await pending;
  expect(s.counts()).toEqual({ played: 0, live: 0, refused: 0 });
  await recordedFetch(answers({ mark: "hit" }), s)("/api/y");
  expect(s.counts().played).toBe(1);
  expect(heard).toBe(2);
  const before = s.counts();
  await recordedFetch(answers({ mark: "hit" }), s)("/api/z");
  expect(s.counts()).not.toBe(before);
});

test("the details of a recording are asked of the server by its name", async () => {
  const seen: string[] = [];
  const f = (async (u: RequestInfo | URL) => {
    seen.push(String(u));
    return new Response(JSON.stringify({ name: "a b", startedAt: "2026-12-12T09:05:00.000Z", steps: 3, calls: 40 }));
  }) as typeof fetch;
  expect(await fetchRecordingInfo("a b", f)).toEqual({ name: "a b", startedAt: "2026-12-12T09:05:00.000Z", steps: 3, calls: 40 });
  expect(seen).toEqual(["/api/recordings/a%20b"]);
  expect(await fetchRecordingInfo("x", (async () => new Response("{}", { status: 404 })) as typeof fetch)).toBeNull();
  expect(await fetchRecordingInfo("x", (async () => Promise.reject(new Error("down"))) as typeof fetch)).toBeNull();
  // a server that predates the date says none
  expect(await fetchRecordingInfo("x", (async () => new Response('{"steps":0,"calls":2}')) as typeof fetch)).toEqual({ name: "x", startedAt: null, steps: 0, calls: 2 });
});

test("the questions a recording holds are asked of the server by their words, and a server that cannot say gives null", async () => {
  const seen: string[] = [];
  const f = (async (u: RequestInfo | URL) => {
    seen.push(String(u));
    return new Response(JSON.stringify({ name: "a b", asked: ["Which wells?"] }));
  }) as typeof fetch;
  expect([...(await fetchAskedQuestions("a b", ["Which wells?", "Which gauges & more?"], f))!]).toEqual(["Which wells?"]);
  expect(seen).toEqual(["/api/recordings/a%20b/asked?content=Which%20wells%3F&content=Which%20gauges%20%26%20more%3F"]);
  expect([...(await fetchAskedQuestions("a", [], f))!]).toEqual([]);
  expect(await fetchAskedQuestions("x", ["q"], (async () => new Response("{}", { status: 404 })) as typeof fetch)).toBeNull();
  expect(await fetchAskedQuestions("x", ["q"], (async () => Promise.reject(new Error("down"))) as typeof fetch)).toBeNull();
});
