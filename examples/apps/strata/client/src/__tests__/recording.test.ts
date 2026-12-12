import { expect, test } from "vitest";
import { makeRecordingStore, newest, recordedFetch, RECORDED_HEADER, RECORDING_HEADER, SESSION_HEADER, stateFromSearch } from "../recording";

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
