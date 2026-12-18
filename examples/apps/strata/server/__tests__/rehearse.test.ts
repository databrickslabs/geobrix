import type { AddressInfo } from "node:net";
import type { Server } from "node:http";
import express from "express";
import { afterEach, expect, test } from "vitest";
import { memFs, type RecFs } from "../recorder";
import type { RecRoot } from "../recordingFs";
import { installRehearsal, isRtCall, makeRehearsal, withSchema, mountFirst, mustNotSend, normalisePath, READ_POSTS, recordingMiddleware, registerRehearseRoutes, type Rehearsal } from "../routes/rehearse";

function memRoot(): RecRoot & { fs: Map<string, ReturnType<typeof memFs>> } {
  const fs = new Map<string, ReturnType<typeof memFs>>();
  return {
    fs,
    describe: () => "mem://recordings",
    open(name): RecFs {
      if (!fs.has(name)) fs.set(name, memFs());
      return fs.get(name) as RecFs;
    },
    async names() {
      return [...fs].filter(([, f]) => f.files.size > 0).map(([n]) => n).sort();
    },
  };
}

/** The captures of a recording in memory: its files, bar the manifest that says when it was started. */
const kept = (root: { fs: Map<string, ReturnType<typeof memFs>> }, name: string): Map<string, string> => new Map([...root.fs.get(name)!.files].filter(([n]) => n !== "manifest.json"));

let server: Server | undefined;
afterEach(async () => {
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  server = undefined;
});

interface Live {
  calls: string[];
}

/** An app like AppKit's: its own routes are mounted first, the recording is mounted after them with mountFirst. */
async function start(rehearsal: Rehearsal, opts: { rtRecording?: string; schema?: string } = {}): Promise<{ url: string; live: Live }> {
  const live: Live = { calls: [] };
  const app = express();
  app.use(express.json());
  app.get("/api/strata/config", (_req, res) => void res.json({ strata_schema: opts.schema ?? "a.strata" }));
  app.get("/api/strata/private/roadmap", (_req, res) => {
    live.calls.push("private");
    res.status(204).end();
  });
  app.get("/api/data/:k", (req, res) => {
    live.calls.push(req.path);
    res.setHeader("set-cookie", "session=secret");
    res.setHeader("x-strata-note", "kept");
    res.json({ live: true, k: req.params.k, q: req.query });
  });
  app.post("/api/analytics/query/:key", (req, res) => {
    live.calls.push(req.path);
    res.json({ key: req.params.key, got: req.body });
  });
  app.get("/api/tiles/:source/:tileset/:z/:x/:y", (req, res) => {
    live.calls.push(req.path);
    res.setHeader("x-strata-source", req.params.source);
    res.end("tile");
  });
  // What changes something, and what only reads, as the real routes are shaped.
  for (const route of ["/api/replay/start", "/api/replay/stop", "/api/engines/burst", "/api/lakebase/aoi", "/api/engines/screen", "/api/lakebase/postgis"]) {
    app.post(route, (_req, res) => {
      live.calls.push(`POST ${route}`);
      res.json({ live: true, route });
    });
  }
  app.post("/api/live/query/:key", (req, res) => {
    live.calls.push(`POST ${req.path}`);
    res.json({ live: true });
  });
  app.post("/api/analytics/query/:key", (req, res) => {
    live.calls.push(`POST ${req.path}`);
    res.json({ live: true });
  });
  app.post("/api/new/thing", (_req, res) => {
    live.calls.push("POST /api/new/thing");
    res.json({ live: true });
  });
  // A Genie stream: three pieces, 70 ms apart.
  app.post("/api/genie/default/messages", async (_req, res) => {
    live.calls.push("genie");
    res.setHeader("content-type", "text/event-stream");
    res.flushHeaders();
    for (const n of [1, 2, 3]) {
      res.write(`data: {"n":${n}}\n\n`);
      await new Promise((r) => setTimeout(r, 70));
    }
    res.end();
  });
  app.get("/api/pmtiles/a.pmtiles", (_req, res) => {
    live.calls.push("pmtiles");
    res.end("bytes");
  });
  app.get("/api/products/:aoi/:kind", (req, res) => {
    live.calls.push(`products ${req.params.aoi}/${req.params.kind}`);
    res.end("cog bytes");
  });
  installRehearsal(app, rehearsal, opts);
  server = await new Promise<Server>((r) => {
    const s = app.listen(0, () => r(s));
  });
  return { url: `http://localhost:${(server.address() as AddressInfo).port}`, live };
}

const post = (url: string, body: unknown, headers: Record<string, string> = {}) =>
  fetch(url, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body) });

test("a rehearsal keeps each /api response, its parameters and its useful headers, and not the cookies", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("rehearsal-dev");
  await fetch(`${url}/api/data/a?x=1`);
  await post(`${url}/api/analytics/query/aoi_stats`, { parameters: { s: "strata" }, format: "ARROW_STREAM" });
  await new Promise((r) => setTimeout(r, 30));
  const files = kept(root, "rehearsal-dev");
  expect(files.size).toBe(2);
  const recs = [...files.values()].map((v) => JSON.parse(v));
  const get = recs.find((r) => r.route === "/api/data/a");
  expect(get.params).toEqual({ x: "1" });
  expect(JSON.parse(Buffer.from(get.body, "base64").toString())).toEqual({ live: true, k: "a", q: { x: "1" } });
  expect(get.headers["x-strata-note"]).toBe("kept");
  expect(get.headers["content-type"]).toContain("json");
  expect(JSON.stringify(get.headers)).not.toMatch(/cookie|secret/i);
  const query = recs.find((r) => r.route === "/api/analytics/query/aoi_stats");
  expect(query.params).toEqual({ parameters: { s: "strata" }, format: "ARROW_STREAM" });
  expect(rh.status()).toMatchObject({ recording: "rehearsal-dev", captured: 2, skipped: 0 });
});

test("a rehearsal keeps the whole answer even when the browser asks if it changed", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("r");
  const first = await fetch(`${url}/api/data/a`);
  const etag = first.headers.get("etag") as string;
  expect(etag).toBeTruthy();
  const again = await fetch(`${url}/api/data/a`, { headers: { "if-none-match": etag } });
  expect(again.status).toBe(200);
  await new Promise((r) => setTimeout(r, 30));
  expect([...kept(root, "r").values()].map((v) => JSON.parse(v).status)).toEqual([200, 200]);
});

test("nothing is captured before the rehearsal starts or after it stops, nor the menu, the Volume's tiles or the archive", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  await fetch(`${url}/api/data/before`);
  await rh.start("r");
  await fetch(`${url}/api/rehearse/status`);
  await fetch(`${url}/api/tiles/volume/naip/1/0/0`);
  await fetch(`${url}/api/pmtiles/a.pmtiles`);
  await fetch(`${url}/api/data/during`);
  await rh.stop();
  await fetch(`${url}/api/data/after`);
  await new Promise((r) => setTimeout(r, 30));
  expect([...kept(root, "r").values()].map((v) => JSON.parse(v).route)).toEqual(["/api/data/during"]);
});

test("a lease's product file is never captured, and in recorded mode a GET of it goes to the live route and nothing else does", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  await rh.start("r");
  await fetch(`${url}/api/products/hero/dem`);
  await fetch(`${url}/api/data/during`);
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  expect([...kept(root, "r").values()].map((v) => JSON.parse(v).route)).toEqual(["/api/data/during"]);
  live.calls.length = 0;
  // Recorded mode, with the recording named and with none: the bytes come from the live route, unmarked (a file is not a recorded answer).
  for (const headers of [{ "x-strata-recorded": "r" }, { "x-strata-recorded": "1" }]) {
    const got = await fetch(`${url}/api/products/hero/dem`, { headers });
    expect(await got.text()).toBe("cog bytes");
    expect(got.headers.get("x-strata-recorded")).toBeNull();
  }
  expect(live.calls).toEqual(["products hero/dem", "products hero/dem"]);
  // Anything that changes something under the same path is refused in recorded mode.
  const del = await fetch(`${url}/api/products/hero/dem`, { method: "DELETE", headers: { "x-strata-recorded": "1" } });
  expect(del.status).toBe(409);
});

test("a request that names a recording is answered from it, with the live route left alone", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  await rh.start("r");
  await fetch(`${url}/api/data/a`);
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  live.calls.length = 0;
  const r = await fetch(`${url}/api/data/a`, { headers: { "x-strata-recorded": "r" } });
  expect(r.headers.get("x-strata-recorded")).toBe("hit");
  expect(r.headers.get("x-strata-note")).toBe("kept");
  expect(await r.json()).toMatchObject({ live: true, k: "a" });
  expect(live.calls).toEqual([]);
});

test("recorded mode waits for the recorded time", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const rec = root.open("slow");
  const { makeRecorder } = await import("../recorder");
  await makeRecorder(rec).capture({ route: "/api/data/s", params: {}, status: 200, headers: {}, body: Buffer.from("{}").toString("base64"), ms: 150 });
  const { url } = await start(rh);
  const t0 = Date.now();
  await fetch(`${url}/api/data/s`, { headers: { "x-strata-recorded": "slow" } });
  expect(Date.now() - t0).toBeGreaterThanOrEqual(140);
});

test("a request the recording lacks goes live and says so", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  await rh.start("r");
  await fetch(`${url}/api/data/a`);
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  live.calls.length = 0;
  const r = await fetch(`${url}/api/data/other`, { headers: { "x-strata-recorded": "r" } });
  expect(r.headers.get("x-strata-recorded")).toBe("miss");
  expect(live.calls).toEqual(["/api/data/other"]);
  // a name with no recording at all is a miss too, not an error
  const none = await fetch(`${url}/api/data/a`, { headers: { "x-strata-recorded": "nothing-here" } });
  expect(none.headers.get("x-strata-recorded")).toBe("miss");
  expect(none.status).toBe(200);
});

test("in recorded mode an engine tile comes from the recording; one that was not recorded comes from the Volume, marked", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  await rh.start("r");
  await fetch(`${url}/api/tiles/rt/naip/9/1/1`);
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  live.calls.length = 0;
  const hit = await fetch(`${url}/api/tiles/rt/naip/9/1/1`, { headers: { "x-strata-recorded": "r" } });
  expect(hit.headers.get("x-strata-source")).toBe("rt");
  expect(live.calls).toEqual([]);
  const miss = await fetch(`${url}/api/tiles/rt/naip/9/2/2`, { headers: { "x-strata-recorded": "r" } });
  expect(miss.headers.get("x-strata-source")).toBe("volume;fallback=not-recorded");
  expect(live.calls).toEqual(["/api/tiles/volume/naip/9/2/2"]);
  // a Volume tile is always live
  live.calls.length = 0;
  await fetch(`${url}/api/tiles/volume/naip/9/1/1`, { headers: { "x-strata-recorded": "r" } });
  expect(live.calls).toEqual(["/api/tiles/volume/naip/9/1/1"]);
});

test("a recording is never named by a path", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  expect(await rh.playback("../etc")).toBeNull();
  expect(await rh.playback("a/b")).toBeNull();
  await expect(rh.start("../x")).rejects.toMatchObject({ status: 400 });
});

test("starting a recording that exists is refused unless it is replaced; one at a time", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("r");
  await expect(rh.start("other")).rejects.toMatchObject({ status: 409 });
  await fetch(`${url}/api/data/a`);
  await new Promise((r) => setTimeout(r, 30));
  await rh.stop();
  await expect(rh.start("r")).rejects.toMatchObject({ status: 409, message: expect.stringContaining("exists") });
  await rh.start("r", { replace: true });
  expect(kept(root, "r").size).toBe(0);
});

test("a full recording stops keeping and says so, and the responses still go out", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, maxBytes: 700, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("r");
  for (const k of ["a", "b", "c", "d"]) {
    const res = await fetch(`${url}/api/data/${k}`);
    expect(res.status).toBe(200);
  }
  await new Promise((r) => setTimeout(r, 50));
  const st = rh.status();
  expect(st.full).toBe(true);
  expect(st.skipped).toBeGreaterThan(0);
  expect(st.captured + st.skipped).toBe(4);
  expect(st.bytes).toBeLessThanOrEqual(700);
});

test("the menu's routes: status, start, stop and the list of recordings", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  expect((await (await post(`${url}/api/rehearse/start`, { name: "one" })).json()).recording).toBe("one");
  expect((await post(`${url}/api/rehearse/start`, { name: "two" })).status).toBe(409);
  await fetch(`${url}/api/data/a`);
  await new Promise((r) => setTimeout(r, 30));
  expect((await (await post(`${url}/api/rehearse/stop`, {})).json()).recording).toBeNull();
  expect((await post(`${url}/api/rehearse/start`, { name: "bad/name" })).status).toBe(400);
  expect((await (await fetch(`${url}/api/recordings`)).json()).names).toEqual(["one"]);
  expect((await (await fetch(`${url}/api/rehearse/status`)).json()).root).toBe("mem://recordings");
});

test("with no place for recordings the menu says so and nothing breaks", async () => {
  const rh = makeRehearsal({ rehearsal: true, log: () => undefined });
  const { url } = await start(rh);
  expect((await (await fetch(`${url}/api/rehearse/status`)).json()).enabled).toBe(false);
  expect((await post(`${url}/api/rehearse/start`, { name: "r" })).status).toBe(503);
  expect(await (await fetch(`${url}/api/recordings`)).json()).toMatchObject({ names: [] });
  const r = await fetch(`${url}/api/data/a`, { headers: { "x-strata-recorded": "r" } });
  expect(r.status).toBe(200);
});

test("mountFirst puts the middleware ahead of routes that are already there", () => {
  const app = express();
  app.use(express.json());
  app.get("/api/x", (_req, res) => res.end());
  const where = mountFirst(app, (_req, _res, next) => next());
  expect(where).toBe("after the JSON parser");
  const names = (app as unknown as { router: { stack: { name: string }[] } }).router.stack.map((l) => l.name);
  expect(names.indexOf("jsonParser")).toBeLessThan(names.length - 1);
  expect(names[names.indexOf("jsonParser") + 1]).not.toBe("jsonParser");
});

test("registerRehearseRoutes and recordingMiddleware can be mounted on their own", () => {
  const rh = makeRehearsal({ rehearsal: true, log: () => undefined });
  const app = express();
  registerRehearseRoutes(app, rh);
  app.use(recordingMiddleware(rh));
});

const MUTATING = ["/api/replay/start", "/api/replay/stop", "/api/engines/burst", "/api/lakebase/aoi"] as const;
const READING = ["/api/engines/screen", "/api/lakebase/postgis"] as const;
const rec = (url: string, route: string, name = "r") => post(`${url}${route}`, { x: 1 }, { "x-strata-recorded": name });

test("in recorded mode a call that changes something never goes live: with no recording of it, it is refused as not sent", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  // a recording that holds only a read
  await rh.start("r");
  await post(`${url}/api/engines/screen`, { x: 1 });
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  live.calls.length = 0;
  for (const route of MUTATING) {
    const res = await rec(url, route);
    expect(res.status, route).toBe(409);
    expect(await res.json(), route).toEqual({ recorded: true, sent: false, message: "recorded mode: not sent" });
    // and the same when the named recording does not exist at all
    expect((await rec(url, route, "nothing-here")).status, route).toBe(409);
  }
  expect(live.calls).toEqual([]);
});

test("each call that changes something is answered from the recording when it has one, and the live route is left alone", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  await rh.start("r");
  for (const route of MUTATING) await post(`${url}${route}`, { x: 1 });
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  live.calls.length = 0;
  for (const route of MUTATING) {
    const res = await rec(url, route);
    expect(res.status, route).toBe(200);
    expect(res.headers.get("x-strata-recorded"), route).toBe("hit");
    expect(await res.json(), route).toEqual({ live: true, route });
  }
  expect(live.calls).toEqual([]);
});

test("a call that only reads still goes live when the recording lacks it, marked", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  for (const route of READING) {
    const res = await rec(url, route, "nothing-here");
    expect(res.status, route).toBe(200);
    expect(res.headers.get("x-strata-recorded"), route).toBe("miss");
  }
  expect(live.calls).toEqual(READING.map((r) => `POST ${r}`));
});

test("mustNotSend refuses every method but GET and HEAD unless it is a read POST", () => {
  for (const r of MUTATING) expect(mustNotSend("POST", r)).toBe(true);
  expect(mustNotSend("POST", "/api/rehearse/start")).toBe(true);
  expect(mustNotSend("POST", "/api/rehearse/stop")).toBe(true);
  expect(mustNotSend("POST", "/api/new/thing")).toBe(true);
  for (const r of READING) expect(mustNotSend("POST", r)).toBe(false);
  for (const r of ["/api/analytics/query/x", "/api/live/query/latest_readings"]) expect(mustNotSend("POST", r)).toBe(false);
  // a Genie question starts a conversation: it is not a read
  for (const r of ["/api/genie/default/messages", "/api/Genie/default/messages/"]) expect(mustNotSend("POST", r), r).toBe(true);
  for (const m of ["GET", "HEAD", "get"]) expect(mustNotSend(m, "/api/lakebase/aoi")).toBe(false);
  // a read POST is a POST only
  for (const m of ["PUT", "DELETE", "PATCH", "OPTIONS"]) expect(mustNotSend(m, "/api/engines/screen")).toBe(true);
  expect(READ_POSTS.length).toBe(4);
});

test("a path is read as the routes read it: case, a trailing slash, a double slash and an escape change nothing", () => {
  for (const p of ["/api/engines/burst/", "/api/Engines/Burst", "/API/engines/burst", "//api//engines//burst", "/api/engines/%62urst", "/api/engines/burst//"]) {
    expect(normalisePath(p), p).toBe("/api/engines/burst");
    expect(mustNotSend("POST", p), p).toBe(true);
  }
  expect(mustNotSend("POST", "/API/Engines/Screen/")).toBe(false);
  expect(normalisePath("/")).toBe("/");
});

test("variants of a mutating path are refused as not sent, and nothing reaches the live route", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  const variants = ["/api/engines/burst/", "/api/Engines/Burst", "/API/engines/burst", "//api//engines//burst", "/api/engines/%62urst", "/api/replay/start/", "/api/REPLAY/stop", "/api/lakebase/aoi/", "/api/Lakebase/AOI"];
  for (const v of variants) {
    const res = await fetch(`${url}${v}`, { method: "POST", headers: { "content-type": "application/json", "x-strata-recorded": "1", "x-strata-recording": "e2e" }, body: "{}" });
    expect(res.status, v).toBe(409);
    expect((await res.json()).sent, v).toBe(false);
  }
  expect(live.calls).toEqual([]);
});

test("a POST route nobody listed is refused, and so is any other method on a listed read", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  const h = { "content-type": "application/json", "x-strata-recorded": "1" };
  expect((await fetch(`${url}/api/new/thing`, { method: "POST", headers: h, body: "{}" })).status).toBe(409);
  for (const m of ["PUT", "DELETE", "PATCH"]) expect((await fetch(`${url}/api/engines/screen`, { method: m, headers: h, body: "{}" })).status, m).toBe(409);
  expect(live.calls).toEqual([]);
});

test("each read POST on the list goes live when the recording lacks it, marked, with or without a recording named", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  const reads = ["/api/engines/screen", "/api/analytics/query/aoi_stats", "/api/live/query/latest_readings", "/api/lakebase/postgis"];
  const variants: Record<string, string>[] = [{}, { "x-strata-recording": "nothing-here" }];
  for (const named of variants) {
    for (const r of reads) {
      const res = await fetch(`${url}${r}`, { method: "POST", headers: { "content-type": "application/json", "x-strata-recorded": "1", ...named }, body: "{}" });
      expect(res.status, r).toBe(200);
      expect(res.headers.get("x-strata-recorded"), r).toBe("miss");
      await res.text();
    }
  }
  expect(live.calls.length).toBe(reads.length * 2);
});

test("recorded mode with no recording named still refuses what changes something", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  for (const route of MUTATING) {
    const res = await fetch(`${url}${route}`, { method: "POST", headers: { "content-type": "application/json", "x-strata-recorded": "1" }, body: "{}" });
    expect(res.status, route).toBe(409);
  }
  expect(live.calls).toEqual([]);
});

test("the recording's name rides in x-strata-recording while x-strata-recorded says 1", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  await rh.start("r");
  await fetch(`${url}/api/data/a`);
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  live.calls.length = 0;
  const res = await fetch(`${url}/api/data/a`, { headers: { "x-strata-recorded": "1", "x-strata-recording": "r" } });
  expect(res.headers.get("x-strata-recorded")).toBe("hit");
  expect(live.calls).toEqual([]);
});

test("the save of an AOI and its count play from the recording as a pair when the count is asked another way", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  const { makeRecorder } = await import("../recorder");
  const rec = makeRecorder(root.open("r"));
  const json = (o: unknown) => Buffer.from(JSON.stringify(o)).toString("base64");
  await rec.capture({ route: "/api/lakebase/aoi", params: { name: "a" }, status: 200, headers: { "content-type": "application/json" }, body: json({ id: 7 }), ms: 0 });
  await rec.capture({ route: "/api/lakebase/postgis", params: { aoi_id: 7, extra: 1 }, status: 200, headers: { "content-type": "application/json" }, body: json({ count: 318, ms: 6.4 }), ms: 0 });
  const res = await post(`${url}/api/lakebase/postgis`, { aoi_id: 7 }, { "x-strata-recorded": "1", "x-strata-recording": "r" });
  expect(res.headers.get("x-strata-recorded")).toBe("hit");
  expect(await res.json()).toEqual({ count: 318, ms: 6.4 });
  // an AOI the recording never saved goes live, marked
  const other = await post(`${url}/api/lakebase/postgis`, { aoi_id: 99 }, { "x-strata-recorded": "1", "x-strata-recording": "r" });
  expect(other.headers.get("x-strata-recorded")).toBe("miss");
  expect(live.calls).toEqual(["POST /api/lakebase/postgis"]);
});

test("a recording is read again after a while, and the ones kept in memory are few", async () => {
  const root = memRoot();
  let t = 0;
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined, now: () => t });
  const { makeRecorder } = await import("../recorder");
  expect(await rh.playback("late")).toBeNull();
  await makeRecorder(root.open("late")).capture({ route: "/q", params: {}, status: 200, headers: {}, body: "e30=", ms: 0 });
  // written by another instance after the first look: found as soon as it is asked for again, since a miss is not kept
  expect(await rh.playback("late")).not.toBeNull();
  await makeRecorder(root.open("late")).capture({ route: "/r", params: {}, status: 200, headers: {}, body: "e30=", ms: 0 });
  const first = await rh.playback("late");
  expect((await first!.stats()).count).toBe(1);
  t += 31_000;
  expect((await (await rh.playback("late"))!.stats()).count).toBe(2);
  // names that are no recordings are never kept
  for (let i = 0; i < 40; i++) await rh.playback(`ghost-${i}`);
  expect(root.fs.size).toBeLessThan(60);
});

test("when the list of recordings changes the recorders kept for playback are dropped", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { makeRecorder } = await import("../recorder");
  await makeRecorder(root.open("one")).capture({ route: "/q", params: {}, status: 200, headers: {}, body: "e30=", ms: 0 });
  expect(await rh.names()).toEqual(["one"]);
  const kept = await rh.playback("one");
  await makeRecorder(root.open("one")).capture({ route: "/r", params: {}, status: 200, headers: {}, body: "e30=", ms: 0 });
  await makeRecorder(root.open("two")).capture({ route: "/q", params: {}, status: 200, headers: {}, body: "e30=", ms: 0 });
  expect(await rh.names()).toEqual(["one", "two"]);
  const fresh = await rh.playback("one");
  expect(fresh).not.toBe(kept);
  expect((await fresh!.stats()).count).toBe(2);
});

test("a write the Volume refuses is an error the menu can show, not a response left out", async () => {
  const root = memRoot();
  const base = root.open("r");
  const refusing = { ...root, open: () => ({ ...base, write: async () => Promise.reject(new Error("Files API 403 for /Volumes/c/s/v/recordings/r/000000.json")) }) };
  const rh = makeRehearsal({ rehearsal: true, root: refusing, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("r");
  await fetch(`${url}/api/data/a`);
  await new Promise((r) => setTimeout(r, 40));
  expect(rh.status()).toMatchObject({ captured: 0, skipped: 0, failed: 1, error: expect.stringContaining("403") });
});

test("in recorded mode the rehearsal's controls are refused as not sent, and no rehearsal starts", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  for (const route of ["/api/rehearse/start", "/api/rehearse/stop"]) {
    const res = await post(`${url}${route}`, { name: "x" }, { "x-strata-recorded": "r" });
    expect(res.status, route).toBe(409);
    expect((await res.json()).sent).toBe(false);
  }
  expect(rh.status().recording).toBeNull();
  // reading its status is not a change
  expect((await fetch(`${url}/api/rehearse/status`, { headers: { "x-strata-recorded": "r" } })).status).toBe(200);
});

test("where the rehearsal is not switched on its routes are 404, nothing is captured, and recordings still play", async () => {
  const root = memRoot();
  // a recording made elsewhere
  const { makeRecorder } = await import("../recorder");
  await makeRecorder(root.open("r")).capture({ route: "/api/data/a", params: {}, status: 200, headers: {}, body: Buffer.from('{"from":"recording"}').toString("base64"), ms: 0 });
  const rh = makeRehearsal({ root, log: () => undefined });
  const { url, live } = await start(rh);
  expect((await fetch(`${url}/api/rehearse/status`)).status).toBe(404);
  expect((await post(`${url}/api/rehearse/start`, { name: "x" })).status).toBe(404);
  expect((await post(`${url}/api/rehearse/stop`, {})).status).toBe(404);
  await expect(rh.start("x")).rejects.toMatchObject({ status: 404 });
  expect(rh.status().enabled).toBe(false);
  expect(await (await fetch(`${url}/api/recordings`)).json()).toEqual({ names: ["r"], rehearsal: false });
  await fetch(`${url}/api/data/a`);
  expect(kept(root, "r").size).toBe(1);
  const played = await fetch(`${url}/api/data/a`, { headers: { "x-strata-recorded": "r" } });
  expect(await played.json()).toEqual({ from: "recording" });
  expect(live.calls.filter((c) => c === "/api/data/a").length).toBe(1);
});

test("a Genie question the recording lacks is refused as not sent, never asked live; one it holds plays back", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  const h = { "x-strata-recorded": "1", "x-strata-recording": "r" };
  // no recording at all, then a recording that holds a different question
  for (const name of ["nothing-here", "r"]) {
    const res = await post(`${url}/api/genie/default/messages`, { content: "asked live?" }, { ...h, "x-strata-recording": name });
    expect(res.status, name).toBe(409);
    expect(await res.json()).toEqual({ recorded: true, sent: false, message: "recorded mode: not sent" });
  }
  await rh.start("r");
  await (await post(`${url}/api/genie/default/messages`, { content: "held" })).text();
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  live.calls.length = 0;
  expect((await post(`${url}/api/genie/default/messages`, { content: "other" }, h)).status).toBe(409);
  const held = await post(`${url}/api/genie/default/messages`, { content: "held" }, h);
  expect(held.status).toBe(200);
  expect(held.headers.get("x-strata-recorded")).toBe("hit");
  await held.text();
  expect(live.calls).toEqual([]);
});

test("a Genie stream is recorded with the time of each piece and played back as a timed stream", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  await rh.start("r");
  await (await post(`${url}/api/genie/default/messages`, { content: "q" })).text();
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  const saved = JSON.parse([...kept(root, "r").values()][0]);
  expect(saved.chunks).toHaveLength(3);
  expect(saved.chunks[1].at - saved.chunks[0].at).toBeGreaterThanOrEqual(60);
  expect(saved.chunks.reduce((n: number, c: { length: number }) => n + c.length, 0)).toBe(Buffer.from(saved.body, "base64").length);

  live.calls.length = 0;
  const res = await post(`${url}/api/genie/default/messages`, { content: "q" }, { "x-strata-recorded": "r" });
  expect(res.headers.get("x-strata-recorded")).toBe("hit");
  const reader = (res.body as ReadableStream<Uint8Array>).getReader();
  const seen: { at: number; text: string }[] = [];
  const t0 = Date.now();
  for (;;) {
    const { value, done } = await reader.read();
    if (done) break;
    seen.push({ at: Date.now() - t0, text: Buffer.from(value).toString() });
  }
  expect(live.calls).toEqual([]);
  expect(seen.map((s) => s.text).join("")).toBe('data: {"n":1}\n\ndata: {"n":2}\n\ndata: {"n":3}\n\n');
  // arrives piece by piece, about 70 ms apart, not as one finished chunk
  expect(seen.length).toBeGreaterThanOrEqual(3);
  expect(seen[seen.length - 1].at - seen[0].at).toBeGreaterThanOrEqual(110);
});

test("a response written once is not stored in pieces", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("r");
  await fetch(`${url}/api/data/a`);
  await new Promise((r) => setTimeout(r, 30));
  expect(JSON.parse([...kept(root, "r").values()][0]).chunks).toBeUndefined();
});

// ---- the step dwell: how long each step was on screen, kept in the recording ----

async function dwellOf(root: ReturnType<typeof memRoot>, name: string) {
  const { dwellFromFiles } = await import("../timing");
  const fs = root.fs.get(name)!;
  const dwellFiles = [...fs.files].filter(([n]) => n.endsWith(".d.json")).map(([, data]) => data);
  return { files: [...fs.files.keys()].filter((n) => n !== "manifest.json"), dwell: dwellFromFiles(dwellFiles) };
}

test("a rehearsal keeps one dwell entry per step, entered and left, and the step in view when it stops", async () => {
  const root = memRoot();
  let t = 1_000_000;
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined, now: () => t });
  await rh.start("talk");
  await rh.enter("registration", "reg-complex");
  t += 80_000;
  await rh.enter("registration", "reg-formats");
  t += 95_000;
  await rh.enter("registration", "reg-registry");
  t += 40_000;
  await rh.stop();
  const { files, dwell } = await dwellOf(root, "talk");
  expect(dwell).toEqual([
    { act: "registration", step: "reg-complex", entered: 1_000_000, left: 1_080_000 },
    { act: "registration", step: "reg-formats", entered: 1_080_000, left: 1_175_000 },
    { act: "registration", step: "reg-registry", entered: 1_175_000, left: 1_215_000 },
  ]);
  // Marked as dwell in the file name, and not counted as a captured response.
  expect(files.filter((f) => f.endsWith(".d.json"))).toHaveLength(3);
  expect(rh.status().captured).toBe(0);
});

test("the step in view when a rehearsal starts is the first one timed", async () => {
  const root = memRoot();
  let t = 5_000;
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined, now: () => t });
  await rh.enter("registration", "reg-complex"); // before any rehearsal: only remembered
  expect(root.fs.size).toBe(0);
  t += 10_000;
  await rh.start("talk");
  t += 30_000;
  await rh.stop();
  expect((await dwellOf(root, "talk")).dwell).toEqual([{ act: "registration", step: "reg-complex", entered: 15_000, left: 45_000 }]);
});

test("the same step said again is one dwell, and a step visited twice is two entries", async () => {
  const root = memRoot();
  let t = 0;
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined, now: () => t });
  await rh.start("talk");
  await rh.enter("raster", "ras-tiles");
  t += 10_000;
  await rh.enter("raster", "ras-tiles");
  t += 10_000;
  await rh.enter("raster", "ras-terrain");
  t += 5_000;
  await rh.enter("raster", "ras-tiles");
  t += 5_000;
  await rh.stop();
  const { dwell } = await dwellOf(root, "talk");
  expect(dwell.map((d) => [d.step, d.left - d.entered])).toEqual([["ras-tiles", 20_000], ["ras-terrain", 5_000], ["ras-tiles", 5_000]]);
});

test("a step that is not named by an act and an id is refused", async () => {
  const rh = makeRehearsal({ rehearsal: true, root: memRoot(), log: () => undefined });
  for (const [a, s] of [["", "x"], ["a", ""], [1, "x"], ["a/b", "x"], ["a", "../x"], [undefined, undefined]]) await expect(rh.enter(a, s)).rejects.toThrow(/named by its act/);
});

test("the dwell is never played back, and does not move the playback", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  await post(`${url}/api/rehearse/start`, { name: "talk" });
  await fetch(`${url}/api/data/a`);
  expect((await post(`${url}/api/rehearse/step`, { act: "registration", step: "reg-complex" })).status).toBe(204);
  expect((await post(`${url}/api/rehearse/step`, { act: "registration", step: "../no" })).status).toBe(400);
  await fetch(`${url}/api/data/b`);
  await post(`${url}/api/rehearse/step`, { act: "registration", step: "reg-formats" });
  await post(`${url}/api/rehearse/stop`, {});
  const { files, dwell } = await dwellOf(root, "talk");
  expect(dwell.map((d) => d.step)).toEqual(["reg-complex", "reg-formats"]);
  // The two responses and the dwell; the recorder lists them all, and /api/rehearse/ is not itself captured as a response.
  expect(files.filter((f) => !f.endsWith(".d.json"))).toHaveLength(2);
  const res = await fetch(`${url}/api/data/a`, { headers: { "x-strata-recorded": "talk" } });
  expect(res.headers.get("x-strata-recorded")).toBe("hit");
});

test("with the rehearsal off the client's step report is answered and kept nowhere", async () => {
  const root = memRoot();
  const { url } = await start(makeRehearsal({ rehearsal: false, root, log: () => undefined }));
  const res = await post(`${url}/api/rehearse/step`, { act: "registration", step: "reg-complex" });
  expect(res.status).toBe(204);
  expect((await post(`${url}/api/rehearse/start`, { name: "x" })).status).toBe(404);
  expect(root.fs.size).toBe(0);
});

test("the RT calls are the burst, an RT tile and an RT screening read", () => {
  expect(isRtCall("/api/engines/burst", { users: 10 })).toBe(true);
  expect(isRtCall("/api/tiles/rt/naip/14/1/2", {})).toBe(true);
  expect(isRtCall("/api/screening/read", { engine: "rt", cell_id: 1 })).toBe(true);
  expect(isRtCall("/api/screening/read", { engine: "dbsql", cell_id: 1 })).toBe(false);
  expect(isRtCall("/api/tiles/dbsql/naip/14/1/2", {})).toBe(false);
  expect(isRtCall("/api/engines/screen", {})).toBe(false);
});

test("with an RT recording, live mode answers the RT calls from it and sends the rest live; an RT tile it lacks comes from the Volume", async () => {
  const root = memRoot();
  // recorded where RT runs (the rehearsal workspace)
  const rec = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const first = await start(rec);
  await rec.start("rt-rec");
  await post(`${first.url}/api/engines/burst`, { users: 10, seconds: 5 });
  await fetch(`${first.url}/api/tiles/rt/naip/14/1/2`);
  await rec.stop();
  await new Promise((r) => setTimeout(r, 30));
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  // the run workspace: no rehearsal, no RT warehouse, the switch set
  const run = makeRehearsal({ rehearsal: false, root, log: () => undefined });
  const { url, live } = await start(run, { rtRecording: "rt-rec" });
  const burst = await post(`${url}/api/engines/burst`, { users: 10, seconds: 5 });
  expect(burst.headers.get("x-strata-recorded")).toBe("hit");
  expect(await burst.json()).toMatchObject({ live: true, route: "/api/engines/burst" });
  const tile = await fetch(`${url}/api/tiles/rt/naip/14/1/2`);
  expect(tile.headers.get("x-strata-recorded")).toBe("hit");
  expect(live.calls).toEqual([]);
  // not RT: live, unmarked
  const q = await post(`${url}/api/analytics/query/registry`, { parameters: {} });
  expect(q.headers.get("x-strata-recorded")).toBeNull();
  expect(live.calls).toEqual(["/api/analytics/query/registry"]);
  // an RT tile the recording lacks: the Volume's, marked as a fallback
  const other = await fetch(`${url}/api/tiles/rt/naip/14/9/9`);
  expect(other.headers.get("x-strata-recorded")).toBe("miss");
  expect(other.headers.get("x-strata-source")).toBe("volume;fallback=not-recorded");
  expect(live.calls.at(-1)).toBe("/api/tiles/volume/naip/14/9/9");
});

test("withSchema swaps the strata_schema parameter only, in either form", () => {
  const p = { parameters: { strata_schema: { __sql_type: "STRING", value: "a.strata" }, aoi_wkt: { __sql_type: "STRING", value: "a.strata" } }, format: "ARROW_STREAM" };
  expect(withSchema(p, "a.strata", "b.strata")).toEqual({ ...p, parameters: { ...p.parameters, strata_schema: { __sql_type: "STRING", value: "b.strata" } } });
  expect(withSchema({ strata_schema: "a.strata" }, "a.strata", "b.strata")).toEqual({ strata_schema: "b.strata" });
  expect(withSchema(p, undefined, "b.strata")).toBe(p);
  expect(withSchema(p, "a.strata", "a.strata")).toBe(p);
});

test("a recording made on another workspace plays here: the query's schema is swapped for the recording's, and a miss goes live with this one's", async () => {
  const root = memRoot();
  const q = (schema: string) => ({ parameters: { strata_schema: { __sql_type: "STRING", value: schema } }, format: "ARROW_STREAM" });
  // recorded on the workspace whose schema is a.strata
  const rec = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const first = await start(rec, { schema: "a.strata" });
  await rec.start("other-ws");
  await fetch(`${first.url}/api/strata/config`);
  await post(`${first.url}/api/analytics/query/registry`, q("a.strata"));
  await rec.stop();
  await new Promise((r) => setTimeout(r, 30));
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  // played on the workspace whose schema is b.strata, after the presenter pressed R (the client has this workspace's schema)
  const run = makeRehearsal({ rehearsal: false, root, log: () => undefined });
  const { url, live } = await start(run, { schema: "b.strata" });
  const hit = await post(`${url}/api/analytics/query/registry`, q("b.strata"), { "x-strata-recorded": "other-ws" });
  expect(hit.headers.get("x-strata-recorded")).toBe("hit");
  expect(await hit.json()).toMatchObject({ key: "registry", got: q("a.strata") });
  expect(live.calls).toEqual([]);
  // not recorded, from a client that took the recording's schema: live, asking this workspace's schema
  const miss = await post(`${url}/api/analytics/query/complex`, q("a.strata"), { "x-strata-recorded": "other-ws" });
  expect(miss.headers.get("x-strata-recorded")).toBe("miss");
  expect(await miss.json()).toMatchObject({ key: "complex", got: q("b.strata") });
});

test("the private content is never captured, and recorded mode asks the live route, whose switch decides", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url, live } = await start(rh);
  await rh.start("r");
  await fetch(`${url}/api/strata/private/roadmap`);
  await fetch(`${url}/api/data/a`);
  await rh.stop();
  await new Promise((r) => setTimeout(r, 30));
  expect([...kept(root, "r").values()].map((v) => JSON.parse(v).route)).toEqual(["/api/data/a"]);
  live.calls.length = 0;
  const got = await fetch(`${url}/api/strata/private/roadmap`, { headers: { "x-strata-recorded": "r" } });
  expect(got.status).toBe(204);
  expect(got.headers.get("x-strata-recorded")).toBeNull();
  expect(live.calls).toEqual(["private"]);
});

test("a rehearsal writes its start into the recording, and the details route says it with the steps and calls", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined, now: () => Date.parse("2026-12-12T09:05:00.000Z") });
  const { url } = await start(rh);
  await rh.start("r");
  await rh.enter("a", "one");
  await fetch(`${url}/api/data/a`);
  await new Promise((r) => setTimeout(r, 30));
  await rh.stop();
  expect(JSON.parse(root.fs.get("r")!.files.get("manifest.json")!)).toEqual({ startedAt: "2026-12-12T09:05:00.000Z" });
  const res = await fetch(`${url}/api/recordings/r`);
  expect(await res.json()).toEqual({ name: "r", startedAt: "2026-12-12T09:05:00.000Z", steps: 1, calls: 1 });
  expect((await fetch(`${url}/api/recordings/none`)).status).toBe(404);
  expect((await fetch(`${url}/api/recordings/${encodeURIComponent("../x")}`)).status).toBe(404);
});

test("a recording started again over the same name has the new start, not the old one", async () => {
  const root = memRoot();
  let t = Date.parse("2026-12-12T09:05:00.000Z");
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined, now: () => t });
  await start(rh);
  await rh.start("r");
  await rh.stop();
  t = Date.parse("2026-12-13T10:00:00.000Z");
  await rh.start("r", { replace: true });
  expect(JSON.parse(root.fs.get("r")!.files.get("manifest.json")!).startedAt).toBe("2026-12-13T10:00:00.000Z");
});

test("asking for a recording's details in recorded mode is not a miss: it is the app's own route", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("r");
  await fetch(`${url}/api/data/a`);
  await new Promise((r) => setTimeout(r, 30));
  await rh.stop();
  const res = await fetch(`${url}/api/recordings/r`, { headers: { "x-strata-recorded": "1", "x-strata-recording": "r" } });
  expect(res.status).toBe(200);
  expect(res.headers.get("x-strata-recorded")).toBeNull();
});

test("a recording says which of the asked questions it holds: a Genie question is held when its request is, and nothing else is", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ rehearsal: true, root, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("r");
  await post(`${url}/api/genie/default/messages`, { content: "Which wells are on trust land?" });
  await post(`${url}/api/genie/default/messages`, { content: "Which gauges are falling?" });
  await new Promise((r) => setTimeout(r, 400));
  await rh.stop();
  const ask = (qs: string[], headers: Record<string, string> = {}) => fetch(`${url}/api/recordings/r/asked?${qs.map((q) => `content=${encodeURIComponent(q)}`).join("&")}`, { headers });
  const got = await ask(["Which gauges are falling?", "Which wells are on trust land?", "A question nobody asked"]);
  expect(await got.json()).toEqual({ name: "r", asked: ["Which gauges are falling?", "Which wells are on trust land?"] });
  expect(await (await ask([])).json()).toEqual({ name: "r", asked: [] });
  expect((await fetch(`${url}/api/recordings/none/asked?content=x`)).status).toBe(404);
  // In recorded mode it is the app's own route, not a miss of the recording.
  const inRecorded = await ask(["Which gauges are falling?"], { "x-strata-recorded": "1", "x-strata-recording": "r" });
  expect(inRecorded.status).toBe(200);
  expect(inRecorded.headers.get("x-strata-recorded")).toBeNull();
});
