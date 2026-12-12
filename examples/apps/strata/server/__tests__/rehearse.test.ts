import type { AddressInfo } from "node:net";
import type { Server } from "node:http";
import express from "express";
import { afterEach, expect, test } from "vitest";
import { memFs, type RecFs } from "../recorder";
import type { RecRoot } from "../recordingFs";
import { installRehearsal, makeRehearsal, mountFirst, recordingMiddleware, registerRehearseRoutes, type Rehearsal } from "../routes/rehearse";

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

let server: Server | undefined;
afterEach(async () => {
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  server = undefined;
});

interface Live {
  calls: string[];
}

/** An app like AppKit's: its own routes are mounted first, the recording is mounted after them with mountFirst. */
async function start(rehearsal: Rehearsal): Promise<{ url: string; live: Live }> {
  const live: Live = { calls: [] };
  const app = express();
  app.use(express.json());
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
  app.get("/api/pmtiles/a.pmtiles", (_req, res) => {
    live.calls.push("pmtiles");
    res.end("bytes");
  });
  installRehearsal(app, rehearsal);
  server = await new Promise<Server>((r) => {
    const s = app.listen(0, () => r(s));
  });
  return { url: `http://localhost:${(server.address() as AddressInfo).port}`, live };
}

const post = (url: string, body: unknown, headers: Record<string, string> = {}) =>
  fetch(url, { method: "POST", headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body) });

test("a rehearsal keeps each /api response, its parameters and its useful headers, and not the cookies", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ root, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("rehearsal-dev");
  await fetch(`${url}/api/data/a?x=1`);
  await post(`${url}/api/analytics/query/aoi_stats`, { parameters: { s: "strata" }, format: "ARROW_STREAM" });
  await new Promise((r) => setTimeout(r, 30));
  const files = root.fs.get("rehearsal-dev")!.files;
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
  const rh = makeRehearsal({ root, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("r");
  const first = await fetch(`${url}/api/data/a`);
  const etag = first.headers.get("etag") as string;
  expect(etag).toBeTruthy();
  const again = await fetch(`${url}/api/data/a`, { headers: { "if-none-match": etag } });
  expect(again.status).toBe(200);
  await new Promise((r) => setTimeout(r, 30));
  expect([...root.fs.get("r")!.files.values()].map((v) => JSON.parse(v).status)).toEqual([200, 200]);
});

test("nothing is captured before the rehearsal starts or after it stops, nor the menu, the Volume's tiles or the archive", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ root, log: () => undefined });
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
  expect([...root.fs.get("r")!.files.values()].map((v) => JSON.parse(v).route)).toEqual(["/api/data/during"]);
});

test("a request that names a recording is answered from it, with the live route left alone", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ root, log: () => undefined });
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
  const rh = makeRehearsal({ root, log: () => undefined });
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
  const rh = makeRehearsal({ root, log: () => undefined });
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
  const rh = makeRehearsal({ root, log: () => undefined });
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
  const rh = makeRehearsal({ root, log: () => undefined });
  expect(await rh.playback("../etc")).toBeNull();
  expect(await rh.playback("a/b")).toBeNull();
  await expect(rh.start("../x")).rejects.toMatchObject({ status: 400 });
});

test("starting a recording that exists is refused unless it is replaced; one at a time", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ root, log: () => undefined });
  const { url } = await start(rh);
  await rh.start("r");
  await expect(rh.start("other")).rejects.toMatchObject({ status: 409 });
  await fetch(`${url}/api/data/a`);
  await new Promise((r) => setTimeout(r, 30));
  await rh.stop();
  await expect(rh.start("r")).rejects.toMatchObject({ status: 409, message: expect.stringContaining("exists") });
  await rh.start("r", { replace: true });
  expect(root.fs.get("r")!.files.size).toBe(0);
});

test("a full recording stops keeping and says so, and the responses still go out", async () => {
  const root = memRoot();
  const rh = makeRehearsal({ root, maxBytes: 700, log: () => undefined });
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
  const rh = makeRehearsal({ root, log: () => undefined });
  const { url } = await start(rh);
  expect((await (await post(`${url}/api/rehearse/start`, { name: "one" })).json()).recording).toBe("one");
  expect((await post(`${url}/api/rehearse/start`, { name: "two" })).status).toBe(409);
  await fetch(`${url}/api/data/a`);
  await new Promise((r) => setTimeout(r, 30));
  expect((await (await post(`${url}/api/rehearse/stop`, {})).json()).recording).toBeNull();
  expect((await post(`${url}/api/rehearse/start`, { name: "bad/name" })).status).toBe(400);
  expect((await (await fetch(`${url}/api/rehearse/recordings`)).json()).names).toEqual(["one"]);
  expect((await (await fetch(`${url}/api/rehearse/status`)).json()).root).toBe("mem://recordings");
});

test("with no place for recordings the menu says so and nothing breaks", async () => {
  const rh = makeRehearsal({ log: () => undefined });
  const { url } = await start(rh);
  expect((await (await fetch(`${url}/api/rehearse/status`)).json()).enabled).toBe(false);
  expect((await post(`${url}/api/rehearse/start`, { name: "r" })).status).toBe(503);
  expect(await (await fetch(`${url}/api/rehearse/recordings`)).json()).toMatchObject({ names: [] });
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
  const rh = makeRehearsal({ log: () => undefined });
  const app = express();
  registerRehearseRoutes(app, rh);
  app.use(recordingMiddleware(rh));
});
