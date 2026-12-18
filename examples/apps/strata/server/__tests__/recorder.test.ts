import { expect, test } from "vitest";
import { makeRecorder, memFs, playChunks, RecordingFull, requestHash, type RecEntry } from "../recorder";

const b64 = (o: unknown) => Buffer.from(JSON.stringify(o)).toString("base64");
const entry = (route: string, params: unknown, body: unknown, ms = 0, status = 200): RecEntry => ({ route, params, status, headers: { "content-type": "application/json" }, body: b64(body), ms });
const noWait = { sleep: async () => undefined };

test("a recorded response is served with its recorded latency", async () => {
  const rec = makeRecorder(memFs());
  await rec.capture({ route: "/api/engines/screen", params: { a: 1 }, status: 200, headers: {}, body: "eyJ4IjoxfQ==", ms: 120 });
  const t0 = Date.now();
  const r = await rec.serve("/api/engines/screen", { a: 1 });
  expect(Date.now() - t0).toBeGreaterThanOrEqual(110);
  expect(r?.status).toBe(200);
  expect(r?.body.toString()).toBe('{"x":1}');
});

test("a missing recording falls through to live and says so", async () => {
  const r = await makeRecorder(memFs()).serve("/api/x", {});
  expect(r).toBeNull();
});

test("the same parameters in another order are the same request", async () => {
  expect(requestHash("/r", { a: 1, b: { c: 2, d: 3 } })).toBe(requestHash("/r", { b: { d: 3, c: 2 }, a: 1 }));
  expect(requestHash("/r", { a: 1 })).not.toBe(requestHash("/r", { a: 2 }));
  expect(requestHash("/r", { a: 1 })).not.toBe(requestHash("/s", { a: 1 }));
});

test("a request asked again gets the next capture, and the last one when the recording runs out", async () => {
  const rec = makeRecorder(memFs(), noWait);
  for (const n of [1, 2, 3]) await rec.capture(entry("/api/live/query/latest_readings", {}, { n }));
  const seen: number[] = [];
  for (let i = 0; i < 5; i++) seen.push(JSON.parse((await rec.serve("/api/live/query/latest_readings", {}))!.body.toString()).n);
  expect(seen).toEqual([1, 2, 3, 3, 3]);
});

test("each session keeps its own place in a sequence", async () => {
  const rec = makeRecorder(memFs(), noWait);
  for (const n of [1, 2]) await rec.capture(entry("/q", {}, { n }));
  const n = async (session: string) => JSON.parse((await rec.serve("/q", {}, { session }))!.body.toString()).n;
  expect([await n("a"), await n("a"), await n("b")]).toEqual([1, 2, 1]);
});

test("a recording is read back from its files by a new recorder", async () => {
  const fs = memFs();
  await makeRecorder(fs).capture(entry("/q", { k: 1 }, { ok: true }));
  const again = makeRecorder(fs, noWait);
  expect(JSON.parse((await again.serve("/q", { k: 1 }))!.body.toString())).toEqual({ ok: true });
  expect((await again.stats()).count).toBe(1);
  // and a capture after the reload does not overwrite the first
  await again.capture(entry("/q", { k: 2 }, { ok: 2 }));
  expect(fs.files.size).toBe(2);
});

test("a capture that would pass the size cap is refused and the recording is left as it was", async () => {
  const fs = memFs();
  const big = (n: number) => entry(`/q${n}`, {}, { pad: "x".repeat(150) });
  const one = Buffer.byteLength(JSON.stringify(big(1)));
  const cap = Math.floor(one * 2.5);
  const rec = makeRecorder(fs, { maxBytes: cap });
  await rec.capture(big(1));
  await rec.capture(big(2));
  await expect(rec.capture(big(3))).rejects.toBeInstanceOf(RecordingFull);
  expect(fs.files.size).toBe(2);
  expect((await rec.stats()).bytes).toBeLessThanOrEqual(cap);
  // the two that fit still play
  expect(await rec.serve("/q1", {})).not.toBeNull();
  expect(await rec.serve("/q3", {})).toBeNull();
});

test("the cap counts what is already in the folder when a recorder opens it", async () => {
  const fs = memFs();
  await makeRecorder(fs).capture(entry("/q", {}, { pad: "x".repeat(300) }));
  const again = makeRecorder(fs, { maxBytes: Math.floor((await fs.list())[0].size * 1.5) });
  await expect(again.capture(entry("/r", {}, { pad: "y".repeat(300) }))).rejects.toBeInstanceOf(RecordingFull);
});

test("captures made at once all land, in order", async () => {
  const fs = memFs();
  const rec = makeRecorder(fs, noWait);
  await Promise.all([1, 2, 3, 4].map((n) => rec.capture(entry("/q", {}, { n }))));
  expect(fs.files.size).toBe(4);
  expect([...fs.files.keys()].map((k) => k.slice(0, 6))).toEqual(["000000", "000001", "000002", "000003"]);
});

test("a replay start moves the playback on: what was polled before it cannot answer after it", async () => {
  const rec = makeRecorder(memFs(), noWait);
  const poll = (n: number) => rec.capture(entry("/api/live/query/latest_readings", {}, { n }));
  await poll(1);
  await poll(2);
  await rec.capture(entry("/api/replay/start", {}, { running: true }));
  await poll(3);
  await poll(4);
  await rec.capture(entry("/api/replay/stop", {}, { running: false }));
  await poll(5);
  const n = async () => JSON.parse((await rec.serve("/api/live/query/latest_readings", {}))!.body.toString()).n;
  // The presenter polls many times before pressing start: the sequence waits at the last pre-start answer.
  expect([await n(), await n(), await n(), await n()]).toEqual([1, 2, 2, 2]);
  await rec.serve("/api/replay/start", {});
  expect([await n(), await n(), await n()]).toEqual([3, 4, 4]);
  await rec.serve("/api/replay/stop", {});
  expect([await n(), await n()]).toEqual([5, 5]);
});

test("a request not asked in this phase is answered by the nearest earlier capture", async () => {
  const rec = makeRecorder(memFs(), noWait);
  await rec.capture(entry("/slow", {}, { v: "before" }));
  await rec.capture(entry("/api/replay/start", {}, {}));
  await rec.serve("/api/replay/start", {});
  expect(JSON.parse((await rec.serve("/slow", {}))!.body.toString()).v).toBe("before");
});

test("a wait is cut short when the viewer goes away", async () => {
  const rec = makeRecorder(memFs());
  await rec.capture(entry("/q", {}, {}, 5000));
  const ac = new AbortController();
  const t0 = Date.now();
  const p = rec.serve("/q", {}, { signal: ac.signal });
  setTimeout(() => ac.abort(), 20);
  await p;
  expect(Date.now() - t0).toBeLessThan(1000);
});

test("clear empties the recording so the name can be recorded again", async () => {
  const fs = memFs();
  const rec = makeRecorder(fs);
  await rec.capture(entry("/q", {}, {}));
  await rec.clear();
  expect(fs.files.size).toBe(0);
  expect(await rec.serve("/q", {})).toBeNull();
  await rec.capture(entry("/q", {}, { again: 1 }));
  expect(fs.files.size).toBe(1);
});

test("a stream is served in its recorded pieces, cut at the recorded lengths, without waiting for the total time first", async () => {
  const rec = makeRecorder(memFs());
  const body = Buffer.from("aaabbbcc");
  await rec.capture({ route: "/s", params: {}, status: 200, headers: {}, body: body.toString("base64"), ms: 900, chunks: [{ at: 10, length: 3 }, { at: 400, length: 3 }, { at: 900, length: 2 }] });
  const t0 = Date.now();
  const r = await rec.serve("/s", {});
  expect(Date.now() - t0).toBeLessThan(200);
  expect(r?.chunks?.map((c) => [c.at, c.data.toString()])).toEqual([[10, "aaa"], [400, "bbb"], [900, "cc"]]);
  expect(r?.body.toString()).toBe("aaabbbcc");
});

test("playChunks writes each piece at its time and stops when the viewer goes", async () => {
  const waits: number[] = [];
  let clock = 0;
  const written: string[] = [];
  await playChunks(
    [{ at: 0, data: Buffer.from("a") }, { at: 100, data: Buffer.from("b") }, { at: 250, data: Buffer.from("c") }],
    (d) => written.push(d.toString()),
    { now: () => clock, sleep: async (ms) => { waits.push(ms); clock += ms; } },
  );
  expect(written).toEqual(["a", "b", "c"]);
  expect(waits).toEqual([100, 150]);

  const ac = new AbortController();
  const some: string[] = [];
  await playChunks([{ at: 0, data: Buffer.from("a") }, { at: 50, data: Buffer.from("b") }], (d) => some.push(d.toString()), { signal: ac.signal, sleep: async () => ac.abort() });
  expect(some).toEqual(["a"]);
});

test("the time to read a recording from the Volume is part of the recorded time, not on top of it", async () => {
  const fs = memFs();
  await makeRecorder(fs).capture({ route: "/q", params: {}, status: 200, headers: {}, body: "e30=", ms: 150 });
  const slowRead = (ms: number) => ({ ...fs, read: async (n: string) => (await new Promise((r) => setTimeout(r, ms)), fs.read(n)) });
  const t0 = Date.now();
  await makeRecorder(slowRead(100)).serve("/q", {});
  const took = Date.now() - t0;
  expect(took).toBeGreaterThanOrEqual(140);
  expect(took).toBeLessThan(230);
});

test("a read slower than the recorded time waits for nothing more", async () => {
  const fs = memFs();
  await makeRecorder(fs).capture({ route: "/q", params: {}, status: 200, headers: {}, body: "e30=", ms: 20 });
  const waits: number[] = [];
  const rec = makeRecorder({ ...fs, read: async (n: string) => (await new Promise((r) => setTimeout(r, 60)), fs.read(n)) }, { sleep: async (ms) => void waits.push(ms) });
  expect((await rec.serve("/q", {}))?.status).toBe(200);
  expect(waits).toEqual([]);
});

test("the details of a recording: when it was started, the steps it timed and the calls it holds", async () => {
  const fs = memFs();
  const rec = makeRecorder(fs, noWait);
  await rec.setManifest({ startedAt: "2026-12-12T09:05:00.000Z" });
  await rec.capture(entry("/api/a", {}, { a: 1 }));
  await rec.capture(entry("/api/replay/start", {}, {}));
  await rec.capture(entry("/api/a", {}, { a: 2 }));
  // a step that was in view twice is one step; the timings are not calls
  for (const [act, step] of [["x", "one"], ["x", "two"], ["x", "one"]]) {
    await rec.capture({ route: "/api/rehearse/dwell", params: { act, step, entered: 1, left: 2 }, status: 200, headers: {}, body: b64({}), ms: 1 });
  }
  expect(await rec.info()).toEqual({ startedAt: "2026-12-12T09:05:00.000Z", steps: 2, calls: 3 });
  // the manifest is not a capture: the recording's size and count are the captures'
  expect((await rec.stats()).count).toBe(6);
  expect(fs.files.has("manifest.json")).toBe(true);
});

test("a recording with no manifest, or one that cannot be read, has no date", async () => {
  const none = makeRecorder(memFs(), noWait);
  await none.capture(entry("/api/a", {}, {}));
  expect(await none.info()).toEqual({ startedAt: null, steps: 0, calls: 1 });
  for (const bad of ["not json", '{"startedAt":"yesterday"}', '{"startedAt":5}']) {
    const fs = memFs();
    await fs.write("manifest.json", bad);
    expect((await makeRecorder(fs, noWait).info()).startedAt).toBeNull();
  }
});
