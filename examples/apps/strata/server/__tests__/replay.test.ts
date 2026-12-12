import { describe, expect, test } from "vitest";
import { makeReplay, DEFAULT_INTERVAL_MS } from "../routes/replay";
import { parseReplayJsonl, pickReplayFile } from "../replay/source";
import { toRecord } from "../replay/zerobus";
import { fakeZerobus, lines } from "./helpers";

/** A sleep that yields to the loop without waiting, and records the gaps asked for. */
function quickSleep() {
  const gaps: number[] = [];
  const sleep = async (ms: number) => {
    gaps.push(ms);
    await new Promise((r) => setImmediate(r));
  };
  return { gaps, sleep };
}

describe("the replay is one stream per process", () => {
  test("second start does not open a second stream", async () => {
    const z = fakeZerobus();
    const r = makeReplay({ zerobus: z, lines: lines(10) });
    await r.start();
    await r.start();
    expect(z.streamsOpened).toBe(1);
    expect((await r.status()).running).toBe(true);
    await r.stop();
  });

  test("two starts at the same moment open one stream", async () => {
    const z = fakeZerobus({ openDelayMs: 20 });
    const r = makeReplay({ zerobus: z, lines: lines(10) });
    const [a, b] = await Promise.all([r.start(), r.start()]);
    expect(z.streamsOpened).toBe(1);
    expect(a.running && b.running).toBe(true);
    await r.stop();
    expect(z.streamsClosed).toBe(1);
  });

  test("stop twice is fine and closes the stream once", async () => {
    const z = fakeZerobus();
    const r = makeReplay({ zerobus: z, lines: lines(10) });
    await r.start();
    await r.stop();
    await r.stop();
    expect(z.streamsClosed).toBe(1);
    expect((await r.status()).running).toBe(false);
  });

  test("stop before any start is a no-op", async () => {
    const z = fakeZerobus();
    const r = makeReplay({ zerobus: z, lines: lines(3) });
    expect((await r.stop()).running).toBe(false);
    expect(z.streamsOpened).toBe(0);
    expect(z.streamsClosed).toBe(0);
  });

  test("a new process starts stopped", async () => {
    expect((await makeReplay({ zerobus: fakeZerobus(), lines: lines(1) }).status()).running).toBe(false);
  });

  test("a stop that arrives while the stream is still opening leaves no orphan stream", async () => {
    const z = fakeZerobus({ openDelayMs: 30 });
    const r = makeReplay({ zerobus: z, lines: lines(10) });
    const started = r.start();
    const stopped = r.stop();
    await Promise.all([started, stopped]);
    expect(z.streamsOpened).toBe(z.streamsClosed);
    expect((await r.status()).running).toBe(false);
  });

  test("a start after a stop opens a new stream", async () => {
    const z = fakeZerobus();
    const r = makeReplay({ zerobus: z, lines: lines(10) });
    await r.start();
    await r.stop();
    await r.start();
    expect(z.streamsOpened).toBe(2);
    await r.stop();
    expect(z.streamsClosed).toBe(2);
  });
});

describe("closing the stream", () => {
  test("a stream that was closed once is not closed again by a stop that follows the end", async () => {
    const z = fakeZerobus();
    const r = makeReplay({ zerobus: z, lines: lines(3), sleep: quickSleep().sleep });
    await r.start();
    await r.done();
    await r.stop();
    await r.stop();
    expect(z.streamsClosed).toBe(1);
  });

  test("records the table refused are found when the stream is flushed at the end, and are the replay's error", async () => {
    const z = fakeZerobus({ flushError: "record 7 was refused: no MODIFY on telemetry_raw" });
    const r = makeReplay({ zerobus: z, lines: lines(5), sleep: quickSleep().sleep });
    await r.start();
    await r.done();
    const st = await r.status();
    expect(st.running).toBe(false);
    expect(st.finished).toBe(false);
    expect(st.error).toMatch(/refused: no MODIFY/);
    expect(st.sent).toBe(5);
    expect(z.streamsClosed).toBe(1);
  });

  test("a failure to flush after a stop is not an error: nobody is waiting for those records", async () => {
    const z = fakeZerobus({ flushError: "late" });
    const r = makeReplay({ zerobus: z, lines: lines(10) });
    await r.start();
    await r.stop();
    expect((await r.status()).error).toBeNull();
    expect(z.streamsClosed).toBe(1);
  });

  test("a clean end says finished", async () => {
    const r = makeReplay({ zerobus: fakeZerobus(), lines: lines(3), sleep: quickSleep().sleep });
    await r.start();
    await r.done();
    expect(await r.status()).toMatchObject({ finished: true, error: null });
  });

  test("a start while the last stream is still closing waits for it, so two streams never overlap", async () => {
    const z = fakeZerobus({ closeDelayMs: 40 });
    const r = makeReplay({ zerobus: z, lines: lines(2), sleep: quickSleep().sleep });
    await r.start();
    // The loop ends at once, and the close takes 40 ms: start now.
    await new Promise((res) => setTimeout(res, 10));
    expect(z.streamsClosed).toBe(0);
    const second = await r.start();
    expect(z.streamsOpened).toBe(2);
    expect(z.streamsClosed).toBe(1);
    expect(second.running || second.finished || z.sent.length >= 2).toBe(true);
    await r.stop();
    expect(z.streamsClosed).toBe(2);
  });

  test("a stop that lands while the stream is opening closes exactly the stream that opened", async () => {
    const z = fakeZerobus({ openDelayMs: 30 });
    const r = makeReplay({ zerobus: z, lines: lines(10) });
    const started = r.start();
    await r.stop();
    await started;
    expect([z.streamsOpened, z.streamsClosed]).toEqual([1, 1]);
    // The loop sends its first record before the stop can reach it; nothing follows.
    expect(z.sent.length).toBeLessThanOrEqual(1);
  });
});

describe("what the replay sends", () => {
  test("every line goes out once, in order, then the stream closes by itself", async () => {
    const z = fakeZerobus();
    const q = quickSleep();
    const r = makeReplay({ zerobus: z, lines: lines(5), sleep: q.sleep });
    await r.start();
    await r.done();
    const st = await r.status();
    expect(st).toMatchObject({ running: false, finished: true, sent: 5, total: 5 });
    expect(z.sent.map((s) => s.gauge_id)).toEqual(lines(5).map((l) => l.gauge_id));
    expect(z.streamsClosed).toBe(1);
    // A stop after the end does not close the stream again.
    await r.stop();
    expect(z.streamsClosed).toBe(1);
  });

  test("one reading per 300 ms by default, and speed scales it", async () => {
    expect(DEFAULT_INTERVAL_MS).toBe(300);
    const q = quickSleep();
    const r = makeReplay({ zerobus: fakeZerobus(), lines: lines(3), sleep: q.sleep });
    expect((await r.start({ speed: 2 })).intervalMs).toBe(150);
    await r.done();
    expect(q.gaps.every((g) => g === 150)).toBe(true);
    const r2 = makeReplay({ zerobus: fakeZerobus(), lines: lines(2), sleep: quickSleep().sleep });
    expect((await r2.start()).intervalMs).toBe(300);
    await r2.done();
  });

  test("speed is kept in a sane range", async () => {
    const r = makeReplay({ zerobus: fakeZerobus(), lines: lines(2), sleep: quickSleep().sleep });
    expect((await r.start({ speed: 0 })).intervalMs).toBe(3000);
    await r.done();
    const r2 = makeReplay({ zerobus: fakeZerobus(), lines: lines(2), sleep: quickSleep().sleep });
    expect((await r2.start({ speed: 1e9 })).intervalMs).toBe(15);
    await r2.done();
    const r3 = makeReplay({ zerobus: fakeZerobus(), lines: lines(2), sleep: quickSleep().sleep });
    expect((await r3.start({ speed: Number.NaN })).intervalMs).toBe(300);
    await r3.done();
  });

  test("a send that fails stops the replay, closes the stream and says why", async () => {
    const z = fakeZerobus({ failAfter: 2 });
    const r = makeReplay({ zerobus: z, lines: lines(6), sleep: quickSleep().sleep });
    await r.start();
    await r.done();
    const st = await r.status();
    expect(st.running).toBe(false);
    expect(st.error).toMatch(/refused/);
    expect(st.sent).toBe(2);
    expect(z.streamsClosed).toBe(1);
  });

  test("a stream that cannot be opened is an error to the caller and leaves the replay stopped", async () => {
    const z = fakeZerobus();
    z.open = async () => {
      throw new Error("no credentials");
    };
    const r = makeReplay({ zerobus: z, lines: lines(2) });
    await expect(r.start()).rejects.toThrow(/no credentials/);
    expect((await r.status()).running).toBe(false);
    expect((await r.status()).error).toMatch(/no credentials/);
  });

  test("a file with no readings is refused", async () => {
    const r = makeReplay({ zerobus: fakeZerobus(), lines: [] });
    await expect(r.start()).rejects.toThrow(/no readings/);
  });

  test("lines are read when the replay starts, not before", async () => {
    let reads = 0;
    const r = makeReplay({
      zerobus: fakeZerobus(),
      lines: async () => {
        reads++;
        return lines(2);
      },
      sleep: quickSleep().sleep,
    });
    expect(reads).toBe(0);
    await r.status();
    expect(reads).toBe(0);
    await r.start();
    await r.done();
    expect(reads).toBe(1);
  });

  test("a record carries the reading as a JSON string for the VARIANT column, stamped with the send time", () => {
    const l = lines(1)[0];
    const rec = toRecord(l, new Date("2026-12-12T10:00:00.250Z").getTime());
    expect(rec.gauge_id).toBe(l.gauge_id);
    expect(rec.ts).toBe(new Date("2026-12-12T10:00:00.250Z").getTime() * 1000);
    // Zerobus refuses column defaults, so the record carries ingested_at: the send time, in microseconds like ts
    // (a JSON record's TIMESTAMP is a number: ISO text closes the stream).
    expect(rec.ingested_at).toBe(rec.ts);
    expect(typeof rec.payload).toBe("string");
    expect(JSON.parse(rec.payload)).toEqual({
      value: l.value,
      unit: l.unit,
      parameter: l.parameter,
      lon: l.lon,
      lat: l.lat,
      site_name: l.site_name,
      source_ts: l.ts,
    });
  });
});

describe("the replay file", () => {
  const good = (o: object = {}) => JSON.stringify({ gauge_id: "g", ts: "2026-12-01T00:00:00Z", lon: -103.5, lat: 31.9, parameter: "00060", unit: "ft3/s", value: 4.2, site_name: "Pecos", ...o });

  test("one JSON per line, blank lines skipped", () => {
    const r = parseReplayJsonl(`${good()}\n\n${good({ gauge_id: "h" })}\n`);
    expect(r.lines.map((l) => l.gauge_id)).toEqual(["g", "h"]);
    expect(r.skipped).toBe(0);
  });

  test("a line that is not JSON or lacks a field is counted and skipped", () => {
    const r = parseReplayJsonl([good(), "{not json", good({ value: "x" }), JSON.stringify({ gauge_id: "g" }), good({ lon: null })].join("\n"));
    expect(r.lines).toHaveLength(1);
    expect(r.skipped).toBe(4);
  });

  test("the newest usgs_*.jsonl of the folder is the replay", () => {
    expect(pickReplayFile(["usgs_2026-11-30.jsonl", "usgs_2026-12-05.jsonl", "notes.txt", "usgs_2026-12-01.jsonl"])).toBe("usgs_2026-12-05.jsonl");
    expect(pickReplayFile(["readme.md"])).toBeUndefined();
  });
});
