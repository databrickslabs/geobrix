import { afterEach, describe, expect, test, vi } from "vitest";
import { backoffMs, fetchRetrying, makeEngineProtocol, RetryingSource, RETRY_TRIES } from "../map/pmtilesSource";
import { TileTelemetry } from "../map/telemetry";

const noWait = async () => undefined;
const reply = (status: number, body = "x") => new Response(status === 204 ? null : body, { status });

describe("a busy answer of the app is tried again, a real one never", () => {
  test("a 502, 503 or 504 is tried again, up to three tries, and the third answer is the one returned", async () => {
    for (const status of [502, 503, 504]) {
      const f = vi.fn().mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply(status)).mockResolvedValueOnce(reply(200, "tile"));
      const res = await fetchRetrying(f as never, "/t", {}, noWait);
      expect(res.status, String(status)).toBe(200);
      expect(f).toHaveBeenCalledTimes(3);
    }
    const dead = vi.fn().mockImplementation(async () => reply(502));
    expect((await fetchRetrying(dead as never, "/t", {}, noWait)).status).toBe(502);
    expect(dead).toHaveBeenCalledTimes(RETRY_TRIES);
  });

  test("a 4xx, a 500 and a 204 are answers: asked once", async () => {
    for (const status of [204, 400, 403, 404, 416, 500]) {
      const f = vi.fn().mockImplementation(async () => reply(status, ""));
      expect((await fetchRetrying(f as never, "/t", {}, noWait)).status).toBe(status);
      expect(f, String(status)).toHaveBeenCalledTimes(1);
    }
  });

  test("a call that fails outright is tried again; an aborted one is not", async () => {
    const f = vi.fn().mockRejectedValueOnce(new TypeError("network")).mockResolvedValueOnce(reply(200));
    expect((await fetchRetrying(f as never, "/t", {}, noWait)).status).toBe(200);
    const ctl = new AbortController();
    ctl.abort();
    const g = vi.fn().mockRejectedValue(new DOMException("aborted", "AbortError"));
    await expect(fetchRetrying(g as never, "/t", { signal: ctl.signal }, noWait)).rejects.toThrow();
    expect(g).toHaveBeenCalledTimes(1);
  });

  test("the wait starts at about 200 ms, doubles, and is stretched or shortened by up to 30%", () => {
    expect(backoffMs(1, () => 0.5)).toBe(200);
    expect(backoffMs(2, () => 0.5)).toBe(400);
    expect(backoffMs(1, () => 0)).toBeCloseTo(140);
    expect(backoffMs(1, () => 1)).toBeCloseTo(260);
  });

  test("the engine tile protocol asks again on a 502 and says nothing of the miss", async () => {
    const f = vi.fn().mockResolvedValueOnce(reply(502)).mockResolvedValueOnce(reply(200, "abc"));
    vi.useFakeTimers();
    const p = makeEngineProtocol(new TileTelemetry(), () => "http://x", f as never)({ url: "strata://rt/naip/1/2/3" });
    await vi.advanceTimersByTimeAsync(1000);
    expect(new Uint8Array((await p).data as ArrayBuffer).length).toBe(3);
    vi.useRealTimers();
    expect(f).toHaveBeenCalledTimes(2);
  });
});

describe("a pmtiles range read of the app", () => {
  afterEach(() => vi.unstubAllGlobals());
  const range = () => new Response(new Uint8Array([1, 2, 3]), { status: 206, headers: { "Content-Range": "bytes 0-2/10", "Content-Length": "3" } });

  test("a 502 is tried again and the bytes come; 404 and 416 are not tried again", async () => {
    vi.useFakeTimers();
    const f = vi.fn().mockResolvedValueOnce(reply(502)).mockResolvedValueOnce(reply(503)).mockResolvedValueOnce(range());
    vi.stubGlobal("fetch", f);
    const got = new RetryingSource("/api/pmtiles/a.pmtiles").getBytes(0, 3);
    await vi.advanceTimersByTimeAsync(2000);
    expect(new Uint8Array((await got).data)).toEqual(new Uint8Array([1, 2, 3]));
    expect(f).toHaveBeenCalledTimes(3);
    vi.useRealTimers();
    const missing = vi.fn().mockImplementation(async () => reply(404));
    vi.stubGlobal("fetch", missing);
    await expect(new RetryingSource("/api/pmtiles/a.pmtiles").getBytes(5, 3)).rejects.toThrow(/Bad response code: 404/);
    expect(missing).toHaveBeenCalledTimes(1);
  });

  test("after three busy answers the reader's own error is raised", async () => {
    vi.useFakeTimers();
    const f = vi.fn().mockImplementation(async () => reply(502));
    vi.stubGlobal("fetch", f);
    const got = new RetryingSource("/api/pmtiles/a.pmtiles").getBytes(0, 3).catch((e: Error) => e);
    await vi.advanceTimersByTimeAsync(5000);
    expect(((await got) as Error).message).toBe("Bad response code: 502");
    expect(f).toHaveBeenCalledTimes(3);
    vi.useRealTimers();
  });
});

describe("an empty tile draws nothing", () => {
  test("the clear PNG of the basemap is a pixel with every channel 0, not a tint", async () => {
    const { inflateSync } = await import("node:zlib");
    const { CLEAR } = await import("../map/basemap");
    const bytes = Buffer.from(CLEAR);
    let i = 8;
    const idat: Buffer[] = [];
    while (i < bytes.length) {
      const n = bytes.readUInt32BE(i);
      if (bytes.toString("ascii", i + 4, i + 8) === "IDAT") idat.push(bytes.subarray(i + 8, i + 8 + n));
      i += 12 + n;
    }
    // a 1 x 1 RGBA image: the filter byte, then red, green, blue, alpha
    expect([...inflateSync(Buffer.concat(idat))]).toEqual([0, 0, 0, 0, 0]);
  });

  test("an engine answering 204 for an image or height tile is answered as the Volume's archive does: no tile; for a vector tile, an empty one", async () => {
    const { makeEngineProtocol } = await import("../map/pmtilesSource");
    const { TileTelemetry } = await import("../map/telemetry");
    const fake = (async () => new Response(null, { status: 204, headers: { "x-strata-source": "rt" } })) as unknown as typeof fetch;
    const p = makeEngineProtocol(new TileTelemetry(), () => "http://h", fake);
    expect((await p({ url: "strata://rt/relief_basin/10/220/415" })).data).toBeNull();
    expect((await p({ url: "strata://rt/terrain_aoi_s/10/220/415" })).data).toBeNull();
    expect((await p({ url: "strata://rt/vector_basin/10/220/415" })).data).toEqual(new Uint8Array(0));
  });
});
