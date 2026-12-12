// Fakes for the replay and engine tests: a Zerobus client that counts streams, and an RT that answers from a list.
import type { ReplayLine } from "../replay/source";
import type { ZerobusLike, ZerobusRecord, ZerobusStreamLike } from "../replay/zerobus";
import type { RtLookup } from "../routes/engines";

export interface FakeZerobus extends ZerobusLike {
  streamsOpened: number;
  streamsClosed: number;
  sent: ZerobusRecord[];
  failAfter?: number;
  openDelayMs?: number;
  /** The flush rejects: a record the table refused, found at the end. */
  flushError?: string;
  /** The close takes this long. */
  closeDelayMs?: number;
}

/** `streamsClosed` counts every call to close(): a stream closed twice shows as 2, so a double close cannot hide. */
export function fakeZerobus(init: Partial<Pick<FakeZerobus, "failAfter" | "openDelayMs" | "flushError" | "closeDelayMs">> = {}): FakeZerobus {
  const z: FakeZerobus = {
    ...init,
    streamsOpened: 0,
    streamsClosed: 0,
    sent: [],
    async open(): Promise<ZerobusStreamLike> {
      if (z.openDelayMs) await new Promise((r) => setTimeout(r, z.openDelayMs));
      z.streamsOpened++;
      let closed = false;
      return {
        async send(rec) {
          if (closed) throw new Error("stream is closed");
          if (z.failAfter !== undefined && z.sent.length >= z.failAfter) throw new Error("zerobus refused the record");
          z.sent.push(rec);
        },
        async flush() {
          if (z.flushError) throw new Error(z.flushError);
        },
        async close() {
          if (z.closeDelayMs) await new Promise((r) => setTimeout(r, z.closeDelayMs));
          closed = true;
          z.streamsClosed++;
        },
      };
    },
  };
  return z;
}

/** `n` replay lines, one gauge each in turn, ordered by ts. */
export function lines(n: number): ReplayLine[] {
  return Array.from({ length: n }, (_v, i) => ({
    gauge_id: `FX${String(i % 3).padStart(4, "0")}`,
    ts: new Date(Date.UTC(2026, 11, 1, 0, i * 15)).toISOString(),
    lon: -103.6 + (i % 3) * 0.1,
    lat: 31.9,
    parameter: "00060",
    unit: "ft3/s",
    value: 100 + i,
    site_name: `Sample gauge ${i % 3}`,
  }));
}

/** An RT whose lookups report the given latencies in turn, with no real wait. */
export function fakeRt(latencies: number[], failAt: number[] = []): RtLookup & { calls: { lon: number; lat: number }[] } {
  const calls: { lon: number; lat: number }[] = [];
  return {
    calls,
    async lookup(p) {
      const i = calls.length;
      calls.push({ lon: p.lon, lat: p.lat });
      if (failAt.includes(i)) throw new Error("rt refused");
      return { ms: latencies[i % latencies.length] };
    },
  };
}
