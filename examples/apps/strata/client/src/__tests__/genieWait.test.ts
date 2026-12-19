// How long a question waits for Genie: a live answer takes 60 to 130 s, so the wait is 180 s (3 min), and a Genie that hangs still ends with TIMEOUT.
// The clock is faked: nothing here sleeps.
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { resetAgent, genieDock } from "../agent/genieDockStore";
import { askGenie, errorCodeOf, failureNote, GENIE_WAIT_MS, summarize, waitingNote, type ConnectSse, type GenieEvent } from "../queries/genie";

beforeEach(() => vi.useFakeTimers());
afterEach(() => vi.useRealTimers());

const start: GenieEvent = { type: "message_start", conversationId: "c1", messageId: "m1", spaceId: "s1" };
const done: GenieEvent = { type: "message_result", message: { status: "COMPLETED", content: "", attachments: [{ query: { query: "SELECT 1" } }, { text: { content: "ok" } }] } };
const send = (o: Parameters<ConnectSse>[0], e: GenieEvent) => o.onMessage({ id: "", data: JSON.stringify(e) });
/** A connection that ends when the signal says so, as `connectSSE` does (it returns on an abort). */
const untilAborted = (o: Parameters<ConnectSse>[0]) => new Promise<void>((resolve) => o.signal?.addEventListener("abort", () => resolve(), { once: true }));
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe("the wait", () => {
  test("is 180 s on the panel (the server's own is a little under it: server/__tests__/genieTimeout.test.ts)", () => {
    expect(GENIE_WAIT_MS).toBe(180_000);
  });

  test("an answer that takes 140 s is still an answer, and its status is reported on the way", async () => {
    const statuses: string[] = [];
    const connect: ConnectSse = async (o) => {
      await send(o, start);
      await sleep(40_000);
      await send(o, { type: "status", status: "ASKING_AI" });
      await sleep(100_000);
      await send(o, done);
    };
    const p = askGenie("q", { connect, onStatus: (s) => statuses.push(s) });
    await vi.advanceTimersByTimeAsync(140_000);
    const a = await p;
    expect(a.error).toBeUndefined();
    expect(a.sql).toBe("SELECT 1");
    expect(statuses).toEqual(["ASKING_AI"]);
  });

  test("a Genie that never answers ends at 180 s with TIMEOUT, and not before", async () => {
    const connect: ConnectSse = async (o) => {
      await send(o, start);
      await untilAborted(o);
    };
    let settled = false;
    const p = askGenie("q", { connect }).then((a) => ((settled = true), a));
    await vi.advanceTimersByTimeAsync(179_000);
    expect(settled).toBe(false);
    await vi.advanceTimersByTimeAsync(1_000);
    const a = await p;
    expect(a.errorCode).toBe("TIMEOUT");
    expect(failureNote(a)).toBe("Genie did not answer in 3 min. Ask again, or press R for the recorded answer.");
  });

  test("a connection that ignores the stop (it never settles) still ends at 180 s with TIMEOUT", async () => {
    const connect: ConnectSse = async (o) => {
      await send(o, start);
      await new Promise<void>(() => {}); // a hung socket: no abort listener, no end
    };
    let settled = false;
    const p = askGenie("q", { connect }).then((a) => ((settled = true), a));
    await vi.advanceTimersByTimeAsync(179_999);
    expect(settled).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    expect((await p).errorCode).toBe("TIMEOUT");
  });

  test("a failure other than TIMEOUT keeps the plain note", () => {
    expect(failureNote({ errorCode: "INTERNAL_ERROR" })).toBe("Genie could not answer (INTERNAL_ERROR). Ask again, or try another question.");
  });

  test("the dock ends in its error phase at 180 s, says so, and keeps the question in the box", async () => {
    resetAgent();
    const hung: ConnectSse = async (o) => {
      await send(o, start);
      await new Promise<void>(() => {});
    };
    const p = genieDock.ask("How many wells are on federal land?", { all: [], stepId: "agent-genie", ask: (q, opts) => askGenie(q, { ...opts, connect: hung }) });
    await vi.advanceTimersByTimeAsync(100);
    expect(genieDock.get().phase).toBe("asking");
    await vi.advanceTimersByTimeAsync(180_000);
    await p;
    const s = genieDock.get();
    expect(s.phase).toBe("error");
    expect(s.error).toBe("Genie did not answer in 3 min. Ask again, or press R for the recorded answer.");
    expect(s.draft).toBe("How many wells are on federal land?");
    expect(s.question).toBe("How many wells are on federal land?");
    resetAgent();
  });

  test("the wait is a setting: a test gives a short one, and the connection is told the same", async () => {
    let seen: Parameters<ConnectSse>[0] | undefined;
    const connect: ConnectSse = async (o) => {
      seen = o;
      await untilAborted(o);
    };
    const p = askGenie("q", { connect, waitMs: 5_000 });
    await vi.advanceTimersByTimeAsync(5_000);
    expect((await p).errorCode).toBe("TIMEOUT");
    expect(seen!.timeout).toBe(5_000);
    expect(seen!.maxRetries).toBe(0);
  });

  test("the answer that arrives just in time is kept: the stop does not follow it", async () => {
    const connect: ConnectSse = async (o) => {
      await sleep(4_999);
      await send(o, start);
      await send(o, done);
    };
    const p = askGenie("q", { connect, waitMs: 5_000 });
    await vi.advanceTimersByTimeAsync(10_000);
    expect((await p).errorCode).toBeUndefined();
  });

  test("a stream that closes with no answer (a proxy cut it) says STREAM_ENDED, not an empty answer", async () => {
    const a = await askGenie("q", { connect: async (o) => void (await send(o, start)) });
    expect(a.errorCode).toBe("STREAM_ENDED");
    expect(a.error).toBeDefined();
  });

  test("a question the caller stops is not a TIMEOUT", async () => {
    const ac = new AbortController();
    const connect: ConnectSse = async (o) => {
      await send(o, start);
      await untilAborted(o);
    };
    const p = askGenie("q", { connect, signal: ac.signal });
    await vi.advanceTimersByTimeAsync(1_000);
    ac.abort();
    const a = await p;
    expect(a.errorCode).toBeUndefined();
  });
});

describe("the code of a failure", () => {
  test("is the code the stream gives, else a timeout named in the error, else what it did before", () => {
    expect(errorCodeOf("Internal server error", undefined, "TIMEOUT")).toBe("TIMEOUT");
    expect(errorCodeOf("Operation timed out after 290000 ms", undefined)).toBe("TIMEOUT");
    expect(errorCodeOf("Timeout: the message did not complete", "FAILED")).toBe("TIMEOUT");
    expect(errorCodeOf("Internal server error", undefined, "not a code")).toBe("ERROR");
    expect(errorCodeOf("INTERNAL_ERROR", "FAILED")).toBe("INTERNAL_ERROR");
    expect(errorCodeOf("boom", "FAILED")).toBe("FAILED");
  });

  test("the error event of the plugin's stream carries its code into the answer, never its words", () => {
    const a = summarize([start, { type: "error", error: "Internal server error", code: "TIMEOUT" }]);
    expect(a.errorCode).toBe("TIMEOUT");
    expect(failureNote(a)).not.toContain("Internal server error");
  });
});

describe("the note while a question waits", () => {
  test("is Genie's status and the seconds so far, and the seconds before any status", () => {
    expect(waitingNote("Writing the SQL", 42_900)).toBe("Writing the SQL… 42 s");
    expect(waitingNote(null, 0)).toBe("Sending the question… 0 s");
    expect(waitingNote("Running the query", 130_300)).toBe("Running the query… 130 s");
  });
});
