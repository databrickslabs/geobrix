import { describe, expect, test } from "vitest";
import { makeApi } from "../api";
import { BAR_MAX_MS, ResultsStore, barWidth, formatMs } from "../panels/results";
import { askGenie, summarize, type ConnectSse, type GenieEvent } from "../queries/genie";

function fakeFetch(handler: (url: string, init: RequestInit) => Response | Promise<Response>) {
  const calls: { url: string; init: RequestInit }[] = [];
  const fn = (async (url: string | URL | Request, init: RequestInit = {}) => {
    calls.push({ url: String(url), init });
    return handler(String(url), init);
  }) as typeof fetch;
  return { fn, calls };
}
const json = (b: unknown, status = 200) => new Response(JSON.stringify(b), { status });

describe("the server calls", () => {
  test("the paths and bodies are those the server routes take", async () => {
    const f = fakeFetch(() => json({}));
    const api = makeApi(f.fn);
    await api.replay.start(2);
    await api.replay.stop();
    await api.replay.status();
    await api.engines.screen("POLYGON((0 0,1 0,1 1,0 0))");
    await api.engines.burst(50, 10);
    await api.engines.burst(50, 10, "escarpment");
    await api.lakebase.save("a", "b", "POLYGON((0 0,1 0,1 1,0 0))");
    await api.lakebase.list();
    await api.lakebase.postgis(7);
    expect(f.calls.map((c) => `${c.init.method} ${c.url}`)).toEqual([
      "POST /api/replay/start",
      "POST /api/replay/stop",
      "GET /api/replay/status",
      "POST /api/engines/screen",
      "POST /api/engines/burst",
      "POST /api/engines/burst",
      "POST /api/lakebase/aoi",
      "GET /api/lakebase/aoi",
      "POST /api/lakebase/postgis",
    ]);
    expect(JSON.parse(String(f.calls[0].init.body))).toEqual({ speed: 2 });
    expect(JSON.parse(String(f.calls[4].init.body))).toEqual({ users: 50, seconds: 10 });
    expect(JSON.parse(String(f.calls[5].init.body))).toEqual({ users: 50, seconds: 10, aoi_name: "escarpment" });
    expect(JSON.parse(String(f.calls[6].init.body))).toEqual({ name: "a", note: "b", wkt: "POLYGON((0 0,1 0,1 1,0 0))" });
    expect(JSON.parse(String(f.calls[8].init.body))).toEqual({ aoi_id: 7 });
  });

  test("a request recorded mode did not send is said politely, for each call that changes something", async () => {
    const notSent = { recorded: true, sent: false, message: "recorded mode: not sent" };
    const api = makeApi(fakeFetch(() => json(notSent, 409)).fn);
    const calls = [() => api.replay.start(), () => api.replay.stop(), () => api.engines.burst(50, 10), () => api.lakebase.save("a", "b", "POLYGON((0 0,1 0,1 1,0 0))")];
    for (const c of calls) await expect(c()).rejects.toThrow("Recorded mode: this was not sent. Press R to go live.");
  });

  test("a start with no speed sends none", async () => {
    const f = fakeFetch(() => json({}));
    await makeApi(f.fn).replay.start();
    expect(JSON.parse(String(f.calls[0].init.body))).toEqual({});
  });

  test("an error answer is the server's own sentence", async () => {
    const api = makeApi(fakeFetch(() => json({ error: "a burst is already running" }, 409)).fn);
    await expect(api.engines.burst(50, 10)).rejects.toThrow("a burst is already running");
  });

  test("an answer that is not JSON is its status, and no answer at all is said plainly", async () => {
    await expect(makeApi(fakeFetch(() => new Response("<html>", { status: 502 })).fn).replay.stop()).rejects.toThrow("the app server answered 502");
    const down = makeApi((async () => {
      throw new TypeError("failed to fetch");
    }) as typeof fetch);
    await expect(down.replay.status()).rejects.toThrow("the app server did not answer");
  });
});

describe("the engine results", () => {
  test("a store tells its subscribers, and keeps the other engines' numbers", () => {
    const s = new ResultsStore();
    let n = 0;
    const off = s.subscribe(() => n++);
    s.set("lakebase", { aoiId: 1, name: "a", count: 3, ms: 5, at: 1 });
    s.set("dbsql", { rows: [], ms: 800, at: 2 });
    expect(n).toBe(2);
    expect(s.get().lakebase?.count).toBe(3);
    expect(s.get().dbsql?.ms).toBe(800);
    off();
    s.reset();
    expect(n).toBe(2);
    expect(s.get().dbsql).toBeNull();
  });

  test("the bars are on a log scale, so 10 ms and 2 s both show, and they grow with the time", () => {
    const w = [4, 10, 40, 300, 2400, 9000].map(barWidth);
    expect(w).toEqual([...w].sort((a, b) => a - b));
    expect(barWidth(0.1)).toBe(1);
    expect(barWidth(BAR_MAX_MS * 5)).toBe(100);
    expect(barWidth(Number.NaN)).toBe(1);
    expect(barWidth(10)).toBe(25);
  });

  test.each([
    [4.25, "4.3 ms"],
    [12.4, "12 ms"],
    [850, "850 ms"],
    [2400, "2.4 s"],
    [12000, "12 s"],
  ])("%s ms reads %s", (ms, text) => {
    expect(formatMs(ms)).toBe(text);
  });
});

describe("the Genie stream", () => {
  const events: GenieEvent[] = [
    { type: "message_start", conversationId: "c", messageId: "m", spaceId: "s" },
    { type: "status", status: "EXECUTING_QUERY" },
    { type: "message_result", message: { status: "COMPLETED", content: "", attachments: [{ query: { title: "T", description: "D", query: "SELECT 1" } }, { text: { content: "Five wells." } }] } },
    { type: "query_result", data: { manifest: { schema: { columns: [{ name: "well_id" }, { name: "slope" }] } }, result: { data_array: [["w1", "12.0"]] } } },
  ];

  test("the answer is the SQL, the words and the table", () => {
    expect(summarize(events)).toMatchObject({ sql: "SELECT 1", description: "D", title: "T", text: "Five wells.", columns: ["well_id", "slope"], rows: [["w1", "12.0"]] });
  });

  test("an error event is the answer's error", () => {
    expect(summarize([{ type: "error", error: "no access to the space" }]).error).toBe("no access to the space");
    expect(summarize([{ type: "message_result", message: { status: "FAILED", content: "", error: "bad sql" } }]).error).toBe("bad sql");
  });

  /** A connectSSE that plays the given raw messages, then ends (or fails). */
  function connectOf(messages: string[], failWith?: Error): { connect: ConnectSse; calls: Parameters<ConnectSse>[0][] } {
    const calls: Parameters<ConnectSse>[0][] = [];
    const connect: ConnectSse = async (o) => {
      calls.push(o);
      for (const data of messages) await o.onMessage({ id: "", data });
      if (failWith) o.onError(failWith);
    };
    return { connect, calls };
  }

  test("askGenie posts the question once, without retries, and reports each status", async () => {
    const { connect, calls } = connectOf(events.map((e) => JSON.stringify(e)));
    const seen: string[] = [];
    const a = await askGenie("how many wells?", { connect, onStatus: (s) => seen.push(s) });
    expect(calls).toHaveLength(1);
    expect(calls[0]).toMatchObject({ url: "/api/genie/default/messages", payload: { content: "how many wells?" }, maxRetries: 0 });
    expect(a.sql).toBe("SELECT 1");
    expect(a.rows).toEqual([["w1", "12.0"]]);
    expect(seen).toEqual(["EXECUTING_QUERY"]);
  });

  test("a malformed message and an empty one are skipped", async () => {
    const { connect } = connectOf(["", "{oops", JSON.stringify(events[2]), JSON.stringify(events[3])]);
    expect((await askGenie("q", { connect })).sql).toBe("SELECT 1");
  });

  test("a space that is not connected, another HTTP error and a dropped connection each say what happened", async () => {
    await expect(askGenie("q", { connect: connectOf([], new Error("HTTP 404")).connect })).rejects.toThrow(/not connected/);
    // recorded mode refuses a question the recording lacks: said plainly, not as a failure of Genie
    await expect(askGenie("q", { connect: connectOf([], new Error("HTTP 409")).connect })).rejects.toThrow("Recorded mode: this question was not sent. Press R to go live.");
    await expect(askGenie("q", { connect: connectOf([], new Error("HTTP 502")).connect })).rejects.toThrow("Genie answered 502");
    await expect(askGenie("q", { connect: connectOf([], new TypeError("network error")).connect })).rejects.toThrow("network error");
  });

  test("a stream with nothing in it is an error, and a connection lost after the answer is still the answer", async () => {
    await expect(askGenie("q", { connect: connectOf([]).connect })).rejects.toThrow(/no answer/);
    const late = await askGenie("q", { connect: connectOf(events.map((e) => JSON.stringify(e)), new Error("socket closed")).connect });
    expect(late.sql).toBe("SELECT 1");
  });
});
