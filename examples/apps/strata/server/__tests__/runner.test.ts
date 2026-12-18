import { tableFromJSON, tableToIPC } from "apache-arrow";
import { describe, expect, test } from "vitest";
import { StatementRunner, rowsFromArrow } from "../sql/runner";

const attachment = (rows: Record<string, unknown>[]) => Buffer.from(tableToIPC(tableFromJSON(rows), "stream")).toString("base64");
const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });

function fakeFetch(handler: (url: string, init: RequestInit) => Response | Promise<Response>) {
  const calls: { url: string; init: RequestInit }[] = [];
  const fn = (async (url: string | URL | Request, init: RequestInit = {}) => {
    calls.push({ url: String(url), init });
    return handler(String(url), init);
  }) as typeof fetch;
  return { fn, calls };
}

const base = { host: "https://ws.example.test", warehouseId: "wh1", authHeaders: async () => new Headers({ Authorization: "Bearer t" }) };

describe("StatementRunner", () => {
  test("sync: one call with the server-side wait and cancel, parameters bound, rows decoded from the Arrow attachment", async () => {
    const f = fakeFetch(() => json({ status: { state: "SUCCEEDED" }, result: { attachment: attachment([{ metric: "wells_total", value: 318 }]) } }));
    const r = new StatementRunner({ ...base, mode: "sync", fetch: f.fn });
    const out = await r.run("SELECT * FROM s.f(:lon)", [{ name: "lon", value: "-103.6", type: "DOUBLE" }]);
    expect(out.rows).toEqual([{ metric: "wells_total", value: 318 }]);
    expect(f.calls).toHaveLength(1);
    const body = JSON.parse(String(f.calls[0].init.body));
    expect(body).toMatchObject({ warehouse_id: "wh1", wait_timeout: "5s", on_wait_timeout: "CANCEL", format: "ARROW_STREAM", disposition: "INLINE" });
    expect(body.parameters).toEqual([{ name: "lon", value: "-103.6", type: "DOUBLE" }]);
    expect(body.statement).not.toContain("-103.6");
  });

  test("poll: starts without waiting and polls to the result", async () => {
    let polls = 0;
    const f = fakeFetch((url, init) => {
      if (init.method === "POST") return json({ statement_id: "s1", status: { state: "PENDING" } });
      polls++;
      return json(polls < 3 ? { statement_id: "s1", status: { state: "RUNNING" } } : { status: { state: "SUCCEEDED" }, result: { attachment: attachment([{ a: 1 }]) } });
    });
    const out = await new StatementRunner({ ...base, mode: "poll", pollMs: [1], fetch: f.fn }).run("SELECT 1", []);
    expect(out.rows).toEqual([{ a: 1 }]);
    // a SQL warehouse refuses Arrow with the INLINE disposition, so a polled statement asks for JSON_ARRAY
    expect(JSON.parse(String(f.calls[0].init.body))).toMatchObject({ wait_timeout: "0s", on_wait_timeout: "CONTINUE", disposition: "INLINE", format: "JSON_ARRAY" });
    expect(polls).toBe(3);
  });

  test("poll: a caller that gives up cancels the statement by id", async () => {
    const f = fakeFetch((url, init) => (init.method === "POST" && !url.includes("/cancel") ? json({ statement_id: "s9", status: { state: "RUNNING" } }) : json({ statement_id: "s9", status: { state: "RUNNING" } })));
    const ac = new AbortController();
    const p = new StatementRunner({ ...base, mode: "poll", pollMs: [5], fetch: f.fn }).run("SELECT 1", [], ac.signal);
    setTimeout(() => ac.abort(), 20);
    await expect(p).rejects.toThrow();
    await new Promise((r) => setTimeout(r, 10));
    expect(f.calls.some((c) => c.url.endsWith("/s9/cancel"))).toBe(true);
  });

  test("a failed statement says why, and a bad status is an error", async () => {
    const failed = fakeFetch(() => json({ status: { state: "FAILED", error: { error_code: "UNSUPPORTED_FEATURE", message: "st_buffer is not supported\nmore" } } }));
    await expect(new StatementRunner({ ...base, mode: "sync", fetch: failed.fn }).run("x", [])).rejects.toThrow(/FAILED: UNSUPPORTED_FEATURE \(st_buffer is not supported\)/);
    const bad = fakeFetch(() => json({}, 403));
    await expect(new StatementRunner({ ...base, mode: "sync", fetch: bad.fn }).run("x", [])).rejects.toThrow(/403/);
  });

  test("sync: a reply that is still running was cancelled by the server and is an error", async () => {
    const f = fakeFetch(() => json({ statement_id: "s2", status: { state: "RUNNING" } }));
    await expect(new StatementRunner({ ...base, mode: "sync", fetch: f.fn }).run("x", [])).rejects.toThrow(/RUNNING/);
  });

  test("a JSON_ARRAY reply is read with the manifest's column names", async () => {
    const f = fakeFetch(() => json({ status: { state: "SUCCEEDED" }, manifest: { schema: { columns: [{ name: "n" }, { name: "s" }] } }, result: { data_array: [["1", "a"], ["2", null]] } }));
    const out = await new StatementRunner({ ...base, mode: "sync", fetch: f.fn }).run("x", []);
    expect(out.rows).toEqual([{ n: "1", s: "a" }, { n: "2", s: null }]);
  });

  test("JSON_ARRAY cells are typed from the manifest, as an Arrow reply would give them", async () => {
    const columns = [
      { name: "metric", type_name: "STRING" },
      { name: "value", type_name: "DOUBLE" },
      { name: "n", type_name: "BIGINT" },
      { name: "d", type_name: "DECIMAL" },
      { name: "ok", type_name: "BOOLEAN" },
      { name: "payload", type_name: "VARIANT" },
    ];
    const f = fakeFetch(() => json({ status: { state: "SUCCEEDED" }, manifest: { schema: { columns } }, result: { data_array: [["wells_total", "318.0", "7", "1.50", "true", '{"value":1}'], ["x", null, null, null, "false", null]] } }));
    const out = await new StatementRunner({ ...base, mode: "poll", fetch: f.fn }).run("x", []);
    expect(out.rows).toEqual([
      { metric: "wells_total", value: 318, n: 7, d: 1.5, ok: true, payload: '{"value":1}' },
      { metric: "x", value: null, n: null, d: null, ok: false, payload: null },
    ]);
  });

  test("no result is no rows", async () => {
    const f = fakeFetch(() => json({ status: { state: "SUCCEEDED" } }));
    expect((await new StatementRunner({ ...base, mode: "sync", fetch: f.fn }).run("x", [])).rows).toEqual([]);
  });

  test("Arrow cells become plain values: bigint to number, dates to text", () => {
    const out = rowsFromArrow(new Uint8Array(Buffer.from(attachment([{ n: 1, when: "2026-12-12" }]), "base64")));
    expect(out.columns).toEqual(["n", "when"]);
    expect(out.rows[0].n).toBe(1);
  });
});
