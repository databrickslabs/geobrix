// Times one of the app's live queries (config/queries, the keys of server/routes/live.ts) on each engine that runs it, through the DEPLOYED app's own route.
//
//   pnpm exec tsx scripts/probe_live_queries.ts <app-url> <profile> [query_key=payload_sample] [runs=30] [--write]
//
// The request names the engine (`{"engine":"dbsql"|"rt"}`: it runs there alone, with no fallback), and the time is the server's own `X-Strata-Ms` header: the statement's time
// measured in the app, in the workspace's region, with no laptop round trip in it. After 3 warm-up calls it times `runs` calls on the SQL warehouse and on Lakehouse//RT and
// prints the p50 and p95 of each. It signs in as the CLI profile (the token goes in an Authorization header and is never printed). The app must be a deploy that
// takes the `engine` field: an older one ignores it and the two engines would read the same. The script checks `X-Strata-Engine` on every answer and stops if it differs.
// `--write` saves the result in fixtures/queries/live_query_timings.json, which the facts of the telemetry card are tied to (factsTied.test.ts): the card fails until it says what was measured.
import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";

const ENGINES = ["dbsql", "rt"] as const;
type Engine = (typeof ENGINES)[number];

export const percentile = (a: number[], p: number): number => [...a].sort((x, y) => x - y)[Math.min(a.length - 1, Math.floor((p / 100) * a.length))];

/** One call of the route with the engine named; returns the server's own time and the engine that answered. */
export async function callRoute(base: string, token: string, key: string, engine: Engine): Promise<{ ms: number; engine: string; rows: number }> {
  const res = await fetch(`${base}/api/live/query/${key}`, {
    method: "POST",
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify({ parameters: {}, engine }),
    redirect: "manual",
  });
  if (res.status !== 200) throw new Error(`${engine}: HTTP ${res.status} ${(await res.text()).slice(0, 200)}`);
  const ms = Number(res.headers.get("x-strata-ms"));
  if (!Number.isFinite(ms)) throw new Error(`${engine}: no X-Strata-Ms in the answer`);
  const { tableFromIPC } = await import("apache-arrow");
  const rows = tableFromIPC(new Uint8Array(await res.arrayBuffer())).numRows;
  return { ms, engine: res.headers.get("x-strata-engine") ?? "", rows };
}

async function main() {
  const args = process.argv.slice(2).filter((a) => !a.startsWith("--"));
  const write = process.argv.includes("--write");
  const [url, profile, key = "payload_sample", runsArg = "30"] = args;
  if (!url || !profile) throw new Error("usage: tsx scripts/probe_live_queries.ts <app-url> <profile> [query_key] [runs] [--write]");
  const base = new URL(url);
  if (write && /^(localhost|127\.|\[::1\])/.test(base.hostname)) throw new Error("--write needs the deployed app: a local server's time is not the in-region time");
  const root = base.origin;
  const runs = Number(runsArg);
  const token = JSON.parse(execFileSync("databricks", ["auth", "token", "--profile", profile, "-o", "json"], { encoding: "utf8" })).access_token as string;

  const result: { query: string; engine: string; runs: number; rows: number; p50_ms: number; p95_ms: number; min_ms: number }[] = [];
  for (const engine of ENGINES) {
    const ms: number[] = [];
    let rows = 0;
    for (let i = 0; i < 3 + runs; i++) {
      const r = await callRoute(root, token, key, engine);
      if (r.engine !== engine) throw new Error(`asked for ${engine}, ${r.engine || "no engine"} answered: the deploy does not take the engine field`);
      if (i >= 3) ms.push(r.ms);
      rows = r.rows;
    }
    result.push({ query: key, engine, runs, rows, p50_ms: percentile(ms, 50), p95_ms: percentile(ms, 95), min_ms: Math.min(...ms) });
    console.log(JSON.stringify(result[result.length - 1]));
  }
  if (write) {
    const out = { measured_at: new Date().toISOString(), where: "the deployed app, in the workspace's region: the statement's own time, read from the app's X-Strata-Ms", timings: result };
    writeFileSync(new URL("../fixtures/queries/live_query_timings.json", import.meta.url), `${JSON.stringify(out, null, 2)}\n`);
    console.log("wrote fixtures/queries/live_query_timings.json");
  }
}

if (import.meta.url === `file://${process.argv[1]}`) await main();
