// Times one of the app's live queries (config/queries, the keys of server/routes/live.ts) on each engine that runs it, read-only, with the app's own runner and SQL.
//
//   pnpm exec tsx scripts/probe_live_queries.ts <profile> [query_key=payload_sample] [runs=30] [--write]
//
// It reads `databricks.env` (names and ids of the dev workspace, as local live does) and signs in as the CLI profile. After 3 warm-up calls it times `runs` calls on the SQL
// warehouse and on Lakehouse//RT and prints the p50 and p95 of each. The time is the statement's, from this machine: the round trip to the workspace is in it, so
// a laptop reads higher than the app does in the workspace's region. `--write` saves the result in fixtures/queries/live_query_timings.json, which the facts
// of the telemetry card are tied to (factsTied.test.ts): run it again where the number should come from, and the card fails until it says what was measured.
import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { ENGINE_MODES, normalizeHost, readConfig } from "../server/config";
import { makeLive } from "../server/routes/live";
import { StatementRunner } from "../server/sql/runner";

const args = process.argv.slice(2).filter((a) => !a.startsWith("--"));
const write = process.argv.includes("--write");
const [profile, key = "payload_sample", runsArg = "30"] = args;
if (!profile) throw new Error("usage: tsx scripts/probe_live_queries.ts <profile> [query_key] [runs] [--write]");
const runs = Number(runsArg);

const env: Record<string, string> = {};
for (const line of readFileSync(new URL("../databricks.env", import.meta.url), "utf8").split("\n")) {
  const m = /^([A-Z_]+)=(.*)$/.exec(line.trim());
  if (m) env[m[1]] = m[2];
}
const cfg = readConfig(env);
const cli = (...a: string[]) => JSON.parse(execFileSync("databricks", [...a, "--profile", profile, "-o", "json"], { encoding: "utf8" }));
const host = normalizeHost(cli("auth", "env").env.DATABRICKS_HOST);
if (!host) throw new Error("the profile names no workspace host");
const token = cli("auth", "token").access_token as string;
const authHeaders = async () => new Headers({ Authorization: `Bearer ${token}` });

const percentile = (a: number[], p: number): number => [...a].sort((x, y) => x - y)[Math.min(a.length - 1, Math.floor((p / 100) * a.length))];
const result: { query: string; engine: string; runs: number; rows: number; p50_ms: number; p95_ms: number; min_ms: number }[] = [];
for (const [engine, warehouse] of [["dbsql", cfg.warehouseId], ["rt", cfg.rtWarehouseId]] as const) {
  const live = makeLive({ dir: cfg.queriesDir, schema: cfg.schemaFqn, [engine]: new StatementRunner({ host, warehouseId: warehouse as string, mode: ENGINE_MODES[engine], authHeaders }) });
  const ms: number[] = [];
  let rows = 0;
  for (let i = 0; i < 3; i++) await live.query(key, {});
  for (let i = 0; i < runs; i++) {
    const r = await live.query(key, {});
    ms.push(r.ms);
    rows = r.rows.length;
  }
  result.push({ query: key, engine, runs, rows, p50_ms: percentile(ms, 50), p95_ms: percentile(ms, 95), min_ms: Math.min(...ms) });
  console.log(JSON.stringify(result[result.length - 1]));
}
if (write) {
  const out = { measured_at: new Date().toISOString(), where: "a laptop, over the internet to the dev workspace: the round trip is in each time", timings: result };
  writeFileSync(new URL("../fixtures/queries/live_query_timings.json", import.meta.url), `${JSON.stringify(out, null, 2)}\n`);
  console.log("wrote fixtures/queries/live_query_timings.json");
}
