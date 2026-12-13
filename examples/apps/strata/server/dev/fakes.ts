// Stand-ins for the live services, so Acts 3 to 5 can be built and shown without a workspace: a Zerobus whose records
// land in memory (and show up in the live queries), engines that answer after a set delay, a Lakebase in memory
// and a Genie that streams a canned answer. Nothing here is imported by the app server.
import { readFileSync } from "node:fs";
import path from "node:path";
import type express from "express";
import { containsPoint } from "../aoi.js";
import type { CellReader } from "../routes/screening.js";
import type { PgLike } from "../routes/lakebase.js";
import type { RtLookup, ScreenEngine } from "../routes/engines.js";
import type { ZerobusLike, ZerobusRecord } from "../replay/zerobus.js";
import type { Row, SqlRunner } from "../sql/runner.js";

const wait = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const readJson = <T>(file: string): T => JSON.parse(readFileSync(file, "utf8")) as T;

/** The delays of the fake engines, in ms; changed live by GET /dev/engine?rt=300. */
export interface FakeDelays {
  screen: number;
  rt: number;
  live: number;
  postgis: number;
}

export function defaultDelays(env: Record<string, string | undefined> = process.env): FakeDelays {
  const n = (v: string | undefined, d: number) => (Number.isFinite(Number(v)) && v !== undefined && v !== "" ? Number(v) : d);
  return { screen: n(env.STRATA_FAKE_SCREEN_MS, 900), rt: n(env.STRATA_FAKE_RT_LOOKUP_MS, 35), live: n(env.STRATA_FAKE_LIVE_MS, 60), postgis: n(env.STRATA_FAKE_POSTGIS_MS, 9) };
}

/** What the fake telemetry_raw holds: the records of the replay, as they arrived (`ingested_at` is the producer's, as in the table). */
export interface Landed {
  rec: ZerobusRecord;
}

export function fakeTelemetry(delays: FakeDelays, fixtures: string) {
  const landed: Landed[] = [];
  const zerobus: ZerobusLike & { opened: number } = {
    opened: 0,
    async open() {
      zerobus.opened++;
      return {
        async send(rec) {
          landed.push({ rec });
        },
        async close() {},
      };
    },
  };
  // The serving table the basin and agent dots read: the history, with its trend.
  const base = readJson<Row[]>(path.join(fixtures, "queries/gauges_latest_dots.json"));

  /** A SQL runner that answers the live queries from the serving table and from what has landed. */
  const runner: SqlRunner = {
    async run(sql) {
      await wait(delays.live);
      // The telemetry act: the newest record of each gauge that has landed (nothing before the replay starts).
      if (/max_by\(/.test(sql)) {
        const newest = new Map<string, Row>();
        for (const { rec } of landed) {
          const p = JSON.parse(rec.payload) as { value: number; lon: number; lat: number; site_name: string };
          newest.set(rec.gauge_id, { gauge_id: rec.gauge_id, ts: new Date(rec.ts / 1000).toISOString(), value: p.value, lon: p.lon, lat: p.lat, site_name: p.site_name });
        }
        const rows = [...newest.values()];
        return { rows, columns: ["gauge_id", "ts", "value", "lon", "lat", "site_name"] };
      }
      if (/gauges_latest/.test(sql)) {
        const rows = base.map((r) => ({ ...r }));
        return { rows, columns: Object.keys(rows[0] ?? {}) };
      }
      if (/telemetry_raw/.test(sql)) {
        const rows: Row[] = landed
          .slice(-5)
          .reverse()
          .map(({ rec }) => {
            const p = JSON.parse(rec.payload) as { value: number; site_name: string };
            return { gauge_id: rec.gauge_id, ingested_at: rec.ingested_at ?? null, payload: rec.payload, value: p.value, site: p.site_name };
          });
        return { rows, columns: ["gauge_id", "ingested_at", "payload", "value", "site"] };
      }
      throw new Error("the fake runner does not know this statement");
    },
  };
  return { zerobus, runner, landed };
}

export function fakeEngines(delays: FakeDelays, fixtures: string): { screen: ScreenEngine; rt: RtLookup } {
  const hero = readJson<Row[]>(path.join(fixtures, "engines/screen_aoi.json"));
  const escarpment = readJson<Row[]>(path.join(fixtures, "engines/screen_aoi_escarpment.json"));
  return {
    screen: {
      // The report of a preset AOI is the one recorded for it; a drawn AOI (no name) gets the hero's rows.
      async screen(_aoiWkt, _signal, aoiName) {
        await wait(delays.screen);
        return aoiName === "escarpment" ? escarpment : hero;
      },
    },
    rt: {
      async lookup() {
        // A little spread, so the percentiles are not a single number.
        const ms = delays.rt * (0.7 + Math.random() * 0.8);
        await wait(ms);
        return { ms: Math.round(ms * 10) / 10 };
      },
    },
  };
}

/** The three ways of reading one screened cell, from the recorded cells: a warehouse (slowest), Lakehouse//RT and Lakebase (fastest), after a delay of their own. */
export function fakeCellReaders(delays: FakeDelays, fixtures: string): Record<"dbsql" | "rt" | "lakebase", CellReader> {
  const cells = readJson<{ i: number; j: number; [k: string]: unknown }[]>(path.join(fixtures, "queries/scale_screening_cells.json"));
  const byId = new Map(cells.map((c) => [`c${c.i}_${c.j}`, { cell_id: `c${c.i}_${c.j}`, ...c }]));
  const reader = (ms: () => number): CellReader => async (cellId) => {
    await wait(ms());
    const c = byId.get(cellId);
    if (!c) return null;
    const { i: _i, j: _j, ...row } = c;
    return row;
  };
  const spread = (ms: number) => () => ms * (0.85 + Math.random() * 0.3);
  return { dbsql: reader(spread(delays.screen * 2)), rt: reader(spread(300)), lakebase: reader(spread(delays.postgis + 3)) };
}

/** A Postgres in memory that understands the three statements of the Lakebase routes. */
export function fakePg(delays: FakeDelays, fixtures: string): PgLike {
  // The wells of both leases: aoi_wells.json holds the pad's and the escarpment lease's.
  const wells = readJson<{ lon: number; lat: number }[]>(path.join(fixtures, "queries/aoi_wells.json"));
  const saved: { id: number; name: string; note: string; wkt: string; created_at: string }[] = [];
  let next = 1;
  return {
    async query(text, values = []) {
      if (/^INSERT INTO saved_aoi/.test(text)) {
        const [name, note, wkt] = values as string[];
        const id = next++;
        saved.push({ id, name, note, wkt, created_at: new Date().toISOString() });
        await wait(20);
        return { rows: [{ id }] };
      }
      if (/^SELECT id, name, note, created_at FROM saved_aoi/.test(text)) {
        return { rows: [...saved].reverse().map(({ id, name, note, created_at }) => ({ id, name, note, created_at })) };
      }
      if (/^SELECT 1 FROM saved_aoi/.test(text)) return { rows: saved.some((s) => s.id === values[0]) ? [{ one: 1 }] : [] };
      if (/ST_Intersects/.test(text)) {
        await wait(delays.postgis);
        const a = saved.find((s) => s.id === values[0]);
        return { rows: [{ count: a ? wells.filter((w) => containsPoint(a.wkt, w.lon, w.lat)).length : 0 }] };
      }
      throw new Error(`the fake Postgres does not know: ${text}`);
    },
  };
}

/** What the fake Genie answers to the two questions of the talk. The numbers are the ones the serving layer returned on the dev workspace. */
export interface FakeGenieAnswer {
  title: string;
  description: string;
  sql: string;
  text: string;
  columns: string[];
  rows: string[][];
}

/**
 * The follow-up question (a lease by name, or `this AOI`): no falling gauge is near either lease, so there are no rows.
 * The SQL is the call the space wrote for "Wells in Lease A: basin floor ...", with the lease polygon left out.
 */
const AOI_ANSWER: FakeGenieAnswer = {
  title: "Wells on slopes over 10% in watersheds with falling gauges",
  description: "Wells in the lease on slopes steeper than 10%, in watersheds where stream gauges show a falling trend, steepest first.",
  sql: [
    "SELECT `well_id`, `state`, `operator`, `status`, ROUND(`slope_pct`, 1) AS `slope_pct`, `huc12`, `watershed`, `gauges_falling`",
    "FROM strata.wells_on_slope('<the lease polygon>', 10)",
    "WHERE `gauges_falling` > 0",
    "ORDER BY `slope_pct` DESC",
  ].join("\n"),
  text: "There were no wells returned for this lease that are on slopes over 10% and located in watersheds with falling gauges. Nothing matched those conditions.",
  columns: ["well_id", "state", "operator", "status", "slope_pct", "huc12", "watershed", "gauges_falling"],
  rows: [],
};

/**
 * The basin-wide question: the watersheds that have a falling gauge, with their wells on slopes over 10%. The SQL is the
 * one the space wrote, and the rows are its answer after a replay of the recorded readings (which gauges fall follows the
 * replay). The space gave the table with no text, so the text here says what the table says.
 */
const BASIN_ANSWER: FakeGenieAnswer = {
  title: "Watersheds with steep wells and falling gauges",
  description: "Watersheds that have a gauge whose trend is falling, with their wells and the wells on slopes over 10%.",
  sql: "SELECT * FROM strata.steep_wells_by_watershed(min_slope_pct => 10)",
  text: "Five watersheds have a falling gauge. Four of them have wells on slopes over 10%: San Solomon Creek-Toyah Creek has 2, and Logan Draw, Outlet Black River and Pierce Canyon on the Pecos have 1 each.",
  columns: ["huc12", "watershed", "gauges_falling", "wells_total", "wells_steep", "max_slope_pct"],
  rows: [
    ["130700030201", "San Solomon Creek-Toyah Creek", "1", "44", "2", "87.05"],
    ["130600071403", "Logan Draw-Pecos River", "1", "659", "1", "11.59"],
    ["130600111109", "Outlet Black River", "1", "490", "1", "10.87"],
    ["130600111403", "Pierce Canyon-Pecos River", "1", "1019", "1", "10.69"],
    ["130600111407", "Coad Tank-Pecos River", "1", "339", "0", ""],
  ],
};

/** The question of the story is basin-wide; the one that names a lease ("Lease A: basin floor", "Lease B: escarpment") is the follow-up. */
export function fakeGenieAnswer(question: string): FakeGenieAnswer {
  return /\b(this (AOI|lease)|Lease [AB])\b/i.test(question) ? AOI_ANSWER : BASIN_ANSWER;
}

/** The Genie plugin's route, with a canned answer to each of the two questions, streamed as server-sent events. */
export function registerFakeGenie(app: express.Application, delayMs = 700): void {
  app.post("/api/genie/default/messages", async (req, res) => {
    const question = String((req.body as { content?: string } | undefined)?.content ?? "");
    const a = fakeGenieAnswer(question);
    res.setHeader("Content-Type", "text/event-stream");
    res.setHeader("Cache-Control", "no-cache");
    const send = (e: object) => res.write(`data: ${JSON.stringify(e)}\n\n`);
    send({ type: "message_start", conversationId: "c1", messageId: "m1", spaceId: "s1" });
    await wait(delayMs);
    send({ type: "status", status: "FILTERING_CONTEXT" });
    await wait(delayMs);
    send({ type: "status", status: "EXECUTING_QUERY" });
    await wait(delayMs);
    send({
      type: "message_result",
      message: {
        messageId: "m1",
        conversationId: "c1",
        spaceId: "s1",
        status: "COMPLETED",
        content: "",
        attachments: [{ attachmentId: "a1", query: { title: a.title, description: a.description, query: a.sql, statementId: "st1" } }, { text: { content: a.text } }],
      },
    });
    send({
      type: "query_result",
      attachmentId: "a1",
      statementId: "st1",
      data: {
        manifest: { schema: { columns: a.columns.map((name) => ({ name, type_name: "STRING" })) } },
        result: { data_array: a.rows },
      },
    });
    res.end();
  });
}
