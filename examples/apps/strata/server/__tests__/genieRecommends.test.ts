import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { appCaches } from "../cache/registry";
import { filesApiRoot, localRoot } from "../recordingFs";
import { makeRecommends, MAX_VETTED, parseRecommends, RECOMMENDS_PATH, readRecommends, registerRecommendsRoute } from "../routes/genieRecommends";

const FILE = {
  version: 1,
  generated_at: "2026-12-16T10:00:00Z",
  space_id: "s",
  steps: {
    "reg-zoom": {
      prompt: "This map shows A over B. Suggest three specific questions, naming places or numbers, each answerable with one query.",
      titles: ["Public and trust land", "Wells"],
      area: "a well pad",
      vetted: [
        { question: "Which owners hold the most wells?", seconds: 22.4, rows: 21, draws: false, role: null },
        { question: "Which watersheds have a falling gauge?", seconds: 18.5, rows: 4, draws: true, role: "huc12" },
        { question: "q3", seconds: 1, rows: 1, draws: false, role: null },
        { question: "q4 over the cap", seconds: 1, rows: 1, draws: false, role: null },
      ],
      dropped: [{ question: "x", reason: "clarification" }],
    },
    "ras-change": { prompt: "p", vetted: [] },
  },
};

let server: Server | undefined;
afterEach(async () => {
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
  server = undefined;
});
beforeEach(() => appCaches.reset());

describe("the vetted set of a step", () => {
  test("is read from the file the pre-show writes: up to three, the draws first, with the prompt and the words of the map", () => {
    const got = parseRecommends(JSON.stringify(FILE), "reg-zoom");
    expect(got.step).toBe("reg-zoom");
    expect(got.generatedAt).toBe("2026-12-16T10:00:00Z");
    expect(got.vetted).toHaveLength(MAX_VETTED);
    expect(got.vetted[0]).toEqual({ question: "Which watersheds have a falling gauge?", seconds: 18.5, rows: 4, draws: true, role: "huc12" });
    expect(got.vetted.map((v) => v.question)).toEqual(["Which watersheds have a falling gauge?", "Which owners hold the most wells?", "q3"]);
    expect(got.prompt).toMatch(/^This map shows/);
    expect(got.titles).toEqual(["Public and trust land", "Wells"]);
    expect(got.area).toBe("a well pad");
  });

  test("is empty for a step the file lacks, a file that is not there, and a file that is not the shape", () => {
    expect(parseRecommends(JSON.stringify(FILE), "tel-replay").vetted).toEqual([]);
    expect(parseRecommends(JSON.stringify(FILE), "ras-change").vetted).toEqual([]);
    expect(parseRecommends(null, "reg-zoom")).toMatchObject({ vetted: [], generatedAt: null });
    expect(parseRecommends("not json", "reg-zoom").vetted).toEqual([]);
    expect(parseRecommends('{"steps":{"reg-zoom":{"vetted":"no"}}}', "reg-zoom").vetted).toEqual([]);
  });

  test("keeps only the entries that are whole: a question with words, finite numbers, and a yes or no for the map", () => {
    const bad = { steps: { s: { vetted: [{ question: "", seconds: 1, rows: 1, draws: true }, { question: "ok", seconds: "x", rows: 1, draws: true }, { question: "fine", seconds: 3.2, rows: 2, draws: false }, 7, null] } } };
    expect(parseRecommends(JSON.stringify(bad), "s").vetted).toEqual([{ question: "fine", seconds: 3.2, rows: 2, draws: false, role: null }]);
  });
});

describe("the cache", () => {
  test("a file read is kept for a day, so the volume is read once", async () => {
    let reads = 0;
    let t = 1_000;
    const r = makeRecommends({ read: async () => (reads++, JSON.stringify(FILE)), now: () => t });
    await r.get("reg-zoom");
    await r.get("ras-change");
    t += 23 * 3600_000;
    await r.get("reg-zoom");
    expect(reads).toBe(1);
    t += 2 * 3600_000;
    await r.get("reg-zoom");
    expect(reads).toBe(2);
  });

  test("a file that is not there is asked for again after a few seconds, so a first run shows soon", async () => {
    let body: string | null = null;
    let reads = 0;
    let t = 0;
    const r = makeRecommends({ read: async () => (reads++, body), now: () => t });
    expect((await r.get("reg-zoom")).vetted).toEqual([]);
    body = JSON.stringify(FILE);
    expect((await r.get("reg-zoom")).vetted).toEqual([]);
    expect(reads).toBe(1);
    t += 16_000;
    expect((await r.get("reg-zoom")).vetted.length).toBeGreaterThan(0);
    expect(reads).toBe(2);
  });

  test("a read that fails is an empty set, not an error, and is asked for again soon", async () => {
    let fail = true;
    let t = 0;
    const r = makeRecommends({ read: async () => (fail ? Promise.reject(new Error("403")) : JSON.stringify(FILE)), now: () => t, log: () => undefined });
    expect((await r.get("reg-zoom")).vetted).toEqual([]);
    fail = false;
    t += 16_000;
    expect((await r.get("reg-zoom")).vetted.length).toBeGreaterThan(0);
  });

  test("is one of the server's caches: the cache clear empties it", async () => {
    let reads = 0;
    const r = makeRecommends({ read: async () => (reads++, JSON.stringify(FILE)) });
    await r.get("reg-zoom");
    expect(appCaches.names()).toContain("genie.recommends");
    const report = await appCaches.clearAll();
    expect(report.caches.find((c) => c.name === "genie.recommends")?.cleared).toBe(1);
    await r.get("reg-zoom");
    expect(reads).toBe(2);
  });
});

describe("GET /api/genie/recommends", () => {
  async function app(read: () => Promise<string | null>) {
    const a = express();
    registerRecommendsRoute(a, makeRecommends({ read }));
    server = await new Promise<Server>((r) => {
      const s = a.listen(0, () => r(s));
    });
    return `http://localhost:${(server.address() as AddressInfo).port}${RECOMMENDS_PATH}`;
  }

  test("answers the vetted set of the step, and not a stored copy for the browser", async () => {
    const url = await app(async () => JSON.stringify(FILE));
    const res = await fetch(`${url}?step=reg-zoom`);
    expect(res.status).toBe(200);
    expect(res.headers.get("cache-control")).toBe("no-store");
    const body = (await res.json()) as { step: string; vetted: { question: string }[] };
    expect(body.step).toBe("reg-zoom");
    expect(body.vetted.map((v) => v.question)[0]).toBe("Which watersheds have a falling gauge?");
  });

  // The vetting keeps a history of the questions that passed, and marks the ones carried from the run before: extra fields the route does not send.
  test("answers the same shape from a file with the vetting's history and its carried marks as from one without", async () => {
    const withHistory = JSON.parse(JSON.stringify(FILE)) as { steps: Record<string, Record<string, unknown>> };
    const step = withHistory.steps["reg-zoom"];
    step.carried = 1;
    step.carry_asked = 2;
    step.history = [{ question: "Which owners hold the most wells?", last_passed: "2026-12-16T10:00:00Z", pass_count: 3, fails: 0, seconds: 22.4, rows: 21, draws: false, role: null }];
    for (const v of step.vetted as Record<string, unknown>[]) Object.assign(v, { carried: true, demoted: false });
    const plain = await app(async () => JSON.stringify(FILE));
    const before = await (await fetch(`${plain}?step=reg-zoom`)).json();
    await new Promise<void>((r) => (server ? server.close(() => r()) : r()));
    const url = await app(async () => JSON.stringify(withHistory));
    const after = (await (await fetch(`${url}?step=reg-zoom`)).json()) as { vetted: Record<string, unknown>[] };
    expect(after).toEqual(before);
    expect(Object.keys(after).sort()).toEqual(["area", "generatedAt", "prompt", "step", "titles", "vetted"]);
    for (const v of after.vetted) expect(Object.keys(v).sort()).toEqual(["draws", "question", "role", "rows", "seconds"]);
  });

  test("answers an empty set, with 200, for a step nobody vetted", async () => {
    const url = await app(async () => JSON.stringify(FILE));
    const res = await fetch(`${url}?step=tel-replay`);
    expect(res.status).toBe(200);
    expect(await res.json()).toMatchObject({ step: "tel-replay", vetted: [] });
  });

  test("refuses a step that is not a step id", async () => {
    const url = await app(async () => null);
    expect((await fetch(url)).status).toBe(400);
    expect((await fetch(`${url}?step=${encodeURIComponent("../x")}`)).status).toBe(400);
    expect((await fetch(`${url}?step=a&step=b`)).status).toBe(400);
  });
});

describe("reading the file", () => {
  test("from a Volume folder through the Files API: genie/recommends.json, null when it is not there", async () => {
    const seen: string[] = [];
    const doFetch = (async (u: string) => {
      seen.push(String(u));
      return String(u).includes("missing") ? new Response("", { status: 404 }) : new Response(JSON.stringify(FILE));
    }) as unknown as typeof fetch;
    const api = { host: "https://h", authHeaders: async () => new Headers(), fetch: doFetch };
    expect(JSON.parse((await readRecommends(filesApiRoot(api, "/Volumes/c/s/data")))!).version).toBe(1);
    expect(seen).toEqual(["https://h/api/2.0/fs/files/Volumes/c/s/data/genie/recommends.json"]);
    expect(await readRecommends(filesApiRoot(api, "/Volumes/c/s/missing"))).toBeNull();
  });

  test("from a local folder, for the fixtures", async () => {
    const dir = await import("node:fs/promises").then(async (fs) => {
      const d = await fs.mkdtemp(`${(await import("node:os")).tmpdir()}/rec-`);
      await fs.mkdir(`${d}/genie`);
      await fs.writeFile(`${d}/genie/recommends.json`, JSON.stringify(FILE));
      return d;
    });
    expect(JSON.parse((await readRecommends(localRoot(dir)))!).space_id).toBe("s");
    expect(await readRecommends(localRoot(`${dir}/nowhere`))).toBeNull();
  });
});
