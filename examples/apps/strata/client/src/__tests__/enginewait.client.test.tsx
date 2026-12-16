// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, describe, expect, test, vi } from "vitest";
import type { EngineState, EngineStateName } from "../../../server/routes/engineConnect";
import { EngineBadge } from "../map/EngineBadge";
import { FALLBACK_DEFAULT_ON, fallbackSetting, fetchEngineState } from "../map/engineState";
import { TileTelemetry, telemetry } from "../map/telemetry";
import type { TileSource } from "../shell/Footer";
import { recording } from "../recording";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

afterEach(() => {
  telemetry.reset();
  fallbackSetting.set(FALLBACK_DEFAULT_ON);
  recording.setLive();
  document.body.innerHTML = "";
  vi.useRealTimers();
});

const sample = (o: Partial<Parameters<TileTelemetry["record"]>[0]> = {}) => ({ requested: "dbsql" as const, servedBy: "dbsql", fallback: null, ms: 40, tileset: "naip", ...o });
const slow = (n: number, requested: "dbsql" | "lakebase" = "dbsql") => {
  for (let i = 0; i < n; i++) telemetry.record(sample({ requested, servedBy: requested, failed: "timeout", key: `12/${i}/1` }));
};
const chip = (el: Element) => el.querySelector("[data-fallback-chip]")?.textContent ?? null;

/** What the state route says now; calls are listed. */
function route(state: EngineStateName) {
  const world = { state, calls: [] as TileSource[] };
  const get = async (source: TileSource): Promise<EngineStateName | null> => {
    world.calls.push(source);
    return world.state;
  };
  return { world, get };
}

function mount(node: React.ReactElement) {
  const el = document.createElement("div");
  document.body.appendChild(el);
  act(() => createRoot(el).render(node));
  return el;
}
const settle = () => act(async () => undefined);
const advance = (ms: number) => act(async () => void (await vi.advanceTimersByTimeAsync(ms)));

describe("the badge, while an engine is waited on", () => {
  test("a warehouse that is starting is said so, with the seconds counting and the tiles waiting", async () => {
    vi.useFakeTimers();
    fallbackSetting.set(false);
    telemetry.resetCounts();
    const r = route("starting");
    const el = mount(<EngineBadge source="dbsql" getState={r.get} />);
    act(() => slow(36));
    await advance(5_000);
    // the message is still the prompt: the presenter has not chosen to wait, and nothing is asked of the workspace yet
    expect(el.querySelector("[data-fallback-prompt]")).not.toBeNull();
    expect(r.world.calls).toEqual([]);
    act(() => el.querySelector<HTMLButtonElement>('[data-action="wait"]')?.click());
    await settle();
    expect(chip(el)).toBe("DBSQL: the warehouse is starting, waiting on its first answer · 5.00 s (36 tiles waiting)");
    await advance(37_000);
    expect(chip(el)).toBe("DBSQL: the warehouse is starting, waiting on its first answer · 42.0 s (36 tiles waiting)");
    expect(r.world.calls.length).toBeGreaterThan(1);
    expect(new Set(r.world.calls)).toEqual(new Set(["dbsql"]));
  });

  test("it asks again on the retry cadence, and says ready when it is up and every tile lands", async () => {
    vi.useFakeTimers();
    fallbackSetting.set(false);
    telemetry.resetCounts();
    const r = route("starting");
    const retries: string[][] = [];
    const el = mount(<EngineBadge source="dbsql" getState={r.get} onRetry={(t) => retries.push(t)} />);
    act(() => slow(3));
    act(() => el.querySelector<HTMLButtonElement>('[data-action="wait"]')?.click());
    await settle();
    expect(r.world.calls).toHaveLength(1);
    await advance(6_100);
    expect(retries).toHaveLength(1);
    expect(r.world.calls).toHaveLength(2);
    // it comes up: the next read says so, and nothing has been served yet
    r.world.state = "running";
    await advance(9_700);
    expect(chip(el)).toMatch(/^DBSQL: waiting on the first answer · 15\.\d s \(3 tiles\)$/);
    // the tiles land
    act(() => {
      for (let i = 0; i < 3; i++) telemetry.record(sample({ key: `12/${i}/1` }));
    });
    expect(chip(el)).toBe("DBSQL: ready, all tiles served");
    await advance(6_100);
    expect(chip(el)).toBeNull();
  });

  test("a running engine that served some tiles is just slow for the rest; one that served none is waiting on its first answer", async () => {
    vi.useFakeTimers();
    fallbackSetting.set(false);
    telemetry.resetCounts();
    const r = route("running");
    const el = mount(<EngineBadge source="dbsql" getState={r.get} />);
    act(() => {
      telemetry.record(sample({ key: "12/9/9" }));
      slow(12);
    });
    act(() => el.querySelector<HTMLButtonElement>('[data-action="wait"]')?.click());
    await settle();
    expect(chip(el)).toBe("DBSQL: 12 tiles still slow");
  });

  test("a Lakebase compute that is waking is said so", async () => {
    vi.useFakeTimers();
    fallbackSetting.set(false);
    telemetry.resetCounts();
    const r = route("waking");
    const el = mount(<EngineBadge source="lakebase" getState={r.get} />);
    act(() => slow(8, "lakebase"));
    await advance(12_000);
    act(() => el.querySelector<HTMLButtonElement>('[data-action="wait"]')?.click());
    await settle();
    expect(chip(el)).toBe("Lakebase: the compute is waking up · 12.0 s (8 tiles waiting)");
  });

  test("in a recording the state is not asked and the words are as they were", async () => {
    vi.useFakeTimers();
    fallbackSetting.set(false);
    recording.setRecorded(null);
    telemetry.resetCounts();
    const r = route("starting");
    const el = mount(<EngineBadge source="dbsql" getState={r.get} />);
    act(() => slow(36));
    act(() => el.querySelector<HTMLButtonElement>('[data-action="wait"]')?.click());
    await advance(20_000);
    expect(chip(el)).toBe("DBSQL: 36 tiles still slow");
    expect(r.world.calls).toEqual([]);
    // and with the Volume standing in, a recording shows no message of choices
    fallbackSetting.set(true);
    act(() => {
      for (let i = 0; i < 4; i++) telemetry.record(sample({ servedBy: "volume", fallback: "timeout", key: `12/${i}/2` }));
    });
    await advance(2_000);
    expect(el.querySelector("[data-fallback-prompt]")).toBeNull();
    expect(chip(el)).toBeNull();
    expect(r.world.calls).toEqual([]);
  });

  test("with the Volume standing in, the chip says what is waited on and that the Volume shows meanwhile", async () => {
    vi.useFakeTimers();
    fallbackSetting.set(true);
    telemetry.resetCounts();
    const r = route("starting");
    const el = mount(<EngineBadge source="dbsql" getState={r.get} />);
    act(() => {
      for (let i = 0; i < 4; i++) telemetry.record(sample({ servedBy: "volume", fallback: "timeout", key: `12/${i}/1` }));
    });
    await advance(3_000);
    expect(el.querySelector(".eb-strip")).not.toBeNull();
    expect(chip(el)).toBe("DBSQL: the warehouse is starting, waiting on its first answer · 3.00 s (4 tiles waiting), showing Volume tiles meanwhile");
    // when it is only slow, the strip says it and the chip adds nothing
    r.world.state = "running";
    act(() => telemetry.record(sample({ key: "12/9/9" })));
    await advance(7_000);
    expect(chip(el)).toBeNull();
  });

  test("an engine that is not asked about (the Volume) or has no gaps asks nothing", async () => {
    vi.useFakeTimers();
    const r = route("starting");
    mount(<EngineBadge source="volume" getState={r.get} />);
    mount(<EngineBadge source="dbsql" getState={r.get} />);
    await advance(30_000);
    expect(r.world.calls).toEqual([]);
  });
});

describe("the page asks the state route", () => {
  test("for the engine named, and says null when the app cannot answer", async () => {
    const seen: string[] = [];
    const ok = (async (url: string) => {
      seen.push(url);
      return Response.json({ source: "dbsql", state: "starting", ready: false } satisfies EngineState);
    }) as unknown as typeof fetch;
    expect(await fetchEngineState("dbsql", ok)).toBe("starting");
    expect(seen).toEqual(["/api/engines/state?source=dbsql"]);
    expect(await fetchEngineState("rt", (async () => new Response("no", { status: 502 })) as unknown as typeof fetch)).toBeNull();
    expect(await fetchEngineState("rt", (async () => Promise.reject(new Error("offline"))) as unknown as typeof fetch)).toBeNull();
    expect(await fetchEngineState("volume", ok)).toBeNull();
  });
});

describe("the telemetry of the wait", () => {
  test("a tile that fell back for a timeout is waiting until the engine serves it, and the clock starts with the counts", () => {
    let t = 1_000;
    const tele = new TileTelemetry(200, () => t);
    tele.record(sample({ servedBy: "volume", fallback: "timeout", key: "12/1/1" }));
    tele.record(sample({ servedBy: "volume", fallback: "missing", key: "12/2/1" }));
    expect(tele.timedOut("dbsql").map((g) => g.key)).toEqual(["12/1/1"]);
    tele.record(sample({ key: "12/1/1" }));
    expect(tele.timedOut("dbsql")).toEqual([]);
    tele.resetCounts();
    t += 42_000;
    expect(tele.since("dbsql")).toBe(42_000);
    tele.resetCounts("rt");
    expect(tele.since("rt")).toBe(0);
    expect(tele.since("dbsql")).toBe(42_000);
  });
});
