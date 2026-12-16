// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, describe, expect, test, vi } from "vitest";
import type { EngineConnect } from "../../../server/routes/engineConnect";
import { countsText, EngineBadge } from "../map/EngineBadge";
import { ENGINE_NAMES, FALLBACK_DEFAULT_ON, FALLBACK_KEY, fallbackSetting, makeFallbackSetting, reasonWords } from "../map/engineState";
import { makeEngineProtocol, tileUrls } from "../map/pmtilesSource";
import { promptLines } from "../map/promptWords";
import { servedBy } from "../map/servedBy";
import { STRIP_HOLD_MS, TileTelemetry, telemetry } from "../map/telemetry";
import { EngineCard } from "../shell/EngineCard";
import { Footer } from "../shell/Footer";
import type { Act } from "../shell/types";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

afterEach(() => {
  telemetry.reset();
  fallbackSetting.set(FALLBACK_DEFAULT_ON);
  document.body.innerHTML = "";
});

const sample = (o: Partial<Parameters<TileTelemetry["record"]>[0]> = {}) => ({ requested: "rt" as const, servedBy: "rt", fallback: null, ms: 40, tileset: "naip", ...o });

describe("the fallback setting", () => {
  test("starts at the one constant, remembers a choice, and a blocked store still holds it for the page", () => {
    const mem = new Map<string, string>();
    const store = { getItem: (k: string) => mem.get(k) ?? null, setItem: (k: string, v: string) => void mem.set(k, v) };
    const a = makeFallbackSetting(store);
    expect(a.get()).toBe(FALLBACK_DEFAULT_ON);
    a.set(!FALLBACK_DEFAULT_ON);
    expect(mem.get(FALLBACK_KEY)).toBe(FALLBACK_DEFAULT_ON ? "0" : "1");
    expect(makeFallbackSetting(store).get()).toBe(!FALLBACK_DEFAULT_ON);
    const blocked = makeFallbackSetting(null);
    blocked.set(false);
    expect(blocked.get()).toBe(false);
  });

  test("the tile URL of an engine says when the fallback is off, so the map asks again; the Volume's never does", () => {
    expect(tileUrls("rt", "naip", "", true)).toEqual(["strata://rt/naip/{z}/{x}/{y}"]);
    expect(tileUrls("rt", "naip", "", false)).toEqual(["strata://rt/naip/{z}/{x}/{y}?fb=0"]);
    expect(tileUrls("lakebase", "vector_basin", "k3a", false)).toEqual(["strata://lakebase/vector_basin/{z}/{x}/{y}?ce=k3a&fb=0"]);
    expect(tileUrls("volume", "naip", "", false)).toEqual(tileUrls("volume", "naip", "", true));
  });

  test("the engine protocol sends the off header only for an off URL, and records the layers and the failure", async () => {
    const seen: { url: string; headers?: Record<string, string> }[] = [];
    const answers = [new Response(new Uint8Array([1]), { status: 200, headers: { "x-strata-source": "lakebase;layers=wells+watersheds" } }), new Response(null, { status: 204, headers: { "x-strata-source": "rt;failed=missing" } })];
    const fake = (async (url: string, init?: RequestInit) => {
      seen.push({ url, headers: init?.headers as Record<string, string> | undefined });
      return answers.shift() as Response;
    }) as unknown as typeof fetch;
    const t = new TileTelemetry();
    const p = makeEngineProtocol(t, () => "http://h", fake);
    await p({ url: "strata://lakebase/vector_basin/11/3/4?ce=k3a" });
    await p({ url: "strata://rt/naip/10/1/1?fb=0" });
    expect(seen[0].headers).toBeUndefined();
    expect(seen[1].headers).toEqual({ "x-strata-fallback": "off" });
    expect(seen[1].url).toBe("http://h/api/tiles/rt/naip/10/1/1");
    expect(t.forTileset("lakebase", "vector_basin")?.layers).toEqual(["wells", "watersheds"]);
    expect(t.forTileset("rt", "naip")?.failed).toBe("missing");
  });
});

describe("the tile telemetry", () => {
  test("counts what each source served since the reset, and fallbacks by reason", () => {
    const t = new TileTelemetry();
    t.record(sample());
    t.record(sample({ ms: 60 }));
    t.record(sample({ servedBy: "volume", fallback: "timeout", tileset: "slope" }));
    const v = t.view("rt");
    expect(v).toMatchObject({ asked: 3, servedBy: { rt: 2, volume: 1 }, fallbacks: 1, failed: 0, reasons: { timeout: 1 }, tilesets: { slope: "timeout" } });
    expect(countsText("rt", v)).toBe("2 Lakehouse RT, 1 Volume (fallback)");
    t.resetCounts();
    expect(t.view("rt").asked).toBe(0);
    expect(t.p50("rt")).not.toBeNull();
  });

  test("the strip stays for its hold after the last tile that needed it, and a later good tile does not clear it", () => {
    let now = 1000;
    const t = new TileTelemetry(200, () => now);
    t.record(sample({ servedBy: "volume", fallback: "missing", tileset: "change_aoi_s" }));
    t.record(sample());
    expect(t.strip("rt")).toMatchObject({ fallbacks: 1, worst: "missing", tilesets: ["change_aoi_s"] });
    now += STRIP_HOLD_MS - 1;
    expect(t.strip("rt")).not.toBeNull();
    now += 2;
    expect(t.strip("rt")).toBeNull();
    // the fallback badge of the footer still reads the latest tile of the source
    expect(t.fallback("rt")).toBeNull();
  });

  test("a failed tile (the fallback off) is counted apart and gives no latency", () => {
    const t = new TileTelemetry();
    t.record(sample({ servedBy: "rt", failed: "timeout" }));
    expect(t.view("rt")).toMatchObject({ failed: 1, fallbacks: 0, servedBy: { none: 1 } });
    expect(t.count("rt")).toBe(0);
    expect(t.strip("rt")?.failed).toBe(1);
  });
});

describe("what serves a layer", () => {
  test("the Volume, the engine, a fallback, a failure, a query, and the layers an engine does not make", () => {
    const t = new TileTelemetry();
    expect(servedBy("imagery", "volume", t)).toMatchObject({ text: "Volume", state: "volume" });
    expect(servedBy("imagery", "rt", t)).toMatchObject({ text: "Lakehouse RT", state: "waiting" });
    t.record(sample());
    expect(servedBy("imagery", "rt", t)).toMatchObject({ text: "Lakehouse RT", state: "engine" });
    t.record(sample({ servedBy: "volume", fallback: "missing", tileset: "naip_2012" }));
    expect(servedBy("naip2012", "rt", t)).toMatchObject({ text: "Volume (fallback)", state: "fallback" });
    t.record(sample({ failed: "timeout", tileset: "slope" }));
    expect(servedBy("slope", "rt", t)).toMatchObject({ state: "failed" });
    t.record(sample({ requested: "lakebase", servedBy: "lakebase", tileset: "vector_basin", layers: ["wells", "watersheds"] }));
    expect(servedBy("wells", "lakebase", t)).toMatchObject({ text: "Lakebase", state: "engine" });
    expect(servedBy("roads", "lakebase", t, true)).toMatchObject({ text: "Volume", state: "volume" });
    expect(servedBy("roads", "lakebase", t, false)).toMatchObject({ text: "not made by Lakebase", state: "failed" });
    expect(servedBy("gauges", "rt", t)).toMatchObject({ state: "query" });
    expect(servedBy("screening", "volume", t)?.text).toBe("query: DBSQL");
    expect(servedBy("wells", "volume", t)?.tip).toContain("aoi_wells");
    expect(servedBy("viewshed", "dbsql", t)?.tip).toContain("Volume archive");
  });

  test("every reason has words", () => {
    for (const r of ["timeout", "missing", "unsupported", "error", "unconfigured", "not-recorded"]) expect(reasonWords(r, "lakebase")).not.toBe(r);
    expect(reasonWords("unsupported", "lakebase")).toContain("zoom 10");
  });
});

function mount(node: React.ReactElement) {
  const el = document.createElement("div");
  document.body.appendChild(el);
  const root = createRoot(el);
  act(() => root.render(node));
  return { el, root };
}

describe("the engine badge", () => {
  test("names the engine, its p50 and the counts; the strip says a fallback in words, and it stays", () => {
    fallbackSetting.set(true);
    const { el } = mount(<EngineBadge source="rt" />);
    expect(el.querySelector(".eb-label")?.textContent).toBe("Serving the map: Lakehouse RT");
    expect(el.querySelector(".engine-badge")?.getAttribute("data-state")).toBe("idle");
    act(() => {
      telemetry.record(sample({ ms: 40 }));
      telemetry.record(sample({ servedBy: "volume", fallback: "timeout", tileset: "naip" }));
    });
    expect(el.querySelector(".engine-badge")?.getAttribute("data-state")).toBe("fallback");
    expect(el.querySelector(".eb-counts")?.textContent).toBe("1 Lakehouse RT, 1 Volume (fallback)");
    const strip = el.querySelector(".eb-strip");
    expect(strip?.textContent).toContain("Fell back to Volume");
    expect(strip?.textContent).toContain("took over 1.5 s");
    expect(strip?.getAttribute("role")).toBe("status");
    act(() => telemetry.record(sample()));
    expect(el.querySelector(".eb-strip")).not.toBeNull();
  });

  test.each([
    ["volume", 50, "p50 50 ms"],
    ["dbsql", 1030, "p50 1.03 s"],
    ["dbsql", 1034, "p50 1.03 s"],
    ["rt", 70, "p50 70 ms"],
    ["lakebase", 20, "p50 20 ms"],
    ["dbsql", 72_000, "p50 1.2 min"],
  ] as const)("%s at %s ms says its time whole, in a unit that fits: %s", (source, ms, text) => {
    const { el } = mount(<EngineBadge source={source} />);
    act(() => {
      for (let i = 0; i < 5; i++) telemetry.record(sample({ requested: source, servedBy: source, ms }));
    });
    expect(el.querySelector(".eb-stat")?.textContent).toBe(text);
    // the engine's name may give way when there is no room, so its whole text is on the label's title
    expect(el.querySelector(".eb-label")?.getAttribute("title")).toBe(`Serving the map: ${ENGINE_NAMES[source].label}`);
  });

  test("the counts are said in K and M once they would be long, and the strip's count too", () => {
    fallbackSetting.set(true);
    const { el } = mount(<EngineBadge source="rt" />);
    act(() => {
      for (let i = 0; i < 12_345; i++) telemetry.record(sample());
      for (let i = 0; i < 1234; i++) telemetry.record(sample({ servedBy: "volume", fallback: "timeout" }));
      for (let i = 0; i < 20; i++) telemetry.record(sample({ cache: "client" }));
      for (let i = 0; i < 3000; i++) telemetry.record(sample({ priority: "near" }));
    });
    // the tiles of the cache are tiles served too, so the count is of 12,345 + 20 + 3,000
    expect(el.querySelector(".eb-counts")?.textContent).toBe("15.4K Lakehouse RT, 1,234 Volume (fallback) · 20 from cache · 13.6K in view, 3,000 around");
    expect(el.querySelector(".eb-strip-n")?.textContent).toContain("1,234 tiles");
  });

  test("with the fallback off the badge says so, and a gap is a message, not a strip", () => {
    fallbackSetting.set(false);
    const { el } = mount(<EngineBadge source="dbsql" />);
    act(() => telemetry.record(sample({ requested: "dbsql", servedBy: "dbsql", failed: "missing", tileset: "change_aoi_s", key: "12/1/1" })));
    expect(el.querySelector(".engine-badge")?.getAttribute("data-state")).toBe("failed");
    expect(el.querySelector(".eb-off")?.textContent).toBe("fallback off");
    expect(el.querySelector(".eb-strip")).toBeNull();
    expect(el.querySelector("[data-fallback-prompt]")).not.toBeNull();
  });

  test("the Volume has no strip and no fallback words", () => {
    const { el } = mount(<EngineBadge source="volume" />);
    act(() => telemetry.record({ requested: "volume", servedBy: "volume", fallback: null, ms: 150, tileset: "naip" }));
    expect(el.querySelector(".eb-label")?.textContent).toBe("Serving the map: Volume PMTiles");
    expect(el.querySelector(".eb-counts")?.textContent).toBe("1 tiles");
    expect(el.querySelector(".eb-strip")).toBeNull();
  });

  test("a click opens the card on the engine of the badge", async () => {
    const { el } = mount(<EngineBadge source="lakebase" />);
    act(() => el.querySelector<HTMLButtonElement>(".eb-main")?.click());
    expect(document.querySelector("[data-engine-card]")?.getAttribute("data-engine-card")).toBe("lakebase");
  });
});

const ENGINES: EngineConnect[] = (["volume", "dbsql", "rt", "lakebase"] as const).map((id) => ({
  id,
  title: id,
  summary: `${id} summary`,
  endpoint: [{ label: "Warehouse id", value: `${id}-endpoint` }],
  identity: ["the app's service principal (11111111...)"],
  grants: ["SELECT on tiles"],
  protocol: ["Statement Execution API"],
  query: "SELECT tile FROM tiles",
  snippet: { lang: "bash", code: "curl x" },
  live: [{ label: "State", value: "RUNNING", ok: true }],
}));

describe("the engine card", () => {
  test("shows what it takes to connect to the engine, and tabs to the others", async () => {
    let done!: () => void;
    const loaded = new Promise<void>((r) => (done = r));
    mount(<EngineCard source="rt" onClose={() => undefined} load={async () => (done(), ENGINES)} />);
    await act(async () => loaded);
    const card = document.querySelector("[data-engine-card]") as HTMLElement;
    expect(card.getAttribute("data-engine-card")).toBe("rt");
    expect(card.textContent).toContain("rt-endpoint");
    expect(card.textContent).toContain("SELECT on tiles");
    expect(card.textContent).toContain("curl x");
    expect(card.textContent).toContain("State: RUNNING");
    act(() => [...card.querySelectorAll<HTMLButtonElement>(".ec-tabs button")].find((b) => b.textContent === "Lakebase")?.click());
    expect(card.getAttribute("data-engine-card")).toBe("lakebase");
    expect(card.textContent).toContain("lakebase-endpoint");
  });

  test("when the app cannot answer it says so, and Escape closes it without the page's arrow keys", async () => {
    let closed = 0;
    mount(<EngineCard source="rt" onClose={() => closed++} load={async () => Promise.reject(new Error("the app answered 404"))} />);
    await act(async () => undefined);
    expect(document.querySelector("[role=alert]")?.textContent).toContain("the app answered 404");
    act(() => void document.querySelector("[data-engine-card]")?.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })));
    expect(closed).toBe(1);
  });
});

describe("the footer switch", () => {
  const a: Act = { id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s" }] };
  const footer = (source: "volume" | "rt") => <Footer acts={[a]} act={a} step={0} live onLive={() => undefined} tileSource={source} onTileSource={() => undefined} showTimer={false} onGoto={() => undefined} />;

  test("an engine has the fallback switch; the Volume has nothing to fall back to", () => {
    expect(mount(footer("volume")).el.querySelector(".fallback-toggle")).toBeNull();
    const { el } = mount(footer("rt"));
    const sw = el.querySelector<HTMLButtonElement>(".fallback-toggle");
    expect(sw?.textContent).toBe(`Fallback ${FALLBACK_DEFAULT_ON ? "on" : "off"}`);
    act(() => sw?.click());
    expect(fallbackSetting.get()).toBe(!FALLBACK_DEFAULT_ON);
    expect(el.querySelector(".fallback-toggle")?.getAttribute("aria-checked")).toBe(String(!FALLBACK_DEFAULT_ON));
  });
});


describe("the message when the engine does not serve the tiles", () => {
  const gap = (requested: "rt" | "dbsql" | "lakebase", failed: string, tileset: string, key: string) => sample({ requested, servedBy: requested, failed, tileset, key });

  test("says what is wrong with the engine named, for each reason", () => {
    const say = (source: "rt" | "dbsql" | "lakebase", reason: string, tilesets: string[], n = 3, asked = 24) =>
      promptLines(source, Array.from({ length: n }, (_, i) => ({ key: `${i}`, tileset: tilesets[i % tilesets.length], reason })), asked)[0].text;
    expect(say("rt", "timeout", ["naip"])).toBe("Lakehouse RT is slow here: 3 of 24 tiles took over 1.5 s");
    expect(say("dbsql", "missing", ["naip_aoi_s"])).toBe("DBSQL has no naip_aoi_s tileset");
    expect(say("dbsql", "missing", ["a", "b", "c"])).toBe("DBSQL has no a, b and 1 more tilesets");
    expect(say("lakebase", "error", ["vector_basin"])).toBe("Lakebase is unavailable (it answered with an error) (3 of 24 tiles)");
    expect(say("lakebase", "unsupported", ["naip"])).toBe("Lakebase does not make naip at this zoom");
    expect(say("rt", "unconfigured", ["naip"])).toBe("The app has no connection to Lakehouse RT");
    // one line for each reason, the one with most tiles first
    const two = promptLines("rt", [...Array.from({ length: 4 }, (_, i) => ({ key: `${i}`, tileset: "a", reason: "timeout" })), { key: "x", tileset: "b", reason: "missing" }], 10);
    expect(two.map((l) => l.reason)).toEqual(["timeout", "missing"]);
  });

  test("appears for each reason and offers to wait, to fill from the Volume, and to read from another engine", () => {
    fallbackSetting.set(false);
    for (const [reason, text] of [["timeout", "slow here"], ["error", "unavailable"], ["missing", "has no naip tileset"]] as const) {
      telemetry.reset();
      const { el } = mount(<EngineBadge source="rt" />);
      act(() => {
        telemetry.record(gap("rt", reason, "naip", "12/1/1"));
        telemetry.record(gap("rt", reason, "naip", "12/2/1"));
      });
      const p = el.querySelector("[data-fallback-prompt]");
      expect(p?.textContent, reason).toContain(text);
      expect(p?.getAttribute("data-reasons")).toBe(reason);
      expect([...p!.querySelectorAll("button")].map((b) => b.textContent)).toEqual(["Wait for Lakehouse RT", "Fill the gaps from the Volume (PMTiles)", "Use Volume PMTiles", "Use DBSQL", "Use Lakebase"]);
      expect(el.querySelector(".engine-badge")?.getAttribute("data-fallback")).toBe("off");
    }
  });

  test("filling the gaps turns the fallback on, and the strip says so from then on", () => {
    fallbackSetting.set(false);
    const { el } = mount(<EngineBadge source="rt" />);
    act(() => {
      telemetry.record(gap("rt", "timeout", "naip", "12/1/1"));
      telemetry.record(gap("rt", "timeout", "naip", "12/2/1"));
    });
    act(() => el.querySelector<HTMLButtonElement>('[data-action="fill"]')?.click());
    expect(fallbackSetting.get()).toBe(true);
    expect(el.querySelector("[data-fallback-prompt]")).toBeNull();
    act(() => telemetry.record(sample({ servedBy: "volume", fallback: "timeout", tileset: "naip", key: "12/2/2" })));
    expect(el.querySelector(".eb-strip")?.textContent).toContain("Fell back to Volume");
  });

  test("the message's accept and the footer's switch are one state: filling turns the switch on, and the switch turns the message off and back", () => {
    fallbackSetting.set(false);
    const a: Act = { id: "a", title: "A", minutes: 1, steps: [{ id: "s", kind: "map", title: "s" }] };
    const el = document.createElement("div");
    document.body.appendChild(el);
    const root = createRoot(el);
    act(() =>
      root.render(
        <>
          <EngineBadge source="rt" />
          <Footer acts={[a]} act={a} step={0} live onLive={() => undefined} tileSource="rt" onTileSource={() => undefined} showTimer={false} onGoto={() => undefined} />
        </>,
      ),
    );
    act(() => telemetry.record(gap("rt", "error", "naip", "12/1/1")));
    const sw = () => el.querySelector(".fallback-toggle");
    expect(sw()?.getAttribute("aria-checked")).toBe("false");
    act(() => el.querySelector<HTMLButtonElement>('[data-action="fill"]')?.click());
    expect(sw()?.getAttribute("aria-checked")).toBe("true");
    expect(el.querySelector("[data-fallback-prompt]")).toBeNull();
    // the footer's own switch, turned off again, is the same setting: the message is back for the tiles that are still gaps
    act(() => telemetry.record(gap("rt", "error", "naip", "12/2/2")));
    act(() => sw()?.dispatchEvent(new MouseEvent("click", { bubbles: true })));
    expect(fallbackSetting.get()).toBe(false);
    act(() => telemetry.record(gap("rt", "error", "naip", "12/3/3")));
    expect(el.querySelector("[data-fallback-prompt]")).not.toBeNull();
  });

  test("another engine is a click: the page is asked to read from it, and the message of the engine left is not shown for the new one", () => {
    fallbackSetting.set(false);
    const picked: string[] = [];
    const root = document.createElement("div");
    document.body.appendChild(root);
    const r = createRoot(root);
    act(() => r.render(<EngineBadge source="rt" onSwitch={(s) => picked.push(s)} />));
    act(() => telemetry.record(gap("rt", "error", "naip", "12/1/1")));
    act(() => root.querySelector<HTMLButtonElement>('[data-to="dbsql"]')?.click());
    expect(picked).toEqual(["dbsql"]);
    act(() => r.render(<EngineBadge source="dbsql" onSwitch={(s) => picked.push(s)} />));
    expect(root.querySelector("[data-fallback-prompt]")).toBeNull();
    expect(root.querySelector("[data-fallback-chip]")).toBeNull();
  });

  test("one slow tile is not worth a message: it is asked for again by itself, and two are", () => {
    vi.useFakeTimers();
    try {
      fallbackSetting.set(false);
      const retries: string[][] = [];
      const { el } = mount(<EngineBadge source="rt" onRetry={(t) => retries.push(t)} />);
      act(() => telemetry.record(gap("rt", "timeout", "naip", "12/1/1")));
      expect(el.querySelector("[data-fallback-prompt]")).toBeNull();
      act(() => void vi.advanceTimersByTime(6100));
      expect(retries).toEqual([["naip"]]);
      // a second tile over the timeout in the view: now it is said
      act(() => telemetry.record(gap("rt", "timeout", "naip", "12/2/1")));
      expect(el.querySelector("[data-fallback-prompt]")?.textContent).toContain("Lakehouse RT is slow here");
      // a missing tileset or an error is said at once, for one tile
      telemetry.reset();
      act(() => telemetry.record(gap("rt", "missing", "naip", "12/3/1")));
      expect(el.querySelector("[data-fallback-prompt]")?.getAttribute("data-reasons")).toBe("missing");
    } finally {
      vi.useRealTimers();
    }
  });

  test("waiting keeps the engine, keeps asking for the slow tiles, shows a chip that follows, and clears when they are served", () => {
    vi.useFakeTimers();
    try {
      fallbackSetting.set(false);
      const retries: string[][] = [];
      const named: string[][] = [];
      const { el } = mount(<EngineBadge source="rt" onRetry={(t, tiles) => (retries.push(t), named.push(tiles.map((g) => `${g.tileset}/${g.key}`)))} />);
      act(() => {
        telemetry.record(gap("rt", "timeout", "naip", "12/1/1"));
        telemetry.record(gap("rt", "timeout", "naip", "12/2/1"));
        telemetry.record(gap("rt", "missing", "slope_x", "12/3/1"));
      });
      act(() => el.querySelector<HTMLButtonElement>('[data-action="wait"]')?.click());
      expect(el.querySelector("[data-fallback-prompt]")).toBeNull();
      expect(el.querySelector("[data-fallback-chip]")?.textContent).toBe("Lakehouse RT: 2 tiles still slow, 1 tile the engine does not have");
      expect(fallbackSetting.get()).toBe(false);
      // it asks again for the slow tilesets only (a tileset the engine lacks is not asked for again), after the cool-down, and less often each time
      act(() => void vi.advanceTimersByTime(6100));
      expect(retries).toEqual([["naip"]]);
      // and names the tiles: only the slow ones, never one the engine lacks
      expect(named).toEqual([["naip/12/1/1", "naip/12/2/1"]]);
      act(() => void vi.advanceTimersByTime(9000));
      expect(retries).toHaveLength(1);
      act(() => void vi.advanceTimersByTime(1000));
      expect(retries).toHaveLength(2);
      // the tiles are served on a later read: the chip follows, then goes
      act(() => {
        telemetry.record(sample({ tileset: "naip", key: "12/1/1" }));
        telemetry.record(sample({ tileset: "naip", key: "12/2/1" }));
      });
      expect(el.querySelector("[data-fallback-chip]")?.textContent).toBe("Lakehouse RT: 1 tile the engine does not have");
      act(() => telemetry.record(sample({ tileset: "slope_x", key: "12/3/1" })));
      expect(el.querySelector("[data-fallback-chip]")?.textContent).toBe("Lakehouse RT: all tiles served");
      expect(el.querySelector(".eb-strip")).toBeNull();
      act(() => void vi.advanceTimersByTime(6100));
      expect(el.querySelector("[data-fallback-chip]")).toBeNull();
    } finally {
      vi.useRealTimers();
    }
  });

  test("nothing is replaced until the presenter chooses: with the fallback off a gap is a gap and the map's tile URLs say so", () => {
    fallbackSetting.set(false);
    expect(tileUrls("rt", "naip", "")).toEqual(["strata://rt/naip/{z}/{x}/{y}?fb=0"]);
    expect(FALLBACK_DEFAULT_ON).toBe(false);
  });
});
