// @vitest-environment jsdom
import { act } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, describe, expect, test } from "vitest";
import type { EngineConnect } from "../../../server/routes/engineConnect";
import { countsText, EngineBadge } from "../map/EngineBadge";
import { FALLBACK_DEFAULT_ON, FALLBACK_KEY, fallbackSetting, makeFallbackSetting, reasonWords } from "../map/engineState";
import { makeEngineProtocol, tileUrls } from "../map/pmtilesSource";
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
    expect(servedBy("roads", "lakebase", t)).toMatchObject({ text: "Volume", state: "volume" });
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

  test("with the fallback off and no tile, the strip says no tile came, and the badge says the fallback is off", () => {
    fallbackSetting.set(false);
    const { el } = mount(<EngineBadge source="dbsql" />);
    act(() => telemetry.record(sample({ requested: "dbsql", servedBy: "dbsql", failed: "missing", tileset: "change_aoi_s" })));
    expect(el.querySelector(".engine-badge")?.getAttribute("data-state")).toBe("failed");
    expect(el.querySelector(".eb-strip b")?.textContent).toBe("No tile from DBSQL");
    expect(el.querySelector(".eb-off")?.textContent).toBe("fallback off");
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
  identity: ["the app's service principal (c111f93b...)"],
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
