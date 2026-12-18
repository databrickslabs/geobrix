// @vitest-environment jsdom
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { StrataCtx } from "../context";
import { addDescribed, removeDescribed } from "../shell/TipLayer";
import { ago, DASH, DEF_OF_SOURCE_LAYER, NO_OPERATOR, defOfStyleLayer, gaugeCard, show, tileCard, wellCard } from "../map/featureCards";
import { liveCamera } from "../map/liveCamera";
import type { FeatureEvents, MapController } from "../map/controller";
import type { LayerLoader } from "../map/loader";
import { MapStage } from "../map/MapStage";
import { ComplexCard } from "../panels/ComplexCard";
import { bandOf } from "../panels/format";
import { HoodCtx, makeHood } from "../shell/hood";
import { tipOf, tipTarget } from "../shell/TipLayer";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

describe("the band a zoom draws from", () => {
  test("every edge: levels 5 to 7, 8 to 10, 11 to 13 and 14 up", () => {
    const edges: [number, number][] = [[0, 0], [5, 0], [7, 0], [7.99, 0], [8, 1], [10.99, 1], [11, 2], [13, 2], [13.99, 2], [14, 3], [14.01, 3], [18, 3], [22, 3]];
    for (const [z, band] of edges) expect(bandOf(z), `z${z}`).toBe(band);
  });
  test("a fractional zoom is the level below it, as the tiles are", () => {
    expect(bandOf(13.1)).toBe(2);
    expect(bandOf(13.9999)).toBe(2);
    expect(bandOf(14.0)).toBe(3);
  });
});

describe("the card of a thing on the map", () => {
  test("a value the data does not hold reads a dash, never null, undefined or empty", () => {
    for (const v of [null, undefined, "", "  ", "null", "NULL", "undefined", "NaN"]) expect(show(v), String(v)).toBe(DASH);
    expect(show(0)).toBe("0");
    expect(show("WPX ENERGY PERMIAN, LLC")).toBe("WPX ENERGY PERMIAN, LLC");
  });

  test("federal land: its name, who manages it, its acres, and that its edges follow the survey grid", () => {
    const c = tileCard("federal_land", { name: "BLM surface", mang_name: "BLM", acres: 13421.4, hero: 1 })!;
    expect(c.layer).toBe("surface");
    expect(c.title).toBe("BLM surface");
    expect(c.rows).toEqual([{ l: "Managed by", v: "BLM" }, { l: "Acres", v: "13,421" }, { l: "Edges", v: "follow the survey grid" }]);
    // The fields the tile does not carry read a dash.
    const bare = tileCard("federal_land", { hero: 0 })!;
    expect(bare.title).toBe("Federal land");
    expect(bare.rows.map((r) => r.v)).toEqual([DASH, DASH, "follow the survey grid"]);
  });

  test("public and trust land: its name, its class, its acres, who manages it; a Texas parcel says why there is little federal land", () => {
    const c = tileCard("public_land", { name: "BLM surface", owner_class: "BLM", owner_name: "Bureau of Land Management", acres: 13421.4, hero: 1 })!;
    expect(c.layer).toBe("surface");
    expect(c.title).toBe("BLM surface");
    expect(c.rows).toEqual([{ l: "Class", v: "BLM" }, { l: "Acres", v: "13,421" }, { l: "Managed by", v: "Bureau of Land Management" }]);
    const tx = tileCard("public_land", { name: "Block 14", owner_class: "TX PSF (GLO)", owner_name: "Texas General Land Office", acres: 640 })!;
    expect(tx.rows[2]).toEqual({ l: "Note", v: "Texas has little federal land; state and university trust land is shown instead" });
    expect(tileCard("public_land", { owner_class: "University Lands" })!.rows[2].l).toBe("Note");
    expect(tileCard("public_land", { owner_class: "NM State Trust", owner_name: "NM State Land Office" })!.rows[2]).toEqual({ l: "Managed by", v: "NM State Land Office" });
    expect(tileCard("public_land", {})!.title).toBe("Public and trust land");
    expect(DEF_OF_SOURCE_LAYER.public_land).toBe("surface");
    expect(DEF_OF_SOURCE_LAYER.federal_land).toBe("surface");
  });

  test("pipelines say their operator or a dash; the other layers say what their tiles carry", () => {
    expect(tileCard("pipelines", { pipeline_type: "gas_transmission", operator: null })!.rows).toEqual([{ l: "Operator", v: DASH }]);
    expect(tileCard("pipelines", { pipeline_type: "gas_transmission", operator: "El Paso Natural Gas Co" })!.rows[0].v).toBe("El Paso Natural Gas Co");
    expect(tileCard("pipelines", { pipeline_type: "gas_transmission" })!.title).toBe("gas transmission");
    expect(tileCard("watersheds", { name: "Park Tank", huc: "130700010105", huc_level: 12 })!.rows).toEqual([{ l: "Level", v: "HUC-12" }, { l: "HUC", v: "130700010105" }]);
    expect(tileCard("roads", { road_class: "secondary" })!.title).toBe("secondary road");
    expect(tileCard("wells", { status: "Active" })!.rows).toEqual([{ l: "Operator", v: "not on file" }, { l: "Status", v: "Active" }]);
    expect(tileCard("nonsense", {})).toBeNull();
  });

  test("no card has more than three rows, and none says null", () => {
    const cards = [
      tileCard("federal_land", { name: "x", mang_name: "y", acres: 1 })!,
      tileCard("public_land", { name: "x", owner_class: "TX PSF (GLO)", acres: 1 })!,
      tileCard("watersheds", {})!,
      tileCard("wells", { status: null, operator: null })!,
      wellCard({ well_id: "TX-1", operator: "", state: "TX", status: "", spud_year: null, lon: 0, lat: 0 }),
      gaugeCard({ gauge_id: "USGS-1", ts: 0, value: null, trend: null, lon: 0, lat: 0, pulseAt: null }, 5000),
    ];
    for (const c of cards) {
      expect(c.rows.length).toBeLessThanOrEqual(3);
      expect(JSON.stringify(c).toLowerCase()).not.toContain("null");
    }
  });

  test("a well says its operator, status and the year it was spudded, or dashes", () => {
    expect(wellCard({ well_id: "NM-1", operator: "EOG RESOURCES INC", state: "NM", status: "Active", spud_year: 2021, lon: 0, lat: 0 }).rows).toEqual([
      { l: "Operator", v: "EOG RESOURCES INC" },
      { l: "Status", v: "Active" },
      { l: "Spud year", v: "2021" },
    ]);
    expect(wellCard({ well_id: "TX-2", operator: "", state: "TX", status: "Permitted", spud_year: null, lon: 0, lat: 0 }).rows.map((r) => r.v)).toEqual([NO_OPERATOR, "Permitted", DASH]);
    // A dry hole with no operator on record: the operator line says so and the status is the second line.
    const dry = wellCard({ well_id: "TX-692687", operator: "", state: "TX", status: "Dry Hole", spud_year: null, lon: 0, lat: 0 });
    expect(dry.rows.slice(0, 2)).toEqual([{ l: "Operator", v: "not on file" }, { l: "Status", v: "Dry Hole" }]);
    // A tile leaves out a property with no value: no operator property is an operator not on file, and no spud year is not shown. The well id is
    // there from z12 up, so a lower zoom says "Well".
    expect(tileCard("wells", { status: "Dry Hole" })).toMatchObject({ title: "Well", rows: [{ l: "Operator", v: "not on file" }, { l: "Status", v: "Dry Hole" }] });
    expect(tileCard("wells", { well_id: "TX-1", status: "Active", operator: "WPX ENERGY PERMIAN, LLC", spud_year: 2019 })).toMatchObject({
      title: "TX-1",
      rows: [{ l: "Operator", v: "WPX ENERGY PERMIAN, LLC" }, { l: "Status", v: "Active" }, { l: "Spud year", v: "2019" }],
    });
  });

  test("a gauge says its latest value, how long ago, and its trend", () => {
    const g = { gauge_id: "USGS-08399500", ts: 1_000_000, value: 12.3456, trend: "falling", lon: 0, lat: 0, pulseAt: null };
    expect(gaugeCard(g, 1_000_000 + 180_000).rows).toEqual([{ l: "Latest", v: "12.35" }, { l: "Read", v: "3 min ago" }, { l: "Trend", v: "falling" }]);
    expect([ago(0), ago(45_000), ago(100_000), ago(7_200_000), ago(3 * 86_400_000)]).toEqual(["0 s ago", "45 s ago", "2 min ago", "2 h ago", "3 d ago"]);
  });

  test("a style layer's def is the id after strata-", () => {
    expect(defOfStyleLayer("strata-surface-fill")).toBe("surface");
    expect(defOfStyleLayer("strata-wells")).toBe("wells");
  });
});

describe("the tip of a control", () => {
  test("data-tip is the text, and a title is taken over so the native one does not show as well", () => {
    document.body.innerHTML = '<button id="a" data-tip="Tiles\nWhere the map reads from">A</button><button id="b" title="Close the menu">B</button><span id="c">C</span>';
    const a = document.getElementById("a")!;
    const b = document.getElementById("b")!;
    expect(tipOf(a)).toBe("Tiles\nWhere the map reads from");
    expect(tipOf(b)).toBe("Close the menu");
    expect(b.hasAttribute("title")).toBe(false);
    expect(b.getAttribute("data-tip")).toBe("Close the menu");
    expect(tipOf(document.getElementById("c")!)).toBeNull();
  });

  test("the nearest ancestor with a tip is the target; an element with none has none", () => {
    document.body.innerHTML = '<label data-tip="Tiles"><select id="s"><option>x</option></select></label><p id="p">no tip</p>';
    expect(tipTarget(document.getElementById("s"))?.text).toBe("Tiles");
    expect(tipTarget(document.getElementById("p"))).toBeNull();
    expect(tipTarget(null)).toBeNull();
  });
});

describe("the map's tooltip and popup", () => {
  let root: Root;
  let container: HTMLElement;
  beforeEach(() => {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
  });
  afterEach(() => {
    act(() => root.unmount());
    container.remove();
  });

  const loader: LayerLoader = { load: async () => ({ ids: ["wells"], tilesets: {}, wells: [] }) };
  function setup(entries: string[] = []) {
    let events: FeatureEvents | null = null;
    const controller: MapController = {
      apply: () => undefined,
      moveTo: () => undefined,
      setGauges: () => undefined,
      resize: () => undefined,
      destroy: () => undefined,
      setFeatureEvents: (e) => void (events = e),
    };
    const factory = async () => controller;
    const hood = makeHood({ drawer: entries.map((t) => ({ target: t, tab: t, headline: `The ${t}`, sentence: "One.", side: "geobrix" as const, facts: [{ v: "1", l: "a" }, { v: "2", l: "b" }], file: "f.py", start: "x", lang: "python" })) }, vi.fn());
    act(() =>
      root.render(
        <HoodCtx.Provider value={hood}>
          <MapStage view={{ center: [0, 0], zoom: 5 }} layers={["wells"]} tileSource="volume" requestId={1} loader={loader} visible dimmed={false} createController={factory} reducedMotion={() => true} />
        </HoodCtx.Provider>,
      ),
    );
    return { events: async () => (await act(async () => void (await Promise.resolve())), events!) };
  }
  const card = tileCard("federal_land", { name: "BLM surface", mang_name: "BLM", acres: 100 })!;

  test("hovering a feature shows its card beside the mouse and takes no mouse of its own; leaving removes it", async () => {
    const { events } = setup();
    const e = await events();
    act(() => e.hover(card, { x: 100, y: 80 }));
    const tip = container.querySelector<HTMLElement>(".map-tip")!;
    expect(tip.querySelector(".tip-title")?.textContent).toBe("BLM surface");
    expect([...tip.querySelectorAll("dt")].map((d) => d.textContent)).toEqual(["Managed by", "Acres", "Edges"]);
    expect(tip.classList.contains("map-popup")).toBe(false);
    act(() => e.hover(null, { x: 0, y: 0 }));
    expect(container.querySelector(".map-tip")).toBeNull();
  });

  test("a click pins a popup with the same fields and a close button; Escape and the button close it", async () => {
    const { events } = setup();
    const e = await events();
    act(() => e.pick(card, { x: 100, y: 80 }));
    const pop = container.querySelector<HTMLElement>(".map-popup")!;
    expect(pop.textContent).toContain("BLM surface");
    expect(pop.textContent).toContain("follow the survey grid");
    act(() => pop.querySelector<HTMLButtonElement>(".map-popup-close")!.click());
    expect(container.querySelector(".map-popup")).toBeNull();
    act(() => e.pick(card, { x: 100, y: 80 }));
    act(() => void window.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape" })));
    expect(container.querySelector(".map-popup")).toBeNull();
    // A click on nothing clears it.
    act(() => e.pick(card, { x: 1, y: 1 }));
    act(() => e.pick(null, { x: 5, y: 5 }));
    expect(container.querySelector(".map-popup")).toBeNull();
  });

  test("the popup carries the under-the-hood marker of its layer where the step has an entry, and only there", async () => {
    const { events } = setup(["surface"]);
    const e = await events();
    act(() => e.pick(card, { x: 10, y: 10 }));
    expect(container.querySelector(".map-popup .hood-mark")?.getAttribute("aria-label")).toBe("Under the hood: The surface");
    act(() => e.pick(tileCard("roads", { road_class: "primary" })!, { x: 10, y: 10 }));
    expect(container.querySelector(".map-popup .hood-mark")).toBeNull();
  });
});

describe("the legend follows the live zoom", () => {
  let root: Root;
  let container: HTMLElement;
  beforeEach(() => {
    container = document.createElement("div");
    document.body.appendChild(container);
    root = createRoot(container);
    liveCamera.set(null);
  });
  afterEach(() => {
    act(() => root.unmount());
    container.remove();
    liveCamera.set(null);
  });

  const queries = {
    run: async () => ({
      rows: [0, 1, 2, 3].map((band) => ({ asset_id: "a", layer: "federal_land", format: "FileGDB", source_crs: "ESRI:102039", vertices_max: 229791, band, vertices: [57, 2389, 30181, 229791][band] })),
      source: "live" as const,
    }),
  };
  const render = () =>
    act(async () =>
      root.render(
        <StrataCtx.Provider value={{ queries: queries as never, guard: { requestId: 1 } as never, tileSource: "volume", gauges: { frame: { points: [], maxTs: null, changed: 0, polls: 0 } } as never }}>
          <ComplexCard />
        </StrataCtx.Provider>,
      ),
    );
  const live = () => [...container.querySelectorAll("tr[aria-current]")].map((r) => r.querySelector("th")?.textContent);

  test("the band of the live zoom is marked, and it moves as the zoom does, band edge by band edge", async () => {
    await render();
    await act(async () => void (await Promise.resolve()));
    expect(live()).toEqual([]);
    for (const [zoom, label] of [[13.1, "z 11–13"], [13.99, "z 11–13"], [14.0, "z 14+"], [15.2, "z 14+"], [10.9, "z 8–10"], [7.2, "z 5–7"]] as const) {
      act(() => liveCamera.set({ zoom, center: [0, 0] }));
      expect(live(), `z${zoom}`).toEqual([label]);
    }
  });
});

describe("the cards read the fields the real tiles have", () => {
  const here = dirname(fileURLToPath(import.meta.url));
  const app = resolve(here, "../../..");
  const builder = readFileSync(resolve(app, "../../notebooks/strata/lakeflow/tiles/_vector.py"), "utf8");
  // LAYERS of the tile builder: the tile property of each attribute (the first of each pair), and `hero` on the federal land.
  const real: Record<string, string[]> = {};
  for (const m of builder.slice(builder.indexOf("LAYERS = ("), builder.indexOf("BY_NAME")).matchAll(/Layer\("(\w+)",[^\n]*?\((\(.*?\),?)\)\)/g)) {
    real[m[1]] = [...m[2].matchAll(/\("(\w+)",\s*"\w+"\)/g)].map((x) => x[1]);
  }
  real.federal_land?.push("hero");
  real.public_land?.push("hero");
  // The surface tiles are `public_land` (name, owner_class, owner_name, acres, hero) once the builder names it, and `federal_land` before: the cards read the one the builder has.
  const PUBLIC_LAND = ["name", "owner_class", "owner_name", "acres", "hero"];
  // The change tiles are the change task's own (`tiles/_change.py`): CHANGE_ATTRS, the property of each attribute first.
  const changeSrc = readFileSync(resolve(app, "../../notebooks/strata/lakeflow/tiles/_change.py"), "utf8");
  const changeFields = [...changeSrc.slice(changeSrc.indexOf("CHANGE_ATTRS = ("), changeSrc.indexOf("\n\n", changeSrc.indexOf("CHANGE_ATTRS = ("))).matchAll(/\("(\w+)",\s*"\w+",\s*"\w+"\)/g)].map((x) => x[1]);

  test("the tile builder has the six layers the app draws (the surface under either name)", () => {
    expect(Object.keys(real).map((k) => (k === "federal_land" ? "public_land" : k)).sort()).toEqual(["pipelines", "public_land", "roads", "watersheds", "wells", "wells_density"]);
  });

  test("the fixture tiles have exactly the fields of the real tiles, and the card of a layer reads no other", () => {
    const fixture = JSON.parse(readFileSync(resolve(app, "fixtures/vector_fields.json"), "utf8")) as Record<string, string[]>;
    expect(fixture).toEqual(real);
    // The public land card reads fields of the new tile layer even before the builder has it.
    expect(changeFields).toEqual(["id", "acres", "is_pad", "has_well_100m"]);
    // The contour tiles' fields are the terrain task's (`MVT_LAYERS` and `mvt_vector_layers` of `tiles/_terrain.py`): lines carry elev, interval and major; bands lower, upper and band.
    const terrain = readFileSync(resolve(app, "../../notebooks/strata/lakeflow/tiles/_terrain.py"), "utf8");
    const named = (re: RegExp) => [...(re.exec(terrain)?.[1] ?? "").matchAll(/"(\w+)": "Number"/g)].map((m) => m[1]);
    const lineFields = named(/fields = (\{[^}]*\}) if layer\.kind == "line"/);
    const bandFields = named(/layer\.kind == "line" else (\{[^}]*\})/);
    expect(lineFields).toEqual(["elev", "interval", "major"]);
    expect(bandFields).toEqual(["lower", "upper", "band"]);
    // The methane plumes' tile properties are the emit task's own (`tiles/_emit.py` ATTRS, the property of each first): no operator among them.
    const emitSrc = readFileSync(resolve(app, "../../notebooks/strata/lakeflow/tiles/_emit.py"), "utf8");
    const emitFields = [...emitSrc.slice(emitSrc.indexOf("ATTRS = ("), emitSrc.indexOf("\n)\n", emitSrc.indexOf("ATTRS = ("))).matchAll(/\("(\w+)", "\w+", "\w+"\)/g)].map((x) => x[1]);
    expect(emitFields).toEqual(["emit_id", "observed", "max_conc_ppmm", "emission_rate_kg_hr", "wells_near", "pads_near"]);
    // The surface under its old name: a tileset not yet rebuilt carries it, and its card reads these.
    const fields: Record<string, string[]> = { federal_land: ["name", "mang_name", "acres", "hero"], emit_plumes: emitFields, ...(real.public_land ? {} : { public_land: PUBLIC_LAND }), ...real, change: changeFields, contour_50m: lineFields, contour_10m: lineFields, isoband_200m: bandFields, isoband_50m: bandFields };
    const cardSrc = readFileSync(resolve(here, "../map/featureCards.ts"), "utf8");
    const tile = cardSrc.slice(cardSrc.indexOf("export function tileCard"), cardSrc.indexOf("/** A raster layer under the mouse"));
    // Several tile layers may share a card (`case "a": case "b": return ...`): the block of the last label holds what they read.
    const blocks = tile.split(/\n {4}case /).slice(1);
    let sharing: string[] = [];
    for (const block of blocks) {
      const layer = /^"(\w+)"/.exec(block)![1];
      sharing.push(layer);
      const read = new Set([...block.matchAll(/\bp\.(\w+)/g), ...block.matchAll(/has\("(\w+)"\)/g)].map((m) => m[1]));
      if (read.size === 0 && /^"\w+":\s*$/.test(block.trim())) continue;
      expect(read.size, sharing.join(", ")).toBeGreaterThan(0);
      for (const l of sharing) for (const f of read) expect(fields[l], `the ${l} card reads "${f}", which the ${l} tile does not carry`).toContain(f);
      sharing = [];
    }
  });
});

describe("small fixes of the shared state", () => {
  test("a map that is torn down clears only the camera it published, not a newer map's", () => {
    const a = {};
    const b = {};
    liveCamera.set({ zoom: 5, center: [0, 0] }, a);
    liveCamera.set({ zoom: 6, center: [1, 1] }, b);
    liveCamera.release(a);
    expect(liveCamera.get()?.zoom).toBe(6);
    liveCamera.release(b);
    expect(liveCamera.get()).toBeNull();
  });

  test("the tooltip is added to a control's own description and only it is taken away", () => {
    const el = document.createElement("button");
    el.setAttribute("aria-describedby", "own-help");
    addDescribed(el, "strata-tip");
    expect(el.getAttribute("aria-describedby")).toBe("own-help strata-tip");
    addDescribed(el, "strata-tip");
    expect(el.getAttribute("aria-describedby")).toBe("own-help strata-tip");
    removeDescribed(el, "strata-tip");
    expect(el.getAttribute("aria-describedby")).toBe("own-help");
    const bare = document.createElement("button");
    addDescribed(bare, "strata-tip");
    removeDescribed(bare, "strata-tip");
    expect(bare.hasAttribute("aria-describedby")).toBe(false);
  });
});
