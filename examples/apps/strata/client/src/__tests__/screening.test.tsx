// @vitest-environment jsdom
// The basin screening beat: the cells as a map source, the tooltip of a cell, the headline (read from the run row), the ranked list that flies the
// map to a cell, and the best cell read three ways.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import type { Api, ScreeningRead } from "../api";
import { StrataCtx } from "../context";
import { cellId, cellsGeoJson, toCell } from "../map/cells";
import { cellCard } from "../map/featureCards";
import { flyRequests } from "../map/flyRequests";
import { EMPTY_FRAME } from "../map/liveGauges";
import { toCells } from "../map/loader";
import { LAYER_DEFS, resolveLayers, styleLayers } from "../map/layers";
import { recordedReads, ScreeningCard, screeningHeadline } from "../panels/ScreeningCard";
import { recording } from "../recording";
import type { QueryClient, Row } from "../queries/client";
import { ScaleProvider } from "../scale/context";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const here = dirname(fileURLToPath(import.meta.url));
const fx = (name: string): Row[] => JSON.parse(readFileSync(resolve(here, "../../../fixtures/queries", `${name}.json`), "utf8"));
const run = fx("scale_screening_run")[0];
const cells = fx("scale_screening_cells");
const top = fx("scale_screening_top");

describe("the cells", () => {
  const deg = Number(run.cell_deg);

  test("a cell id is c<i>_<j> and its box is i and j times the size of a cell, which is how the screening table writes them", () => {
    expect(cellId(-2591, 798)).toBe("c-2591_798");
    const best = top[0];
    const row = cells.find((c) => cellId(Number(c.i), Number(c.j)) === best.cell_id)!;
    expect(row, "the best cell is among the cells").toBeDefined();
    const c = toCell(row, deg)!;
    expect(c.cell_id).toBe(best.cell_id);
    for (const k of ["west", "south", "east", "north"] as const) expect(c[k], k).toBeCloseTo(Number(best[k]), 6);
  });

  test("every row of the table is a cell, and one with no whole column and row is left out", () => {
    expect(toCells(cells, deg)).toHaveLength(Number(run.areas));
    expect(toCell({ i: 1.5, j: 2 }, deg)).toBeNull();
    expect(toCell({ i: 1, j: 2 }, 0)).toBeNull();
  });

  test("the polygons close, and carry the counts the tooltip says", () => {
    const g = cellsGeoJson(toCells(cells.slice(0, 3), deg));
    expect(g.features).toHaveLength(3);
    for (const f of g.features) {
      const ring = f.geometry.coordinates[0];
      expect(ring[0]).toEqual(ring[4]);
      expect(Object.keys(f.properties)).toEqual(expect.arrayContaining(["cell_id", "county", "classes_hit", "wells_active", "wells_permitted", "storage_tanks", "buildings", "powerline_km", "leases"]));
    }
  });

  test("the layer is drawn from its rows, over a source of its own, and the ramp runs from 0 to 8 classes", () => {
    expect(LAYER_DEFS.screening.kind).toBe("cells");
    // Under the wells and the pipelines, and see-through: the basemap and the layers under it show.
    expect(LAYER_DEFS.screening.order).toBeLessThan(LAYER_DEFS.pipelines.order);
    const layers = styleLayers(LAYER_DEFS.screening);
    expect(layers.map((l) => l.id)).toEqual(["strata-screening-fill", "strata-screening-line", "strata-screening-pick"]);
    expect(layers.map((l) => l.source)).toEqual(["screening", "screening", "screening-pick"]);
    const opacity = (layers[0].paint as Record<string, unknown>)["fill-opacity"] as unknown[];
    expect(opacity[opacity.length - 1], "the most opaque cell").toBeLessThanOrEqual(0.4);
    expect(JSON.stringify((layers[0].paint as Record<string, unknown>)["fill-color"])).toContain('"classes_hit"');
    expect(resolveLayers(["screening"]).map((d) => d.id)).toEqual(["screening"]);
  });
});

describe("the tooltip of a cell", () => {
  test("names the county, how many of the eight classes it holds, and which: each with a mark and its count", () => {
    const card = cellCard({ county: "Ward", state: "TX", classes_hit: 6, wells_active: 117, wells_permitted: 0, pipelines: 4, pipeline_km: 12.3, storage_tanks: 67, powerline_km: 0, buildings: 344, roads_km: 8, blm_leases: 0, glo_leases: 2 });
    expect(card.layer).toBe("screening");
    expect(card.title).toBe("Ward, TX");
    expect(card.rows).toEqual([{ l: "Classes present", v: "6 of 8" }]);
    expect(card.checklist).toEqual([
      { label: "Active wells", on: true, detail: "117" },
      { label: "Permitted wells", on: false, detail: "none" },
      { label: "Pipelines", on: true, detail: "12 km" },
      { label: "Storage tanks", on: true, detail: "67" },
      { label: "Power lines", on: false, detail: "none" },
      { label: "Buildings", on: true, detail: "344" },
      { label: "Roads", on: true, detail: "8.0 km" },
      { label: "Leases (BLM or GLO)", on: true, detail: "2 GLO" },
    ]);
    expect(card.checklist?.filter((c) => c.on).length).toBe(6);
  });

  test("a cell with no county is a screened cell, and a class whose count the data does not hold is not read, never none", () => {
    expect(cellCard({}).title).toBe("Screened cell");
    const card = cellCard({ classes_hit: 3, wells_active: 2 });
    expect(card.rows).toEqual([{ l: "Classes present", v: "3 of 8" }]);
    expect(card.checklist?.[0]).toEqual({ label: "Active wells", on: true, detail: "2" });
    expect(card.checklist?.[1]).toEqual({ label: "Permitted wells", on: null, detail: "not read" });
  });
});

describe("the headline", () => {
  test("is the run's own numbers: areas, input size and rows, and seconds", () => {
    expect(screeningHeadline(run)).toBe("Screened 3,485 lease-sized areas over 4.4 GB (36.3 M rows) in 16.2 s on DBSQL");
  });

  test("says nothing it was not told", () => {
    expect(screeningHeadline(undefined)).toBeNull();
    expect(screeningHeadline({ ...run, seconds: null })).toBeNull();
  });
});

describe("the card", () => {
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
    recording.setLive();
  });
  const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));
  const queries: QueryClient = { run: async (key) => ({ rows: fx(key), source: "recorded" }) };
  const ctx = { queries, guard: { requestId: 1 }, tileSource: "volume" as const, gauges: { frame: EMPTY_FRAME, error: null, source: null } };
  function mount(read: Api["screening"]["read"]) {
    const api = { screening: { read } } as unknown as Api;
    act(() =>
      root.render(
        <StrataCtx.Provider value={ctx}>
          <ScaleProvider queries={queries}>
            <ScreeningCard api={api} />
          </ScaleProvider>
        </StrataCtx.Provider>,
      ),
    );
  }
  const ready = async () => {
    await flush();
    await flush();
  };

  test("in recorded mode the three measured times are there at once, each with its size, and nothing is sent", async () => {
    recording.setRecorded(null);
    const read = vi.fn();
    mount(read);
    await ready();
    const measured = fx("screening_reads");
    expect(measured.map((m) => m.engine)).toEqual(["dbsql", "rt", "lakebase"]);
    const say = (ms: number) => (ms >= 1000 ? `${(ms / 1000).toFixed(1)} s` : `${Math.round(ms)} ms`);
    for (const m of measured) {
      expect(container.querySelector(`[data-engine="${m.engine}"] [data-ms]`)?.textContent, String(m.engine)).toBe(say(Number(m.ms)));
      expect(container.querySelector(`[data-engine="${m.engine}"] [data-size="screenedRow"]`)?.textContent).toMatch(/^3,485 cells, .*B$/);
    }
    expect(container.querySelector("[data-note]")?.textContent).toMatch(/measured from a laptop/);
    expect([...container.querySelectorAll("button")].some((b) => /three ways/.test(b.textContent ?? ""))).toBe(false);
    expect(read).not.toHaveBeenCalled();
  });

  test("a time with no measurement says live only", () => {
    expect(recordedReads([{ engine: "dbsql", ms: 500, note: "n" }, { engine: "rt", ms: null, note: "n" }]).reads).toEqual({ dbsql: { ms: 500 }, rt: { ms: null } });
  });

  test("the list shows the keys it is ranked by, in that order: classes, then active wells", async () => {
    mount(vi.fn());
    await ready();
    const wells = [...container.querySelectorAll(".screening-row .wells")].map((e) => Number(e.textContent));
    expect(wells).toEqual(top.map((t) => Number(t.wells_active)));
    expect(top.every((t) => t.classes_hit === top[0].classes_hit)).toBe(true);
    // Within the same classes the rank follows the active wells (the first key that tells them apart) and, on a tie, the pipeline km.
    for (let i = 1; i < top.length; i++) {
      const a = top[i - 1], b = top[i];
      expect(Number(a.wells_active) > Number(b.wells_active) || (Number(a.wells_active) === Number(b.wells_active) && Number(a.pipeline_km) >= Number(b.pipeline_km)), `rank ${i} before ${i + 1}`).toBe(true);
    }
    expect(container.querySelector(".screening-head")?.textContent).toContain("Active wells");
  });

  test("live, shows the headline, the ten best cells in rank order, and the size one cell was read from", async () => {
    mount(vi.fn());
    await ready();
    expect(container.querySelector("[data-headline]")?.textContent).toBe("Screened 3,485 lease-sized areas over 4.4 GB (36.3 M rows) in 16.2 s on DBSQL");
    const rows = [...container.querySelectorAll<HTMLElement>(".screening-row")];
    expect(rows.map((r) => r.dataset.cell)).toEqual(top.map((t) => String(t.cell_id)));
    expect(container.querySelector('[data-size="screenedRow"]')?.textContent).toMatch(/^3,485 cells, .*B$/);
  });

  test("a click on a cell asks the map to frame the cell with its neighbours, and to outline it", async () => {
    mount(vi.fn());
    await ready();
    const seen: { bounds: number[]; cell?: string }[] = [];
    const off = flyRequests.subscribe(() => seen.push({ bounds: flyRequests.get()!.bounds, cell: flyRequests.get()!.cell }));
    act(() => void container.querySelector<HTMLElement>(`[data-cell="${top[1].cell_id}"]`)!.click());
    off();
    expect(seen).toHaveLength(1);
    const t = top[1] as Record<string, number | string>;
    const w = Number(t.east) - Number(t.west);
    expect(seen[0].cell).toBe(String(t.cell_id));
    expect(seen[0].bounds[0]).toBeCloseTo(Number(t.west) - 2.5 * w, 6);
    expect(seen[0].bounds[2]).toBeCloseTo(Number(t.east) + 2.5 * w, 6);
    expect(seen[0].bounds[2] - seen[0].bounds[0]).toBeCloseTo(6 * w, 6);
    expect(container.querySelector(`[data-cell="${top[1].cell_id}"]`)?.className).toContain("is-selected");
  });

  test("reads the best cell from the three engines, one after another, each with its own time", async () => {
    const order: string[] = [];
    const read = vi.fn(async (engine: ScreeningRead["engine"], cell_id: string) => {
      order.push(engine);
      return { engine, cell_id, ms: { dbsql: 1900, rt: 326, lakebase: 15 }[engine], row: null };
    });
    mount(read);
    await ready();
    act(() => void [...container.querySelectorAll("button")].find((b) => /three ways/.test(b.textContent ?? ""))!.click());
    await flush();
    await flush();
    await flush();
    expect(order).toEqual(["dbsql", "rt", "lakebase"]);
    expect(read.mock.calls.every((c) => c[1] === String(top[0].cell_id))).toBe(true);
    const ms = (e: string) => container.querySelector(`[data-engine="${e}"] [data-ms]`)?.textContent;
    expect([ms("dbsql"), ms("rt"), ms("lakebase")]).toEqual(["1.9 s", "326 ms", "15 ms"]);
  });

  test("a time the recording holds none of says live only, and a recorded time says where it came from", async () => {
    const read = vi.fn(async (engine: ScreeningRead["engine"], cell_id: string) => ({ engine, cell_id, ms: engine === "rt" ? null : 100, row: null, note: "Recorded: from a laptop" }));
    mount(read);
    await ready();
    act(() => void [...container.querySelectorAll("button")].find((b) => /three ways/.test(b.textContent ?? ""))!.click());
    await flush();
    await flush();
    await flush();
    expect(container.querySelector('[data-engine="rt"] [data-ms]')?.textContent).toBe("live only");
    expect(container.querySelector('[data-engine="dbsql"] [data-ms]')?.textContent).toBe("100 ms");
    expect(container.querySelector("[data-note]")?.textContent).toBe("Recorded: from a laptop");
  });

  test("an engine that fails says so, and the others still answer", async () => {
    const read = vi.fn(async (engine: ScreeningRead["engine"], cell_id: string) => {
      if (engine === "rt") throw new Error("rt: warehouse stopped");
      return { engine, cell_id, ms: 20, row: null };
    });
    mount(read);
    await ready();
    act(() => void [...container.querySelectorAll("button")].find((b) => /three ways/.test(b.textContent ?? ""))!.click());
    await flush();
    await flush();
    await flush();
    expect(container.querySelector('[data-engine="rt"] [data-ms]')?.textContent).toBe("failed");
    expect(container.querySelector('[data-engine="lakebase"] [data-ms]')?.textContent).toBe("20 ms");
    expect(container.textContent).toContain("rt: warehouse stopped");
  });
});
