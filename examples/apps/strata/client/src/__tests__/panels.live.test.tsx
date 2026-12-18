// @vitest-environment jsdom
import { act, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import type { Api, ReplayStatus } from "../api";
import { AOIS, aoiChoice, chooseLease, drawnAoi } from "../aoi";
import { explainers } from "../data";
import { drawSession } from "../draw/session";
import { recording } from "../recording";
import { StrataCtx, type StrataContext } from "../context";
import { EMPTY_FRAME, nextFrame } from "../map/liveGauges";
import { GenieConversation } from "../agent/GenieConversation";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { AoiStats } from "../panels/AoiStats";
import { Engines } from "../panels/Engines";
import { Payload } from "../panels/Payload";
import { ReplayCard } from "../panels/Replay";
import { engineResults } from "../panels/results";
import type { QueryClient } from "../queries/client";
import { Drawer } from "../shell/Drawer";
import { PanelStep } from "../shell/Stage";
import { GENIE_NOTES, notesFor, setLiveNote } from "../shell/liveNotes";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
  engineResults.reset();
  aoiChoice.reset();
  drawnAoi.clear();
  drawSession.reset();
  recording.setLive();
  resetAgent();
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
});

const flush = async () => {
  await act(async () => {
    await new Promise((r) => setTimeout(r, 0));
  });
};
const click = async (el: Element | null | undefined) => {
  await act(async () => {
    (el as HTMLElement).click();
  });
  await flush();
};
const byText = (sel: string, text: RegExp) => [...container.querySelectorAll(sel)].find((e) => text.test(e.textContent ?? ""));

function ctx(over: Partial<StrataContext> = {}, rows: Record<string, unknown>[] = []): StrataContext {
  const queries: QueryClient = { run: async () => ({ rows, source: "live" }) };
  return { queries, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null }, ...over };
}
function mount(node: ReactNode, c: StrataContext = ctx()) {
  act(() => root.render(<StrataCtx.Provider value={c}>{node}</StrataCtx.Provider>));
}

const stopped: ReplayStatus = { running: false, starting: false, finished: false, sent: 0, total: 0, intervalMs: 300, startedAt: null, lastSentAt: null, error: null, file: null, available: true };

function fakeApi(over: Partial<{ [K in keyof Api]: Partial<Api[K]> }> = {}): Api {
  const base: Api = {
    replay: { status: async () => stopped, start: async () => ({ ...stopped, running: true, total: 48 }), stop: async () => stopped },
    engines: {
      screen: async () => ({ rows: [{ metric: "wells_total", value: 318, unit: "count", detail: "" }], ms: 850 }),
      burst: async () => ({ p50: 31, p95: 74, qps: 49.6, errors: 0, requests: 500, users: 50, seconds: 10, capped: false, elapsedMs: 10050 }),
    },
    screening: { read: async (engine, cell_id) => ({ engine, cell_id, ms: 1, row: null }) },
    lakebase: { save: async () => ({ id: 7 }), list: async () => [], postgis: async () => ({ count: 318, ms: 6.4 }) },
  };
  return { replay: { ...base.replay, ...over.replay }, engines: { ...base.engines, ...over.engines }, lakebase: { ...base.lakebase, ...over.lakebase } } as Api;
}

describe("the replay card", () => {
  test("starts a stopped replay and, once it runs, the same button stops it", async () => {
    const start = vi.fn(async () => ({ ...stopped, running: true, total: 48, sent: 3 }));
    const stop = vi.fn(async () => stopped);
    mount(<ReplayCard api={fakeApi({ replay: { start, stop } })} />);
    await flush();
    const btn = () => container.querySelector("button.btn") as HTMLButtonElement;
    expect(btn().textContent).toBe("Start the replay");
    await click(btn());
    expect(start).toHaveBeenCalledTimes(1);
    expect(btn().textContent).toBe("Stop the replay");
    expect(container.textContent).toContain("3 of 48 readings queued");
    await click(btn());
    expect(stop).toHaveBeenCalledTimes(1);
    expect(btn().textContent).toBe("Start the replay");
  });

  test("a replay that ended cleanly says its readings were acknowledged; one that lost records does not", async () => {
    mount(<ReplayCard api={fakeApi({ replay: { status: async () => ({ ...stopped, finished: true, sent: 48, total: 48 }) } })} />);
    await flush();
    expect(container.textContent).toContain("48 readings sent and acknowledged");
    act(() => root.render(<div />));
    mount(<ReplayCard api={fakeApi({ replay: { status: async () => ({ ...stopped, finished: false, sent: 48, total: 48, error: "record 7 was refused" }) } })} />);
    await flush();
    expect(container.textContent).not.toContain("acknowledged");
    expect(container.querySelector("[role=alert]")?.textContent).toBe("record 7 was refused");
  });

  test("a replay the server cannot run is said so, and the button is off", async () => {
    mount(<ReplayCard api={fakeApi({ replay: { status: async () => ({ ...stopped, available: false, reason: "no catalog" }) } })} />);
    await flush();
    expect((container.querySelector("button.btn") as HTMLButtonElement).disabled).toBe(true);
    expect(container.textContent).toContain("not set up here: no catalog");
  });

  test("an error from the server is shown", async () => {
    mount(<ReplayCard api={fakeApi({ replay: { start: async () => Promise.reject(new Error("zerobus refused the stream")) } })} />);
    await flush();
    await click(container.querySelector("button.btn"));
    expect(container.querySelector("[role=alert]")?.textContent).toBe("zerobus refused the stream");
  });

  test("the freshness is the time since the newest reading", async () => {
    const frame = nextFrame(EMPTY_FRAME, [{ gauge_id: "g", ts: Date.now() - 12_000, value: 1, trend: null, lon: 1, lat: 1 }], 0);
    mount(<ReplayCard api={fakeApi()} />, ctx({ gauges: { frame, error: null, source: "live" } }));
    await flush();
    expect(container.querySelector(".replay-fresh")?.textContent).toMatch(/^1[2-3] s/);
  });
});

describe("the payload panel", () => {
  const rows = [{ gauge_id: "FX0001", ingested_at: new Date(Date.now() - 4000).toISOString(), payload: '{"value":4.2,"site_name":"Pecos"}', value: 4.2, site: "Pecos" }];

  test("shows the VARIANT and the two paths read from it", async () => {
    mount(<Payload />, ctx({}, rows));
    await flush();
    expect(container.textContent).toContain("payload:value::double");
    expect(container.textContent).toContain("payload:site_name::string");
    expect(container.querySelector(".payload-json code")?.textContent).toBe('{ "value": 4.2, "site_name": "Pecos" }');
    expect(container.querySelector("tbody tr td:nth-child(2)")?.textContent).toMatch(/\d s ago/);
    expect(container.querySelector("td.num")?.textContent).toBe("4.20");
  });

  test("a row with no ingested_at shows a dash in Landed, never the word null", async () => {
    mount(<Payload />, ctx({}, [{ ...rows[0], ingested_at: null }]));
    await flush();
    expect(container.querySelector("tbody tr td:nth-child(2)")?.textContent).toBe("–");
    expect(container.querySelector("tbody")?.textContent).not.toMatch(/null/);
  });

  test("with nothing landed it points back to the replay", async () => {
    mount(<Payload />);
    await flush();
    expect(container.textContent).toContain("Start the replay");
  });
});

describe("the engine panel", () => {
  test("runs the report on the warehouse and shows its time and metrics", async () => {
    mount(<Engines overMap={false} api={fakeApi()} />);
    await click(byText("button", /Run the report/));
    expect(container.querySelector(".engine-dbsql .engine-big")?.textContent).toContain("850 ms");
    expect(container.querySelector(".engine-dbsql .metric-list")?.textContent).toContain("wells total");
    expect(container.querySelector(".bar-dbsql")?.getAttribute("data-ms")).toBe("850");
  });

  test("the report of a preset lease goes by its name and its own polygon, and the result says which lease it is for", async () => {
    const screen = vi.fn(async () => ({ rows: [{ metric: "wells_total", value: 41, unit: "count", detail: "" }], ms: 120 }));
    mount(<Engines overMap={false} api={fakeApi({ engines: { screen } })} />);
    const pressed = () => [...container.querySelectorAll(".engine-aoi .aoi-opt")].map((b) => b.getAttribute("aria-pressed"));
    expect(pressed()).toEqual(["true", "false"]);
    await click(byText("button", /Run the report/));
    expect(screen).toHaveBeenLastCalledWith(AOIS.hero.wkt, "hero");
    expect(container.querySelector(".engine-dbsql .engine-big")?.textContent).toContain("Lease A: basin floor");
    await click(byText("button", /Lease B: Pecos breaks/));
    expect(pressed()).toEqual(["false", "true"]);
    await click(byText("button", /Run the report/));
    expect(screen).toHaveBeenLastCalledWith(AOIS.escarpment.wkt, "escarpment");
    expect(container.querySelector(".engine-dbsql .engine-big")?.textContent).toContain("Lease B: Pecos breaks");
  });

  test("the simulated users click inside the chosen lease: the burst goes with its name, and the result says which", async () => {
    const burst = vi.fn(async () => ({ p50: 31, p95: 74, qps: 49.6, errors: 0, requests: 500, users: 50, seconds: 10, capped: false, elapsedMs: 10050 }));
    mount(<Engines overMap={false} api={fakeApi({ engines: { burst } })} />);
    expect(container.querySelector(".engine-rt")?.textContent).toContain("inside Lease A: basin floor");
    await click(byText("button", /Start the burst/));
    expect(burst).toHaveBeenLastCalledWith(50, 10, "hero");
    await click(byText("button", /Lease B: Pecos breaks/));
    expect(container.querySelector(".engine-rt")?.textContent).toContain("inside Lease B: Pecos breaks");
    await click(byText("button", /Start the burst/));
    expect(burst).toHaveBeenLastCalledWith(50, 10, "escarpment");
    expect(engineResults.get().rt?.aoi).toBe("escarpment");
  });

  test("a preset report shows that it reads saved numbers, and a drawn area shows that it reads the rasters live, never a frozen card", async () => {
    let finish!: (v: { rows: { metric: string; value: number; unit: string; detail: string }[]; ms: number }) => void;
    const screen = vi.fn(() => new Promise<{ rows: { metric: string; value: number; unit: string; detail: string }[]; ms: number }>((r) => (finish = r)));
    mount(<Engines overMap={false} api={fakeApi({ engines: { screen } })} />);
    await click(byText("button", /Run the report/));
    const card = () => container.querySelector(".engine-dbsql")!;
    expect(card().textContent).toContain("Reading the saved raster numbers");
    expect(card().querySelector("progress")).toBeNull();
    await act(async () => finish({ rows: [], ms: 1 }));
    await flush();
    act(() => root.render(<div />));

    const DRAWN = "POLYGON((-103.7 31.9,-103.6 31.9,-103.6 32,-103.7 32,-103.7 31.9))";
    mount(<Engines overMap={false} api={fakeApi({ engines: { screen } })} drawnWkt={DRAWN} />);
    await click(byText("button", /Run the report/));
    expect(screen).toHaveBeenLastCalledWith(DRAWN);
    expect(byText("button", /Reading the rasters live/)).toBeTruthy();
    expect((byText("button", /Reading the rasters live/) as HTMLButtonElement).disabled).toBe(true);
    expect(card().textContent).toContain("Reading the rasters live for a drawn area: about 15 s");
    expect(card().querySelector("progress")).not.toBeNull();
    expect(card().querySelector("[role=status]")).not.toBeNull();
    await act(async () => finish({ rows: [{ metric: "wells_total", value: 7, unit: "wells", detail: "" }], ms: 15_300 }));
    await flush();
    expect(card().textContent).not.toContain("Reading the rasters live");
    expect(card().querySelector(".engine-big")?.textContent).toContain("15 s");
    expect(byText("button", /Run the report/)).toBeTruthy();
  });

  test("the AOI that is saved to Lakebase is the chosen lease", async () => {
    const save = vi.fn(async () => ({ id: 8 }));
    mount(<Engines overMap={false} api={fakeApi({ lakebase: { save } })} />);
    await click(byText("button", /Lease B: Pecos breaks/));
    await click(byText("button", /Save the AOI/));
    const [name, , wkt] = save.mock.calls[0] as unknown as string[];
    expect(name).toBe("Lease B: Pecos breaks");
    expect(wkt).toBe(AOIS.escarpment.wkt);
  });

  test("runs the burst with the users and seconds asked, and shows p50, p95 and queries per second", async () => {
    const burst = vi.fn(async () => ({ p50: 31, p95: 74, qps: 49.6, errors: 1, requests: 500, users: 20, seconds: 5, capped: false, elapsedMs: 5000 }));
    mount(<Engines overMap={false} api={fakeApi({ engines: { burst } })} />);
    const [users, seconds] = [...container.querySelectorAll(".engine-rt input")] as HTMLInputElement[];
    await act(async () => {
      const set = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!;
      set.call(users, "20");
      users.dispatchEvent(new Event("input", { bubbles: true }));
      set.call(seconds, "5");
      seconds.dispatchEvent(new Event("input", { bubbles: true }));
    });
    await click(byText("button", /Start the burst/));
    expect(burst).toHaveBeenCalledWith(20, 5, "hero");
    expect(container.querySelector(".engine-rt .engine-big")?.textContent).toContain("31 ms");
    expect(container.querySelector(".engine-rt .engine-big")?.textContent).toContain("49.6 queries/s");
    expect(container.querySelector(".engine-rt [role=status]")?.textContent).toContain("1 failed");
  });

  test("the users and seconds are held to what the server allows", async () => {
    mount(<Engines overMap={false} api={fakeApi()} />);
    const users = container.querySelector(".engine-rt input") as HTMLInputElement;
    expect(users.max).toBe("100");
    expect((container.querySelectorAll(".engine-rt input")[1] as HTMLInputElement).max).toBe("30");
  });

  test("a burst that fails says why and can be run again", async () => {
    mount(<Engines overMap={false} api={fakeApi({ engines: { burst: async () => Promise.reject(new Error("a burst is already running")) } })} />);
    await click(byText("button", /Start the burst/));
    expect(container.querySelector(".engine-rt [role=alert]")?.textContent).toBe("a burst is already running");
    expect((byText("button", /Start the burst/) as HTMLButtonElement).disabled).toBe(false);
  });

  test("saves the AOI, then counts wells with PostGIS on the saved id", async () => {
    const save = vi.fn(async () => ({ id: 7 }));
    const postgis = vi.fn(async () => ({ count: 318, ms: 6.4 }));
    mount(<Engines overMap={false} api={fakeApi({ lakebase: { save, postgis } })} />);
    const count = () => byText("button", /Count wells/) as HTMLButtonElement;
    expect(count().disabled).toBe(true);
    await click(byText("button", /Save the AOI/));
    expect(save).toHaveBeenCalledTimes(1);
    const [name, note, wkt] = save.mock.calls[0] as unknown as string[];
    expect(name).toBe("Lease A: basin floor");
    expect(note.length).toBeGreaterThan(0);
    expect(wkt).toMatch(/^POLYGON/);
    expect(container.textContent).toContain("Saved as AOI #7");
    await click(count());
    expect(postgis).toHaveBeenCalledWith(7);
    expect(container.querySelector(".engine-lakebase .engine-big")?.textContent).toContain("318 wells inside AOI #7");
    expect(container.querySelector(".bar-lakebase")?.getAttribute("data-ms")).toBe("6.4");
  });

  test("an AOI that cannot be saved shows the server's reason and offers no count", async () => {
    mount(<Engines overMap={false} api={fakeApi({ lakebase: { save: async () => Promise.reject(new Error("Lakebase is not connected")) } })} />);
    await click(byText("button", /Save the AOI/));
    expect(container.querySelector(".engine-lakebase [role=alert]")?.textContent).toBe("Lakebase is not connected");
    expect((byText("button", /Count wells/) as HTMLButtonElement).disabled).toBe(true);
  });

  test("when every lookup fails there is no 0.0 ms: the card and the chart say so, and the chart draws no bar", async () => {
    const burst = async () => ({ p50: null, p95: null, qps: 49.8, errors: 500, requests: 500, users: 50, seconds: 10, elapsedMs: 10000 });
    mount(<Engines overMap={false} api={fakeApi({ engines: { burst } })} />);
    await click(byText("button", /Start the burst/));
    expect(container.querySelector(".engine-rt .engine-big")?.textContent).toContain("No successful queries");
    expect(container.querySelector(".engine-rt .engine-big")?.textContent).toContain("all 500 lookups failed");
    expect(container.querySelector(".engine-rt .engine-big")?.textContent).not.toMatch(/0\.0 ms/);
    expect(container.querySelector(".bar-rt .bar-value")?.textContent).toBe("all failed");
    expect(container.querySelector(".bar-rt .bar-fill")).toBeNull();
  });

  test("a burst with many failures warns that the percentiles cover the rest; a few failures do not", async () => {
    const mk = (errors: number) => async () => ({ p50: 30, p95: 60, qps: 48, errors, requests: 500, users: 50, seconds: 10, elapsedMs: 10000 });
    mount(<Engines overMap={false} api={fakeApi({ engines: { burst: mk(100) } })} />);
    await click(byText("button", /Start the burst/));
    expect(container.querySelector(".engine-warn")?.textContent).toContain("percentiles cover the rest");
    engineResults.reset();
    mount(<Engines overMap={false} api={fakeApi({ engines: { burst: mk(3) } })} />);
    await click(byText("button", /Start the burst/));
    expect(container.querySelector(".engine-warn")).toBeNull();
  });

  test("the times say what they are: measured at the app server, with the warehouse's polling and cold start named", async () => {
    mount(<Engines overMap={false} api={fakeApi()} />);
    expect(container.querySelector(".latency")?.textContent).toContain("Server-side query time");
    expect(container.querySelector(".latency")?.textContent).toContain("Measured at the app server, from request to answer");
    expect(container.querySelector(".engine-dbsql")?.textContent).toContain("Includes polling and any warehouse cold start");
    expect(container.querySelector(".engine-rt")?.textContent).toContain("Each user clicks once a second");
    // The drawer says it too.
    const note = notesFor("eng-compare").find((n) => n.title === "How the times are measured");
    expect(note?.code).toMatch(/polling/);
    expect(note?.code).toMatch(/cold start/);
    expect(note?.code).toMatch(/not a limit/);
  });

  test("each engine card carries its why line from the content", async () => {
    mount(<Engines overMap={false} api={fakeApi()} />);
    const lines = [...container.querySelectorAll(".engine-why")].map((e) => e.textContent);
    expect(lines).toHaveLength(3);
    expect(lines[1]).toMatch(/Lakehouse\/\/RT, in Public Preview/);
    expect(lines.every((l) => (l ?? "").length > 20)).toBe(true);
  });

  test("the numbers survive leaving the panel and coming back", async () => {
    mount(<Engines overMap={false} api={fakeApi()} />);
    await click(byText("button", /Run the report/));
    act(() => root.render(<div />));
    mount(<Engines overMap={false} api={fakeApi()} />);
    expect(container.querySelector(".engine-dbsql .engine-big")?.textContent).toContain("850 ms");
  });
});

const SQUARE: [number, number][] = [[-103.7, 31.9], [-103.65, 31.9], [-103.65, 31.95], [-103.7, 31.95]];
const DRAWN_WKT = "POLYGON((-103.7 31.9, -103.65 31.9, -103.65 31.95, -103.7 31.95, -103.7 31.9))";

describe("the Agent dock", () => {
  const answer = { sql: "SELECT 1 AS a", text: "Five wells.", columns: ["well_id", "slope_pct"], rows: [["w1", "14.2"], ["w2", null]] as (string | null)[][] };

  test("starts with the question of the story, asks it, and shows the table", async () => {
    const ask = vi.fn(async (_q: string) => answer);
    mount(<GenieConversation stepId="agent-genie" ask={ask} />);
    const box = container.querySelector("textarea") as HTMLTextAreaElement;
    // The gauge readings are not known on the first paint: that counts as there, so the box starts with Q1.
    expect(box.value).toBe(explainers["agent-genie"].questions!.find((q) => q.id === "q1")!.text);
    await click(byText("button", /^Ask$/));
    expect(ask.mock.calls[0][0]).toBe(box.value);
    expect(container.querySelectorAll("tbody tr")).toHaveLength(2);
    expect(container.querySelector("tbody tr:nth-child(2) td:nth-child(2)")?.textContent).toBe("–");
    expect(container.querySelector(".agent-text")?.textContent).toBe("Five wells.");
  });

  test("the lease question names the lease on the switch, and a drawn area has no button", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={(async () => answer) as never} />);
    const box = container.querySelector("textarea") as HTMLTextAreaElement;
    await click(byText("button", /Ask it for this lease/));
    expect(box.value).toBe("New pads on Lease A: basin floor since 2012 with no well within 100 m, and how far is each from the nearest pipeline?");
    act(() => chooseLease("escarpment"));
    await click(byText("button", /Ask it for this lease/));
    expect(box.value).toBe("New pads on Lease B: Pecos breaks since 2012 with no well within 100 m, and how far is each from the nearest pipeline?");
    act(() => drawnAoi.set({ corners: SQUARE, wkt: DRAWN_WKT, areaKm2: 24 }));
    expect(byText("button", /Ask it for this lease/)).toBeUndefined();
    expect(container.querySelector(".agent-followup")).toBeNull();
    // Picking a lease again brings it back: the drawing is kept, not current.
    act(() => chooseLease("hero"));
    expect(byText("button", /Ask it for this lease/)).toBeTruthy();
  });

  test("the lease question is one click away, goes in the box, and its answer is the table of the new pads", async () => {
    const pads = [["chg_pad_window_0173", "3.08", "36"], ["chg_pad_window_0160", "4.59", "83"], ["chg_pad_window_0177", "4.34", "267"]];
    const ask = vi.fn(async (_q: string) => ({ sql: "SELECT 1", text: "Lease A has nine new pads.", columns: ["id", "acres", "nearest_pipeline_m"], rows: pads as (string | null)[][] }));
    mount(<GenieConversation stepId="agent-genie" ask={ask} />);
    const box = container.querySelector("textarea") as HTMLTextAreaElement;
    // Its note is told with its answer, not beside the button.
    expect(container.querySelector(".agent-followup-note")).toBeNull();
    await click(byText("button", /Ask it for this lease/));
    expect(box.value).toBe("New pads on Lease A: basin floor since 2012 with no well within 100 m, and how far is each from the nearest pipeline?");
    expect(ask).not.toHaveBeenCalled();
    await click(byText("button", /^Ask$/));
    expect(ask.mock.calls[0][0]).toBe("New pads on Lease A: basin floor since 2012 with no well within 100 m, and how far is each from the nearest pipeline?");
    expect(container.querySelectorAll("tbody tr")).toHaveLength(3);
    expect(container.querySelector(".agent-text")?.textContent).toBe("Lease A has nine new pads.");
    expect(container.querySelector(".agent-followup-note")?.textContent).toContain("nine on each lease");
  });

  test("the lease question's note shows with its own answer only: not at the start, not with Q3's or Q1's answer, not for a typed question", async () => {
    const ask = vi.fn(async (_q: string) => ({ sql: "SELECT 1", text: "An answer.", columns: ["a"], rows: [["1"]] as (string | null)[][] }));
    mount(<GenieConversation stepId="agent-genie" ask={ask} />);
    const note = () => container.querySelector(".agent-followup-note");
    const asked = async (text: string) => {
      act(() => genieDock.setDraft(text));
      await click(byText("button", /^Ask$/));
    };
    const q = (id: string) => (explainers["agent-genie"].questions ?? []).find((x) => x.id === id)!.text;
    expect(note()).toBeNull();
    await asked(explainers["agent-genie"].followup!.prompt.replace("{lease}", AOIS.hero.label));
    expect(note()?.textContent).toContain("nine on each lease");
    await asked(q("q3"));
    expect(note()).toBeNull();
    await asked(q("q1"));
    expect(note()).toBeNull();
    await asked("Which pipelines are here?");
    expect(note()).toBeNull();
    // Asked again, and recalled from memory, it is back; its neighbours' answers stay without it.
    await asked(explainers["agent-genie"].followup!.prompt.replace("{lease}", AOIS.escarpment.label));
    expect(note()?.textContent).toContain("nine on each lease");
    await click(byText("button.agent-earlier", /Q3|New ground/));
    expect(note()).toBeNull();
  });

  test("the follow-up button is off while a question is out", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={(() => new Promise(() => undefined)) as never} />);
    await click(byText("button", /^Ask$/));
    expect((byText("button", /Ask it for this lease/) as HTMLButtonElement).disabled).toBe(true);
  });

  test("the SQL Genie wrote goes to the drawer of the step", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer} />);
    await click(byText("button", /^Ask$/));
    expect(notesFor(GENIE_NOTES).map((n) => n.code)).toEqual(["SELECT 1 AS a"]);
    act(() =>
      root.render(
        <Drawer open={false} onClose={() => undefined} step={{ id: "agent-genie", kind: "map", title: "Ask" }} sources={{}} />,
      ),
    );
    expect(container.textContent).toContain("The SQL Genie wrote");
    expect(container.querySelector("pre code")?.textContent).toBe("SELECT 1 AS a");
    setLiveNote(GENIE_NOTES, "genie-sql", null);
  });

  test("an error from Genie is shown, and no table with it", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => ({ columns: [], rows: [], error: "no access to the space" })} />);
    await click(byText("button", /^Ask$/));
    expect(container.querySelector("[role=alert]")?.textContent).toBe("no access to the space");
    expect(container.querySelector("table")).toBeNull();
  });

  test("a question that fails to send says so", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => Promise.reject(new Error("the Genie space is not connected to this app"))} />);
    await click(byText("button", /^Ask$/));
    expect(container.querySelector("[role=alert]")?.textContent).toContain("not connected");
  });

  test("the Ask button is off while a question is out", async () => {
    const ask = vi.fn(() => new Promise<typeof answer>(() => undefined));
    mount(<GenieConversation stepId="agent-genie" ask={ask as never} />);
    await click(byText("button", /^Ask$/));
    expect((byText("button", /^Asking/) as HTMLButtonElement).disabled).toBe(true);
    expect(ask).toHaveBeenCalledTimes(1);
  });

  test("stepping away and back shows the same question and answer, with the SQL still in the drawer", async () => {
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer} />);
    const box = container.querySelector("textarea") as HTMLTextAreaElement;
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(box, "How many wells?");
      box.dispatchEvent(new Event("input", { bubbles: true }));
    });
    await click(byText("button", /^Ask$/));
    act(() => root.render(<div />));
    mount(<GenieConversation stepId="agent-genie" ask={async () => answer} />);
    expect((container.querySelector("textarea") as HTMLTextAreaElement).value).toBe("How many wells?");
    expect(container.querySelector(".agent-text")?.textContent).toBe("Five wells.");
    expect(notesFor(GENIE_NOTES)).toHaveLength(1);
  });
});

describe("the wide layout", () => {
  const theAct = { id: "a", title: "A", minutes: 1, steps: [] };
  const render = (layout?: "wide") =>
    mount(<PanelStep act={theAct} step={{ id: "s", kind: "panel", title: "S", panel: "none", layout }} reveal={0} overMap={false} />);

  test("a step that asks for it uses the whole stage; others keep the usual panel", () => {
    render("wide");
    expect(container.querySelector(".stage-panel")?.classList.contains("is-wide")).toBe(true);
    act(() => root.render(<div />));
    render();
    expect(container.querySelector(".stage-panel")?.classList.contains("is-wide")).toBe(false);
  });
});

describe("the AOI statistics panel", () => {
  const PRESET_ROWS = [
    { aoi_name: "hero", metric: "slope_gt_10pct_acres", value: 0.62, unit: "acre" },
    { aoi_name: "hero", metric: "disturbed_acres", value: 783.72, unit: "acre" },
    { aoi_name: "hero", metric: "mean_slope_pct", value: 1.32, unit: "pct" },
    { aoi_name: "escarpment", metric: "slope_gt_10pct_acres", value: 904.7, unit: "acre" },
    { aoi_name: "escarpment", metric: "disturbed_acres", value: 37.36, unit: "acre" },
    { aoi_name: "escarpment", metric: "mean_slope_pct", value: 7.91, unit: "pct" },
  ];
  const asked: { key: string; params?: Record<string, string | number> }[] = [];
  const statsCtx = (): StrataContext => ({
    ...ctx(),
    queries: {
      run: async (key, params) => {
        asked.push({ key, params });
        return { rows: PRESET_ROWS, source: "live" };
      },
    },
  });
  const values = () => [...container.querySelectorAll(".stat-value")].map((e) => e.textContent);

  test("reads the precomputed table for the hero first, and for the escarpment when it is chosen", async () => {
    asked.length = 0;
    mount(<AoiStats />, statsCtx());
    await flush();
    expect(asked).toEqual([{ key: "aoi_stats_preset", params: { aoi_name: "hero" } }]);
    expect(values()).toEqual(["0.6 acres", "783.7 acres", "1.3%"]);
    await click(byText("button", /Lease B: Pecos breaks/));
    expect(asked.at(-1)).toEqual({ key: "aoi_stats_preset", params: { aoi_name: "escarpment" } });
    expect(values()).toEqual(["904.7 acres", "37.4 acres", "7.9%"]);
    expect(container.querySelector(".aoi-stats")?.getAttribute("data-aoi")).toBe("escarpment");
    await click(byText("button", /Lease A: basin floor/));
    expect(values()).toEqual(["0.6 acres", "783.7 acres", "1.3%"]);
  });

  test("the switch is a two-button group with the chosen lease pressed, the hero first", async () => {
    mount(<AoiStats />, statsCtx());
    await flush();
    const group = container.querySelector('[role="group"][aria-label="Area of interest"]');
    expect([...group!.querySelectorAll("button")].map((b) => [b.textContent, b.getAttribute("aria-pressed")])).toEqual([
      ["Lease A: basin floor", "true"],
      ["Lease B: Pecos breaks", "false"],
    ]);
  });
});
