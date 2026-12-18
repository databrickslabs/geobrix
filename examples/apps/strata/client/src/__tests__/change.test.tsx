// @vitest-environment jsdom
// The change step: the card's three figures and the size they were found in, the tooltip of a change polygon, the rows the loader keeps
// for it, and the swipe handle.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, describe, expect, test, vi } from "vitest";
import { StrataCtx } from "../context";
import { DASH, flights, tileCard, wellDistance } from "../map/featureCards";
import { EMPTY_FRAME } from "../map/liveGauges";
import { flightYears, SwipeHandle } from "../map/MapStage";
import { toChanges } from "../map/loader";
import { ChangeCard } from "../panels/ChangeCard";
import type { QueryClient, Row } from "../queries/client";
import { ScaleProvider } from "../scale/context";
import { buildScale, sizeText } from "../scale/model";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const here = dirname(fileURLToPath(import.meta.url));
const fx = (name: string): Row[] => JSON.parse(readFileSync(resolve(here, "../../../fixtures/queries", `${name}.json`), "utf8"));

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
const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));

const queries: QueryClient = { run: async (key) => ({ rows: fx(key), source: "recorded" }) };
const ctx = { queries, guard: { requestId: 1 }, tileSource: "volume" as const, gauges: { frame: EMPTY_FRAME, error: null, source: null } };

describe("the change card", () => {
  test("shows the three numbers of change_summary for Lease A, and says how much data they were found in", async () => {
    const hero = fx("change_summary").find((r) => r.aoi_name === "hero")!;
    act(() =>
      root.render(
        <StrataCtx.Provider value={ctx}>
          <ScaleProvider queries={queries}>
            <ChangeCard />
          </ScaleProvider>
        </StrataCtx.Provider>,
      ),
    );
    await flush();
    await flush();
    const fig = (k: string) => container.querySelector(`[data-figure="${k}"] dd`)?.textContent;
    expect(fig("acres")).toBe(Number(hero.disturbed_acres_new).toLocaleString("en-US", { maximumFractionDigits: 1 }));
    expect(fig("pads")).toBe(String(hero.new_pads));
    expect(fig("nowell")).toBe(String(hero.pads_without_well_100m));
    expect(container.querySelector(".kicker-sm")?.textContent).toContain(`${hero.since_year} to ${hero.to_year}`);
    // The size is the scale tables' words, never a typed number.
    const size = container.querySelector('[data-size="change"]')?.textContent ?? "";
    expect(size).toMatch(/^found in .* pixels of the older flight \(.*\): .* pieces, .* polygons$/);
    expect(size).not.toMatch(/not measured/);
  });

  test("the size key says nothing it did not find in the tables", () => {
    expect(sizeText(buildScale([], [], []), "change")).toBe("size not measured");
  });
});

describe("the tooltip of a change polygon", () => {
  const rows = toChanges(fx("change_polygons"));
  const byId = new Map(rows.map((r) => [r.id, r]));
  const tile = (r: (typeof rows)[number]) => ({ id: r.id, acres: r.acres, is_pad: r.is_pad, has_well_100m: r.has_well_100m });

  test("reads the acres from the tile, and the flights and the nearest well from the table row by id", () => {
    const r = rows.find((x) => x.is_pad && x.has_well_100m && x.nearest_well_m !== null && x.nearest_well_m >= 1)!;
    const card = tileCard("change", tile(r), (id) => byId.get(id))!;
    expect(card.layer).toBe("change");
    expect(card.title).toBe("New pad");
    expect(card.rows.map((x) => x.l)).toEqual(["Acres", "Between", "Nearest well"]);
    expect(card.rows[1].v).toBe(`${r.first_year} to ${r.last_year}`);
    expect(card.rows[2].v).toBe(`${Math.round(r.nearest_well_m!).toLocaleString("en-US")} m`);
  });

  test("a pad with no well on record is a new pad whose nearest well is over 100 m away, or there is none", () => {
    const r = rows.find((x) => x.is_pad && !x.has_well_100m)!;
    const card = tileCard("change", tile(r), (id) => byId.get(id))!;
    expect(card.title).toBe("New pad");
    expect(r.nearest_well_m === null || r.nearest_well_m > 100).toBe(true);
    expect(card.rows[2].v).toBe(wellDistance(r.nearest_well_m));
  });

  test("ground that is not a pad is new ground", () => {
    const r = rows.find((x) => !x.is_pad)!;
    expect(tileCard("change", tile(r), (id) => byId.get(id))!.title).toBe("New ground");
  });

  test("with no table row it shows what the tile has and a dash for the rest, never null", () => {
    const card = tileCard("change", { id: "chg_x", acres: 2.5, is_pad: true, has_well_100m: false })!;
    expect(card.rows).toEqual([{ l: "Acres", v: "2.5" }, { l: "Between", v: DASH }, { l: "Nearest well", v: DASH }]);
  });

  test("a polygon with no well within the search says that, and one on a well says it is on the pad", () => {
    expect(wellDistance(null)).toBe("none within 5 km");
    expect(wellDistance(0)).toBe("on the pad");
    expect(wellDistance(150.3)).toBe("150 m");
    expect(flights({ first_year: 2012, last_year: 2024 })).toBe("2012 to 2024");
    expect(flights(undefined)).toBe(DASH);
  });
});

describe("the rows the loader keeps for the tooltip", () => {
  test("numbers are numbers, flags are flags, and a row with no id is left out", () => {
    const out = toChanges([
      { id: "a", acres: "3.5", first_year: 2012, last_year: "2024", nearest_well_m: null, has_well_100m: "true", is_pad: false },
      { id: "", acres: 1 },
      { acres: 2 },
    ]);
    expect(out).toEqual([{ id: "a", acres: 3.5, first_year: 2012, last_year: 2024, nearest_well_m: null, has_well_100m: true, is_pad: false }]);
  });

  test("the two flights are the oldest first year and the newest last year", () => {
    expect(flightYears([{ first_year: 2012, last_year: 2022 }, { first_year: 2014, last_year: 2024 }])).toEqual({ older: "2012", newer: "2024" });
    expect(flightYears(undefined)).toEqual({ older: "Before", newer: "Now" });
  });
});

describe("the swipe handle", () => {
  const mount = (split: number, onSplit = vi.fn()) => {
    act(() => root.render(<SwipeHandle split={split} onSplit={onSplit} older="2012" newer="2024" />));
    return { onSplit, handle: container.querySelector<HTMLElement>('[role="slider"]')! };
  };

  test("is a slider named for the two flights, with its place in percent", () => {
    const { handle } = mount(0.5);
    expect(handle.getAttribute("aria-label")).toBe("Swipe between the 2012 and 2024 flights");
    expect(handle.getAttribute("aria-valuenow")).toBe("50");
    expect(handle.tabIndex).toBe(0);
    expect(container.textContent).toContain("2012");
    expect(container.textContent).toContain("2024");
  });

  test.each([
    ["ArrowLeft", 0.45],
    ["ArrowRight", 0.55],
    ["Home", 0],
    ["End", 1],
  ])("%s moves it to %s", (key, to) => {
    const { handle, onSplit } = mount(0.5);
    act(() => void handle.dispatchEvent(new KeyboardEvent("keydown", { key, bubbles: true, cancelable: true })));
    expect(onSplit).toHaveBeenCalledTimes(1);
    expect(onSplit.mock.calls[0][0]).toBeCloseTo(to, 5);
  });

  test("stays inside the map at either end", () => {
    const { handle, onSplit } = mount(1);
    act(() => void handle.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowRight", bubbles: true, cancelable: true })));
    expect(onSplit).toHaveBeenCalledWith(1);
  });

  test("another key does nothing", () => {
    const { handle, onSplit } = mount(0.5);
    act(() => void handle.dispatchEvent(new KeyboardEvent("keydown", { key: "a", bubbles: true, cancelable: true })));
    expect(onSplit).not.toHaveBeenCalled();
  });
});
