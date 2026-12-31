// @vitest-environment jsdom
// The timelapse's flights come from the root of the tile series, not from a list in the app: the app reads `series.json` once at the start.
import { afterEach, describe, expect, test } from "vitest";
import { readFileSync } from "node:fs";
import { resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { parse } from "yaml";
import { applyFlightYears, FLIGHT_SERIES, FLIGHT_YEARS, STORY_FLIGHT_YEARS, flightTileset, LAYER_DEFS, LAYER_LABELS, LAYER_TIPS, RASTER_LEGEND, rgbLayer } from "../map/layers";
import { flightYearsOf, loadFlightYears } from "../map/flightSeries";
import { seriesRootUrl } from "../map/pmtilesSource";

const DEFAULT = [2012, 2014, 2016, 2018, 2020, 2022, 2024];
const root = (tokens: string[], unit = "year") => ({
  tilejson: "3.0.0",
  pmtiles: "{time}.pmtiles",
  time: { values: tokens.map((t) => `${t}-01-01`), tokens, default: tokens[tokens.length - 1], period: "P2Y", unit, zone: "local" },
});
const reply = (body: unknown, status = 200) => async () => new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

afterEach(() => applyFlightYears(DEFAULT));

describe("the flights of the series root", () => {
  test("the years are the tokens of a root whose unit is the year, oldest first", () => {
    expect(flightYearsOf(root(["2012", "2014", "2024"]))).toEqual([2012, 2014, 2024]);
    expect(flightYearsOf(root(["2024", "2012", "2012"]))).toEqual([2012, 2024]);
  });

  test.each([
    ["a unit that is not the year", root(["2012", "2014"], "month")],
    ["a token that is not four digits", root(["2012", "201406"])],
    ["no step", root([])],
    ["no time block", { tilejson: "3.0.0" }],
    ["nothing", null],
    ["text", "x"],
  ])("%s gives no years", (_name, body) => {
    expect(flightYearsOf(body)).toBeNull();
  });

  test("the root is asked for at the series path of the server, with the cache epoch once there is one", () => {
    expect(seriesRootUrl(FLIGHT_SERIES, "")).toBe("/api/pmtiles/naip_lease_a/series.json");
    expect(seriesRootUrl(FLIGHT_SERIES, "k2")).toBe("/api/pmtiles/naip_lease_a/series.json?ce=k2");
  });

  test("the layers follow the root: a layer for each step, in the bands switch's names, and none for a year the root lacks that the story does not need", async () => {
    const years = await loadFlightYears(reply(root(["2012", "2016", "2020"])) as unknown as typeof fetch);
    expect(years).toEqual([2012, 2016, 2020]);
    expect(FLIGHT_YEARS).toEqual([2012, 2016, 2020, 2024]); // the root's flights and the story's 2024, which the root lacks
    for (const y of [2012, 2016, 2020, 2024]) {
      expect(LAYER_DEFS[rgbLayer(y)]).toMatchObject({ tileset: flightTileset(y), kind: "raster", optional: true });
      expect(LAYER_LABELS[rgbLayer(y)]).toBe(`True colour, ${y}`);
      expect(RASTER_LEGEND[rgbLayer(y)]).toMatchObject({ kind: "image" });
      expect(LAYER_TIPS[rgbLayer(y)]).toContain(`${y} NAIP flight`);
    }
    for (const y of [2014, 2018, 2022]) {
      expect(LAYER_DEFS[rgbLayer(y)], String(y)).toBeUndefined();
      expect(LAYER_LABELS[rgbLayer(y)]).toBeUndefined();
    }
  });

  test("the years the bands step tells its story with stay as layers when the root lacks them, and say they are building", async () => {
    await loadFlightYears(reply(root(["2014", "2016"])) as unknown as typeof fetch);
    expect(FLIGHT_YEARS).toEqual([2012, 2014, 2016, 2024]);
    for (const y of STORY_FLIGHT_YEARS) expect(LAYER_DEFS[rgbLayer(y)]).toMatchObject({ optional: true });
    expect(LAYER_DEFS[rgbLayer(2018)]).toBeUndefined();
  });

  test("the story years are the years acts.yaml names for the bands step", () => {
    const here = dirname(fileURLToPath(import.meta.url));
    const acts = parse(readFileSync(resolve(here, "../../../content/acts.yaml"), "utf8")) as { acts: { steps: { id: string; story?: string[] }[] }[] };
    const story = acts.acts.flatMap((a) => a.steps).find((x) => x.id === "ras-bands")!.story!;
    expect(story.filter((l) => l.startsWith("rgb_")).map((l) => Number(l.slice(4)))).toEqual([...STORY_FLIGHT_YEARS]);
  });

  test("a root that cannot be read leaves the seven flights the app starts with", async () => {
    for (const f of [reply({}, 404), reply({ time: { tokens: ["20x4"], unit: "year" } }), async () => Promise.reject(new Error("offline"))]) {
      expect(await loadFlightYears(f as unknown as typeof fetch)).toBeNull();
      expect(FLIGHT_YEARS).toEqual(DEFAULT);
      expect(LAYER_DEFS[rgbLayer(2018)]).toBeDefined();
    }
  });

  test("the root is asked for with a time limit, so a slow Volume cannot hold the first paint", async () => {
    let signal: AbortSignal | null | undefined;
    const f = (async (_u: string, init?: RequestInit) => ((signal = init?.signal), new Response(JSON.stringify(root(["2012"]))))) as unknown as typeof fetch;
    await loadFlightYears(f);
    expect(signal).toBeInstanceOf(AbortSignal);
    applyFlightYears(DEFAULT);
    const never = ((_u: string, init?: RequestInit) => new Promise((_res, rej) => init?.signal?.addEventListener("abort", () => rej(new Error("aborted"))))) as unknown as typeof fetch;
    expect(await loadFlightYears(never, 20)).toBeNull();
    expect(FLIGHT_YEARS).toEqual(DEFAULT);
  });

  test("the root is read once for the page", async () => {
    let calls = 0;
    const f = (async () => (calls++, new Response(JSON.stringify(root(["2012", "2014"]))))) as unknown as typeof fetch;
    await loadFlightYears(f);
    expect(calls).toBe(1);
  });
});
