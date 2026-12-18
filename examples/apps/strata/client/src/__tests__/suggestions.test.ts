// The Suggestions list: the twelve validated questions ranked by how many of their layers the step in view draws, gated like the chips.
import { describe, expect, test } from "vitest";
import { acts, explainers } from "../data";
import { stepLayers } from "../map/layers";
import { chipQuestions, fits, NONE_FIT, SUGGEST_MAX, SUGGEST_MIN, suggestHeader, suggestQuestions, type SuggestOptions } from "../agent/questions";
import { questionProblems, validateExplainers } from "../shell/content";

const AG = explainers["agent-genie"];
const ALL = AG.questions!;
const GENERAL = AG.general!;
const opts = (over: Partial<SuggestOptions> = {}): SuggestOptions => ({ layers: [], scale: true, gauges: true, opener: null, conversation: false, recorded: null, general: GENERAL, ...over });
const ids = (layers: string[], over: Partial<SuggestOptions> = {}) => suggestQuestions(ALL, opts({ layers, ...over })).items.map((s) => s.question.id);

describe("the layers of the questions", () => {
  test("every one of the twelve is tagged, and every tag is a layer of the map", () => {
    expect(ALL.filter((q) => !q.layers || q.layers.length === 0).map((q) => q.id)).toEqual([]);
    expect(questionProblems(ALL, "agent-genie")).toEqual([]);
  });

  test("the tags follow each question's tables", () => {
    const tags = (id: string) => ALL.find((q) => q.id === id)!.layers!;
    expect(tags("q3")).toEqual(expect.arrayContaining(["change", "wells"]));
    expect(tags("q7")).toEqual(expect.arrayContaining(["wells", "pipelines"]));
    expect(tags("q12")).toEqual(expect.arrayContaining(["screening", "counties"]));
    expect(tags("q10")).toEqual(expect.arrayContaining(["wells", "watersheds"]));
    for (const id of ["q1", "q5", "q8"]) expect(tags(id)).toContain("gauges");
  });

  test("a tag that is not a layer of the map is refused, and so is a bad list of general questions", () => {
    const q = { id: "a", label: "A", text: "t", shows: "s", typical: "1 s" };
    expect(questionProblems([{ ...q, layers: ["wells", "wellz"] }], "k").join("|")).toMatch(/names "wellz", which is not a layer of the map/);
    expect(questionProblems([{ ...q, layers: [] }], "k").join("|")).toMatch(/non-empty list of layer keys/);
    const hood = { headline: "h", sentence: "s", side: "geobrix" as const, facts: [{ v: "1", l: "a" }, { v: "2", l: "b" }] };
    const qs = [q, { ...q, id: "b", text: "u", follows: "a" }, { ...q, id: "c", text: "v", needs: "gauges" as const }];
    const check = (general: string[]) => validateExplainers({ k: { headline: "h", lead: "l", hood, questions: qs, general } as never }).join("|");
    expect(check(["a"])).toBe("");
    expect(check(["zz"])).toMatch(/names "zz"/);
    expect(check(["b"])).toMatch(/general names b, which needs an earlier question/);
    expect(check(["c"])).toMatch(/general names c, which needs gauges/);
    expect(check([])).toMatch(/non-empty list/);
  });
});

describe("the ranking", () => {
  test("a step of wells, pipelines and new ground puts the questions that draw most of them first", () => {
    const got = ids(["wells", "pipelines", "change"]);
    expect(got[0]).toBe("q3");
    expect(got.slice(0, 2)).toContain("q7");
    expect(got.length).toBeGreaterThanOrEqual(SUGGEST_MIN);
    expect(got.length).toBeLessThanOrEqual(SUGGEST_MAX);
  });

  test("the gauges step ranks the gauge questions first, the watershed one above the rest", () => {
    expect(ids(["watersheds", "gauges"]).slice(0, 2)).toEqual(["q8", "q5"]);
  });

  test("the counties step offers the scale question beside the lease comparison; a layer of a family counts as its family (the basin's relief is relief)", () => {
    expect(ids(["relief_basin", "counties", "leases", "answer"]).slice(0, 2)).toEqual(["q2", "q12"]);
    expect(ids(["relief_basin"])).toContain("q10");
    expect(ids(["lease_wells"])).toContain("q3");
  });

  test("with the same matches the question that is more about the map comes first, then the talk's order", () => {
    // q6 (surface, wells) and q3 (change, wells, pipelines) each draw one of {wells}; q6 is the more about it (1 of 2 against 1 of 3).
    expect(ids(["wells"]).indexOf("q6")).toBeLessThan(ids(["wells"]).indexOf("q3"));
  });

  test("a step none of them is about gets the general questions, in their order", () => {
    expect(ids(["viewshed"])).toEqual(GENERAL.slice(0, SUGGEST_MIN));
    expect(suggestQuestions(ALL, opts({ layers: ["viewshed"] })).layers).toEqual([]);
  });

  test("free slots are filled with the general questions up to the least of three, never past five, and none twice", () => {
    const one = ids(["imagery"]);
    expect(one.length).toBe(SUGGEST_MIN);
    expect(new Set(one).size).toBe(one.length);
    const many = ids(["wells", "pipelines", "change", "surface", "roads", "watersheds", "gauges", "slope", "relief"]);
    expect(many.length).toBe(SUGGEST_MAX);
  });
});

describe("the gates are the chips' gates", () => {
  test("a follow-up needs its parent asked, in the conversation that is open", () => {
    expect(ids(["change", "pipelines"])).not.toContain("q4");
    expect(ids(["change", "pipelines"], { opener: "q3", conversation: true })).toContain("q4");
    expect(ids(["change", "pipelines"], { opener: "q3", conversation: false })).not.toContain("q4");
    expect(ids(["change", "pipelines"], { opener: "q8", conversation: true })).not.toContain("q4");
  });

  test("a gauge question needs readings, unless the workspace has not said", () => {
    expect(ids(["gauges", "watersheds"], { gauges: false })).not.toContain("q8");
    expect(ids(["gauges", "watersheds"], { gauges: null })).toContain("q8");
  });

  test("the scale question needs the scale tier", () => {
    expect(ids(["counties", "screening"], { scale: false })).not.toContain("q12");
    expect(ids(["viewshed"], { scale: false })).not.toContain("q12");
  });

  test("a recording offers only the questions it holds", () => {
    const held = new Set([ALL.find((q) => q.id === "q3")!.text, ALL.find((q) => q.id === "q6")!.text]);
    const got = ids(["wells", "pipelines", "change"], { recorded: held });
    expect(got.sort()).toEqual(["q3", "q6"]);
    expect(ids(["wells"], { recorded: new Set() })).toEqual([]);
  });

  test("a follow-up is held when its parent is: it is asked in the parent's conversation", () => {
    const held = new Set([ALL.find((q) => q.id === "q3")!.text]);
    expect(ids(["change", "pipelines"], { recorded: held, opener: "q3", conversation: true })).toContain("q4");
    expect(ids(["change", "pipelines"], { recorded: new Set(), opener: "q3", conversation: true })).not.toContain("q4");
  });
});

describe("the header", () => {
  const head = (layers: string[]) => suggestHeader(suggestQuestions(ALL, opts({ layers })));
  test("names the layers of the step that the questions are about, most used first", () => {
    expect(head(["wells", "pipelines", "change"])).toMatch(/^For (wells|new ground|pipelines)(, | and )/);
    expect(head(["wells", "pipelines", "change"])).toMatch(/on this map$/);
    expect(head(["wells"])).toBe("For wells on this map");
  });

  test("names at most three layers, with the legend's words (a proper name keeps its capitals)", () => {
    expect(head(["roads", "wells", "pipelines", "change", "watersheds"]).split(/,| and /).length).toBeLessThanOrEqual(3);
    expect(head(["relief_basin", "counties", "leases"])).toMatch(/Loving and Ward counties/);
  });

  test("says so when the list is the general one", () => {
    expect(head(["viewshed"])).toBe("General questions about the data");
  });
});

/** The layers a step of the talk draws, as the app hands them to the dock. */
const drawnBy = (id: string): string[] => {
  const step = acts.flatMap((a) => a.steps).find((x) => x.id === id)!;
  return stepLayers(step.layers ?? [], step.lease || step.aoi_switch ? "lease" : undefined, step.view);
};
const GAUGE = ["q1", "q5", "q8"];
const restricted = (id: string, over: Partial<SuggestOptions> = {}) => suggestQuestions(ALL, opts({ layers: drawnBy(id), restrict: true, ...over })).items.map((s) => s.question.id);

describe("off the Genie step only the questions the map is about are offered", () => {
  test("every question names what it requires, from among its layers", () => {
    for (const q of ALL) {
      expect(q.requires, q.id).toBeDefined();
      expect(q.requires!.every((l) => q.layers!.includes(l)), q.id).toBe(true);
    }
    const q = { id: "a", label: "A", text: "t", shows: "s", typical: "1 s", layers: ["wells"] };
    expect(questionProblems([{ ...q, requires: ["roads"] }], "k").join("|")).toMatch(/requires names "roads", which is not one of its layers/);
    expect(questionProblems([{ ...q, requires: [] }], "k").join("|")).toMatch(/requires is a non-empty list/);
  });

  test("Imagery & slope (imagery, hillshade, slope, the lease's new ground and wells) offers no gauge question, and only questions about those layers", () => {
    const layers = drawnBy("ras-tiles");
    expect(layers).toEqual(expect.arrayContaining(["imagery", "slope", "change", "lease_wells"]));
    expect(layers).not.toContain("gauges");
    const got = restricted("ras-tiles", { opener: "q3", conversation: true });
    expect(got.length).toBeGreaterThan(0);
    for (const id of GAUGE) expect(got).not.toContain(id);
    const drawn = new Set(layers.map((l) => ({ lease_wells: "wells", hillshade: "relief" })[l as "lease_wells"] ?? l));
    for (const id of got) {
      const q = ALL.find((x) => x.id === id)!;
      expect(q.requires!.every((l) => drawn.has(l)), `${id} requires ${q.requires}`).toBe(true);
    }
    expect(chipQuestions(ALL, true, layers).map((q) => q.id).filter((id) => GAUGE.includes(id))).toEqual([]);
    expect(got).not.toContain("q12");
  });

  test("Replay (the watersheds and the gauges) offers the gauge questions, and none about wells or new ground", () => {
    const got = restricted("tel-replay");
    expect(got).toEqual(["q8", "q5", "q1"]);
    expect(chipQuestions(ALL, true, drawnBy("tel-replay")).map((q) => q.id)).toEqual(["q1", "q5", "q8"]);
  });

  test("no general question fills a list off the Genie step: a map with nothing that fits has an empty list", () => {
    const none = suggestQuestions(ALL, opts({ layers: ["viewshed"], restrict: true }));
    expect(none.items).toEqual([]);
    expect(suggestHeader(none)).toBe("General questions about the data");
    expect(NONE_FIT).toBe("No checked question fits this map yet.");
    expect(chipQuestions(ALL, true, ["viewshed"])).toEqual([]);
  });

  test("a layer the legend hides is not drawn: without the gauges there are no gauge questions", () => {
    expect(restricted("tel-replay").length).toBe(3);
    const shown = drawnBy("tel-replay").filter((l) => l !== "gauges");
    expect(suggestQuestions(ALL, opts({ layers: shown, restrict: true })).items).toEqual([]);
  });

  test("a question with no tags is about the basin: it fits only where the counties or the relief are drawn", () => {
    const basin = { layers: undefined, requires: undefined };
    expect(fits(basin, ["wells"])).toBe(false);
    expect(fits(basin, ["relief_basin"])).toBe(true);
    expect(fits(basin, ["counties"])).toBe(true);
  });

  test("the Genie step offers every question, as before", () => {
    expect(chipQuestions(ALL, true).length).toBe(12);
    expect(ids(["relief_basin", "counties", "leases"]).length).toBeGreaterThanOrEqual(3);
  });
});
