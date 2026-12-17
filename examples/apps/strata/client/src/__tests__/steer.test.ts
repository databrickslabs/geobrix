// The steered ask for ideas: what the prompt tells Genie not to suggest (the chips the app already asks, the figures the map shows) and what the questions must be about.
// The pre-show's vetting says the same words (lakeflow tests/test_genie_recommends.py has the same golden prompt).
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { fitQuestion, type MapShows } from "../agent/fit";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { freshPrompts, recommendAltPrompt, recommendPrompt, steerOf, steerText, titlesOf, type Steer } from "../agent/recommends";
import { acts, explainers } from "../data";
import { stepLayers } from "../map/layers";
import type { GenieAnswer } from "../queries/genie";

const ALL = explainers["agent-genie"].questions!;
const steps = acts.flatMap((a) => a.steps);
const stepOf = (id: string) => steps.find((s) => s.id === id)!;
const layersOf = (id: string) => stepLayers(stepOf(id).layers ?? [], stepOf(id).lease, stepOf(id).view);
const steerFor = (id: string): Steer => steerOf({ answers: stepOf(id).answers, lease: stepOf(id).aoi_switch ? "both" : stepOf(id).lease }, layersOf(id), ALL, id === "agent-genie");

/** The same string as STEER_RAS_CHANGE of the vetting's tests: the two sides ask Genie in the same words. */
const GOLDEN =
  "This map shows Imagery, Older flight and New ground over Lease A, the basin floor. Suggest three specific questions, naming places or numbers, each answerable with one query. " +
  "Every question must be about new ground, wells, pipelines and imagery, on Lease A. " +
  "Don't suggest these, the app already asks them: New ground, no well yet; Follow-up: farthest pad; Close to a pipeline, far from roads; Ten highest wells. " +
  "Don't ask for these, the map shows them: new disturbance acres; new pads; pads without well. " +
  "Use these names where they apply: Lease A, Lease B and the Loving and Ward screening area.";

describe("the steer of a map", () => {
  test("is what the questions must be about, the chips the app already asks and the figures the card shows", () => {
    const s = steerFor("ras-change");
    expect(s.subjects).toEqual(["new ground", "wells", "pipelines", "imagery"]);
    expect(s.lease).toBe("Lease A");
    expect(s.shown).toEqual(["new disturbance acres", "new pads", "pads without well"]);
    expect(s.asked).toEqual(["New ground, no well yet", "Follow-up: farthest pad", "Close to a pipeline, far from roads", "Ten highest wells"]);
    expect(steerFor("tel-replay").asked).toEqual(["2 km circle at a gauge", "Steep wells, falling gauges", "Falling gauges"]);
    expect(steerFor("reg-zoom").asked).toEqual(["Trust land against federal", "Ten highest wells"]);
  });

  test("the prompt is the same words as the pre-show's", () => {
    const titles = ["Imagery", "Older flight", "New ground"];
    expect(recommendPrompt(titles, "Lease A, the basin floor", steerFor("ras-change"))).toBe(GOLDEN);
  });

  test("the Genie step names no subjects, lists the first four chips, and a switch of the lease names none", () => {
    const g = steerFor("agent-genie");
    expect(g.subjects).toEqual([]);
    expect(g.asked).toHaveLength(4);
    expect(steerText(g)).not.toContain("Every question must be about");
    expect(steerFor("ras-tiles").lease).toBeNull();
  });

  test("every prompt of every map step is short and never says near", () => {
    for (const s of steps.filter((x) => x.kind === "map" || x.over_map)) {
      const steer = steerFor(s.id);
      const titles = titlesOf(layersOf(s.id).filter((l) => l !== "answer"));
      for (const p of [recommendPrompt(titles, undefined, steer), recommendAltPrompt(titles, undefined, steer)]) {
        expect(p.split(/\s+/).length, s.id).toBeLessThanOrEqual(120);
        expect(p, s.id).not.toMatch(/\bnear\b/i);
      }
    }
  });

  test("the asks for fresh ideas are the steered words and the same in other words, two at most", () => {
    const steer = steerFor("ras-change");
    const ps = freshPrompts(layersOf("ras-change"), null, steer);
    expect(ps).toHaveLength(2);
    expect(ps[0]).toContain("Don't suggest these, the app already asks them: ");
    expect(ps[0]).toContain("Don't ask for these, the map shows them: new disturbance acres");
    expect(ps[1]).toContain("What are three specific data questions");
    expect(ps[1]).toContain("Every question must be about new ground");
  });
});

describe("fresh ideas ask once more only when none of the first fits the map", () => {
  beforeEach(() => resetAgent());
  afterEach(() => resetAgent());
  const shows: MapShows = { layers: layersOf("ras-change"), lease: "hero" };
  const fit = (q: string) => fitQuestion(q, shows);
  const answer = (qs: string[]) => ({ sql: null, text: "", columns: [], rows: [], suggestedQuestions: qs }) as unknown as GenieAnswer;

  test("a first ask with nothing that fits is followed by one more, in other words, and no more", async () => {
    const replies = [answer(["How many lease-sized cells are in Loving and Ward?"]), answer(["How many new pads on Lease A have no well within 100 m?"]), answer(["never asked"])];
    const asked: string[] = [];
    const ask = async (q: string) => (asked.push(q), replies.shift()!);
    await genieDock.askFresh("ras-change", freshPrompts(shows.layers, null, steerFor("ras-change")), ask as never, fit);
    expect(asked).toHaveLength(2);
    expect(genieDock.get().fresh.questions).toEqual(["How many new pads on Lease A have no well within 100 m?"]);
  });

  test("a first ask with an idea that fits is the only one", async () => {
    const asked: string[] = [];
    const ask = async (q: string) => (asked.push(q), answer(["How many wells are inside Lease A?"]));
    await genieDock.askFresh("ras-change", freshPrompts(shows.layers, null, steerFor("ras-change")), ask as never, fit);
    expect(asked).toHaveLength(1);
  });

  test("two asks with nothing that fits end with none", async () => {
    const asked: string[] = [];
    const ask = async (q: string) => (asked.push(q), answer(["How many lease-sized cells are in Loving and Ward?"]));
    await genieDock.askFresh("ras-change", freshPrompts(shows.layers, null, steerFor("ras-change")), ask as never, fit);
    expect(asked).toHaveLength(2);
    expect(genieDock.get().fresh).toMatchObject({ phase: "done", questions: [] });
  });
});
