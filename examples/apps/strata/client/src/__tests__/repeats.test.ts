// A fresh idea that repeats what the dock already offers on a step (the curated chips, the vetted Genie recommends, the follow-up) is not shown: by its text, by the
// words that carry its meaning, or by what it asks for (a figure of a chip, the table family of a chip). The pre-show's vetting applies the same words to a suggestion
// (lakeflow `verify/genie_recommends.py`, repeat_of and meaning_repeat), and a test there keeps the word tables equal to content/similarity.json.
import { describe, expect, test } from "vitest";
import { contentWords, meaningRepeat, normalised, repeatedOffer, repeatsOffered, similarity } from "../agent/repeats";
import { chipQuestions } from "../agent/questions";
import { acts, explainers, figureTable } from "../data";
import { stepLayers } from "../map/layers";

const ALL = explainers["agent-genie"].questions!;
const step = acts.flatMap((a) => a.steps).find((s) => s.id === "ras-change")!;
const layers = stepLayers(step.layers ?? [], step.lease, step.view);
const chips = chipQuestions(ALL, true, layers, step.answers);
const followup = explainers["agent-genie"].followup!.prompt.replace("{lease}", "Lease A");

// The three ideas of the report, on `#raster/change`, and what the dock offered there.
const VETTED = [
  "What is the distribution of wells by status on Lease A?",
  "Which NAIP imagery vintages are available for Lease A, and what are their resolutions and extents?",
];
const IDEAS = {
  vetted: "What is the distribution of wells by status on Lease A?",
  nearVetted: "Which NAIP imagery vintages cover Lease A, and what are their resolutions and coverage extents?",
  followup: "What are the top five new ground patches on Lease A, and their distances to the nearest pipeline?",
  fresh: "How many pipelines cross Lease A, and how long is each one?",
};
const offered = { texts: [...chips.map((q) => q.text), ...VETTED, followup], chips, figures: figureTable };

describe("a fresh idea that repeats what the dock offers", () => {
  test("the text is compared as words: case, punctuation and spacing do not make a question new", () => {
    expect(normalised("  What is the distribution of WELLS by status, on Lease A? ")).toBe("what is the distribution of wells by status on lease a");
    expect(repeatedOffer("what is the distribution of wells by status on lease a", VETTED)).toBe(VETTED[0]);
  });

  test("the words that carry the meaning are compared: a light stem, synonyms joined, places and stop words out", () => {
    expect([...contentWords("Which new ground patches have no well?")].sort()).toEqual(["new", "no", "pad", "well"]);
    expect(contentWords("New pads on Lease A")).toEqual(contentWords("The new patches on Lease A"));
    const [shared, containment] = similarity(IDEAS.nearVetted, VETTED[1]);
    expect(shared).toBeGreaterThanOrEqual(3);
    expect(containment).toBeGreaterThanOrEqual(0.6);
  });

  test.each([
    ["a vetted duplicate", IDEAS.vetted, VETTED[0]],
    ["a near-duplicate of a vetted chip", IDEAS.nearVetted, VETTED[1]],
    ["the follow-up", IDEAS.followup, followup],
  ])("%s is dropped", (_, idea, of) => {
    expect(repeatsOffered(idea, offered)).toBe(of);
  });

  test("a question about something else is kept", () => {
    expect(repeatsOffered(IDEAS.fresh, offered)).toBeNull();
    expect(repeatsOffered("How many wells on Lease A were drilled after 2015?", offered)).toBeNull();
  });

  test("a question that asks for a figure of a chip is a repeat of that chip, and so is one that names the whole table family of a chip", () => {
    const q3 = chips.find((q) => q.id === "q3")!;
    expect(meaningRepeat("How many new ground patches on Lease A have no well on them yet?", chips, figureTable)).toBe(q3.text);
    // exactly the layers of q3 (new ground, wells, pipelines), whatever its wording
    expect(meaningRepeat("Show the wells, the pipelines and the new ground of Lease A in one table", chips, figureTable)).toBe(q3.text);
    expect(meaningRepeat("How many wells are on Lease A?", chips, figureTable)).toBeNull();
    expect(meaningRepeat("Which pipelines pass through Lease A?", chips, figureTable)).toBeNull();
  });
});
