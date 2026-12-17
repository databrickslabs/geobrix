// Whether a suggested question fits the map it is offered on (agent/fit.ts, content/subjects.json): the questions the dev vetting kept before these rules, step by step, and
// fresh ideas, which are screened the same way. The pre-show vetting applies the same rules (lakeflow tests/test_genie_recommends.py has the same cases).
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { anchorTime, fitQuestion, offMap, shownTags, SUBJECTS, subjectsIn, type MapShows } from "../agent/fit";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { cleanQuestion } from "../agent/aliases";
import { acts } from "../data";
import { stepLayers } from "../map/layers";
import type { GenieAnswer } from "../queries/genie";

const steps = acts.flatMap((a) => a.steps);
/** What a step shows, as the dock is given it (the layers it draws, with a lease's contents; its lease; the Genie step is the full menu). */
const showsOf = (id: string): MapShows => {
  const s = steps.find((x) => x.id === id)!;
  return { layers: stepLayers(s.layers ?? [], s.lease, s.view), lease: s.aoi_switch ? "both" : s.lease, full: id === "agent-genie" };
};
const CELLS = "Which lease-sized cells in the Loving and Ward screening area have the highest number of active wells and pipeline kilometers?";

describe("the questions the dev vetting kept, by what each map shows", () => {
  test.each([
    ["ras-change", CELLS, "names cells, which this map does not show"],
    ["ras-micro", CELLS, "names cells, which this map does not show"],
    ["reg-zoom", "How many wells are located on public and trust land within the Lease A area on the Texas-New Mexico line?", "names Lease A, which this map does not show"],
    ["reg-zoom", "How many new well pads without wells within 100 meters have been created on public and trust land in Lease B since 2012?", "names Lease B, which this map does not show"],
  ])("%s: %s is off the map", (id, q, why) => {
    expect(offMap(q, shownTags(showsOf(id)))).toBe(why);
    expect(fitQuestion(q, showsOf(id))).toBeNull();
  });

  test.each([
    ["agent-genie", "What is the total pipeline length in kilometers within the Loving and Ward screening area?"],
    ["ras-change", "How many new pads on Lease A have no well within 100 m of them?"],
    ["ras-micro", "How many wells are inside Lease A?"],
    ["reg-zoom", "How many wells sit on BLM land?"],
    ["tel-replay", "How many stream gauges are in the Pecos River basin?"],
  ])("%s fits: %s", (id, q) => {
    expect(offMap(q, shownTags(showsOf(id)))).toBeNull();
    expect(fitQuestion(q, showsOf(id))).toBe(q);
  });

  test("a step shows its layers, its lease's contents and its lease; the Genie step shows everything; a switch shows both leases", () => {
    const change = shownTags(showsOf("ras-change"));
    expect([...change]).toEqual(expect.arrayContaining(["change", "wells", "pipelines", "imagery", "lease_a"]));
    expect(change.has("lease_b")).toBe(false);
    expect(change.has("screening")).toBe(false);
    expect([...shownTags(showsOf("reg-zoom"))].sort()).toEqual(["roads", "surface", "wells"]);
    expect([...shownTags(showsOf("agent-genie"))].sort()).toEqual(Object.keys(SUBJECTS.words).sort());
    expect(shownTags(showsOf("ras-tiles")).has("lease_a") && shownTags(showsOf("ras-tiles")).has("lease_b")).toBe(true);
    expect(offMap(CELLS, shownTags({ layers: ["screening", "pipelines", "wells"] }))).toBeNull();
    expect(offMap("What is the sky like today?", shownTags(showsOf("reg-zoom")))).toBe("names nothing this map shows");
  });

  test("the words of the subjects", () => {
    expect([...subjectsIn("How many new pads are near a well?")].sort()).toEqual(["change", "wells"]);
    expect(subjectsIn("lease-sized things").size).toBe(0);
  });
});

describe("a time phrase that means nothing on the map", () => {
  test.each([
    ["What is the total disturbed acreage in Lease A since the last NAIP flight?", "What is the total disturbed acreage in Lease A since 2012?"],
    ["How many new pads were cleared in the last five years?", "How many new pads were cleared since 2012?"],
    ["How many new pads have been created since 2012?", "How many new pads have been created since 2012?"],
    ["How many wells were drilled in 1987?", "How many wells were drilled in 1987?"],
  ])("%s", (q, fixed) => {
    expect(anchorTime(q)).toBe(fixed);
  });
  test("drops a question that is not about new ground", () => {
    expect(anchorTime("How many wells were added since the last flight?")).toBeNull();
    expect(anchorTime("Which gauges have fallen in the last 3 years?")).toBeNull();
  });
});

describe("fresh ideas", () => {
  beforeEach(() => resetAgent());
  afterEach(() => resetAgent());
  const answer = (qs: string[]): (() => Promise<GenieAnswer>) => async () => ({ sql: null, text: "", columns: [], rows: [], suggestedQuestions: qs }) as unknown as GenieAnswer;

  test("are screened by the map before they are kept: off the map or an unfixable time phrase drops them, a vague time phrase on new ground is fixed", async () => {
    const asked = [CELLS, "How many new pads on Lease A (hero) since the last NAIP flight?", "How many wells are in Lease B?", "How many new pads have no well within 100 m?"];
    await genieDock.askFresh("ras-change", "p", answer(asked) as never, (q) => fitQuestion(q, showsOf("ras-change")));
    expect(genieDock.get().fresh.questions).toEqual(["How many new pads on Lease A since 2012?", "How many new pads have no well within 100 m?"]);
  });

  test("the Genie step keeps what fits the full menu, with the names of the app", async () => {
    await genieDock.askFresh("agent-genie", "p", answer([CELLS, "How many wells are in the Lease B: Pecos breaks area?"]) as never, (q) => fitQuestion(q, showsOf("agent-genie")));
    expect(genieDock.get().fresh.questions).toEqual([CELLS, "How many wells are in Lease B?"]);
  });

  test("the long labels of the switch are the short names", () => {
    expect(cleanQuestion("on the Lease B: Pecos breaks area since 2012")).toBe("on Lease B since 2012");
    expect(cleanQuestion("Lease A: basin floor has 9 pads")).toBe("Lease A has 9 pads");
  });
});
