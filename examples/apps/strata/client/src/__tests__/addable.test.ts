// The layers the + Layers panel offers: every key is a layer the map can draw, every layer left out says why, each group has layers, and the panel's rows
// read the step's own switches (the hidden state) for the layers it draws.
import { describe, expect, test } from "vitest";
import { ADDABLE, ADDABLE_GROUPS, availableIds, chooseRow, deckOnly, expandAdded, NOT_OFFERED, panelGroups, TERRAIN_NOTE } from "../map/addable";
import { LAYER_DEFS, LAYER_LABELS } from "../map/layers";

describe("the catalog", () => {
  test("every offered key is a layer of the map, offered once", () => {
    const ids = ADDABLE.map((l) => l.id);
    for (const id of ids) expect(LAYER_DEFS[id], id).toBeDefined();
    expect(new Set(ids).size).toBe(ids.length);
  });

  test("every layer the map has is offered, comes with another, or is left out with a reason", () => {
    const withAnother = new Set(ADDABLE.flatMap((l) => l.also ?? []));
    for (const id of Object.keys(LAYER_DEFS)) {
      const offered = ADDABLE.some((l) => l.id === id);
      const reason = NOT_OFFERED[id];
      expect(offered || withAnother.has(id) || !!reason, `${id} is neither offered nor explained`).toBe(true);
      if (offered) expect(reason, `${id} is offered and left out`).toBeUndefined();
    }
  });

  test("a layer left out has a reason of a sentence, and is a layer of the map", () => {
    for (const [id, why] of Object.entries(NOT_OFFERED)) {
      expect(LAYER_DEFS[id], id).toBeDefined();
      expect(why.length, id).toBeGreaterThan(20);
    }
  });

  test("the layers that cannot draw outside their step are left out", () => {
    for (const id of ["naip2012", "terrain", "viewshed_pad", "answer", "wells_dim", "pipelines_dim", "lease_wells"]) expect(NOT_OFFERED[id], id).toBeTruthy();
  });

  test("each group has layers, and every layer has a legend title", () => {
    expect(ADDABLE_GROUPS.length).toBeGreaterThan(0);
    for (const g of ADDABLE_GROUPS) {
      expect(g.layers.length, g.title).toBeGreaterThan(0);
      for (const l of g.layers) expect(LAYER_LABELS[l.id], l.id).toBeTruthy();
    }
  });

  test("a layer that covers part of the basin says where", () => {
    const note = (id: string) => ADDABLE.find((l) => l.id === id)?.note ?? "";
    expect(note("rgb_2012")).toMatch(/Lease A/);
    expect(note("viewshed")).toMatch(/Lease B/);
    expect(note("emit_plumes")).toMatch(/EMIT/);
    expect(note("screening")).toMatch(/scale tier/);
    expect(note("change_aoi_s")).toMatch(/counties/);
    expect(note("wells")).toBe("");
  });
});

describe("what a choice puts on the map", () => {
  test("the photo of the lease windows comes with the photo of the two counties, as a step's does", () => {
    expect(expandAdded(["imagery"])).toEqual(["imagery", "imagery_aoi_s"]);
    expect(expandAdded(["wells", "roads"])).toEqual(["wells", "roads"]);
  });

  test("the layers that draw on the deck are the ones the 3D terrain cannot show", () => {
    expect(deckOnly("counties")).toBe(true);
    expect(deckOnly("screening")).toBe(true);
    expect(deckOnly("wells")).toBe(false);
    expect(deckOnly("roads")).toBe(false);
    expect(TERRAIN_NOTE).toMatch(/3D terrain/);
  });
});

describe("what is available", () => {
  const tilesets = { vector_basin: {}, naip: {}, viewshed: {} };
  test("a tile layer is there when its archive is, a data layer when its data is", () => {
    const set = availableIds(tilesets, { cells: [], scaleChange: null, plumeAssets: null });
    expect(set.has("wells")).toBe(true);
    expect(set.has("viewshed")).toBe(true);
    expect(set.has("hillshade")).toBe(false);
    expect(set.has("screening")).toBe(false);
    expect(set.has("counties")).toBe(false);
    expect(set.has("emit_assets")).toBe(false);
    const withData = availableIds(tilesets, { cells: [{} as never], scaleChange: { rings: [], counties: [], dots: [] }, plumeAssets: {} as never });
    expect(withData.has("screening")).toBe(true);
    expect(withData.has("counties")).toBe(true);
    expect(withData.has("emit_assets")).toBe(true);
  });
});

describe("the panel's rows", () => {
  const rows = (o: Partial<Parameters<typeof panelGroups>[0]> = {}) =>
    panelGroups({ own: ["surface", "roads"], hidden: [], added: [], available: null, terrain: false, ...o }).flatMap((g) => g.rows);
  const row = (id: string, o?: Parameters<typeof rows>[0]) => rows(o).find((r) => r.id === id)!;

  test("the step's layers are checked, the others are not", () => {
    expect(row("surface").checked).toBe(true);
    expect(row("roads").checked).toBe(true);
    expect(row("wells").checked).toBe(false);
    expect(row("watersheds").checked).toBe(false);
  });

  test("a step's layer switched off in the legend is unchecked: the one source is the hidden state", () => {
    expect(row("roads", { hidden: ["roads"] }).checked).toBe(false);
    expect(row("roads", { hidden: ["roads"] }).own).toBe(true);
  });

  test("an added layer is checked, and is not the step's own", () => {
    expect(row("wells", { added: ["wells"] }).checked).toBe(true);
    expect(row("wells", { added: ["wells"] }).own).toBe(false);
  });

  test("an added layer switched off in the legend is unchecked, and still added", () => {
    const r = row("wells", { added: ["wells"], hidden: ["wells"] });
    expect(r.checked).toBe(false);
    expect(r.added).toBe(true);
  });

  test("a layer with no data here is left out, unless the step draws it or it was added", () => {
    const set = new Set(["wells"]);
    const ids = rows({ available: set, own: ["surface"] }).map((r) => r.id);
    expect(ids).toContain("wells");
    expect(ids).toContain("surface");
    expect(ids).not.toContain("hillshade");
    expect(rows({ available: set, own: [], added: ["hillshade"] }).map((r) => r.id)).toContain("hillshade");
  });

  test("a group with no layer to offer is not listed", () => {
    const groups = panelGroups({ own: [], hidden: [], added: [], available: new Set(["wells"]), terrain: false });
    expect(groups.map((g) => g.title)).toEqual(["Infrastructure"]);
  });

  test("over the 3D terrain a deck layer is disabled with the note, the others are not", () => {
    expect(row("counties", { terrain: true }).disabled).toBe(TERRAIN_NOTE);
    expect(row("screening", { terrain: true }).disabled).toBe(TERRAIN_NOTE);
    expect(row("wells", { terrain: true }).disabled).toBeUndefined();
    expect(row("counties", { terrain: false }).disabled).toBeUndefined();
  });

  test("a layer that is the step's own is never disabled", () => {
    expect(row("counties", { terrain: true, own: ["counties"] }).disabled).toBeUndefined();
  });

  test("a step's variant of the wells stands for the wells: the Wells row is checked and says how the step draws them", () => {
    expect(row("wells", { own: ["wells_dim"] })).toMatchObject({ checked: true, own: true, added: false, note: "dimmed on this step" });
    expect(row("wells", { own: ["lease_wells"] })).toMatchObject({ checked: true, own: true, note: "this lease's" });
    // The variant is not a row of its own.
    expect(rows({ own: ["wells_dim"] }).map((r) => r.id)).not.toContain("wells_dim");
  });

  test("the variant switched off in the legend leaves the Wells row unchecked, and keeps its note", () => {
    expect(row("wells", { own: ["wells_dim"], hidden: ["wells_dim"] })).toMatchObject({ checked: false, own: true, note: "dimmed on this step" });
  });

  test("wells added beside the variant are checked while either is shown", () => {
    expect(row("wells", { own: ["wells_dim"], added: ["wells"], hidden: ["wells_dim"] }).checked).toBe(true);
    expect(row("wells", { own: ["wells_dim"], added: ["wells"], hidden: ["wells_dim", "wells"] }).checked).toBe(false);
  });

  test("the quiet pipelines of the Genie step stand for the Pipelines row the same way", () => {
    expect(row("pipelines", { own: ["pipelines_dim"] })).toMatchObject({ checked: true, own: true, note: "dimmed on this step" });
    expect(rows({ own: ["pipelines_dim"] }).map((r) => r.id)).not.toContain("pipelines_dim");
    expect(chooseRow("pipelines", { own: ["pipelines_dim"], hidden: [], added: [] })).toEqual({ hide: ["pipelines_dim"], show: [], drop: [], add: [] });
  });

  test("a step with the wells themselves keeps the Wells row as it was", () => {
    expect(row("wells", { own: ["wells"] })).toMatchObject({ checked: true, own: true });
    expect(row("wells", { own: ["wells"] }).note).toBeUndefined();
  });
});

describe("a check on the panel's row", () => {
  const base = { own: ["wells_dim", "pipelines"], hidden: [] as string[], added: [] as string[] };
  test("unchecking the Wells row of a step with a variant hides the variant; checking it brings the step's variant back", () => {
    const off = chooseRow("wells", base);
    expect(off).toEqual({ hide: ["wells_dim"], show: [], drop: [], add: [] });
    expect(chooseRow("wells", { ...base, hidden: ["wells_dim"] })).toEqual({ hide: [], show: ["wells_dim"], drop: [], add: [] });
  });
  test("with wells added too, unchecking takes both off the map", () => {
    expect(chooseRow("wells", { ...base, added: ["wells"] })).toEqual({ hide: ["wells_dim"], show: [], drop: ["wells"], add: [] });
  });
  test("a step's own layer toggles its legend switch; another layer is added, then switched, then dropped", () => {
    expect(chooseRow("pipelines", base)).toEqual({ hide: ["pipelines"], show: [], drop: [], add: [] });
    expect(chooseRow("pipelines", { ...base, hidden: ["pipelines"] })).toEqual({ hide: [], show: ["pipelines"], drop: [], add: [] });
    expect(chooseRow("roads", base)).toEqual({ hide: [], show: [], drop: [], add: ["roads"] });
    expect(chooseRow("roads", { ...base, added: ["roads"], hidden: ["roads"] })).toEqual({ hide: [], show: ["roads"], drop: [], add: [] });
    expect(chooseRow("roads", { ...base, added: ["roads"] })).toEqual({ hide: [], show: [], drop: ["roads"], add: [] });
  });
});

// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// What a question of the Genie Agent turns on.

import { subjectsIn } from "../agent/fit";
import { planNeeds, SUBJECT_LAYER, type PlanInput } from "../map/addable";

const plan = (o: Partial<PlanInput> & { question?: string }) => {
  const own = o.own ?? [];
  const added = o.added ?? [];
  const hidden = o.hidden ?? [];
  const input: PlanInput = { tags: o.question ? [...subjectsIn(o.question)] : (o.tags ?? []), layers: o.layers ?? [], own, hidden, added, lease: o.lease, terrain: o.terrain ?? false, unavailable: o.unavailable ?? [], zoom: o.zoom };
  return planNeeds(input);
};

describe("a question's subjects are layers", () => {
  test("every subject of the word tables that the map can draw has a layer of the catalog", () => {
    for (const [tag, id] of Object.entries(SUBJECT_LAYER)) expect(ADDABLE.some((l) => l.id === id), `${tag} -> ${id}`).toBe(true);
  });

  test("falling gauges turn on the gauges", () => {
    expect(plan({ question: "Which gauges are falling?", own: ["surface"] })).toMatchObject({ add: ["gauges"], show: [] });
  });

  test("wells within 1 km of a pipeline turn on the wells and the pipelines", () => {
    expect(plan({ question: "Which wells are within 1 km of a pipeline?", own: ["surface"] }).add).toEqual(["wells", "pipelines"]);
  });

  test("watersheds turn on the watersheds", () => {
    expect(plan({ question: "Which watersheds hold the most wells?", own: ["wells"] })).toMatchObject({ add: ["watersheds"], show: [] });
  });

  test("a subject the map already shows turns nothing on: the wells of the lease are the wells", () => {
    expect(plan({ question: "Which wells are active?", own: ["lease_wells", "imagery"] })).toEqual({ show: [], add: [], skipped: [] });
  });

  test("a layer the step owns and has switched off is switched back on, not added again", () => {
    expect(plan({ question: "Which wells are active?", own: ["lease_wells"], hidden: ["lease_wells"] })).toEqual({ show: ["lease_wells"], add: [], skipped: [] });
    expect(plan({ question: "Which gauges are falling?", own: [], added: ["gauges"], hidden: ["gauges"] })).toEqual({ show: ["gauges"], add: [], skipped: [] });
  });

  test("the layer itself switched off is switched on, though the wells of the lease are shown", () => {
    expect(plan({ question: "Which wells are active?", own: ["wells", "lease_wells"], hidden: ["wells"] })).toEqual({ show: ["wells"], add: [], skipped: [] });
  });

  test("the dimmed wells of the Genie step stand for the wells in a question, and not in an answer, whose ids need the wells themselves", () => {
    expect(plan({ question: "Which wells are active?", own: ["relief_basin", "wells_dim"] })).toEqual({ show: [], add: [], skipped: [] });
    expect(plan({ layers: ["wells"], own: ["relief_basin", "wells_dim"] })).toMatchObject({ add: ["wells"] });
  });

  test("the quiet pipelines of the Genie step do not stand for the pipelines in a question: it brings them at full strength, over the quiet ones", () => {
    const own = ["relief_basin", "wells_dim", "pipelines_dim"];
    expect(plan({ question: "Which pipelines are here?", own })).toMatchObject({ add: ["pipelines"], show: [] });
    expect(plan({ question: "Which wells are active?", own })).toEqual({ show: [], add: [], skipped: [] });
    // Already brought: not added again.
    expect(plan({ question: "Which pipelines are here?", own, added: ["pipelines"] })).toEqual({ show: [], add: [], skipped: [] });
  });

  test("an answer's layer that tells its features apart only from a closer zoom is not added from further out", () => {
    expect(plan({ layers: ["change"], zoom: 9.4 }).add).toEqual([]);
    expect(plan({ layers: ["change"], zoom: 12 }).add).toEqual(["change"]);
    expect(plan({ layers: ["watersheds"], zoom: 10 }).add).toEqual([]);
    expect(plan({ layers: ["wells"], zoom: 9.4 }).add).toEqual(["wells"]);
    // a question's subject is added at any zoom: its legend row says from where it draws
    expect(plan({ question: "Where has new ground been cleared?", zoom: 9.4 }).add).toEqual(["change"]);
  });

  test("a question about nothing the map draws turns nothing on", () => {
    expect(plan({ question: "How many are there?" })).toEqual({ show: [], add: [], skipped: [] });
  });

  test("a layer whose data does not cover the area of the step is not added", () => {
    expect(plan({ question: "Which ground can the viewshed see?", lease: "hero" }).add).toEqual([]);
    expect(plan({ question: "Which ground can the viewshed see?", lease: "escarpment" }).add).toEqual(["viewshed"]);
    expect(plan({ question: "Which ground can the viewshed see?", lease: "both" }).add).toEqual(["viewshed"]);
    expect(plan({ question: "Which ground can the viewshed see?" }).add).toEqual(["viewshed"]);
    expect(plan({ layers: ["rgb_2024"], lease: "escarpment" }).add).toEqual([]);
    expect(plan({ layers: ["rgb_2024"], lease: "hero" }).add).toEqual(["rgb_2024"]);
  });

  test("a layer the step cannot read is not added, and says nothing", () => {
    expect(plan({ question: "Which gauges are falling?", unavailable: ["gauges"] })).toEqual({ show: [], add: [], skipped: [] });
  });

  test("over the 3D terrain a layer drawn on the deck is not added, and the plan says why", () => {
    const p = plan({ question: "Which gauges are falling near the wells?", terrain: true });
    expect(p.add).toEqual(["wells"]);
    expect(p.skipped).toEqual([{ id: "gauges", why: TERRAIN_NOTE }]);
  });

  test("the layers an answer needs are turned on the same way", () => {
    expect(plan({ layers: ["wells"] })).toMatchObject({ add: ["wells"] });
    expect(plan({ layers: ["wells"], own: ["lease_wells"] })).toMatchObject({ add: [] });
    expect(plan({ layers: ["watersheds"], own: ["watersheds"], hidden: ["watersheds"] })).toMatchObject({ show: ["watersheds"], add: [] });
  });
});
