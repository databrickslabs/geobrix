// "This step" is the overview of a step: why it matters, the step end to end, the functions it calls (each named from the code the drawer shows, with a docs
// link), and its own look. These tests read the content, the generated sources and the manifest, so none of it can drift.
import { readdirSync, readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import functionsJson from "../generated/functions.json";
import sourcesJson from "../generated/sources.json";
import { TILE_SOURCES, TILE_SOURCES_IN_WORDS } from "../shell/Footer";
import { chipsFor, functionNamesFor } from "../shell/hood";
import { overviewProblems } from "../shell/hoodCard";
import type { FnChip, SourceEntry } from "../shell/sources";
import type { Act, Explainers, Step } from "../shell/types";

const HERE = dirname(fileURLToPath(import.meta.url));
const APP = resolve(HERE, "../../..");
const REPO = resolve(APP, "../../..");
const acts = (parse(readFileSync(resolve(APP, "content/acts.yaml"), "utf8")) as { acts: Act[] }).acts;
const explainers = parse(readFileSync(resolve(APP, "content/explainers.yaml"), "utf8")) as Explainers;
const sources = sourcesJson as Record<string, SourceEntry>;
const chips = functionsJson as Record<string, FnChip>;
const manifest = (JSON.parse(readFileSync(resolve(REPO, "python/geobrix/src/databricks/labs/gbx/manifest/functions.json"), "utf8")) as { functions: { sql_name: string }[] }).functions.map((f) => f.sql_name);
const products = Object.keys((JSON.parse(readFileSync(resolve(APP, "config/product_functions.json"), "utf8")) as { functions: Record<string, string> }).functions);
const steps = acts.flatMap((a) => a.steps).filter((s: Step) => s.kind !== "architecture");
/** A step whose data work calls no function of GeoBrix or of the product, so its overview names none: it reads tables the scale job wrote. */
// A step that calls nothing itself: the scale architecture, and the Sources step, which names where each dataset comes from.
const NO_FUNCTIONS = new Set(["architecture-scale", "reg-sources"]);

describe("the overview of every map and panel step", () => {
  test.each(steps.map((s) => [s.id, s] as const))("%s says why and the step end to end, with figures", (_id, s) => {
    const hood = explainers[s.explainer!]?.hood;
    expect(hood, `${s.id} has a hood`).toBeTruthy();
    expect(overviewProblems(hood as never, s.id)).toEqual([]);
  });

  test.each(steps.filter((s) => !NO_FUNCTIONS.has(s.id)).map((s) => [s.id, s] as const))("%s names at least one function, each with a docs link", (_id, s) => {
    const named = functionNamesFor(s, null, sources);
    expect(named.length, `${s.id} names no function`).toBeGreaterThan(0);
    for (const n of named) expect(chips[n], `${s.id}: ${n} is not a known function`).toBeTruthy();
    expect(chipsFor(named, chips).every((c) => /^https:\/\//.test(c.href))).toBe(true);
  });
});

describe("every function chip is real and links to a page that is there", () => {
  const docs = resolve(REPO, "docs/docs/api");
  const pages = new Map(readdirSync(docs).filter((f) => f.endsWith(".mdx")).map((f) => [f.replace(/\.mdx$/, ""), readFileSync(resolve(docs, f), "utf8")]));

  test("a name is a manifest row, a documented GeoBrix function or a product function", () => {
    for (const c of Object.values(chips)) {
      if (c.side === "geobrix") expect(manifest.includes(c.name) || /gbx_tiles_|gbx_file_/.test(c.name), `${c.name} is in the manifest`).toBe(true);
      else expect(products, `${c.name} is a product function`).toContain(c.name);
    }
  });

  test("a GeoBrix chip links to an anchor of the docs page that has it", () => {
    for (const c of Object.values(chips).filter((x) => x.side === "geobrix")) {
      const m = /geobrix\/docs\/api\/([\w-]+)#([\w-]+)$/.exec(c.href);
      expect(m, `${c.name}: ${c.href}`).toBeTruthy();
      const page = pages.get(m![1]);
      expect(page, `${c.name}: page ${m![1]}`).toBeTruthy();
      // the heading of the function: its text is the anchor (rst_slope), or the anchor is written out ({#gbx_tiles_write})
      expect(page!.split("\n").some((l) => /^#{2,4}\s/.test(l) && (l.includes(`{#${m![2]}}`) || l.replace(/^#+\s+/, "").replace(/`/g, "").trim().toLowerCase().replace(/[^\w\s-]/g, "").replace(/\s+/g, "-") === m![2])), `${c.name}: no heading for #${m![2]} in ${m![1]}`).toBe(true);
    }
  });

  test("a name written by hand in the script is one of those", () => {
    const named = acts.flatMap((a) => a.steps.flatMap((s) => [...(s.functions ?? []), ...(s.drawer ?? []).flatMap((d) => d.functions ?? [])]));
    expect(named.length).toBeGreaterThan(0);
    for (const n of named) expect(chips[n], `${n} is not a known function`).toBeTruthy();
  });
});

describe("how the map reaches its tiles", () => {
  test("the phrase for the tile sources names every source the footer offers, from the one list", () => {
    expect(TILE_SOURCES_IN_WORDS).toBe("the Volume, the warehouse, RT or Lakebase");
    expect(TILE_SOURCES.length).toBe(4);
  });
  test("a step whose map reads tiles says from where with {tile sources}, so all four engines are named and the list cannot drift", () => {
    const tileSteps = steps.filter((s) => (s.layers ?? []).length > 0 && s.id !== "eng-screening" && s.id !== "tel-replay");
    expect(tileSteps.length).toBeGreaterThan(8);
    for (const s of tileSteps) expect(((explainers[s.explainer!].hood as { flow?: { reaches?: string } }).flow?.reaches ?? ""), `${s.id}: reaches`).toContain("{tile sources}");
    // And no step names some of the engines by hand.
    for (const s of steps) expect(((explainers[s.explainer!].hood as { flow?: { reaches?: string } }).flow?.reaches ?? "").replace("{tile sources}", ""), `${s.id}: a hand-written engine list`).not.toMatch(/the Volume, |Volume archive, or|or from the warehouse/);
  });
});
