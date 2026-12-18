// @vitest-environment jsdom
// The serving-schema drawing, its drawer cards and its DDL are all read from content/serving_schema.json (scripts/schema_from_dev.py reads that from the
// workspace). These tests fail when any of them drifts from it, and when the JSON drifts from what the serving task builds.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { byName, FULL_SCHEMA_HASH, NATIVE_SHOWN, schema, ServingSchema, ServingSchemaShort, shownNative, signature } from "../diagrams/ServingSchema";
import { resolveHash } from "../shell/hash";
import sources from "../generated/sources.json";
import { sourceKey } from "../../../scripts/extract_sources.mjs";
import type { ActsFile } from "../shell/types";

const HERE = dirname(fileURLToPath(import.meta.url));
const APP = resolve(HERE, "../../..");
const REPO = resolve(APP, "../../..");
const acts = (parse(readFileSync(resolve(APP, "content/acts.yaml"), "utf8")) as ActsFile).acts;
const ddl = readFileSync(resolve(APP, "content/serving_ddl.sql"), "utf8");
const serving = readFileSync(resolve(REPO, "examples/notebooks/strata/lakeflow/serving/_serving.py"), "utf8");

function draw(reveal: number, short = false): Element {
  const host = document.createElement("div");
  host.innerHTML = renderToStaticMarkup(createElement(short ? ServingSchemaShort : ServingSchema, { reveal, reveals: short ? 1 : 3 }));
  return host;
}

/** `NAME = [ "a", "b" ]` of the serving task, as a list of its quoted names. */
function pyList(name: string): string[] {
  const m = new RegExp(`^${name} = \\[([\\s\\S]*?)\\]`, "m").exec(serving);
  expect(m, `${name} in _serving.py`).toBeTruthy();
  return [...m![1].matchAll(/"([\w]+)"/g)].map((x) => x[1]);
}

describe("the schema file", () => {
  test("holds real columns: every table has some, and nothing in it names a person or a path outside the volume", () => {
    for (const t of schema.tables) expect(t.columns.length, t.name).toBeGreaterThan(0);
    for (const f of schema.functions) expect(f.name).toBeTruthy();
    const text = readFileSync(resolve(APP, "content/serving_schema.json"), "utf8");
    expect(text).not.toMatch(/@databricks\.com|\/Users\/|https?:\/\//);
    expect(schema.read).toMatch(/^\d{4}-\d\d-\d\d$/);
  });

  test("follows what the serving task builds: the RT tables and functions, the synced tables, the Postgres tables", () => {
    const rt = pyList("RT_TABLES");
    const drawn = schema.tables.filter((t) => t.group !== "lakebase_source");
    for (const t of schema.tables.filter((x) => x.engines.includes("rt"))) expect(rt, `${t.name} is read by RT`).toContain(t.name);
    for (const n of rt.filter((n) => schema.tables.some((t) => t.name === n))) expect(byName(n).engines, n).toContain("rt");
    expect(drawn.length).toBeGreaterThan(10);
    const rtFns = pyList("RT_FUNCTIONS");
    expect(schema.functions.filter((f) => f.engines.includes("rt")).map((f) => f.name).sort()).toEqual([...rtFns].sort());
    const synced = [...serving.matchAll(/^ {4}"(\w+_sync)": \{$/gm)].map((m) => m[1]);
    expect(schema.lakebase.synced.map((g) => g.synced)).toEqual(synced);
    for (const g of schema.lakebase.synced) {
      expect(byName(g.source).columns.map((c) => c.name), g.synced).toContain(g.key);
      expect(byName(g.source).engines).toContain("lakebase");
    }
    const native = pyList("PG_WRITE");
    expect(schema.lakebase.native.map((t) => t.name)).toEqual(native);
    expect(serving).toContain("CREATE EXTENSION IF NOT EXISTS postgis");
    const names = pyList("FUNCTIONS");
    for (const n of names) expect(schema.functions.map((f) => f.name), n).toContain(n);
  });

  test("the keys it names are columns of the table", () => {
    for (const t of schema.tables) for (const k of t.keys) expect(t.columns.map((c) => c.name), `${t.name}.${k}`).toContain(k);
    for (const t of schema.lakebase.native) for (const k of t.keys) expect(t.columns.map((c) => c.name)).toContain(k);
  });
});

describe("the drawing", () => {
  const targets = (dom: Element) => [...dom.querySelectorAll("[data-target]")].map((g) => g.getAttribute("data-target")!);

  test("the band holds every table of the schema, each with its column count and its keys", () => {
    const dom = draw(2);
    for (const t of schema.tables) {
      const g = dom.querySelector(`g[data-table="${t.name}"]`);
      expect(g, t.name).toBeTruthy();
      expect(g!.getAttribute("data-target"), t.name).toBe(`schema-${t.name}`);
      expect(g!.textContent, t.name).toContain(`${t.columns.length} columns`);
      for (const k of t.keys) expect(g!.textContent, `${t.name}.${k}`).toContain(k);
    }
    expect(dom.textContent).toContain(`${schema.schema} · one governed copy · ${schema.tables.length} tables and views, ${schema.functions.length} functions`);
  });

  test("every function is written as its signature, once, and the card of its engine lists it", () => {
    const dom = draw(2);
    for (const f of schema.functions) {
      const gs = dom.querySelectorAll(`g[data-fn="${f.name}"]`);
      expect(gs.length, f.name).toBe(1);
      expect(gs[0].textContent, f.name).toContain(signature(f));
    }
  });

  test("the archives chip counts the volume's archives", () => {
    const g = draw(0).querySelector('g[data-target="schema-archives"]')!;
    expect(g.textContent).toContain(`${schema.archives.length} archives`);
  });

  test("Lakebase lists its synced copies with their views, and its native tables, and nothing else; the tables it copies are in the band", () => {
    const dom = draw(2);
    for (const g of schema.lakebase.synced) {
      const box = dom.querySelector(`g[data-synced="${g.synced}"]`)!;
      expect(box.textContent).toBe(`${g.synced} → ${g.view}`);
      expect(dom.querySelector(`g[data-table="${g.source}"]`), g.source).toBeTruthy();
    }
    expect(shownNative().map((t) => t.name)).toEqual(["saved_aoi"]);
    for (const t of shownNative()) expect(dom.querySelector(`g[data-table="${t.name}"]`), t.name).toBeTruthy();
    // annotation is created by the serving task, but the app never reads or writes it: it is in the file and not on the card.
    expect(schema.lakebase.native.map((t) => t.name)).toContain("annotation");
    expect(dom.querySelector('g[data-table="annotation"]')).toBeNull();
    expect(dom.textContent).not.toContain("annotation");
    expect(dom.querySelector('g[data-table="saved_aoi"]')!.textContent).toBe("saved_aoisaved areas, with a note");
    // The Lakebase card is the last group: its targets are the synced tables and the native table it shows.
    const card = [...dom.querySelectorAll("svg > g")].find((g) => g.classList.contains("r3"))!;
    const own = new Set([...schema.lakebase.synced.map((g) => `schema-${g.synced}`), ...shownNative().map((t) => `schema-${t.name}`)]);
    expect(targets(card).sort()).toEqual([...own].sort());
  });

  test("the cards say what each engine reads, and the footer says Strata chooses", () => {
    const text = draw(2).textContent!;
    expect(text).toContain("every table, full SQL");
    expect(text).toContain("plain-column tables, light SQL");
    expect(text).toContain("synced copies + its own tables");
    expect(text).toContain("Strata sends each workload to the engine that fits it best");
  });

  test("parts appear in order: Lakehouse//RT first, then the warehouse, then Lakebase", () => {
    const hidden = (r: number) => [...draw(r).querySelectorAll("svg > g")].filter((g) => g.classList.contains("gone")).length;
    expect(hidden(0)).toBe(2);
    expect(hidden(1)).toBe(1);
    expect(hidden(2)).toBe(0);
  });

  test("a table is outlined in its engine's colour only once that engine has appeared", () => {
    const stroke = (r: number, name: string) => draw(r).querySelector(`g[data-table="${name}"] rect`)!.getAttribute("stroke");
    expect(stroke(0, "tiles")).toBe("#ff8a73");
    expect(stroke(0, "scale_stats")).not.toBe("#e8c46a");
    expect(stroke(1, "scale_stats")).toBe("#e8c46a");
    expect(stroke(1, "wells_wkb")).not.toBe("#98c9b8");
    expect(stroke(2, "wells_wkb")).toBe("#98c9b8");
  });

  test("the short version is a selection: its tables and functions are the file's, and it counts the rest", () => {
    const dom = draw(0, true);
    const ts = targets(dom);
    const tableTargets = ts.filter((t) => !t.startsWith("schema-fn-"));
    const fnTargets = ts.filter((t) => t.startsWith("schema-fn-"));
    for (const t of tableTargets) expect(schema.tables.map((x) => `schema-${x.name}`), t).toContain(t);
    for (const t of fnTargets) expect(schema.functions.map((f) => `schema-fn-${f.name}`), t).toContain(t);
    expect(dom.textContent).toContain(`+${schema.tables.length - tableTargets.length} more tables`);
    const sqlFns = schema.functions.filter((f) => f.engines.includes("dbsql")).length;
    expect(dom.textContent).toContain(`+${sqlFns - fnTargets.filter((t) => schema.functions.find((f) => `schema-fn-${f.name}` === t)!.engines.includes("dbsql")).length} more functions`);
    for (const g of schema.lakebase.synced) {
      expect(dom.textContent).toContain(`${g.synced} → ${g.view}`);
      expect(tableTargets, g.source).toContain(`schema-${g.source}`);
    }
    for (const t of shownNative()) expect(dom.textContent).toContain(`${t.name}  ${NATIVE_SHOWN[t.name]}`);
    expect(dom.textContent).not.toContain("annotation");
    expect(dom.textContent).toContain("One governed copy of the tables");
  });

  test("the short version links to the step that draws all of it", () => {
    const dom = draw(0, true);
    const r = resolveHash(FULL_SCHEMA_HASH, acts, acts);
    expect(acts.find((a) => a.id === r!.act)!.steps[r!.step].id).toBe("eng-serving");
    expect(dom.querySelector(`a[href="${FULL_SCHEMA_HASH}"]`)).toBeTruthy();
  });
});

describe("the step cards", () => {
  const explainers = parse(readFileSync(resolve(APP, "content/explainers.yaml"), "utf8")) as Record<string, { hood: { facts: { v: string; l: string }[] } }>;
  const fact = (key: string, label: RegExp) => explainers[key].hood.facts.find((f) => label.test(f.l))!.v;

  test("the numbers on the two step cards are the file's", () => {
    expect(Number(fact("eng-serving", /tables and views/))).toBe(schema.tables.length);
    expect(Number(fact("eng-serving", /functions/))).toBe(schema.functions.length);
    expect(Number(fact("eng-serving", /archives/))).toBe(schema.archives.length);
    expect(Number(fact("architecture-serving", /functions/))).toBe(schema.functions.length);
    expect(Number(fact("architecture-serving", /Postgres tables/))).toBe(schema.lakebase.synced.length + shownNative().length);
    expect(Number(fact("architecture-serving", /engines/))).toBe(3);
  });
});

describe("the drawer", () => {
  const step = (id: string) => acts.flatMap((a) => a.steps).find((s) => s.id === id)!;
  const cards = (id: string) => (step(id).drawer ?? []).filter((d) => d.target);

  test("every card of the serving step sits on a part of the drawing, and every part with a card is there", () => {
    const dom = draw(2);
    const targets = new Set([...dom.querySelectorAll("[data-target]")].map((g) => g.getAttribute("data-target")!));
    for (const d of cards("eng-serving")) expect(targets, d.target).toContain(d.target);
    for (const d of cards("architecture-serving")) expect(new Set([...draw(0, true).querySelectorAll("[data-target]")].map((g) => g.getAttribute("data-target"))), d.target).toContain(d.target);
  });

  test("each card shows the DDL or the signature of its table, from the generated file, and says the numbers the file has", () => {
    // A card's follow-up entry (no headline) is a second snippet of the same part: the call that invokes assets_near on Lakehouse//RT.
    const follow = [...cards("eng-serving"), ...cards("architecture-serving")].filter((d) => !d.headline);
    expect(follow.map((d) => `${d.target} ${d.file} ${d.start}`)).toEqual(Array(2).fill("schema-fn-assets_near examples/apps/strata/server/routes/engines.ts strata:snippet lookup-sql"));
    for (const d of [...cards("eng-serving"), ...cards("architecture-serving")].filter((x) => x.headline)) {
      const name = d.target!.replace("schema-fn-", "").replace("schema-", "");
      // The one exception: a function's card (schema-fn-*) may show the function's own body, the SQL file the serving task creates it from.
      const body = d.target!.startsWith("schema-fn-") && d.file === `examples/notebooks/strata/lakeflow/serving/sql/${name}.sql`;
      if (body) {
        expect(readFileSync(resolve(REPO, d.file!), "utf8"), d.target).toContain(d.start!);
      } else {
        expect(d.file).toBe("examples/apps/strata/content/serving_ddl.sql");
        const m = /^snippet \[([\w-]+)\]$/.exec(d.start!);
        expect(m, d.target).toBeTruthy();
        expect(ddl, d.target).toContain(`-- strata:snippet [${m![1]}]`);
      }
      const t = schema.tables.find((x) => x.name === name);
      const f = schema.functions.find((x) => x.name === name);
      const sy = schema.lakebase.synced.find((x) => x.synced === name);
      const nat = schema.lakebase.native.find((x) => x.name === name);
      for (const fact of d.facts ?? []) {
        const n = Number(fact.v);
        if (fact.l === "columns") expect(n, `${d.target} columns`).toBe((t?.columns ?? nat?.columns ?? []).length);
        if (fact.l === "key columns") expect(n, `${d.target} key columns`).toBe((t?.keys ?? nat?.keys ?? []).length);
        if (fact.l === "parameters") expect(n, `${d.target} parameters`).toBe(f!.params.length);
        if (fact.l === "result columns") expect(n, `${d.target} result columns`).toBe(f!.returns_columns.length);
        if (fact.l === "source columns") expect(n, `${d.target} source columns`).toBe(byName(sy!.source).columns.length);
        if (fact.l === "archives") expect(n).toBe(schema.archives.length);
        if (fact.l === "tilesets") expect(n).toBe(Object.keys(schema.tileset_formats).length);
        if (fact.l === "synced tables") expect(n).toBe(schema.lakebase.synced.length);
        if (fact.l === "returns") expect(fact.v).toBe(f!.returns);
        if (fact.l === "largest file") expect(fact.v).toBe(`${Math.round(Math.max(...schema.archives.map((a) => a.bytes)) / 1e6)} MB`);
      }
    }
  });

  test("the assets_near card shows the function's body, with the H3 cells and the exact distance, and the call after it", () => {
    for (const id of ["eng-serving", "architecture-serving"]) {
      const near = cards(id).filter((d) => d.target === "schema-fn-assets_near");
      expect(near.map((d) => d.file), id).toEqual(["examples/notebooks/strata/lakeflow/serving/sql/assets_near.sql", "examples/apps/strata/server/routes/engines.ts"]);
      const code = (sources as Record<string, { code: string }>)[sourceKey(near[0])].code;
      expect(code).toMatch(/^CREATE OR REPLACE FUNCTION strata\.assets_near\(/);
      expect(code).toContain("h3_kring");
      expect(code).toContain("st_distancesphere");
      expect(code).toContain("strata.wells_h3");
      expect(code).not.toContain("{{");
    }
  });

  test("the generated DDL holds every table, function and Lakebase object of the file, with each column", () => {
    for (const t of schema.tables) {
      expect(ddl).toContain(`-- strata:snippet [table-${t.name}]`);
      if (!t.definition) for (const c of t.columns) expect(ddl, `${t.name}.${c.name}`).toContain(`  ${c.name} `);
    }
    for (const f of schema.functions) {
      expect(ddl).toContain(`-- strata:snippet [function-${f.name}]`);
      expect(ddl).toContain(`CREATE FUNCTION ${schema.schema}.${f.name}(`);
      for (const p of f.params) expect(ddl, `${f.name}(${p.name})`).toContain(`${p.name} `);
    }
    for (const g of schema.lakebase.synced) expect(ddl).toContain(g.index);
    for (const t of schema.lakebase.native) expect(ddl).toContain(`-- strata:snippet [lakebase-${t.name}]`);
  });
});
