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
import { ARCHIVES_SHOWN, byName, schema, ServingSchema, ServingSchemaShort, shownColumns, signature, topArchives } from "../diagrams/ServingSchema";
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
  test("every entity lists the columns the file has, with their types, and counts the rest", () => {
    const dom = draw(2);
    const entities = [...dom.querySelectorAll<SVGGElement>("g[data-table]")];
    expect(entities.length).toBeGreaterThanOrEqual(8);
    for (const g of entities) {
      const nm = g.getAttribute("data-table")!;
      const t = schema.tables.find((x) => x.name === nm) ?? schema.lakebase.native.find((x) => x.name === nm)!;
      const cols = [...g.querySelectorAll("g[data-col]")].map((c) => c.getAttribute("data-col"));
      expect(cols.length, t.name).toBeGreaterThan(0);
      const { shown, more } = shownColumns(t.columns, t.keys, cols.length);
      expect(cols, t.name).toEqual(shown.map((c) => c.name));
      for (const c of g.querySelectorAll("g[data-col]")) {
        const col = t.columns.find((x) => x.name === c.getAttribute("data-col"))!;
        expect(c.textContent, `${t.name}.${col.name}`).toContain(col.type.replace(/\(.*$/, "").toLowerCase());
      }
      const rest = g.querySelector("[data-more]");
      expect(rest?.textContent ?? "", t.name).toBe(more > 0 ? `+${more} more` : "");
      for (const k of t.keys) if (cols.includes(k)) expect(g.querySelector(`g[data-col="${k}"]`)!.getAttribute("data-key"), `${t.name}.${k}`).toBe("1");
    }
  });

  test("the tiles view shows its real columns", () => {
    const g = draw(0).querySelector('g[data-table="tiles"]')!;
    const cols = [...g.querySelectorAll("g[data-col]")].map((c) => c.getAttribute("data-col"));
    expect(cols).toEqual(["tileset", "tile_id", "z", "x", "y"]);
    expect(byName("tiles").columns.map((c) => c.name)).toEqual(["tileset", "tile_id", "z", "x", "y", "tile", "tile_type", "encoding"]);
  });

  test("every function is written as its signature, and sits in the column of the engine that runs it", () => {
    const dom = draw(2);
    for (const f of schema.functions) {
      const g = dom.querySelector(`g[data-fn="${f.name}"]`);
      if (!g) continue; // the report helpers not drawn (the drawing lists the ones an engine serves)
      expect(g.textContent, f.name).toContain(signature(f));
    }
    const drawn = [...dom.querySelectorAll("g[data-fn]")].map((g) => g.getAttribute("data-fn")!);
    for (const n of ["tile", "assets_near", "latest_readings", "screen_aoi", "wells_on_slope", "scale_screened"]) expect(drawn, n).toContain(n);
  });

  test("the archives box counts the volume's archives and lists the largest", () => {
    const g = draw(0).querySelector('g[data-target="schema-archives"]')!;
    const top = topArchives(ARCHIVES_SHOWN);
    for (const a of top) expect(g.textContent).toContain(a.name.replace(".pmtiles", ""));
    expect(g.querySelector("[data-more]")!.textContent).toBe(`+${schema.archives.length - top.length} archives`);
  });

  test("Lakebase draws its synced tables, views and indexes, and its two native tables", () => {
    const dom = draw(2);
    for (const g of schema.lakebase.synced) {
      const box = dom.querySelector(`g[data-synced="${g.synced}"]`)!;
      expect(box.textContent).toContain(g.view);
      expect(box.textContent).toContain(g.index);
      expect(box.textContent).toContain(g.source);
    }
    for (const t of schema.lakebase.native) expect(dom.querySelector(`g[data-table="${t.name}"]`), t.name).toBeTruthy();
  });

  test("parts appear in order: Lakehouse//RT first, then the warehouse, then Lakebase", () => {
    const hidden = (r: number) => [...draw(r).querySelectorAll("svg > g")].filter((g) => g.classList.contains("gone")).length;
    expect(hidden(0)).toBe(2);
    expect(hidden(1)).toBe(1);
    expect(hidden(2)).toBe(0);
  });

  test("the short version names the same tables and functions and no others", () => {
    const dom = draw(0, true);
    for (const g of dom.querySelectorAll("g[data-target^='schema-']")) {
      const fn = g.getAttribute("data-target")!.replace("schema-fn-", "");
      if (g.getAttribute("data-target")!.startsWith("schema-fn-")) {
        expect(schema.functions.map((f) => f.name), fn).toContain(fn);
        continue;
      }
      const name = g.getAttribute("data-target")!.replace("schema-", "");
      expect(schema.tables.map((t) => t.name), name).toContain(name);
    }
    expect(dom.textContent).toContain("tiles");
    for (const g of schema.lakebase.synced) expect(dom.textContent).toContain(`${g.synced} → ${g.view}`);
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
    expect(Number(fact("architecture-serving", /Postgres tables/))).toBe(schema.lakebase.synced.length + schema.lakebase.native.length);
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
    for (const d of [...cards("eng-serving"), ...cards("architecture-serving")]) {
      expect(d.file).toBe("examples/apps/strata/content/serving_ddl.sql");
      const m = /^snippet \[([\w-]+)\]$/.exec(d.start!);
      expect(m, d.target).toBeTruthy();
      expect(ddl, d.target).toContain(`-- strata:snippet [${m![1]}]`);
      const name = d.target!.replace("schema-fn-", "").replace("schema-", "");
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
