// Copies the code shown in "under the hood" drawers from the repo into
// client/src/generated/sources.json, so the drawer shows real source that cannot drift.
//
// A drawer entry in content/acts.yaml is { file, start, end?, lang }:
//   - start and end are text found on a line of the file, for example the markers
//     `# strata:snippet registry-stats` and `# strata:end`. The snippet is the lines between them (`inclusive: true` keeps the start line).
//   - without end, start picks one line and the snippet is the block indented under it
//     (for example `def check_file`). A signature that spans lines is included up to its closing bracket.
// start must match exactly one line of the file.
// A missing file or marker fails the build; with --dev it becomes a placeholder entry.
import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

export function sourceKey(d) {
  return `${d.file}::${d.start}::${d.end ?? ""}`;
}

function indentOf(line) {
  return line.length - line.trimStart().length;
}

function dedent(lines) {
  const body = lines.filter((l) => l.trim() !== "");
  const n = body.length ? Math.min(...body.map(indentOf)) : 0;
  return lines.map((l) => l.slice(Math.min(n, indentOf(l)))).join("\n");
}

function bracketDelta(line) {
  let d = 0;
  for (const ch of line) {
    if ("([{".includes(ch)) d++;
    else if (")]}".includes(ch)) d--;
  }
  return d;
}

export function extractSnippet(text, start, end, file = "the file", inclusive = false) {
  const lines = text.split("\n");
  const hits = lines.flatMap((l, i) => (l.includes(start) ? [i] : []));
  if (hits.length === 0) throw new Error(`marker "${start}" not found in ${file}`);
  if (hits.length > 1) {
    throw new Error(`marker "${start}" matches ${hits.length} lines of ${file} (lines ${hits.map((i) => i + 1).join(", ")}); make it unique`);
  }
  const s = hits[0];
  if (end) {
    const e = lines.findIndex((l, i) => i > s && l.includes(end));
    if (e < 0) throw new Error(`end marker "${end}" not found after "${start}" in ${file}`);
    // The lines between the two, or with `inclusive` from the start line itself.
    return dedent(lines.slice(inclusive ? s : s + 1, e));
  }
  const base = indentOf(lines[s]);
  // A signature that spans lines: its continuation lines can sit at the base indent.
  let depth = bracketDelta(lines[s]);
  let e = s + 1;
  while (e < lines.length && depth > 0) depth += bracketDelta(lines[e++]);
  while (e < lines.length && (lines[e].trim() === "" || indentOf(lines[e]) > base)) e++;
  while (e > s + 1 && lines[e - 1].trim() === "") e--;
  return dedent(lines.slice(s, e));
}

/**
 * The SQL of the raster functions is a template: `{{name}}` is filled when the function is made (transformations/raster.py,
 * `aoi_function_ddl`). The drawer shows it as the deployed function reads, with the bundle's default names: the schema `strata`
 * (the bundle variable `schema`) and the GeoBrix functions in `strata_gbx` (`<schema>_gbx`). A token not listed here fails the
 * build, so a new one is added with its rendering rather than shown raw.
 */
export const SQL_TOKENS = {
  gbx: "strata_gbx.",
  rasters: "strata.rasters",
  function: "strata.aoi_raster_stats",
  aoi_geom: "st_makevalid(st_geomfromwkt(aoi_wkt, 4326))",
  aoi_area_m2: "st_area(st_transform(st_envelope(st_makevalid(st_geomfromwkt(aoi_wkt, 4326))), 5070))",
  footprint_hit: "st_intersects(r.footprint, aoi.g)",
  read_res: "r.res_m * power(2.0, ceil(log2(greatest(1.0, sqrt(aoi.area_m2 / 8000000.0) / r.res_m))))",
  // The basin screening (serving/scale_screening.sql): the size of a cell, the tables it joins (the counties and the pipeline's silver_scale_*
  // layers, as serving/scale_screening.py TABLES names them) and the product ST functions, as the task renders them.
  step: "0.04D",
  aoi: "strata.scale_aoi",
  wells: "strata.silver_scale_wells",
  buildings: "strata.silver_scale_buildings",
  infrastructure: "strata.silver_scale_infrastructure",
  places: "strata.silver_scale_places",
  pipelines: "strata.silver_scale_pipelines",
  roads: "strata.silver_scale_roads",
  leases: "strata.silver_scale_leases",
  surveys: "strata.silver_scale_surveys",
  ...Object.fromEntries(["st_geomfromtext", "st_contains", "st_point", "st_intersects", "st_intersection", "st_length", "st_transform", "st_area", "st_union_agg", "st_astext"].map((f) => [f, f])),
};

export function renderSql(code, file = "the file") {
  return code.replace(/\{\{(\w+)\}\}/g, (_m, name) => {
    if (!(name in SQL_TOKENS)) throw new Error(`the SQL token {{${name}}} in ${file} has no rendering: add it to SQL_TOKENS in scripts/extract_sources.mjs`);
    return SQL_TOKENS[name];
  });
}

/**
 * The code is highlighted here, when the sources are extracted, and shipped as HTML: the app bundles no highlighter, so the
 * Apps build needs none (highlight.js is a dependency of this step only, and this step does not run on the compute build).
 * highlight.js escapes the text; the HTML is spans of `hljs-*` classes and nothing else.
 */
export async function loadHighlighter() {
  const { default: hljs } = await import("highlight.js/lib/core");
  const { default: python } = await import("highlight.js/lib/languages/python");
  const { default: sql } = await import("highlight.js/lib/languages/sql");
  const { default: typescript } = await import("highlight.js/lib/languages/typescript");
  const { default: yaml } = await import("highlight.js/lib/languages/yaml");
  hljs.registerLanguage("python", python);
  hljs.registerLanguage("sql", sql);
  hljs.registerLanguage("typescript", typescript);
  hljs.registerLanguage("yaml", yaml);
  return (code, lang) => {
    if (!hljs.getLanguage(lang)) return undefined;
    return hljs.highlight(code, { language: lang, ignoreIllegals: true }).value;
  };
}

/**
 * The functions a piece of code calls, for the "Functions" row of the drawer: derived from the code that is shown, so the row cannot drift from it.
 * GeoBrix: a `gbx_*` name that the manifest or the docs know, and a Python API call (`rx.rst_slope(...)` is `gbx_rst_slope`). Product: a name
 * from config/product_functions.json (Databricks `st_*`, `h3_*`, `ai_*`, and the PostGIS calls Lakebase runs). Comments and docstrings are not calls.
 */
export function stripComments(code, lang) {
  if (lang === "python") return code.replace(/"""[\s\S]*?"""/g, "").replace(/'''[\s\S]*?'''/g, "").replace(/#[^\n]*/g, "");
  if (lang === "sql") return code.replace(/--[^\n]*/g, "").replace(/\/\*[\s\S]*?\*\//g, "");
  return code.replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/[^\n]*/g, "");
}

const PY_APIS = "rx|rasterx|vx|vectorx|gx|gridx|bng|px|pmtiles";

export function functionsIn(code, lang, index) {
  const text = stripComments(code, lang);
  const found = [];
  const add = (name, at) => {
    if (!found.some((f) => f.name === name)) found.push({ name, at });
  };
  for (const m of text.matchAll(/\bgbx_[a-z0-9_]+\b/g)) if (index.geobrix.has(m[0])) add(m[0], m.index);
  for (const m of text.matchAll(new RegExp(`\\b(?:${PY_APIS})\\.([a-z][a-z0-9_]*)\\s*\\(`, "g"))) if (index.geobrix.has(`gbx_${m[1]}`)) add(`gbx_${m[1]}`, m.index);
  for (const m of text.matchAll(/\b([A-Za-z_][A-Za-z0-9_]*)\s*\(/g)) {
    const n = m[1].toLowerCase();
    if (!n.startsWith("gbx_") && index.product.has(n)) add(n, m.index);
  }
  return found.sort((a, b) => a.at - b.at).map((f) => f.name);
}

const slug = (h) => h.toLowerCase().replace(/[^\w\s-]/g, "").trim().replace(/\s+/g, "-");

/** Every function name the app may name: the GeoBrix ones with the docs anchor of each, and the product ones with their page. */
export function loadFunctionIndex({ repoRoot, appDir }) {
  const geobrix = new Map();
  const dir = join(repoRoot, "docs/docs/api");
  if (existsSync(dir)) {
    for (const file of readdirSync(dir).filter((f) => f.endsWith(".mdx"))) {
      const page = `https://databrickslabs.github.io/geobrix/docs/api/${file.replace(/\.mdx$/, "")}`;
      let heading = null;
      for (const line of readFileSync(join(dir, file), "utf8").split("\n")) {
        const h = /^#{2,4}\s+(.+?)\s*$/.exec(line);
        if (h) {
          const explicit = /\{#([\w-]+)\}\s*$/.exec(h[1]);
          heading = { id: explicit ? explicit[1] : slug(h[1].replace(/`/g, "")) };
          const own = /(gbx_[a-z0-9_]+)/.exec(h[1]);
          if (explicit && own && !geobrix.has(own[1])) geobrix.set(own[1], { href: `${page}#${explicit[1]}`, anchor: explicit[1], file });
        }
        const g = /BEGIN GENERATED (gbx_[a-z0-9_]+):/.exec(line);
        if (g && heading && !geobrix.has(g[1])) geobrix.set(g[1], { href: `${page}#${heading.id}`, anchor: heading.id, file });
      }
    }
  }
  const product = new Map(Object.entries(JSON.parse(readFileSync(join(appDir, "config/product_functions.json"), "utf8")).functions).map(([k, href]) => [k, { href }]));
  return { geobrix, product };
}

/** A function name as a chip: its side and the page it links to; null for a name the index does not know. */
export function chipOf(name, index) {
  const g = index.geobrix.get(name);
  if (g) return { name, side: "geobrix", href: g.href };
  const p = index.product.get(name.toLowerCase());
  return p ? { name: name.toLowerCase(), side: "databricks", href: p.href } : null;
}

export function extractAll(acts, { root, readFile = (p) => readFileSync(p, "utf8"), strict = true, highlight, fnIndex }) {
  const out = {};
  for (const act of acts) {
    for (const step of act.steps) {
      for (const d of step.drawer ?? []) {
        const key = sourceKey(d);
        if (key in out) continue;
        try {
          const code = extractSnippet(readFile(join(root, d.file)), d.start, d.end, d.file, d.inclusive === true);
          // A SQL template is shown as the deployed function reads; `rendered` lets the drawer say where the names come from.
          const shown = d.lang === "sql" && /\{\{\w+\}\}/.test(code) ? renderSql(code, d.file) : code;
          const html = highlight?.(shown, d.lang);
          const functions = fnIndex ? functionsIn(shown, d.lang, fnIndex) : [];
          out[key] = { file: d.file, lang: d.lang, code: shown, ...(shown !== code ? { rendered: true } : {}), ...(html !== undefined ? { html } : {}), ...(functions.length ? { functions } : {}) };
        } catch (err) {
          if (strict) throw new Error(`step ${step.id}: ${err.code === "ENOENT" ? `file ${d.file} does not exist` : err.message}`);
          out[key] = { file: d.file, lang: d.lang, code: "", missing: true };
        }
      }
    }
  }
  return out;
}

/**
 * The breadth the "Agents and tools" step states, counted from its sources and never typed: the GeoBrix functions that install as Unity Catalog
 * functions (the manifest's functions with an `L4` level that is not a stub; the raster ones are `gbx_rst_*`), and the functions the Strata Genie
 * space serves (the lists of lakeflow/genie/_space.py: its own functions, and the GeoBrix ones attached to it).
 */
export function breadthOf({ repoRoot, readFile = (p) => readFileSync(p, "utf8") }) {
  const manifest = JSON.parse(readFile(join(repoRoot, "python/geobrix/src/databricks/labs/gbx/manifest/functions.json")));
  const installed = manifest.functions.filter((f) => f.levels?.L4 && !f.levels.L4.stub);
  const space = readFile(join(repoRoot, "examples/notebooks/strata/lakeflow/genie/_space.py"));
  const listOf = (name) => {
    const m = new RegExp(`^${name} = \\[([^\\]]*)\\]`, "m").exec(space);
    if (!m) throw new Error(`${name} is not a list in lakeflow/genie/_space.py`);
    return [...m[1].matchAll(/"([^"]+)"/g)].map((x) => x[1]);
  };
  return {
    uc_functions: installed.length,
    uc_raster: installed.filter((f) => f.sql_name.startsWith("gbx_rst_")).length,
    strata_functions: listOf("FUNCTIONS").length,
    gbx_attached: listOf("GBX_FUNCTIONS").length,
  };
}

async function main(argv) {
  const appDir = resolve(dirname(fileURLToPath(import.meta.url)), "..");
  const repoRoot = resolve(appDir, "../../..");
  const target = join(appDir, "client/src/generated/sources.json");
  const dev = argv.includes("--dev") || process.env.NODE_ENV === "development";
  if (!existsSync(join(repoRoot, "examples/apps/strata/package.json"))) {
    if (existsSync(target)) {
      console.log("extract_sources: building outside the repo, using the shipped sources.json");
      return 0;
    }
    console.error('extract_sources: outside the repo and no client/src/generated/sources.json shipped. The drawer\'s code is copied out of the repo before the app is uploaded: run "pnpm extract" in the repo checkout, then deploy again (gbx:app:deploy runs it as part of pnpm build)');
    return 1;
  }
  const { parse } = await import("yaml");
  const acts = parse(readFileSync(join(appDir, "content/acts.yaml"), "utf8")).acts;
  const fnIndex = loadFunctionIndex({ repoRoot, appDir });
  const out = extractAll(acts, { root: repoRoot, strict: !dev, highlight: await loadHighlighter(), fnIndex });
  mkdirSync(dirname(target), { recursive: true });
  writeFileSync(target, JSON.stringify(out, null, 2) + "\n");
  // Every function the drawer names, with its side and its docs page: the derived ones and those a step or an entry lists by hand.
  const named = new Set([...Object.values(out).flatMap((v) => v.functions ?? []), ...acts.flatMap((a) => a.steps.flatMap((st) => [...(st.functions ?? []), ...(st.drawer ?? []).flatMap((d) => d.functions ?? [])]))]);
  const chips = Object.fromEntries([...named].sort().flatMap((n) => { const c = chipOf(n, fnIndex); return c ? [[n, c]] : []; }));
  writeFileSync(join(dirname(target), "functions.json"), JSON.stringify(chips, null, 2) + "\n");
  writeFileSync(join(dirname(target), "breadth.json"), JSON.stringify(breadthOf({ repoRoot }), null, 2) + "\n");
  const missing = Object.values(out).filter((v) => v.missing).length;
  console.log(`extract_sources: ${Object.keys(out).length} snippets${missing ? `, ${missing} missing (dev)` : ""}`);
  return 0;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main(process.argv.slice(2)).then(
    (code) => process.exit(code),
    (err) => {
      console.error(`extract_sources: ${err.message}`);
      process.exit(1);
    },
  );
}
