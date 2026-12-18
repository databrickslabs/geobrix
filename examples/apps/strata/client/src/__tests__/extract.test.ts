// @vitest-environment jsdom
import { describe, expect, test } from "vitest";
import { extractSnippet, extractAll, loadHighlighter, renderSql, sourceKey, SQL_TOKENS } from "../../../scripts/extract_sources.mjs";
import { END_OF_FILE } from "../../../scripts/snippet.mjs";
import { sourceKey as clientKey } from "../shell/sources";

const py = [
  "import os",
  "# strata:snippet registry-stats",
  "def stats(df):",
  "    return df.count()",
  "# strata:end",
  "",
  "def other():",
  "    x = 1",
  "    return x",
  "",
  "VALUE = 2",
].join("\n");

describe("extractSnippet", () => {
  test("returns the lines between a start and an end marker, dedented", () => {
    const code = extractSnippet(py, "strata:snippet registry-stats", "strata:end");
    expect(code).toBe("def stats(df):\n    return df.count()");
  });

  test("with inclusive the snippet keeps the start line, so a block that begins at its marker is whole", () => {
    expect(extractSnippet("a\nWITH t AS (\n  SELECT 1\n),\nu AS (\n", "t AS (", "u AS (", "q.sql", true)).toBe("WITH t AS (\n  SELECT 1\n),");
    expect(extractSnippet("a\nWITH t AS (\n  SELECT 1\n),\nu AS (\n", "t AS (", "u AS (", "q.sql")).toBe("  SELECT 1\n),");
  });

  test("a missing start marker throws", () => {
    expect(() => extractSnippet(py, "strata:snippet nope", "strata:end", "a.py")).toThrow(/nope/);
  });

  test("a missing end marker throws", () => {
    expect(() => extractSnippet("# strata:snippet a\nx = 1\n", "strata:snippet a", "strata:end", "a.py")).toThrow(/strata:end/);
  });

  test("without an end marker, the snippet is the indented block that starts at the line", () => {
    expect(extractSnippet(py, "def other")).toBe("def other():\n    x = 1\n    return x");
  });
});

test("the build script and the client agree on the source key", () => {
  const d = { file: "a/b.py", start: "strata:snippet x", lang: "python" };
  expect(sourceKey(d)).toBe(clientKey(d));
});

describe("extractAll", () => {
  const acts = [{ id: "a", steps: [{ id: "s", kind: "panel", drawer: [{ file: "x/y.py", start: "strata:snippet registry-stats", end: "strata:end", lang: "python" }] }] }];
  const readFile = (p: string) => { if (p.endsWith("x/y.py")) return py; throw Object.assign(new Error("ENOENT"), { code: "ENOENT" }); };

  test("collects each drawer source under its key", () => {
    const out = extractAll(acts, { root: "/r", readFile, strict: true });
    const key = sourceKey(acts[0].steps[0].drawer[0]);
    expect(out[key].code).toContain("def stats");
    expect(out[key].lang).toBe("python");
    expect(out[key].file).toBe("x/y.py");
  });

  test("a missing file fails a strict build", () => {
    const bad = [{ id: "a", steps: [{ id: "s", kind: "panel", drawer: [{ file: "nope.py", start: "a", lang: "python" }] }] }];
    expect(() => extractAll(bad, { root: "/r", readFile, strict: true })).toThrow(/nope\.py/);
  });

  test("a missing marker fails a strict build", () => {
    const bad = [{ id: "a", steps: [{ id: "s", kind: "panel", drawer: [{ file: "x/y.py", start: "strata:snippet gone", end: "strata:end", lang: "python" }] }] }];
    expect(() => extractAll(bad, { root: "/r", readFile, strict: true })).toThrow(/gone/);
  });

  test("in dev a missing file or marker becomes a placeholder entry", () => {
    const bad = [{ id: "a", steps: [{ id: "s", kind: "panel", drawer: [{ file: "nope.py", start: "a", lang: "python" }] }] }];
    const out = extractAll(bad, { root: "/r", readFile, strict: false });
    expect(Object.values(out)[0].missing).toBe(true);
  });
});

describe("extractSnippet, harder cases", () => {
  test("a signature that spans lines keeps its body", () => {
    const code = ["def f(", "    a,", "    b,", ") -> int:", "    x = a + b", "    return x", "", "def g():", "    pass"].join("\n");
    expect(extractSnippet(code, "def f")).toBe(["def f(", "    a,", "    b,", ") -> int:", "    x = a + b", "    return x"].join("\n"));
  });

  test("a block that runs to the end of a file with no trailing newline", () => {
    expect(extractSnippet("def f():\n    return 1", "def f")).toBe("def f():\n    return 1");
  });

  test("with the end-of-file end, a body that is the rest of its file is whole, without the trailing blank lines", () => {
    const sql = "-- header\nCREATE FUNCTION f()\nRETURN\nSELECT 1\nLIMIT 5\n\n";
    expect(extractSnippet(sql, "CREATE FUNCTION", END_OF_FILE, "f.sql", true)).toBe("CREATE FUNCTION f()\nRETURN\nSELECT 1\nLIMIT 5");
  });

  test("a start that matches more than one line fails", () => {
    const code = "def check_rt():\n    pass\n\ndef check_rt_helper():\n    pass\n";
    expect(() => extractSnippet(code, "def check_rt", undefined, "p.py")).toThrow(/matches 2 lines.*p\.py/);
  });

  test("a start that is unique by a longer text works", () => {
    const code = "def check_rt():\n    pass\n\ndef check_rt_helper():\n    pass\n";
    expect(extractSnippet(code, "def check_rt():")).toBe("def check_rt():\n    pass");
  });

  test("two drawers with the same start and different ends get different keys", () => {
    const a = { file: "a.py", start: "x", end: "y", lang: "python" };
    const b = { file: "a.py", start: "x", end: "z", lang: "python" };
    expect(sourceKey(a)).not.toBe(sourceKey(b));
    expect(clientKey(a)).toBe(sourceKey(a));
    expect(clientKey({ file: "a.py", start: "x" })).toBe(sourceKey({ file: "a.py", start: "x", lang: "python" }));
  });

  test("extractAll keeps both entries when only the end differs", () => {
    const text = "# m\na\n# e1\nb\n# e2\n";
    const acts = [{ id: "a", steps: [{ id: "s", kind: "panel", drawer: [
      { file: "f.py", start: "# m", end: "# e1", lang: "python" },
      { file: "f.py", start: "# m", end: "# e2", lang: "python" },
    ] }] }];
    const out = extractAll(acts, { root: "/r", readFile: () => text, strict: true });
    expect(Object.values(out).map((v) => v.code)).toEqual(["a", "a\n# e1\nb"]);
  });
});

describe("SQL templates", () => {
  test("a template is shown as the deployed function reads, with the bundle's default names", () => {
    const out = renderSql("SELECT {{gbx}}gbx_rst_fromfile(r.file, 'GTiff', aoi.g, 'EPSG:4326', {{read_res}}) FROM {{rasters}} r WHERE {{footprint_hit}}");
    expect(out).toBe(
      "SELECT strata_gbx.gbx_rst_fromfile(r.file, 'GTiff', aoi.g, 'EPSG:4326', r.res_m * power(2.0, ceil(log2(greatest(1.0, sqrt(aoi.area_m2 / 8000000.0) / r.res_m))))) FROM strata.rasters r WHERE st_intersects(r.footprint, aoi.g)",
    );
    expect(out).not.toContain("{{");
  });

  test("a token with no rendering fails the build, so it is never shown raw", () => {
    expect(() => renderSql("SELECT {{surprise}}", "q.sql")).toThrow(/{{surprise}}.*q\.sql.*SQL_TOKENS/);
  });

  test("extractAll renders a SQL snippet and marks it; a snippet with no token is as it was", () => {
    const sql = "-- a\nWITH t AS (\n  SELECT {{gbx}}f() FROM {{rasters}}\n),\nx AS (\n  SELECT 1\n)\n";
    const acts = [{ id: "a", steps: [{ id: "s", kind: "panel", drawer: [{ file: "q.sql", start: "t AS (", lang: "sql" }, { file: "q.sql", start: "x AS (", lang: "sql" }] }] }];
    const out = extractAll(acts, { root: "/r", readFile: () => sql, strict: true });
    const [a, b] = Object.values(out) as { code: string; rendered?: boolean }[];
    expect(a.code).toBe("WITH t AS (\n  SELECT strata_gbx.f() FROM strata.rasters\n),");
    expect(a.rendered).toBe(true);
    expect(b.rendered).toBeUndefined();
  });

  test("assets_near.sql renders with its own function name, and the raster files keep theirs", () => {
    expect(renderSql("CREATE OR REPLACE FUNCTION {{function}}(", "a/assets_near.sql")).toBe("CREATE OR REPLACE FUNCTION strata.assets_near(");
    expect(renderSql("{{function}}", "a/aoi_raster_stats.sql")).toBe("strata.aoi_raster_stats");
  });

  test("every token the real raster SQL uses has a rendering", () => {
    const names = Object.keys(SQL_TOKENS);
    for (const n of ["gbx", "rasters", "read_res", "footprint_hit", "aoi_geom", "aoi_area_m2", "function"]) expect(names).toContain(n);
  });
});

describe("the highlighted code the sheet injects is escaped", () => {
  // The sheet puts the extracted `html` in the page as markup, so a snippet that holds markup must come out as text.
  const hostile: [string, string][] = [
    ["python", '# </code><img src=x onerror="alert(1)">\nx = "<script>alert(1)</script>"'],
    ["sql", "SELECT '</code><img src=x onerror=alert(1)>' AS a, \"<script>alert(2)</script>\" AS b -- <svg onload=alert(3)>"],
    ["typescript", "const a = `</code><img src=x onerror=alert(1)>`; // <script>alert(2)</script>"],
  ];
  test.each(hostile)("%s: no tag but span survives, and nothing can run", async (lang, code) => {
    const html = (await loadHighlighter())(code, lang)!;
    const host = document.createElement("div");
    host.innerHTML = html;
    expect([...host.querySelectorAll("*")].filter((e) => e.tagName !== "SPAN")).toEqual([]);
    expect(html).not.toMatch(/<(script|img|svg|iframe)/i);
    expect(host.textContent).toContain("alert(");
    // Inert: no attribute that is an event handler on any element.
    for (const e of host.querySelectorAll("*")) for (const a of e.getAttributeNames()) expect(a).toMatch(/^class$/);
  });
});
