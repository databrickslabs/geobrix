import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { describe, expect, test } from "vitest";

const QUERIES = path.resolve(__dirname, "../../config/queries");
const files = readdirSync(QUERIES).filter((f) => f.endsWith(".sql"));

// AppKit's analytics route binds `:name` markers only; the server adds `strata_schema` to them. A `{{name}}` placeholder is never filled, so the
// warehouse reports "Invalid value for strata_schema: expected a parameter defined in the query" and the route answers 500.
describe("config/queries/*.sql", () => {
  test("there are queries to check", () => {
    expect(files.length).toBeGreaterThan(10);
  });

  test.each(files)("%s has no {{placeholder}}", (f) => {
    const text = readFileSync(path.join(QUERIES, f), "utf8");
    expect(text.match(/\{\{[^}]*\}\}/g) ?? [], `${f} uses a {{...}} placeholder; bind it as :name (the schema is IDENTIFIER(:strata_schema || '.<table>'))`).toEqual([]);
  });

  test("every table of the EMIT queries is bound as IDENTIFIER(:strata_schema || '.<table>')", () => {
    for (const f of ["emit_plumes_meta.sql", "emit_plume_ring.sql", "emit_plume_assets.sql"]) {
      const code = readFileSync(path.join(QUERIES, f), "utf8").replace(/--.*$/gm, "");
      const froms = [...code.matchAll(/\bFROM\s+(\S+)/gi)].map((m) => m[1]);
      expect(froms.length, f).toBeGreaterThan(0);
      for (const t of froms) expect(t, f).toMatch(/^IDENTIFIER\(:strata_schema$/);
    }
  });
});
