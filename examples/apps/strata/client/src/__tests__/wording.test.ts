// Words the example does not use. The biggest polygon is a "complex polygon", in what a viewer reads and in the names of the code, the tables, the queries,
// the CSS classes and the files. The old word is nowhere in the example, and no step id, query or table answers to it.
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, relative, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";

const HERE = dirname(fileURLToPath(import.meta.url));
const APP = resolve(HERE, "../../..");
const EXAMPLES = resolve(APP, "../..");
const ROOTS = [APP, resolve(EXAMPLES, "notebooks/strata")];
const SKIP_DIR = new Set(["node_modules", "dist", ".git", "test-results", "playwright-report", "coverage", "__pycache__", ".databricks", ".pytest_cache", "generated"]);
const TEXT = /\.(ts|tsx|js|mjs|cjs|css|ya?ml|json|md|mdx|py|sql|txt|sh|html|toml)$/i;
// Built from parts, so that this file does not hold the word it looks for.
const OLD_WORD = new RegExp(["mon", "ster"].join(""), "i");

function walk(dir: string, out: string[] = []): string[] {
  for (const name of readdirSync(dir)) {
    if (SKIP_DIR.has(name)) continue;
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, out);
    else out.push(p);
  }
  return out;
}
const files = ROOTS.filter((r) => existsSync(r)).flatMap((r) => walk(r));

describe("the example does not use the old word for the biggest polygon", () => {
  test("no file or folder is named for it", () => {
    expect(files.filter((f) => OLD_WORD.test(relative(EXAMPLES, f)))).toEqual([]);
  });

  test("no line of any text file in the app or the bundle holds it", () => {
    const hits: string[] = [];
    for (const f of files.filter((p) => TEXT.test(p))) {
      readFileSync(f, "utf8")
        .split("\n")
        .forEach((line, i) => {
          if (OLD_WORD.test(line)) hits.push(`${relative(EXAMPLES, f)}:${i + 1}`);
        });
    }
    expect(hits).toEqual([]);
  });

  test("the registry's badge says complex, with what that means", () => {
    const src = readFileSync(resolve(APP, "client/src/panels/Registry.tsx"), "utf8");
    expect(src).toContain('title="50,000 or more vertices in one polygon">complex</span>');
  });
});
