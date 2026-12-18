// The drawer and the docs slice a snippet with one function, kept in a module a browser bundle can load.
import { readFileSync } from "node:fs";
import { expect, test } from "vitest";
import * as extract from "../../../scripts/extract_sources.mjs";
import { extractSnippet } from "../../../scripts/snippet.mjs";

test("the drawer's slicer is the docs' slicer", () => {
  expect(extract.extractSnippet).toBe(extractSnippet);
});

test("the slicer imports nothing and touches no Node API, so the docs can bundle it", () => {
  const src = readFileSync(new URL("../../../scripts/snippet.mjs", import.meta.url), "utf8");
  expect(src).not.toMatch(/^\s*import\s/m);
  expect(src).not.toMatch(/\brequire\(|\bprocess\.|node:/);
});
