import { describe, expect, test } from "vitest";
import { extractSnippet, extractAll, sourceKey } from "../../../scripts/extract_sources.mjs";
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
