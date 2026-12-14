// Words the talk does not use. "Monster" made the biggest polygon sound like one the product cannot handle: it is "complex" on screen. Code identifiers, file names and
// CSS classes keep the old word for now; only what a viewer reads is held to this.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";

const HERE = dirname(fileURLToPath(import.meta.url));
const APP = resolve(HERE, "../../..");
const text = (v: unknown, path = "", out: [string, string][] = []): [string, string][] => {
  if (typeof v === "string") out.push([path, v]);
  else if (Array.isArray(v)) v.forEach((x, i) => text(x, `${path}[${i}]`, out));
  else if (v && typeof v === "object") for (const [k, x] of Object.entries(v)) text(x, path ? `${path}.${k}` : k, out);
  return out;
};
/** A field that is code (a file, a marker in it, a language, a docs link, an id), not words a viewer reads. */
const CODE_FIELD = /(^|\.)(file|start|end|lang|docs|id|target|explainer|panel|diagram|icon|side|layer|layers|view|kind|functions|image|src)(\[\d+\])?$/;
const words = (data: unknown) => text(data).filter(([p]) => !CODE_FIELD.test(p) && !/\.id$|\.target$/.test(p));

describe("what a viewer reads has no 'monster'", () => {
  test("the copy of every explainer, and every step's title, tab, headline, sentence and fact", () => {
    const explainers = parse(readFileSync(resolve(APP, "content/explainers.yaml"), "utf8"));
    const acts = parse(readFileSync(resolve(APP, "content/acts.yaml"), "utf8"));
    const bad = [...words(explainers), ...words(acts)].filter(([, v]) => /monster/i.test(v));
    expect(bad).toEqual([]);
  });

  test("the comments of the serving schema, which the app shows", () => {
    const schema = JSON.parse(readFileSync(resolve(APP, "content/serving_schema.json"), "utf8"));
    expect(text(schema).filter(([, v]) => /monster/i.test(v))).toEqual([]);
  });

  test("the registry's badge says complex, with what that means", async () => {
    const src = readFileSync(resolve(APP, "client/src/panels/Registry.tsx"), "utf8");
    expect(src).toContain('title="50,000 or more vertices in one polygon">complex</span>');
    // Every string a panel shows: no quoted word or JSX text with 'monster' in it, apart from the names of code (queries, classes, components).
    const panels = ["Registry", "MonsterCard", "ChangeCard", "ViewshedCard", "ScaleChangeCard", "Replay"].map((f) => readFileSync(resolve(APP, `client/src/panels/${f}.tsx`), "utf8"));
    for (const code of panels) {
      const visible = code
        .replace(/className="[^"]*"/g, "")
        .replace(/import[^\n]*\n/g, "")
        .replace(/\b(is-)?monster[-\w]*|MonsterCard|MONSTER_VERTICES|"monster"/g, "")
        .match(/>[^<>{}]*monster[^<>{}]*<|"[^"\n]*monster[^"\n]*"/gi);
      expect(visible ?? []).toEqual([]);
    }
  });
});
