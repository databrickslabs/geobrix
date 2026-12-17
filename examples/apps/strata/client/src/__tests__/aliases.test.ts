// The names the app shows for the ids of its data (content/aliases.json): a question Genie suggests reads as the app does, in the vetting and in a fresh ask.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { cleanQuestion, NAMES } from "../agent/aliases";
import { genieDock, resetAgent } from "../agent/genieDockStore";
import { recommendAltPrompt, recommendPrompt } from "../agent/recommends";
import { AOIS, AOI_NAMES } from "../aoi";
import type { GenieAnswer } from "../queries/genie";

const HERE = dirname(fileURLToPath(import.meta.url));
const APP = resolve(HERE, "../../..");
const IDS = /hero|escarpment|aoi[-_ ]?s\b/i;

describe("the rewrite", () => {
  test.each([
    ["How many wells are within Lease A (hero)?", "How many wells are within Lease A?"],
    ["Compare new pads on Lease B (escarpment) with Lease A (hero).", "Compare new pads on Lease B with Lease A."],
    ["Which cells are within the AOI-S area?", "Which cells are within the Loving and Ward screening area?"],
  ])("%s", (dirty, clean) => {
    expect(cleanQuestion(dirty)).toBe(clean);
    expect(cleanQuestion(clean)).toBe(clean);
  });

  test.each([
    ["How many pads are on the hero lease?", "How many pads are on Lease A?"],
    ["Which wells sit on the escarpment lease?", "Which wells sit on Lease B?"],
    ["What is the slope of the hero AOI?", "What is the slope of Lease A?"],
    ["How many acres are in the 'escarpment' lease area?", "How many acres are in Lease B?"],
    ["aoi_s cells with the most asset classes?", "The Loving and Ward screening area cells with the most asset classes?"],
    ["AOI-S: which cells hit the most classes?", "The Loving and Ward screening area: which cells hit the most classes?"],
  ])("a bare name in a lease context: %s", (dirty, clean) => {
    expect(cleanQuestion(dirty)).toBe(clean);
  });

  test.each([
    "Which operator is the hero of the basin, by wells drilled?",
    "How many wells sit on the Capitan escarpment?",
    "What is the hero image of the lease A page?",
    "Which pads sit above the escarpment, in Loving County?",
  ])("a word outside a lease context stays: %s", (q) => {
    expect(cleanQuestion(q)).toBe(q);
  });

  test("the names are the app's: the leases are the prefixes of its switch labels, and no rule has a capture group", () => {
    expect(NAMES.leases).toEqual({ hero: "Lease A", escarpment: "Lease B" });
    for (const n of AOI_NAMES) expect(AOIS[n].label.startsWith(`${NAMES.leases[n]}:`), n).toBe(true);
    for (const r of NAMES.rules) {
      expect(r.find.replace(/\\[()]/g, "").replace(/\(\?:/g, "")).not.toContain("(");
      expect([...Object.values(NAMES.leases), NAMES.area]).toContain(r.to);
    }
  });
});

describe("the ask for ideas", () => {
  test("a map about the leases or the screening area names them, and says to use those names; a map of wells does not", () => {
    for (const p of [recommendPrompt(["Imagery"], "Lease A, the basin floor"), recommendAltPrompt(["The two leases"], "the Permian Basin")]) {
      expect(p).toContain("Use these names where they apply: Lease A, Lease B and the Loving and Ward screening area.");
    }
    expect(recommendPrompt(["Wells"], "a well pad")).not.toContain("Use these names");
  });
});

describe("fresh ideas", () => {
  beforeEach(() => resetAgent());
  afterEach(() => resetAgent());
  test("are rewritten before they are shown, so the chip sends the clean words", async () => {
    const ask = async (): Promise<GenieAnswer> => ({ sql: null, text: "", columns: [], rows: [], suggestedQuestions: ["How many wells are within Lease A (hero)?", "Which cells are within the AOI-S area?", "Which pads sit on Lease B (escarpment)?"] }) as unknown as GenieAnswer;
    await genieDock.askFresh("agent-genie", "p", ask as never);
    expect(genieDock.get().fresh.questions).toEqual(["How many wells are within Lease A?", "Which cells are within the Loving and Ward screening area?", "Which pads sit on Lease B?"]);
  });
});

describe("what is stored", () => {
  const files = (dir: string): string[] => readdirSync(dir).flatMap((f) => (statSync(join(dir, f)).isDirectory() ? files(join(dir, f)) : f.endsWith(".json") ? [join(dir, f)] : []));
  const vettedQuestions = (v: unknown): string[] => {
    if (Array.isArray(v)) return v.flatMap(vettedQuestions);
    if (v && typeof v === "object") return Object.entries(v).flatMap(([k, x]) => (k === "vetted" && Array.isArray(x) ? x.map((q) => String((q as { question?: unknown }).question)) : vettedQuestions(x)));
    return [];
  };
  test("no vetted question in the fixtures or the e2e recordings carries an id", () => {
    const all = [join(APP, "fixtures", "genie", "recommends.json"), ...files(join(APP, "e2e", "fixtures"))].flatMap((f) => vettedQuestions(JSON.parse(readFileSync(f, "utf8"))));
    expect(all.length).toBeGreaterThan(0);
    expect(all.filter((q) => IDS.test(q))).toEqual([]);
  });
});
