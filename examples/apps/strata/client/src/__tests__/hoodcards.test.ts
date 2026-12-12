import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { cardProblems, ICONS, LIMITS, SIDES, wordCount } from "../shell/hoodCard";
import { validateExplainers } from "../shell/content";
import type { ActsFile, Explainers } from "../shell/types";

const HERE = dirname(fileURLToPath(import.meta.url));
const APP = resolve(HERE, "../../..");
const acts = (parse(readFileSync(resolve(APP, "content/acts.yaml"), "utf8")) as ActsFile).acts;
const explainers = parse(readFileSync(resolve(APP, "content/explainers.yaml"), "utf8")) as Explainers;
const steps = acts.flatMap((a) => a.steps);

describe("the shape of every card", () => {
  test("every step's explainer has a card, and the card is inside the limits", () => {
    for (const s of steps) expect(s.explainer && explainers[s.explainer]?.hood, `${s.id} has a card`).toBeTruthy();
    expect(validateExplainers(explainers)).toEqual([]);
  });

  test("every component's card is inside the limits too, and each target has exactly one", () => {
    for (const s of steps) {
      const seen = new Set<string>();
      for (const d of s.drawer ?? []) {
        if (!d.target) continue;
        if (seen.has(d.target)) {
          expect(d.headline, `${s.id}/${d.target}: a later entry has no card`).toBeUndefined();
          continue;
        }
        seen.add(d.target);
        expect(cardProblems(d as never, `${s.id}/${d.target}`, { tab: true })).toEqual([]);
      }
    }
  });

  test("the numbers: a headline of 6 words or fewer, a sentence of 20 or fewer, 2 to 4 facts of 4 words or fewer", () => {
    const cards = [...Object.values(explainers).map((e) => e.hood!), ...steps.flatMap((s) => (s.drawer ?? []).filter((d) => d.headline).map((d) => d as never as NonNullable<typeof explainers[string]["hood"]>))];
    expect(cards.length).toBeGreaterThanOrEqual(30);
    for (const c of cards) {
      expect(wordCount(c.headline), c.headline).toBeLessThanOrEqual(LIMITS.headline);
      expect(wordCount(c.sentence), c.sentence).toBeLessThanOrEqual(LIMITS.sentence);
      expect(c.facts.length).toBeGreaterThanOrEqual(LIMITS.factsMin);
      expect(c.facts.length).toBeLessThanOrEqual(LIMITS.factsMax);
      for (const f of c.facts) expect(wordCount(f.v) + wordCount(f.l), `${c.headline}: ${f.v} ${f.l}`).toBeLessThanOrEqual(LIMITS.fact);
      expect(c.side in SIDES, c.headline).toBe(true);
      if (c.icon) expect(ICONS as readonly string[]).toContain(c.icon);
    }
  });

  test("both sides of the line are told: some cards are Databricks and some are GeoBrix", () => {
    const sides = new Set(Object.values(explainers).map((e) => e.hood!.side));
    expect([...sides].sort()).toEqual(["databricks", "geobrix"]);
  });

  test("the facts are measured numbers, not words: every card has at least one fact with a digit in it", () => {
    for (const [key, e] of Object.entries(explainers)) expect(e.hood!.facts.some((f) => /\d/.test(f.v)), key).toBe(true);
  });

  test("a card over a limit is refused with the number", () => {
    const ok = { headline: "Short headline", sentence: "One short sentence.", side: "geobrix", facts: [{ v: "1", l: "a" }, { v: "2", l: "b" }] };
    expect(cardProblems(ok, "x")).toEqual([]);
    expect(cardProblems({ ...ok, headline: "a b c d e f g" }, "x").join()).toMatch(/headline is 7 words/);
    expect(cardProblems({ ...ok, sentence: `${"w ".repeat(21)}end.` }, "x").join()).toMatch(/sentence is 22 words/);
  });
});

describe("the copy says what the real data says", () => {
  const prose = Object.entries(explainers).flatMap(([key, e]) => [
    [key, e.lead] as const,
    [key, e.hood!.headline] as const,
    [key, e.hood!.sentence] as const,
    ...e.hood!.facts.map((f) => [key, `${f.v} ${f.l}`] as const),
    ...steps.filter((s) => s.explainer === key).flatMap((s) => (s.drawer ?? []).filter((d) => d.sentence).flatMap((d) => [[`${s.id}/${d.target}`, d.sentence!] as const, [`${s.id}/${d.target}`, d.headline!] as const])),
  ]);

  test("no card states what a lease holds: the counts of wells, the state split, the pipelines and the operators come from the data, which the lease follows", () => {
    // The first live deploy found a lease with no pipeline, no federal land, wells in one state and no operator; the lease then moved.
    // A card names no lease's numbers, so it stays true when the lease moves again.
    const bad = /pipeline operators?|new mexico|\bNM\b|\bTX\b|federal land in (the|this|each) (lease|AOI)|wells? (by|per) operator|operators? of|Lease A/i;
    for (const [key, text] of prose) expect(text, key).not.toMatch(bad);
  });

  test("the basin copy is true of any lease: it names the classes every lease reads, not the ones one lease happens to hit", () => {
    expect(explainers["basin-finished"].lead).toMatch(/wells, roads, watersheds and imagery/i);
    expect(explainers["basin-finished"].hood!.sentence).toMatch(/wells, roads, watersheds and imagery/i);
  });
});

describe("the code colours", () => {
  const css = readFileSync(resolve(HERE, "../styles/tokens.css"), "utf8");
  const lum = (hex: string) => {
    const [r, g, b] = [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16) / 255).map((c) => (c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4));
    return 0.2126 * r + 0.7152 * g + 0.0722 * b;
  };
  const ratio = (a: string, b: string) => {
    const [hi, lo] = [lum(a), lum(b)].sort((x, y) => y - x);
    return (hi + 0.05) / (lo + 0.05);
  };
  for (const theme of ["dark", "light"]) {
    test(`the side badges are readable on their own tint (the colour at 12% over the panel), ${theme} theme`, () => {
      const block = css.slice(css.indexOf(`:root[data-theme="${theme}"]`));
      const body = block.slice(0, block.indexOf("\n}"));
      const get = (name: string) => new RegExp(`--${name}:\\s*(#[0-9a-f]{6})`, "i").exec(body)?.[1];
      const panel = get("panel")!;
      const side = { databricks: get("accent-text")!, geobrix: get("side-geobrix")! };
      const mix = (a: string, b: string, t: number) => "#" + [1, 3, 5].map((i) => Math.round(parseInt(a.slice(i, i + 2), 16) * t + parseInt(b.slice(i, i + 2), 16) * (1 - t)).toString(16).padStart(2, "0")).join("");
      for (const [name, colour] of Object.entries(side)) expect(ratio(colour, mix(colour, panel, 0.12)), `${theme} ${name} ${colour}`).toBeGreaterThanOrEqual(4.5);
    });

    test(`every highlight colour is at least 4.5:1 on the code background, ${theme} theme`, () => {
      const block = css.slice(css.indexOf(`:root[data-theme="${theme}"]`));
      const end = block.indexOf("\n}");
      const body = block.slice(0, end);
      const bg = /--code-bg:\s*(#[0-9a-f]{6})/i.exec(body)![1];
      const colours = [...body.matchAll(/--hl-([a-z]+):\s*(#[0-9a-f]{6})/gi)];
      expect(colours.map((m) => m[1]).sort()).toEqual(["base", "builtin", "comment", "keyword", "number", "params", "string", "title"]);
      for (const m of colours) expect(ratio(m[2], bg), `${theme} ${m[1]} ${m[2]} on ${bg}`).toBeGreaterThanOrEqual(4.5);
    });
  }
});
