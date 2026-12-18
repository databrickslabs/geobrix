// The shape of one "under the hood" entry. Every entry says the same four things in the same order, in few words:
//   headline  the concept, up to 6 words
//   sentence  why it matters, one sentence of up to 20 words
//   facts     2 to 4 measured numbers or names, each a short value and label of up to 4 words together
//   side      which side of the line the component is on: Databricks (the platform) or GeoBrix (what GeoBrix adds)
// then the code (pulled from the repo at build time), a docs link, and a link to the source file. The act script and the explainer
// copy are checked against these limits when the app is built.

import { isSizeKey } from "../scale/model";

export type Side = "databricks" | "geobrix";
export const SIDES: Record<Side, string> = { databricks: "Databricks", geobrix: "GeoBrix" };

export interface Fact {
  /** The number or name, up to 2 words: `27`, `0.13 s`, `FILE`. */
  v: string;
  /** What it is, up to 3 words. */
  l: string;
  /** A time or a rate says how big the data was: a key of the scale tables' size words (scale/model.ts), never a typed number. */
  size?: string;
}

/** A value that is a time: `85 ms`, `2.0 s`, `1-10 s`, `~200 ms`. */
export const isTime = (v: string): boolean => /^[~≈]?\s*\d[\d.,]*(\s*[-–]\s*\d[\d.,]*)?\s*(ms|s)$/i.test(v.trim());

/** The small pictures an entry may carry (drawn in `HoodIcon`). */
export const ICONS = ["file", "table", "fanout", "function", "image", "mountain", "slope", "sigma", "bolt", "database", "report", "layers", "stream", "chat", "polygon", "engines"] as const;
export type IconName = (typeof ICONS)[number];

/** The step end to end, in plain words with its real figures: what goes in, what runs and where, what is stored, and how this map reaches it. */
export interface Flow {
  in: string;
  runs: string;
  stored: string;
  reaches: string;
}
export const FLOW_ROWS: { key: keyof Flow; label: string }[] = [
  { key: "in", label: "Goes in" },
  { key: "runs", label: "Runs" },
  { key: "stored", label: "Stored" },
  { key: "reaches", label: "Reaches the map" },
];

export interface HoodCard {
  headline: string;
  sentence: string;
  side: Side;
  facts: Fact[];
  /** The step's overview (the "This step" tab only): why the analytic is useful to an energy company's geospatial team, in one plain sentence. */
  why?: string;
  /** The step's overview (the "This step" tab only): the step end to end. */
  flow?: Flow;
  /** A public docs page: Databricks docs or the GeoBrix docs. */
  docs?: string;
  icon?: IconName;
}

export const LIMITS = { headline: 6, sentence: 20, tab: 3, fact: 4, factValue: 2, factsMin: 2, factsMax: 4 } as const;

export const wordCount = (s: string): number => s.trim().split(/\s+/).filter(Boolean).length;

const PUBLIC_DOCS = /^https:\/\/(docs\.databricks\.com|www\.databricks\.com|databrickslabs\.github\.io)\//;

/**
 * What is wrong with an entry's card, in plain sentences; `where` names it ("step ras-tiles, target hillshade"). Nothing over the
 * limits passes, so the copy stays short whoever edits it.
 */
export function cardProblems(card: Partial<Record<keyof HoodCard | "tab", unknown>>, where: string, opts: { tab?: boolean } = {}): string[] {
  const out: string[] = [];
  const text = (k: "headline" | "sentence" | "tab", max: number) => {
    const v = card[k];
    if (typeof v !== "string" || !v.trim()) {
      out.push(`${where}: needs a ${k}`);
      return;
    }
    const n = wordCount(v);
    if (n > max) out.push(`${where}: the ${k} is ${n} words, over the ${max} allowed ("${v}")`);
  };
  text("headline", LIMITS.headline);
  text("sentence", LIMITS.sentence);
  if (typeof card.sentence === "string" && /[.!?]["')\]]?\s+\S/.test(card.sentence.trim())) out.push(`${where}: the sentence is more than one sentence`);
  if (opts.tab) text("tab", LIMITS.tab);
  if (card.side !== "databricks" && card.side !== "geobrix") out.push(`${where}: side must be databricks or geobrix`);
  const facts = card.facts;
  if (!Array.isArray(facts) || facts.length < LIMITS.factsMin || facts.length > LIMITS.factsMax) {
    out.push(`${where}: needs ${LIMITS.factsMin} to ${LIMITS.factsMax} facts`);
  } else {
    facts.forEach((f: Partial<Fact>, i) => {
      if (typeof f?.v !== "string" || !f.v.trim() || typeof f?.l !== "string" || !f.l.trim()) {
        out.push(`${where}: fact ${i + 1} needs a value (v) and a label (l)`);
        return;
      }
      if (isTime(f.v) && !f.size) out.push(`${where}: fact ${i + 1} ("${f.v} ${f.l}") is a time with no size: give it a size key, so the data it ran over is beside it`);
      if (f.size !== undefined && !isSizeKey(f.size)) out.push(`${where}: fact ${i + 1} has the size "${f.size}", which is not one of the scale tables' size words`);
      const n = wordCount(f.v) + wordCount(f.l);
      if (n > LIMITS.fact || wordCount(f.v) > LIMITS.factValue) out.push(`${where}: fact ${i + 1} ("${f.v} ${f.l}") is over ${LIMITS.fact} words (its value over ${LIMITS.factValue})`);
    });
  }
  if (card.docs !== undefined && !(typeof card.docs === "string" && PUBLIC_DOCS.test(card.docs))) out.push(`${where}: docs must be a public docs.databricks.com, www.databricks.com or databrickslabs.github.io page`);
  if (card.icon !== undefined && !(ICONS as readonly string[]).includes(card.icon as string)) out.push(`${where}: icon must be one of ${ICONS.join(", ")}`);
  return out;
}

export const OVERVIEW_LIMITS = { why: 32, flow: 36 } as const;

/**
 * What is wrong with the overview of a step (its "This step" tab): a Why line of one plain sentence, and the end-to-end fields filled, each in few words, with
 * real figures where the data goes in and where it is stored (a digit in each).
 */
export function overviewProblems(card: Partial<Record<"why" | "flow", unknown>>, where: string): string[] {
  const out: string[] = [];
  const why = card.why;
  if (typeof why !== "string" || !why.trim()) out.push(`${where}: the overview needs a why, one plain sentence on why the analytic is useful`);
  else {
    if (wordCount(why) > OVERVIEW_LIMITS.why) out.push(`${where}: the why is ${wordCount(why)} words, over the ${OVERVIEW_LIMITS.why} allowed`);
    if (/[.!?]["')\]]?\s+\S/.test(why.trim())) out.push(`${where}: the why is more than one sentence`);
  }
  const flow = card.flow as Partial<Flow> | undefined;
  if (!flow || typeof flow !== "object") return [...out, `${where}: the overview needs a flow (in, runs, stored, reaches)`];
  for (const { key } of FLOW_ROWS) {
    const v = flow[key];
    if (typeof v !== "string" || !v.trim()) out.push(`${where}: flow.${key} is empty`);
    else if (wordCount(v) > OVERVIEW_LIMITS.flow) out.push(`${where}: flow.${key} is ${wordCount(v)} words, over the ${OVERVIEW_LIMITS.flow} allowed`);
  }
  for (const key of ["in", "stored"] as const) if (typeof flow[key] === "string" && !/\d/.test(flow[key] as string)) out.push(`${where}: flow.${key} has no figure: give the real size, count or rows`);
  return out;
}
