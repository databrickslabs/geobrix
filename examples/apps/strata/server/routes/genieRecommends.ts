// What Genie recommends for a map, as the pre-show vetted it: `GET /api/genie/recommends?step=<id>` answers up to three questions the Genie space was asked
// once each, with the seconds each took, its rows, and whether its rows draw on the map. The vetting (lakeflow `verify/genie_recommends.py`) writes one JSON file,
// `<data volume>/genie/recommends.json`, with every step it vetted; this route reads it as the app's identity and keeps it a day, so the dock shows the ideas at once.
// A step that was not vetted, a file that is not there and a read that fails all answer an empty set (the dock then offers fresh ideas, or the curated Suggestions).
// In recorded mode the answer plays from the recording like any other /api response.
import type express from "express";
import { appCaches } from "../cache/registry.js";
import type { RecRoot } from "../recordingFs.js";

export const RECOMMENDS_PATH = "/api/genie/recommends";
/** The folder and the file of the data volume the pre-show writes. */
export const RECOMMENDS_DIR = "genie";
export const RECOMMENDS_FILE = "recommends.json";
/** The most questions a step shows. */
export const MAX_VETTED = 3;
/** How long the file is kept; a file that is not there (or cannot be read) is asked for again after the shorter time. */
export const RECOMMENDS_TTL_MS = 24 * 3600_000;
export const RECOMMENDS_MISS_MS = 15_000;
const STEP = /^[a-z0-9][a-z0-9-]{0,63}$/;

export interface VettedQuestion {
  question: string;
  /** How long Genie took to answer it when it was vetted. */
  seconds: number;
  rows: number;
  /** Its rows have a place the map knows (a geometry, lon and lat, a box, a cell or a known id). */
  draws: boolean;
  role: string | null;
}

export interface Recommends {
  step: string;
  generatedAt: string | null;
  /** The words Genie was asked for suggestions with, and the layer titles and the area they were made of: a fresh ask uses the same. */
  prompt: string | null;
  titles: string[];
  area: string | null;
  vetted: VettedQuestion[];
}

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
const text = (v: unknown): string | null => (typeof v === "string" && v.trim() ? v : null);

function vettedOf(v: unknown): VettedQuestion | null {
  if (!isObject(v)) return null;
  const question = text(v.question);
  if (!question || typeof v.seconds !== "number" || !Number.isFinite(v.seconds) || typeof v.rows !== "number" || !Number.isFinite(v.rows) || typeof v.draws !== "boolean") return null;
  return { question, seconds: v.seconds, rows: v.rows, draws: v.draws, role: text(v.role) };
}

/** The vetted set of one step from the text of the file: the entries that are whole, those that draw on the map first, at most `MAX_VETTED`. */
export function parseRecommends(fileText: string | null, step: string): Recommends {
  const empty: Recommends = { step, generatedAt: null, prompt: null, titles: [], area: null, vetted: [] };
  if (fileText === null) return empty;
  let doc: unknown;
  try {
    doc = JSON.parse(fileText);
  } catch {
    return empty;
  }
  if (!isObject(doc)) return empty;
  const generatedAt = text(doc.generated_at);
  const s = isObject(doc.steps) ? doc.steps[step] : undefined;
  if (!isObject(s)) return { ...empty, generatedAt };
  const list = (Array.isArray(s.vetted) ? s.vetted : []).map(vettedOf).filter((x): x is VettedQuestion => x !== null);
  // The sort is stable: those that draw first, each group in the order the pre-show kept them.
  const vetted = [...list.filter((x) => x.draws), ...list.filter((x) => !x.draws)].slice(0, MAX_VETTED);
  return { step, generatedAt, prompt: text(s.prompt), titles: Array.isArray(s.titles) ? s.titles.filter((t): t is string => typeof t === "string") : [], area: text(s.area), vetted };
}

/** The text of the file in a root (a Volume folder or a local one), or null when it is not there. */
export function readRecommends(root: RecRoot): Promise<string | null> {
  return root.open(RECOMMENDS_DIR).read(RECOMMENDS_FILE);
}

export interface RecommendsDeps {
  read: () => Promise<string | null>;
  now?: () => number;
  log?: (line: string) => void;
}

export function makeRecommends(deps: RecommendsDeps) {
  const now = deps.now ?? Date.now;
  const log = deps.log ?? ((l: string) => console.warn(l));
  let kept: { at: number; text: string | null; ok: boolean } | null = null;
  appCaches.register("genie.recommends", "the file of vetted questions the pre-show wrote (kept a day; a file that is not there, 15 seconds)", () => {
    const n = kept ? 1 : 0;
    kept = null;
    return n;
  });
  async function file(): Promise<string | null> {
    if (kept && now() - kept.at < (kept.text !== null && kept.ok ? RECOMMENDS_TTL_MS : RECOMMENDS_MISS_MS)) return kept.text;
    try {
      kept = { at: now(), text: await deps.read(), ok: true };
    } catch (e) {
      log(`[genie-recommends] cannot read ${RECOMMENDS_DIR}/${RECOMMENDS_FILE}: ${e instanceof Error ? e.message : String(e)}`);
      kept = { at: now(), text: null, ok: false };
    }
    return kept.text;
  }
  return {
    async get(step: string): Promise<Recommends> {
      return parseRecommends(await file(), step);
    },
  };
}

export type RecommendsSource = ReturnType<typeof makeRecommends>;

export function registerRecommendsRoute(app: express.Application, source: RecommendsSource): void {
  app.get(RECOMMENDS_PATH, async (req, res) => {
    const step = req.query.step;
    if (typeof step !== "string" || !STEP.test(step)) {
      res.status(400).json({ error: "step is the id of a step" });
      return;
    }
    res.setHeader("Cache-Control", "no-store");
    res.json(await source.get(step));
  });
}
