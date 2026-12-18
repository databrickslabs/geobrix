import type { BasemapChoice } from "../map/basemap";
import type { Cut, Preset } from "./cut";

/** The presenter's settings that survive a reload: the basemap choice, Skim, how diagrams build, and the cut of the talk with its presets. Theme has its own key (Theme.ts). */
export const BASEMAP_KEY = "strata-basemap";
export const SKIM_KEY = "strata-skim";
export const STEP_BY_STEP_KEY = "strata-step-by-step";
/** The steps hidden in the current cut of the talk, by id (a JSON list), and the cuts kept by name. Ids, not link names: a renamed label keeps its cut. */
export const CUT_KEY = "strata-cut";
export const CUT_PRESETS_KEY = "strata-cut-presets";

interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}

function store(storage?: StorageLike): StorageLike | null {
  try {
    return storage ?? window.localStorage;
  } catch (_e) {
    // Storage is blocked: the settings last for this page only.
    return null;
  }
}

function read(key: string, storage?: StorageLike): string | null {
  try {
    return store(storage)?.getItem(key) ?? null;
  } catch (_e) {
    return null;
  }
}

function write(key: string, value: string, storage?: StorageLike): void {
  try {
    store(storage)?.setItem(key, value);
  } catch (_e) {
    // Storage is full or blocked: the choice still holds for this page.
  }
}

/** The saved basemap choice; anything else, or nothing, is gray (the canvas of the theme). */
export function readBasemap(storage?: StorageLike): BasemapChoice {
  const v = read(BASEMAP_KEY, storage);
  return v === "imagery" || v === "topo" ? v : "gray";
}

export function saveBasemap(choice: BasemapChoice, storage?: StorageLike): void {
  write(BASEMAP_KEY, choice, storage);
}

/** Skim is off unless it was saved on. */
export function readSkim(storage?: StorageLike): boolean {
  return read(SKIM_KEY, storage) === "1";
}

export function saveSkim(on: boolean, storage?: StorageLike): void {
  write(SKIM_KEY, on ? "1" : "0", storage);
}

/** Diagrams open fully built unless "Build diagrams step by step" was saved on. */
export function readStepByStep(storage?: StorageLike): boolean {
  return read(STEP_BY_STEP_KEY, storage) === "1";
}

export function saveStepByStep(on: boolean, storage?: StorageLike): void {
  write(STEP_BY_STEP_KEY, on ? "1" : "0", storage);
}

function readJson(key: string, storage?: StorageLike): unknown {
  const v = read(key, storage);
  if (v === null) return null;
  try {
    return JSON.parse(v);
  } catch (_e) {
    return null;
  }
}

const knownIds = (v: unknown, known: ReadonlySet<string>): string[] => (Array.isArray(v) ? v.filter((id): id is string => typeof id === "string" && known.has(id)) : []);

/** The hidden steps of the kept cut; an id the talk does not have (a step removed since) is dropped. */
export function readCut(known: ReadonlySet<string>, storage?: StorageLike): string[] {
  return knownIds(readJson(CUT_KEY, storage), known);
}

export function saveCut(cut: Cut, storage?: StorageLike): void {
  write(CUT_KEY, JSON.stringify([...cut.hidden]), storage);
}

/** The kept presets: each needs a name; an id the talk does not have is dropped from it. Names are unique, ignoring case and spaces (they key the list): the later one wins. */
export function readPresets(known: ReadonlySet<string>, storage?: StorageLike): Preset[] {
  const v = readJson(CUT_PRESETS_KEY, storage);
  if (!Array.isArray(v)) return [];
  const kept = v.flatMap((p: unknown) => {
    const o = p as { name?: unknown; hidden?: unknown } | null;
    return o && typeof o.name === "string" && o.name.trim() && Array.isArray(o.hidden) ? [{ name: o.name.trim(), hidden: knownIds(o.hidden, known) }] : [];
  });
  return kept.filter((p, i) => !kept.slice(i + 1).some((q) => q.name.toLowerCase() === p.name.toLowerCase()));
}

export function savePresets(presets: Preset[], storage?: StorageLike): void {
  write(CUT_PRESETS_KEY, JSON.stringify(presets.map((p) => ({ ...p, name: p.name.trim() }))), storage);
}
