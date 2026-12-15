import type { BasemapChoice } from "../map/basemap";

/** The presenter's settings that survive a reload: the basemap choice, Skim and how diagrams build. Theme has its own key (Theme.ts). */
export const BASEMAP_KEY = "strata-basemap";
export const SKIM_KEY = "strata-skim";
export const STEP_BY_STEP_KEY = "strata-step-by-step";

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
