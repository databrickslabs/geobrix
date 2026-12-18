// What "Clear cache" does to localStorage: it removes the app's own keys (`strata-*`) except the ones that are the presenter's choices. A key this app does not
// own is never touched.
import { BASEMAP_KEY, CUT_KEY, CUT_PRESETS_KEY, SKIM_KEY, STEP_BY_STEP_KEY } from "../shell/prefs";
import { THEME_KEY } from "../shell/Theme";
import { RECORDING_KEY } from "../recording";
import { clientCaches } from "./registry";
import { EPOCH_KEY } from "./epoch";
import { FALLBACK_KEY } from "../map/engineState";

/** The keys that stay: the theme, the presenter's settings (basemap, Skim, how diagrams build, the cut of the talk and its presets, the fallback switch, the chosen recording), and the cache epoch itself (it is how a reload keeps the new URLs). */
export const KEPT_KEYS: readonly string[] = [THEME_KEY, BASEMAP_KEY, SKIM_KEY, STEP_BY_STEP_KEY, CUT_KEY, CUT_PRESETS_KEY, FALLBACK_KEY, RECORDING_KEY, EPOCH_KEY];

/** The prefix of every key the app writes. */
export const APP_PREFIX = "strata-";

interface StorageLike {
  readonly length: number;
  key(i: number): string | null;
  removeItem(key: string): void;
}

/** The app's keys that Clear cache removes: `strata-*`, less `KEPT_KEYS`. */
export function clearableKeys(storage: Pick<StorageLike, "length" | "key">): string[] {
  const keys: string[] = [];
  for (let i = 0; i < storage.length; i++) {
    const k = storage.key(i);
    if (k && k.startsWith(APP_PREFIX) && !KEPT_KEYS.includes(k)) keys.push(k);
  }
  return keys;
}

/** Removes them; returns the keys removed. Blocked storage removes nothing. */
export function clearAppStorage(storage: StorageLike | undefined = safeStorage()): string[] {
  if (!storage) return [];
  try {
    const keys = clearableKeys(storage);
    for (const k of keys) storage.removeItem(k);
    return keys;
  } catch {
    return [];
  }
}

function safeStorage(): Storage | undefined {
  try {
    return window.localStorage;
  } catch {
    return undefined;
  }
}

clientCaches.register("storage.local", "the app's own localStorage keys (strata-*), except the theme and the presenter's settings", () => clearAppStorage().length, { fixed: true });
