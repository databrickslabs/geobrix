// The tile engines as the page names them, and the presenter's fallback setting.
import { useSyncExternalStore } from "react";
import type { EngineState, EngineStateName } from "../../../server/routes/engineConnect";
import type { TileSource } from "../shell/Footer";

/**
 * Whether a tile an engine cannot give is replaced by the Volume's (on), or shown as the gap it is (off). Off: what the map shows is what the selected
 * engine served, and a message says what is wrong and lets the presenter choose (wait, fill from the Volume, or another engine). One constant decides the
 * first load; the presenter's choice is kept in the browser after that.
 */
export const FALLBACK_DEFAULT_ON = false;
export const FALLBACK_KEY = "strata-fallback";
/** The engine the route gives up on after this long (server `FALLBACK_TIMEOUT_MS`), for the words of the badge. */
export const ENGINE_TIMEOUT_S = 1.5;
/** The query parameter that carries "fallback off" on a tile URL, so the map asks again when the setting changes. */
export const FALLBACK_PARAM = "fb";

interface StorageLike {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
}

export function makeFallbackSetting(storage?: StorageLike | null) {
  const safe = (): StorageLike | null => {
    try {
      return storage === undefined ? window.localStorage : storage;
    } catch {
      return null;
    }
  };
  const read = (): boolean => {
    try {
      const v = safe()?.getItem(FALLBACK_KEY);
      return v === "0" ? false : v === "1" ? true : FALLBACK_DEFAULT_ON;
    } catch {
      return FALLBACK_DEFAULT_ON;
    }
  };
  let on = read();
  const listeners = new Set<() => void>();
  return {
    get: () => on,
    set(next: boolean) {
      if (next === on) return;
      on = next;
      try {
        safe()?.setItem(FALLBACK_KEY, next ? "1" : "0");
      } catch {
        // Blocked storage: the choice holds for this page.
      }
      for (const l of listeners) l();
    },
    subscribe(cb: () => void) {
      listeners.add(cb);
      return () => void listeners.delete(cb);
    },
  };
}

export const fallbackSetting = makeFallbackSetting();

/** The fallback setting, live. */
export function useFallback(): boolean {
  return useSyncExternalStore(fallbackSetting.subscribe, fallbackSetting.get, fallbackSetting.get);
}

export interface EngineName {
  /** The words of the footer's select and the badge. */
  label: string;
  /** What serves the tile, in a line. */
  how: string;
}

export const ENGINE_NAMES: Record<TileSource, EngineName> = {
  volume: { label: "Volume PMTiles", how: "PMTiles archives on a Unity Catalog Volume, read by range requests" },
  dbsql: { label: "DBSQL", how: "a SQL warehouse, one statement for each tile" },
  rt: { label: "Lakehouse RT", how: "Lakehouse//RT, one synchronous statement for each tile" },
  lakebase: { label: "Lakebase", how: "Postgres with PostGIS makes the wells and watersheds with ST_AsMVT" },
};

/** The source a header names, when it is one of ours. */
export function asTileSource(v: string): TileSource | null {
  return v === "volume" || v === "dbsql" || v === "rt" || v === "lakebase" ? v : null;
}

/** Why a tile did not come from the engine asked, in words. */
export function reasonWords(reason: string, source?: string): string {
  switch (reason) {
    case "timeout":
      return `the engine took over ${ENGINE_TIMEOUT_S} s (a cold warehouse?)`;
    case "missing":
      return "the tile is not in the engine's table";
    case "unsupported":
      return source === "lakebase" ? "Lakebase makes the wells from zoom 10 and the watersheds from zoom 11, and only for the basin tiles" : "the engine does not make this tileset or zoom";
    case "error":
      return "the engine answered with an error";
    case "unconfigured":
      return "the app has no connection to the engine";
    case "not-recorded":
      return "the tile is not in the recording";
    default:
      return reason;
  }
}

/** What an engine is doing now (`GET /api/engines/state`), for the badge's words while its tiles are slow; null when the app cannot say. */
export async function fetchEngineState(source: TileSource, fetchFn: typeof fetch = (...a) => fetch(...a), signal?: AbortSignal): Promise<EngineStateName | null> {
  if (source === "volume") return null;
  try {
    const res = await fetchFn(`/api/engines/state?source=${source}`, { signal });
    if (!res.ok) return null;
    return ((await res.json()) as EngineState).state ?? null;
  } catch {
    return null;
  }
}
