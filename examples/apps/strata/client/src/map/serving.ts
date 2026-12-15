// The serving system the map reads from: the footer's Tiles source, and the fallback switch. A change of either starts the reading again, so the speed shown for
// the new selection is the speed of that system:
//   - the tiles this page holds are dropped (tileCache.ts), so nothing read before the change answers the map;
//   - the times of the selected source start again (the p50 is of the tiles read since the change);
//   - the app server drops the tiles it holds for that source (`POST /api/admin/serving/<source>/evict`), and the first tile waits for it, so a tile read right
//     after the change is not answered from a cache the last selection filled.
// A step change is not a change of serving system: nothing here runs for it, and the tiles stay.
import { servingApi, type ServingApi } from "../api";
import type { TileSource } from "../shell/Footer";
import { fallbackSetting } from "./engineState";
import { tileCache, type TileLru } from "./tileCache";
import { telemetry, type TileTelemetry } from "./telemetry";

/** How long a tile waits for the server to empty its cache: past it the tile goes on (the server's own `x-strata-cache` header still says when it was a hit). */
export const EVICT_WAIT_MS = 2000;

export interface ServingDeps {
  cache?: Pick<TileLru, "clear">;
  telemetry?: Pick<TileTelemetry, "resetSamples">;
  api?: Pick<ServingApi, "evict">;
  fallback?: () => boolean;
  waitMs?: number;
}

export function makeServing(deps: ServingDeps = {}) {
  const cache = deps.cache ?? tileCache;
  const times = deps.telemetry ?? telemetry;
  const api = deps.api ?? servingApi;
  const fallbackNow = deps.fallback ?? (() => fallbackSetting.get());
  const waitMs = deps.waitMs ?? EVICT_WAIT_MS;
  let source: TileSource = "volume";
  let fallbackOn = fallbackNow();
  let gate: Promise<void> = Promise.resolve();

  /** Empties what the previous selection filled, and the server's tiles of this one; the tile protocols wait on `ready()`. */
  function restart(): void {
    cache.clear();
    times.resetSamples(source);
    const asked = api.evict(source).then(
      () => undefined,
      () => undefined,
    );
    let timer: ReturnType<typeof setTimeout> | undefined;
    const late = new Promise<void>((resolve) => {
      timer = setTimeout(resolve, waitMs);
    });
    gate = Promise.race([asked, late]).finally(() => clearTimeout(timer));
  }

  return {
    /** The Tiles source the page reads from now. A different one restarts the reading; the same one is nothing. */
    select(next: TileSource): boolean {
      if (next === source) return false;
      source = next;
      restart();
      return true;
    },
    /** The fallback setting changed (`fallbackSetting` calls this): it is part of the serving system, so it restarts the reading too. */
    setFallback(next: boolean): boolean {
      if (next === fallbackOn) return false;
      fallbackOn = next;
      restart();
      return true;
    },
    /** The page opened: the server may hold tiles from an earlier visit, so the selected source starts from its own reads too. */
    boot(initial: TileSource): void {
      source = initial;
      fallbackOn = fallbackNow();
      restart();
    },
    /** Resolves once the server has emptied its tiles for the source selected last (at once when nothing is pending). */
    ready(): Promise<void> {
      return gate;
    },
    current: () => ({ source, fallbackOn }),
  };
}

export type Serving = ReturnType<typeof makeServing>;

export const serving: Serving = makeServing();

fallbackSetting.subscribe(() => void serving.setFallback(fallbackSetting.get()));
