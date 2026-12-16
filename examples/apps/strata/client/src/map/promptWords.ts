// What the map says when the engine it was told to read from does not serve some tiles of the view, and the fallback to the Volume is off: what is wrong, with
// the engine named, per tileset. The words are built here so a test can read each of them.
import type { EngineStateName } from "../../../server/routes/engineConnect";
import { fmtElapsed, fmtTiles } from "../panels/format";
import type { TileSource } from "../shell/Footer";
import { ENGINE_NAMES, ENGINE_TIMEOUT_S } from "./engineState";
import type { Unserved } from "./telemetry";

export interface PromptLine {
  reason: string;
  /** The tilesets with this reason. */
  tilesets: string[];
  tiles: number;
  text: string;
}

const names = (t: string[]): string => (t.length <= 2 ? t.join(" and ") : `${t.slice(0, 2).join(", ")} and ${t.length - 2} more`);

/** One line for each reason, most tiles first. `asked` is how many tiles the view has asked of the engine so far. */
export function promptLines(source: TileSource, gaps: Unserved[], asked: number): PromptLine[] {
  const engine = ENGINE_NAMES[source].label;
  const by = new Map<string, Unserved[]>();
  for (const g of gaps) by.set(g.reason, [...(by.get(g.reason) ?? []), g]);
  const lines = [...by].map(([reason, gs]) => {
    const tilesets = [...new Set(gs.map((g) => g.tileset))].sort();
    const tiles = gs.length;
    const of = asked >= tiles ? ` (${tiles} of ${asked} tiles)` : "";
    let text: string;
    switch (reason) {
      case "timeout":
        text = `${engine} is slow here: ${tiles} of ${Math.max(asked, tiles)} tiles took over ${ENGINE_TIMEOUT_S} s`;
        break;
      case "error":
        text = `${engine} is unavailable (it answered with an error)${of}`;
        break;
      case "missing":
        text = `${engine} has no ${names(tilesets)} ${tilesets.length === 1 ? "tileset" : "tilesets"}`;
        break;
      case "unsupported":
        text = `${engine} does not make ${names(tilesets)} at this zoom`;
        break;
      case "unconfigured":
        text = `The app has no connection to ${engine}`;
        break;
      default:
        text = `${engine}: ${reason}${of}`;
    }
    return { reason, tilesets, tiles, text };
  });
  return lines.sort((a, b) => b.tiles - a.tiles);
}

/** A reason a wait can help: the engine was busy or down, not lacking the data. */
export const WAITABLE = new Set(["timeout", "error"]);

/** What the badge knows of the engine it waits on: what the engine is doing, how long the page has been waiting, and what it has had from it. */
export interface EngineWait {
  /** What `GET /api/engines/state` last said; null before it has, or in a recording. */
  state: EngineStateName | null;
  /** How long since the page began reading from this engine (the switch to it, or the step), in ms; said as a clock. */
  sinceMs: number;
  /** The tiles this engine has served since then. */
  served: number;
  /** The Volume stands in for the tiles that are waiting. */
  fallbackOn: boolean;
  /** The chip has already said the engine was waiting: coming up is then said as ready. */
  waited: boolean;
}

/** What the badge is waiting on: a warehouse that is starting, a compute that is waking, or the first answer of an engine that is up. */
export type WaitKind = "starting" | "waking" | "first";

/** The wait the slow tiles are, when the engine's state says what it is waiting on; null when it is just slow (or the state is not known). */
export function waitKind(source: TileSource, gaps: Unserved[], wait: EngineWait | null | undefined): WaitKind | null {
  if (!wait || !gaps.some((g) => g.reason === "timeout")) return null;
  if (source === "lakebase") {
    if (wait.state === "waking" || wait.state === "idle" || wait.state === "starting") return "waking";
  } else if (wait.state === "starting" || wait.state === "stopped") return "starting";
  return wait.state === "running" && wait.served === 0 ? "first" : null;
}

const tiles = (n: number): string => `${fmtTiles(n)} tile${n === 1 ? "" : "s"}`;

/**
 * The short words of the chip while the presenter waits. With what the badge knows of the engine (`wait`) the slow tiles say what is waited on: a warehouse
 * that is starting, a compute that is waking, or the first answer of an engine that is up; otherwise they are just slow. With the Volume standing in, only a
 * wait says anything (the strip says the rest), and it says the Volume shows meanwhile.
 */
export function chipText(source: TileSource, gaps: Unserved[], hadIssue: boolean, wait?: EngineWait | null): string | null {
  const engine = ENGINE_NAMES[source].label;
  if (gaps.length === 0) {
    if (!hadIssue || wait?.fallbackOn) return null;
    // Tiles that left the view are not served: an engine that has served nothing is not said to be ready.
    if (wait?.waited) return wait.served > 0 ? `${engine}: ready, all tiles served` : null;
    return `${engine}: all tiles served`;
  }
  const slow = gaps.filter((g) => g.reason === "timeout").length;
  const down = gaps.filter((g) => g.reason === "error" || g.reason === "unconfigured").length;
  const lack = gaps.length - slow - down;
  const kind = waitKind(source, gaps, wait);
  if (wait?.fallbackOn && !kind) return null;
  const since = fmtElapsed(wait?.sinceMs ?? null);
  const slowWords =
    kind === "starting"
      ? `the warehouse is starting, waiting on its first answer · ${since} (${tiles(slow)} waiting)`
      : kind === "waking"
        ? `the compute is waking up · ${since} (${tiles(slow)} waiting)`
        : kind === "first"
          ? `waiting on the first answer · ${since} (${tiles(slow)})`
          : slow
            ? `${tiles(slow)} still slow`
            : "";
  const parts = [slowWords, down ? `${tiles(down)} still failing` : "", lack ? `${tiles(lack)} the engine does not have` : ""].filter(Boolean);
  return `${engine}: ${parts.join(", ")}${kind && wait?.fallbackOn ? ", showing Volume tiles meanwhile" : ""}`;
}

/** When to ask again for the tiles that were slow or failed: after the route's 5 s cool-down, then less and less often, never more than every 20 s. */
export function retryDelayMs(attempt: number): number {
  return Math.min(20_000, 6_000 * 1.6 ** attempt);
}

/** A single slow tile is not worth a message: the view asks again for it by itself. From this many tiles over the timeout in the view, the message is shown. */
export const SLOW_MIN = 2;

/** The gaps worth a message now: every error, missing tileset or unsupported zoom at once, and the slow tiles once there are `SLOW_MIN` of them. */
export function worthAsking(gaps: Unserved[]): Unserved[] {
  const slow = gaps.filter((g) => g.reason === "timeout").length;
  return slow >= SLOW_MIN ? gaps : gaps.filter((g) => g.reason !== "timeout");
}
