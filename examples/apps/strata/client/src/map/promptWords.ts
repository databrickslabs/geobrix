// What the map says when the engine it was told to read from does not serve some tiles of the view, and the fallback to the Volume is off: what is wrong, with
// the engine named, per tileset. The words are built here so a test can read each of them.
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

/** The short words of the chip while the presenter waits. */
export function chipText(source: TileSource, gaps: Unserved[], hadIssue: boolean): string | null {
  const engine = ENGINE_NAMES[source].label;
  if (gaps.length === 0) return hadIssue ? `${engine}: all tiles served` : null;
  const slow = gaps.filter((g) => g.reason === "timeout").length;
  const down = gaps.filter((g) => g.reason === "error" || g.reason === "unconfigured").length;
  const lack = gaps.length - slow - down;
  const parts = [slow ? `${slow} tile${slow === 1 ? "" : "s"} still slow` : "", down ? `${down} tile${down === 1 ? "" : "s"} still failing` : "", lack ? `${lack} tile${lack === 1 ? "" : "s"} the engine does not have` : ""].filter(Boolean);
  return `${engine}: ${parts.join(", ")}`;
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
