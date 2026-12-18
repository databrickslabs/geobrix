import { useSize } from "../scale/context";
import { useRef, useSyncExternalStore } from "react";
import { totalSeconds } from "../../../server/timing";
import { clock } from "./clock";
import { BASEMAP_CHOICES, type BasemapChoice } from "../map/basemap";
import { dotLabel, dotModel, minorLabel } from "./dots";
import { fmtMs, fmtTiles } from "../panels/format";
import { formatClock } from "./format";
import { reasonWords } from "../map/engineState";
import { FallbackToggle } from "./FallbackToggle";
import { FIXTURE_CHIP } from "../map/fixtureWindow";
import { RecordedInfo } from "./RecordedInfo";
import { labelOf, type Act } from "./types";

export type TileSource = "volume" | "dbsql" | "rt" | "lakebase";

/** What each tile source is called in a sentence. A source added to `TileSource` needs its words here, or this does not compile. */
const SOURCE_WORDS: Record<TileSource, string> = { volume: "the Volume", dbsql: "the warehouse", rt: "RT", lakebase: "Lakebase" };

export const TILE_SOURCES: { id: TileSource; label: string }[] = [
  { id: "volume", label: "Volume PMTiles" },
  { id: "dbsql", label: "DBSQL" },
  { id: "rt", label: "Lakehouse RT" },
  { id: "lakebase", label: "Lakebase" },
];

interface Props {
  acts: Act[];
  act: Act;
  step: number;
  /** How far the current step is built (0 is its first stage); only an architecture step has more than one. */
  reveal?: number;
  /** Diagrams build in stages, each with a small dot. Off, a step is one dot. */
  stepByStep?: boolean;
  live: boolean;
  /** The recording that answers in recorded mode; null when the built-in results do. */
  recordingName?: string | null;
  onLive: () => void;
  tileSource: TileSource;
  onTileSource: (s: TileSource) => void;
  /** The basemap under the map: gray follows the theme; imagery and topo stay through a theme change. */
  basemap?: BasemapChoice;
  onBasemap?: (b: BasemapChoice) => void;
  /** The median latency of the tiles the map read from the selected source, in ms. */
  tileP50?: number | null;
  /** How many tiles since the source was selected came from a cache (this page's, or the server's) and are not in the p50. */
  tileCached?: number;
  /** Why the latest tile of the selected source came from the Volume instead, when it did. */
  tileFallback?: string | null;
  showTimer: boolean;
  /** The map's tiles are local fixtures, real tiles inside windows (not a whole archive on the Volume): the footer says so, and the map outlines the windows. */
  fixtures?: boolean;
  /** Go to a step; a minor dot asks for the stage of it too. */
  onGoto: (stepIdx: number, reveal?: number) => void;
}

/** The tile sources as a phrase, "the Volume, the warehouse, RT or Lakebase": what `{tile sources}` stands for in the copy of a step's overview. */
export const TILE_SOURCES_IN_WORDS = ((w: string[]) => `${w.slice(0, -1).join(", ")} or ${w[w.length - 1]}`)(TILE_SOURCES.map((t) => SOURCE_WORDS[t.id]));

export function Footer({ acts, act, step, reveal = 0, stepByStep = true, live, recordingName = null, onLive, tileSource, onTileSource, basemap = "gray", onBasemap = () => undefined, tileP50 = null, tileCached = 0, tileFallback = null, showTimer, fixtures = false, onGoto }: Props) {
  const seconds = useSyncExternalStore(clock.subscribe, clock.get);
  const tileSize = useSize("tile");
  // The timer paces against the critical path: every step that is not skim.
  const budget = Math.round(totalSeconds(acts).critical / 60);
  const dots = dotModel(act.steps, step, reveal, stepByStep);
  const liveSwitch = useRef<HTMLButtonElement>(null);
  return (
    <footer className="foot">
      <div className="foot-group" role="group" aria-label={`Steps in ${act.title}`}>
        <span className="foot-label foot-step" data-tip={`${act.steps[step].title}\n${step + 1} of ${act.steps.length} in ${act.title}`}>
          <span className="foot-step-name">{labelOf(act.steps[step])}</span>
          <span className="foot-step-at"> · {step + 1} of {act.steps.length}</span>
        </span>
        <span className={`dots${act.steps.length > 11 ? " is-dense" : ""}`}>
          {act.steps.map((s, i) => (
            <span key={s.id} className={`dot-step${dots[i].skim ? " is-skim" : ""}`}>
              <button
                type="button"
                className={`dot dot-${s.kind}${dots[i].pulse ? " is-building" : ""}`}
                aria-label={dotLabel(s, dots[i])}
                aria-current={i === step ? "step" : undefined}
                data-tip={`${labelOf(s)}\n${s.title}${s.skim ? ", quick" : ""}`}
                onClick={() => onGoto(i)}
              />
              {dots[i].minors.map((on, k) => (
                <button
                  key={k}
                  type="button"
                  className={`minor dot-${s.kind}${on ? " is-on" : ""}`}
                  aria-label={minorLabel(s, dots[i], k)}
                  aria-current={i === step && reveal === k + 1 ? "true" : undefined}
                  data-tip={`${labelOf(s)}\nPart ${k + 2} of ${dots[i].parts}`}
                  onClick={() => onGoto(i, k + 1)}
                />
              ))}
            </span>
          ))}
        </span>
      </div>
      <div className="foot-group">
        <button ref={liveSwitch} type="button" className="chip" role="switch" aria-checked={live} onClick={onLive} data-tip={live ? "Live: every answer comes from the workspace now. R switches to recorded" : "Recorded: answers are played back from a recording. R switches to live"}>
          {live ? "Live" : "Recorded"}
        </button>
        {!live && (
          <RecordedInfo
            name={recordingName}
            onLive={() => {
              onLive();
              // The label that opened the popover is gone with recorded mode: the focus goes to the switch.
              liveSwitch.current?.focus();
            }}
          />
        )}
        <label className="foot-label" data-tip={"Tiles\nWhere the map reads its tiles: the Volume archive, the SQL warehouse, Lakehouse//RT or Lakebase"}>
          Tiles{" "}
          <select
            value={tileSource}
            onChange={(e) => {
              onTileSource(e.target.value as TileSource);
              // Give the keys back to the presenter: with focus left here, the arrows would change the option.
              e.currentTarget.blur();
            }}
          >
            {TILE_SOURCES.map((t) => (
              <option key={t.id} value={t.id}>
                {t.label}
              </option>
            ))}
          </select>
        </label>
        {tileSource !== "volume" && <FallbackToggle />}
        <label className="foot-label">
          Basemap{" "}
          <select
            value={basemap}
            title="Gray follows the theme; imagery and topo stay through a theme change"
            onChange={(e) => {
              onBasemap(e.target.value as BasemapChoice);
              e.currentTarget.blur();
            }}
          >
            {BASEMAP_CHOICES.map((b) => (
              <option key={b.id} value={b.id}>
                {b.label}
              </option>
            ))}
          </select>
        </label>
        {(tileP50 !== null || tileCached > 0) && (
          <span className="tile-lat" title={`Median time of the tiles the map read from this source since it was selected. A tile held by this page, or answered from the server's cache, is not read from the source: it is counted apart and is not in the median.`}>
            <span className="tile-p50">
              {tileP50 !== null ? `p50 ${fmtMs(tileP50)}` : "no tiles read yet"}
              {tileCached > 0 && <span className="tile-cached" data-cached={tileCached}> · {fmtTiles(tileCached)} from cache</span>}
            </span>
            <span className="size" data-size="tile">{tileSize}</span>
          </span>
        )}
        {tileFallback && (
          <span className="badge-fallback" role="status" title={`The Volume served the latest tile instead: ${reasonWords(tileFallback, tileSource)}`}>
            served from Volume · {tileFallback}
          </span>
        )}
      </div>
      <div className="foot-group foot-right">
        {fixtures && (
          <span className="badge-fixtures" role="status" data-fixtures="1" title="The tiles of this run are real tiles cut from the full archive. Past the dashed outlines on the map there are none">
            {FIXTURE_CHIP.slice(0, FIXTURE_CHIP.indexOf(":"))}
            <span className="bf-rest">{FIXTURE_CHIP.slice(FIXTURE_CHIP.indexOf(":"))}</span>
          </span>
        )}
        <span className="keys" aria-hidden="true" title="Left and right arrows: step. E: explain or live. U: under the hood.">
          <kbd>&larr;</kbd> <kbd>&rarr;</kbd>
          <span className="keys-text"> step ·</span> <kbd>E</kbd>
          <span className="keys-text"> explain/live ·</span> <kbd>U</kbd>
          <span className="keys-text"> under the hood</span>
        </span>
        {showTimer && (
          <span className="timer" title="T shows or hides the timer. The time is the critical path: the steps that are not skim.">
            {formatClock(seconds)} <span className="foot-label">of {budget} min</span>
          </span>
        )}
      </div>
    </footer>
  );
}
