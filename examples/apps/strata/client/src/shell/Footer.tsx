import { useEffect, useState } from "react";
import { formatClock } from "./format";
import type { Act } from "./types";

export type TileSource = "volume" | "dbsql" | "rt";

export const TILE_SOURCES: { id: TileSource; label: string }[] = [
  { id: "volume", label: "Volume PMTiles" },
  { id: "dbsql", label: "DBSQL" },
  { id: "rt", label: "Lakehouse RT" },
];

interface Props {
  acts: Act[];
  act: Act;
  step: number;
  live: boolean;
  /** The recording that answers in recorded mode; null when the built-in results do. */
  recordingName?: string | null;
  onLive: () => void;
  tileSource: TileSource;
  onTileSource: (s: TileSource) => void;
  /** The median latency of the tiles the map read from the selected source, in ms. */
  tileP50?: number | null;
  /** Why the latest tile of the selected source came from the Volume instead, when it did. */
  tileFallback?: string | null;
  showTimer: boolean;
  onGoto: (stepIdx: number) => void;
}

export function Footer({ acts, act, step, live, recordingName = null, onLive, tileSource, onTileSource, tileP50 = null, tileFallback = null, showTimer, onGoto }: Props) {
  const [seconds, setSeconds] = useState(0);
  useEffect(() => {
    const t = window.setInterval(() => setSeconds((s) => s + 1), 1000);
    return () => window.clearInterval(t);
  }, []);
  const budget = acts.reduce((n, a) => n + a.minutes, 0);
  return (
    <footer className="foot">
      <div className="foot-group" role="group" aria-label="Steps in this act">
        <span className="foot-label">
          {act.title} · {step + 1} of {act.steps.length}
        </span>
        <span className="dots">
          {act.steps.map((s, i) => (
            <button
              key={s.id}
              type="button"
              className={`dot dot-${s.kind}`}
              aria-label={`${s.title} (${s.kind})`}
              aria-current={i === step ? "step" : undefined}
              title={s.title}
              onClick={() => onGoto(i)}
            />
          ))}
        </span>
      </div>
      <div className="foot-group">
        <button type="button" className="chip" role="switch" aria-checked={live} onClick={onLive} title="R toggles live or recorded">
          {live ? "Live" : "Recorded"}
        </button>
        {!live && (
          <span className="badge-recorded" role="status" title={recordingName ? `Answers come from the recording ${recordingName}` : "Answers come from the results built into the app"}>
            recorded{recordingName ? ` · ${recordingName}` : ""}
          </span>
        )}
        <label className="foot-label">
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
        {tileP50 !== null && (
          <span className="tile-lat" title="Median time of the tiles the map read from this source">
            p50 {tileP50 < 10 ? tileP50.toFixed(1) : Math.round(tileP50)} ms
          </span>
        )}
        {tileFallback && (
          <span className="badge-fallback" role="status" title={tileFallback === "not-recorded" ? "That tile is not in the recording, so it came from the Volume" : "The engine did not answer in time, so the tile came from the Volume"}>
            served from Volume · {tileFallback}
          </span>
        )}
      </div>
      <div className="foot-group foot-right">
        <span className="keys" aria-hidden="true">
          <kbd>&larr;</kbd> <kbd>&rarr;</kbd> step · <kbd>E</kbd> explain/live · <kbd>U</kbd> under the hood
        </span>
        {showTimer && (
          <span className="timer" title="T shows or hides the timer">
            {formatClock(seconds)} <span className="foot-label">of {budget} min</span>
          </span>
        )}
      </div>
    </footer>
  );
}
