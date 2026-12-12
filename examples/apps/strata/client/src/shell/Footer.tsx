import { useEffect, useState } from "react";
import type { Act } from "./types";

export type TileSource = "volume" | "dbsql" | "rt";

export const TILE_SOURCES: { id: TileSource; label: string }[] = [
  { id: "volume", label: "Volume PMTiles" },
  { id: "dbsql", label: "DBSQL" },
  { id: "rt", label: "Lakehouse RT" },
];

export function formatClock(totalSeconds: number): string {
  const s = Math.max(0, Math.floor(totalSeconds));
  const mm = Math.floor(s / 60);
  return `${String(mm).padStart(2, "0")}:${String(s % 60).padStart(2, "0")}`;
}

interface Props {
  acts: Act[];
  act: Act;
  step: number;
  live: boolean;
  onLive: () => void;
  tileSource: TileSource;
  onTileSource: (s: TileSource) => void;
  showTimer: boolean;
  onGoto: (stepIdx: number) => void;
}

export function Footer({ acts, act, step, live, onLive, tileSource, onTileSource, showTimer, onGoto }: Props) {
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
        <label className="foot-label">
          Tiles{" "}
          <select value={tileSource} onChange={(e) => onTileSource(e.target.value as TileSource)}>
            {TILE_SOURCES.map((t) => (
              <option key={t.id} value={t.id}>
                {t.label}
              </option>
            ))}
          </select>
        </label>
      </div>
      <div className="foot-group foot-right">
        <span className="keys" aria-hidden="true">
          <kbd>&larr;</kbd> <kbd>&rarr;</kbd> step · <kbd>E</kbd> explain/live · <kbd>U</kbd> under the hood
        </span>
        {showTimer && (
          <span className="timer" title="T hides the timer">
            {formatClock(seconds)} <span className="foot-label">of {budget} min</span>
          </span>
        )}
      </div>
    </footer>
  );
}
