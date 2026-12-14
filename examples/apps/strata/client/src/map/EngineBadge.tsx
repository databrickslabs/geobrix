import { useEffect, useState, useSyncExternalStore } from "react";
import { recording } from "../recording";
import type { TileSource } from "../shell/Footer";
import { EngineCard } from "../shell/EngineCard";
import { ENGINE_NAMES, reasonWords, useFallback } from "./engineState";
import { telemetry, type ViewCounts } from "./telemetry";

const msText = (v: number | null): string => (v === null ? "no tiles yet" : `p50 ${v < 10 ? v.toFixed(1) : Math.round(v)} ms`);

/** How many tiles each source served since the counts were reset, in words: `41 Lakehouse RT, 6 Volume (fallback)`. */
export function countsText(source: TileSource, c: ViewCounts): string {
  const parts: string[] = [];
  const own = c.servedBy[source] ?? 0;
  if (own) parts.push(`${own} ${source === "volume" ? "tiles" : ENGINE_NAMES[source].label}`);
  const vol = source === "volume" ? 0 : (c.servedBy.volume ?? 0);
  if (vol) parts.push(`${vol} Volume (fallback)`);
  if (c.failed) parts.push(`${c.failed} with no tile`);
  return parts.join(", ");
}

/**
 * The badge on the map that says what serves it: the engine the Tiles select names, its median tile time, and how many tiles each source served since the
 * select (or the fallback switch, or the step) last changed. When the Volume stood in for the engine, a strip under the badge says so, in words, and stays a
 * while after the last tile that needed it. A click opens the engine's card: what it takes to connect.
 */
export function EngineBadge({ source }: { source: TileSource }) {
  useSyncExternalStore(telemetry.subscribe, telemetry.getVersion, telemetry.getVersion);
  const rec = useSyncExternalStore(recording.subscribe, recording.get, recording.get);
  const fallbackOn = useFallback();
  const [open, setOpen] = useState(false);
  const [, tick] = useState(0);
  const name = ENGINE_NAMES[source];
  const view = telemetry.view(source);
  const strip = telemetry.strip(source);
  const recorded = source !== "volume" && (rec.mode === "recorded" || view.recorded > 0);

  // The strip goes after its hold; until then it is looked at once a second.
  useEffect(() => {
    if (!strip) return;
    const id = window.setInterval(() => tick((n) => n + 1), 1000);
    return () => window.clearInterval(id);
  }, [strip !== null]); // eslint-disable-line react-hooks/exhaustive-deps

  const state = strip ? (strip.failed > 0 && strip.fallbacks === 0 ? "failed" : "fallback") : view.asked === 0 ? "idle" : "ok";
  const counts = countsText(source, view);
  const stripWords = strip ? reasonWords(strip.worst, source) : "";
  return (
    <div className="engine-badge" data-engine-badge data-source={source} data-state={state} data-fallback={fallbackOn ? "on" : "off"} data-asked={view.asked}>
      {strip && (
        <p className="eb-strip" role="status" data-reason={strip.worst}>
          <b>{strip.failed > 0 && strip.fallbacks === 0 ? "No tile from " + name.label : "Fell back to Volume"}</b>: {stripWords}
          <span className="eb-strip-n">
            {" "}
            · {strip.fallbacks + strip.failed} tile{strip.fallbacks + strip.failed === 1 ? "" : "s"}
            {strip.tilesets.length ? ` · ${strip.tilesets.slice(0, 3).join(", ")}${strip.tilesets.length > 3 ? ` and ${strip.tilesets.length - 3} more` : ""}` : ""}
          </span>
        </p>
      )}
      <button type="button" className="eb-main" aria-haspopup="dialog" aria-expanded={open} onClick={() => setOpen(true)} data-tip={`${name.label}\n${name.how}\nOpen: how to connect`}>
        <span className="eb-dot" aria-hidden="true" />
        <span className="eb-label">
          Serving the map: <b>{name.label}</b>
        </span>
        <span className="eb-stat">{msText(telemetry.p50(source))}</span>
        {counts && <span className="eb-counts">{counts}</span>}
        {recorded && <span className="eb-recorded">recorded</span>}
        {source !== "volume" && !fallbackOn && <span className="eb-off">fallback off</span>}
      </button>
      {open && <EngineCard source={source} onClose={() => setOpen(false)} />}
    </div>
  );
}
