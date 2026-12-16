import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { recording } from "../recording";
import type { TileSource } from "../shell/Footer";
import { EngineCard } from "../shell/EngineCard";
import { ENGINE_NAMES, fallbackSetting, reasonWords, useFallback } from "./engineState";
import { FallbackPrompt } from "./FallbackPrompt";
import { fmtMs, fmtTiles } from "../panels/format";
import { retryDelayMs, WAITABLE, worthAsking } from "./promptWords";
import { telemetry, type ViewCounts } from "./telemetry";

// The time is the point of the badge: written in a unit that fits (`694 ms`, `1.03 s`, `1.2 min`), so it is never cut.
const msText = (v: number | null, cached = 0): string => (v === null ? (cached > 0 ? "no tiles read yet" : "no tiles yet") : `p50 ${fmtMs(v)}`);

/** How many tiles each source served since the counts were reset, in words: `41 Lakehouse RT, 6 Volume (fallback)`; a long count is said in K or M (`12.3K tiles`). */
export function countsText(source: TileSource, c: ViewCounts): string {
  const parts: string[] = [];
  const own = c.servedBy[source] ?? 0;
  if (own) parts.push(`${fmtTiles(own)} ${source === "volume" ? "tiles" : ENGINE_NAMES[source].label}`);
  const vol = source === "volume" ? 0 : (c.servedBy.volume ?? 0);
  if (vol) parts.push(`${fmtTiles(vol)} Volume (fallback)`);
  if (c.failed) parts.push(`${fmtTiles(c.failed)} with no tile`);
  // The tiles the map asks for around the view (past its edge, other zooms) are read after the ones in it: once there are some, the count says which is which.
  const around = c.around > 0 && parts.length ? ` · ${fmtTiles(c.inView)} in view, ${fmtTiles(c.around)} around` : "";
  // A tile held by this page or answered from the server's cache is in the count above, and is not in the p50: said apart, so nothing is hidden.
  const held = c.cached > 0 && parts.length ? ` · ${fmtTiles(c.cached)} from cache` : "";
  return parts.join(", ") + held + around;
}

/**
 * The badge on the map that says what serves it: the engine the Tiles select names, its median tile time, and how many tiles each source served since the
 * select (or the fallback switch, or the step) last changed. When the Volume stood in for the engine, a strip under the badge says so, in words, and stays a
 * while after the last tile that needed it. A click opens the engine's card: what it takes to connect.
 */
export function EngineBadge({ source, onSwitch = () => undefined, onRetry = () => undefined }: { source: TileSource; /** Read from another engine. */ onSwitch?: (s: TileSource) => void; /** Ask again for the tilesets that were slow or failed. */ onRetry?: (tilesets: string[]) => void }) {
  useSyncExternalStore(telemetry.subscribe, telemetry.getVersion, telemetry.getVersion);
  const rec = useSyncExternalStore(recording.subscribe, recording.get, recording.get);
  const fallbackOn = useFallback();
  const [open, setOpen] = useState(false);
  const [, tick] = useState(0);
  // With the fallback off, what the engine did not serve is said in a message, and the presenter chooses: wait, fill from the Volume, or another engine.
  const [choice, setChoice] = useState<"ask" | "wait">("ask");
  const [hadIssue, setHadIssue] = useState(false);
  const attempt = useRef(0);
  const [asks, setAsks] = useState(0);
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

  const gaps = source === "volume" || fallbackOn ? [] : telemetry.unserved(source);
  const asking = worthAsking(gaps);
  // a slow tile or two that are not worth a message are asked for again by themselves
  const quiet = choice === "ask" && gaps.length > 0 && asking.length === 0;
  useEffect(() => {
    setChoice("ask");
    setHadIssue(false);
    attempt.current = 0;
  }, [source, fallbackOn]);
  useEffect(() => {
    if (gaps.length > 0) setHadIssue(true);
  }, [gaps.length]);
  // Waiting is asking again: for the tiles that were slow or failed, after the cool-down and less and less often; a tileset the engine lacks is not asked for again.
  const waitable = [...new Set(gaps.filter((g) => WAITABLE.has(g.reason)).map((g) => g.tileset))].sort().join(",");
  useEffect(() => {
    if ((choice !== "wait" && !quiet) || !waitable) {
      if (!waitable) attempt.current = 0;
      return;
    }
    const t = window.setTimeout(() => {
      attempt.current += 1;
      onRetry(waitable.split(","));
      setAsks((n) => n + 1);
    }, retryDelayMs(attempt.current));
    return () => window.clearTimeout(t);
  }, [choice, quiet, waitable, gaps.length, asks]); // eslint-disable-line react-hooks/exhaustive-deps
  // The "all tiles served" chip goes after a few seconds.
  const recovered = choice === "wait" && hadIssue && gaps.length === 0;
  useEffect(() => {
    if (!recovered) return;
    const t = window.setTimeout(() => setHadIssue(false), 6000);
    return () => window.clearTimeout(t);
  }, [recovered]);

  const state = strip ? (strip.failed > 0 && strip.fallbacks === 0 ? "failed" : "fallback") : view.asked === 0 ? "idle" : "ok";
  const counts = countsText(source, view);
  const stripWords = strip ? reasonWords(strip.worst, source) : "";
  return (
    <div className="engine-badge" data-engine-badge data-source={source} data-state={state} data-fallback={fallbackOn ? "on" : "off"} data-asked={view.asked}>
      {strip && (fallbackOn || source === "volume") && (
        <p className="eb-strip" role="status" data-reason={strip.worst}>
          <b>{strip.failed > 0 && strip.fallbacks === 0 ? "No tile from " + name.label : "Fell back to Volume"}</b>: {stripWords}
          <span className="eb-strip-n">
            {" "}
            · {fmtTiles(strip.fallbacks + strip.failed)} tile{strip.fallbacks + strip.failed === 1 ? "" : "s"}
            {strip.tilesets.length ? ` · ${strip.tilesets.slice(0, 3).join(", ")}${strip.tilesets.length > 3 ? ` and ${strip.tilesets.length - 3} more` : ""}` : ""}
          </span>
        </p>
      )}
      {source !== "volume" && !fallbackOn && (
        <FallbackPrompt
          source={source}
          gaps={choice === "wait" ? gaps : asking}
          asked={view.asked}
          waiting={choice === "wait"}
          recovered={recovered}
          onWait={() => setChoice("wait")}
          onFill={() => {
            fallbackSetting.set(true);
            telemetry.resetCounts();
          }}
          onSwitch={onSwitch}
        />
      )}
      <button type="button" className="eb-main" aria-haspopup="dialog" aria-expanded={open} onClick={() => setOpen(true)} data-tip={`${name.label}\n${name.how}\nOpen: how to connect`}>
        <span className="eb-dot" aria-hidden="true" />
        <span className="eb-label" title={`Serving the map: ${name.label}`}>
          Serving the map: <b>{name.label}</b>
        </span>
        <span className="eb-stat">{msText(telemetry.p50(source), telemetry.cached(source))}</span>
        {counts && <span className="eb-counts">{counts}</span>}
        {recorded && <span className="eb-recorded">recorded</span>}
        {source !== "volume" && !fallbackOn && <span className="eb-off">fallback off</span>}
      </button>
      {open && <EngineCard source={source} onClose={() => setOpen(false)} />}
    </div>
  );
}
