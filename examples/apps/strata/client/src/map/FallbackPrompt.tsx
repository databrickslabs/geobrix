import { TILE_SOURCES, type TileSource } from "../shell/Footer";
import { ENGINE_NAMES } from "./engineState";
import { chipText, promptLines, waitKind, type EngineWait } from "./promptWords";
import type { Unserved } from "./telemetry";

interface Props {
  source: TileSource;
  gaps: Unserved[];
  asked: number;
  /** What the badge knows of the engine it waits on; null for a recording. With `fallbackOn` the Volume stands in, and only a wait is said. */
  wait?: EngineWait | null;
  /** The presenter chose to wait: only the chip shows. */
  waiting: boolean;
  /** Tiles were missing and are all served now. */
  recovered: boolean;
  onWait: () => void;
  onFill: () => void;
  onSwitch: (s: TileSource) => void;
}

/**
 * The message on the map when the selected engine does not serve tiles of the view and the fallback is off. It says what is wrong with the engine named,
 * and offers three things: wait for the engine (the map keeps asking, and a small chip follows), fill the gaps from the Volume (the fallback goes on), or read
 * from another engine. Nothing is replaced until one is chosen.
 */
export function FallbackPrompt({ source, gaps, asked, wait = null, waiting, recovered, onWait, onFill, onSwitch }: Props) {
  const engine = ENGINE_NAMES[source].label;
  const chip = (text: string | null) =>
    text && (
      <p className="eb-chip" role="status" data-state={gaps.length === 0 ? "served" : "waiting"} data-wait={waitKind(source, gaps, wait) ?? undefined} data-fallback-chip>
        {text}
      </p>
    );
  // With the Volume standing in there is nothing to choose: the chip says what the engine is waited on for, and that the Volume shows meanwhile.
  if (wait?.fallbackOn) return chip(chipText(source, gaps, false, wait)) || null;
  if (waiting || (gaps.length === 0 && recovered)) {
    return chip(chipText(source, gaps, recovered, wait)) || null;
  }
  if (gaps.length === 0) return null;
  const lines = promptLines(source, gaps, asked);
  return (
    <div className="eb-prompt" role="status" data-fallback-prompt data-reasons={lines.map((l) => l.reason).join(" ")}>
      {lines.map((l) => (
        <p key={l.reason} className="eb-prompt-line" data-reason={l.reason}>
          {l.text}
        </p>
      ))}
      <p className="eb-prompt-ask">The map shows only what {engine} served.</p>
      <div className="eb-prompt-actions">
        <button type="button" className="btn" data-action="wait" onClick={onWait}>
          Wait for {engine}
        </button>
        <button type="button" className="btn" data-action="fill" onClick={onFill}>
          Fill the gaps from the Volume (PMTiles)
        </button>
        {TILE_SOURCES.filter((t) => t.id !== source).map((t) => (
          <button key={t.id} type="button" className="btn" data-action="switch" data-to={t.id} onClick={() => onSwitch(t.id)}>
            Use {t.label}
          </button>
        ))}
      </div>
    </div>
  );
}
