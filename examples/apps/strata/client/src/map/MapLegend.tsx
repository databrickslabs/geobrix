import { Fragment, type Ref } from "react";
import { HoodMark } from "../shell/hood";
import type { TileSource } from "../shell/Footer";
import { LAYER_TIPS } from "./layers";
import { LEGEND_CLEAR_TIP } from "./mapReset";
import { SourceTag } from "./SourceTag";
import type { LegendEntry, Swatch } from "./legend";

/** One symbol of the legend, drawn in the colours and widths the map's own style gives it. */
export function SwatchView({ s }: { s: Swatch }) {
  switch (s.kind) {
    case "fill":
      return (
        <span className="lg-fill" aria-hidden="true" style={{ background: `color-mix(in srgb, ${s.color} ${Math.round(s.opacity * 100)}%, transparent)`, borderColor: s.outline ?? s.color, borderWidth: Math.min(3, Math.max(1, s.outlineWidth ?? 1)), borderStyle: s.dash ? "dashed" : "solid" }} />
      );
    case "line":
      return <span className="lg-line" aria-hidden="true" style={{ borderTopColor: s.color, borderTopWidth: Math.min(6, Math.max(1, Math.round(s.width * 2) / 2)), borderTopStyle: s.dash ? "dashed" : "solid" }} />;
    case "point": {
      const d = Math.min(16, Math.max(6, s.radius * 2));
      return <span className="lg-point" aria-hidden="true" style={{ width: d, height: d, background: s.color, borderColor: s.stroke }} />;
    }
    case "class":
      return <span className="lg-class" aria-hidden="true" data-clear={s.color.startsWith("rgba(255,255,255,0") ? "1" : undefined} style={{ background: s.color }} />;
    case "ramp":
      return <span className="lg-ramp" aria-hidden="true" style={{ background: `linear-gradient(90deg, ${s.stops.map((x) => x.color).join(", ")})` }} />;
    case "image":
      return <span className="lg-image" aria-hidden="true" />;
  }
}

/** What a group of the legend is called: by what its layers are to the step. */
export const ROLE_WORDS = { agent: "Genie Agent", story: "The point of this step", support: "Supporting", context: "Context", added: "Added" } as const;

/** The words with a symbol: a class or a part says its own; a ramp says its ends and its unit. */
function words(s: Swatch): string | null {
  if (s.kind === "ramp") return `${s.stops.map((x) => x.at).join(" to ")}${s.unit ? ` · ${s.unit}` : ""}`;
  return s.label ?? null;
}

export function MapLegend({ entries, tileSource = "volume", foot, collapsed, onCollapse, onToggle, onReset, onClear, added = 0, note, onRemove, layersOpen = false, onLayers, addRef }: { entries: LegendEntry[]; /** What the Tiles select names: each tile layer says what serves it. */ tileSource?: TileSource; /** A line under the list that is not a layer (the photo basemap under the NAIP). */ foot?: string; collapsed: boolean; onCollapse: (c: boolean) => void; onToggle: (id: string) => void; /** Shows every layer of the step again. */ onReset?: () => void; /** Takes the Genie Agent's answer off the map (Clear on a focused layer, × on its own layer). */ onClear?: () => void; /** How many layers + Layers has added. */ added?: number; /** A line under the buttons: what the Genie Agent asked for that cannot be drawn here. */ note?: string; /** The × of an added layer takes it off the map. */ onRemove?: (id: string) => void; /** The + Layers button and whether its panel is open; left out, no button. */ layersOpen?: boolean; onLayers?: () => void; addRef?: Ref<HTMLButtonElement> }) {
  if (entries.length === 0) return null;
  const hidden = entries.filter((e) => e.hidden).length;
  return (
    <div className="map-legend" data-collapsed={collapsed ? "1" : undefined} data-hidden-count={hidden || undefined} role="group" aria-label="Legend">
      <button type="button" className="lg-head" aria-expanded={!collapsed} onClick={() => onCollapse(!collapsed)}>
        <span className="lg-title">Legend</span>
        <span className="lg-count">{entries.length}</span>
        {hidden > 0 && <span className="lg-count lg-changed">{hidden} hidden</span>}
        {added > 0 && <span className="lg-count lg-changed" data-added-count={added}>{added} added</span>}
        <span className="lg-chevron" aria-hidden="true">{collapsed ? "▴" : "▾"}</span>
      </button>
      {!collapsed && ((hidden > 0 && onReset) || onLayers) && (
        <div className="lg-tools">
          {onLayers && (
            <button ref={addRef} type="button" className="lg-add" aria-haspopup="dialog" aria-expanded={layersOpen} data-tip={"Layers\nAdd any other layer to the map. The next step opens with its own"} onClick={onLayers}>
              <span aria-hidden="true">＋</span> Layers
            </button>
          )}
          {hidden > 0 && onReset && (
            <div className="lg-reset">
              <button type="button" onClick={onReset}>Show all layers</button>
            </div>
          )}
        </div>
      )}
      {!collapsed && note && (
        <p className="lg-skip" role="status">
          {note}
        </p>
      )}
      {!collapsed && (
        <ul className="lg-list" tabIndex={0} aria-label="Layers on the map">
          {entries.map((e, i) => (
            <Fragment key={e.id}>
              {e.role && e.role !== entries[i - 1]?.role && (
                <li className="lg-group" data-role={e.role}>
                  {ROLE_WORDS[e.role]}
                </li>
              )}
              <li className={`legend-chip hood-host${e.hidden ? " is-off" : ""}${e.building || e.outOfRange ? " is-dim" : ""}${e.fresh ? " is-new" : ""}`} data-new={e.fresh ? "1" : undefined} data-layer={e.id} data-role={e.role} data-building={e.building ? "1" : undefined} data-hidden={e.hidden ? "1" : undefined} data-tip={LAYER_TIPS[e.id]}>
                <button type="button" className="lg-toggle" disabled={!e.toggle} role={e.toggle ? "switch" : undefined} aria-checked={e.toggle ? !e.hidden : undefined} aria-label={e.label} onClick={() => onToggle(e.id)}>
                  {e.toggle ? (
                    <span className="lg-switch" aria-hidden="true" data-on={e.hidden ? "0" : "1"}>
                      <i />
                    </span>
                  ) : (
                    <span className="lg-eye" aria-hidden="true">·</span>
                  )}
                  <span className="legend-label">{e.label}</span>
                </button>
                {e.removable && onRemove && (
                  <button type="button" className="lg-close lg-remove" aria-label={`Remove ${e.label} from the map`} data-tip={"Remove\nTakes the layer off the map"} onClick={() => onRemove(e.id)}>
                    &times;
                  </button>
                )}
                {e.closable && onClear && (
                  <button type="button" className="lg-close" aria-label="Close the Genie Agent answer" data-tip={LEGEND_CLEAR_TIP} onClick={onClear}>
                    &times;
                  </button>
                )}
                {e.focus && (
                  <span className="lg-note lg-focus" data-focus={`${e.focus.n}/${e.focus.of}`}>
                    focused by Genie Agent ({e.focus.n} of {e.focus.of}) ·{" "}
                    {onClear && (
                      <button type="button" className="lg-clear" aria-label="Clear the Genie Agent focus" data-tip={LEGEND_CLEAR_TIP} onClick={onClear}>
                        Clear
                      </button>
                    )}
                  </span>
                )}
                {e.by === "genie" && <span className="lg-note lg-genie">for Genie&apos;s question</span>}
                {e.hidden && <span className="lg-note lg-hidden">hidden</span>}
                {e.building && <span className="lg-note lg-building">building</span>}
                {!e.building && !e.hidden && e.zooms && <span className="lg-note lg-zoom">{e.zooms}</span>}
                {!e.hidden && e.lod && <span className="lg-note lg-lod">{e.lod}</span>}
                {/* A hidden layer is asked for no tiles, so there is nothing for the source to say. */}
                {!e.building && !e.hidden && <SourceTag id={e.id} source={tileSource} />}
                <HoodMark id={e.id} className="is-chip" />
                {!e.building && e.swatches.length > 0 && (
                  <ul className="lg-swatches">
                    {e.swatches.map((s, j) => (
                      <li key={j} className="lg-swatch-row" data-kind={s.kind}>
                        <SwatchView s={s} />
                        {words(s) && <span className="lg-words">{words(s)}</span>}
                      </li>
                    ))}
                  </ul>
                )}
                {!e.building && e.note && <p className="lg-text">{e.note}</p>}
              </li>
            </Fragment>
          ))}
          {foot && (
            <li className="lg-foot" data-basemap-note>
              {foot}
            </li>
          )}
        </ul>
      )}
    </div>
  );
}
