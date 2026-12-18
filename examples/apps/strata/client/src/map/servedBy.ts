// What serves each layer of the legend, said in a word: the tile engine the map asked, the Volume where it stood in, or the query that fills a layer
// drawn from data. Kept here, keyed by the layer's id, so the layer table (layers.ts) is not touched when an engine changes.
import { LAYER_DEFS } from "./layers";
import type { TileSource } from "../shell/Footer";
import { ENGINE_NAMES, fallbackSetting, reasonWords } from "./engineState";
import type { TileTelemetry } from "./telemetry";

export type ServedState = "engine" | "volume" | "fallback" | "failed" | "waiting" | "query" | "volume-only";

export interface ServedBy {
  text: string;
  state: ServedState;
  /** The longer words for the tooltip. */
  tip: string;
}

/** The layers that are not tiles, or have a part that is not: where their data comes from. */
export const QUERY_LAYERS: Record<string, { text: string; tip: string }> = {
  gauges: { text: "query: RT", tip: "The live gauge dots: a Lakehouse//RT query for the latest readings, the SQL warehouse if RT does not answer. The Tiles select does not change it." },
  screening: { text: "query: DBSQL", tip: "The screened cells: one query on the SQL warehouse (scale_screening_cells). The Tiles select does not change it." },
  scale_change: { text: "query: DBSQL", tip: "The two counties and a dot for each change polygon: queries on the SQL warehouse, drawn until the tiles take over. The Tiles select does not change it." },
  counties: { text: "query: DBSQL", tip: "The outlines of the two counties: a query on the SQL warehouse. The Tiles select does not change it." },
  emit_assets: { text: "query: DBSQL", tip: "The wells and pads within 1 km of the plume: queries on the SQL warehouse. The Tiles select does not change it." },
};

/** A layer that has tiles and also a part drawn from a query or from the Volume only: said under the tile source. */
export const EXTRA_NOTE: Record<string, string> = {
  wells: "The dots inside the area come from a query on the SQL warehouse (aoi_wells), whatever the Tiles select says.",
  viewshed: "The tooltip over the picture reads the Volume archive directly, whatever the Tiles select says.",
};

/** How the source of a layer reads: the tile source asked, and how the tiles of its tileset were last served. */
export function servedBy(id: string, source: TileSource, t: TileTelemetry, fallbackOn: boolean = fallbackSetting.get()): ServedBy | null {
  const q = QUERY_LAYERS[id];
  if (q) return { text: q.text, state: "query", tip: q.tip };
  const def = LAYER_DEFS[id];
  if (!def?.tileset) return null;
  const extra = EXTRA_NOTE[id] ? ` ${EXTRA_NOTE[id]}` : "";
  if (source === "volume") return { text: "Volume", state: "volume", tip: `${ENGINE_NAMES.volume.label}: ${ENGINE_NAMES.volume.how}.${extra}` };
  const s = t.forTileset(source, def.tileset);
  const name = ENGINE_NAMES[source].label;
  if (!s) return { text: name, state: "waiting", tip: `${name}: no tile of this layer has been read yet.${extra}` };
  if (s.failed) return { text: `no tiles: ${s.failed}`, state: "failed", tip: `${name} gave no tile and the fallback is off: ${reasonWords(s.failed, source)}.${extra}` };
  if (s.fallback) return { text: "Volume (fallback)", state: "fallback", tip: `The Volume served this layer instead of ${name}: ${reasonWords(s.fallback, source)}.${extra}` };
  if (s.layers && def.sourceLayer && !s.layers.includes(def.sourceLayer)) {
    // with the fallback off the rest of the tile is not drawn: the engine does not make this layer, and the map shows nothing for it
    if (!fallbackOn) return { text: `not made by ${name}`, state: "failed", tip: `${name} makes only ${s.layers.join(" and ")} of this tileset, and the fallback is off: this layer is not drawn.${extra}` };
    return { text: "Volume", state: "volume", tip: `${name} makes only ${s.layers.join(" and ")} of this tileset; the Volume's tile has this layer.${extra}` };
  }
  return { text: name, state: "engine", tip: `${ENGINE_NAMES[source].how}.${extra}` };
}
