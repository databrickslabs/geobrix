import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { aoiChoice, drawnAoi } from "../aoi";
import { drawSession } from "../draw/session";
import type { TileSource } from "../shell/Footer";
import type { View } from "../shell/types";
import type { LayerState } from "../shared";
import { resolveBasemap, type BasemapChoice } from "./basemap";
import { prefersReducedMotion } from "./camera";
import type { ControllerFactory, MapController, Padding } from "./controller";
import { HoodMark, useHood } from "../shell/hood";
import { LAYER_DEFS, LAYER_LABELS, PALETTE, ROADS_MINZOOM, SLOPE_COLOR, type MapTheme } from "./layers";
import type { GaugeFrame } from "./liveGauges";
import type { LayerLoader } from "./loader";

export interface MapStageProps {
  view: View;
  layers: string[];
  tileSource: TileSource;
  /** The colour set: the strokes are darker on the light stage. */
  theme?: MapTheme;
  /** The presenter's basemap: gray follows the theme, imagery and topo stay through a theme change. */
  basemap?: BasemapChoice;
  /** The runner's request id for the step in view. A new id cancels the load of the one before it. */
  requestId: number;
  loader: LayerLoader;
  /** The area the wells layer asks for. Default: the hero area. */
  wellsAoi?: string;
  /** The live gauge dots; shown while the step's layers include `gauges`. */
  gauges?: GaugeFrame | null;
  visible: boolean;
  dimmed: boolean;
  /** A seam for tests; the real map is loaded on demand. */
  createController?: ControllerFactory;
  reducedMotion?: () => boolean;
}

/** The room the map's frame keeps clear: a margin all round, and on the left the explainer panel when one is over the map. */
export function framePadding(el: Element | null): Padding {
  const margin = 28;
  const stage = el?.closest(".stage-host");
  let left = margin;
  if (stage) {
    const edge = stage.getBoundingClientRect().left;
    for (const part of stage.querySelectorAll(".stage-panel.over-map .panel-head, .stage-panel.over-map .panel-body")) {
      const r = part.getBoundingClientRect();
      if (r.width > 0) left = Math.max(left, r.right - edge + margin);
    }
  }
  return { top: margin, right: margin, bottom: margin, left };
}

const realController: ControllerFactory = (container, initial) => import("./controller").then((m) => m.createMapController(container, initial));

/**
 * The map under every step. It loads the layers a step names, and applies them only if that step is still the
 * current one when the load finishes: the presenter can step past a slow load, and its layers never land.
 */
export function MapStage({ view, layers, tileSource, theme = "dark", basemap = "gray", requestId, loader, wellsAoi, gauges = null, visible, dimmed, createController = realController, reducedMotion = prefersReducedMotion }: MapStageProps) {
  const host = useRef<HTMLDivElement>(null);
  const [controller, setController] = useState<MapController | null>(null);
  const [applied, setApplied] = useState<LayerState | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const layersKey = layers.join(",");
  const viewRef = useRef(view);
  viewRef.current = view;
  const visibleRef = useRef(visible);
  visibleRef.current = visible;

  useEffect(() => {
    const parent = host.current;
    if (!parent) return;
    // Each run gets its own container: React runs an effect twice in development, and two maps must not share one.
    const el = document.createElement("div");
    el.className = "map-surface";
    parent.appendChild(el);
    let dead = false;
    let made: MapController | null = null;
    createController(el, viewRef.current)
      .then((c) => {
        if (dead) c.destroy();
        else {
          made = c;
          setController(c);
        }
      })
      .catch((e: unknown) => setLoadError(e instanceof Error ? e.message : String(e)));
    return () => {
      dead = true;
      made?.destroy();
      // A map that is still being made is destroyed when it arrives (above); its container goes with it.
      el.remove();
      setController(null);
    };
  }, [createController]);

  // Load the layers of the current step. A new request id (the presenter moved on) runs the cleanup below, which
  // sets `live` to false: the result of the load before it is dropped, whatever order the loads finish in.
  // The loader keeps what it has resolved, so a step that keeps its layers does not load them again.
  useEffect(() => {
    let live = true;
    const ids = layersKey ? layersKey.split(",") : [];
    loader
      .load(ids, wellsAoi)
      .then((state) => {
        if (live) {
          setApplied(state);
          setLoadError(null);
        }
      })
      .catch((e: unknown) => {
        if (live) setLoadError(e instanceof Error ? e.message : String(e));
      });
    return () => {
      live = false;
    };
  }, [loader, layersKey, requestId, wellsAoi]);

  useEffect(() => {
    if (controller && applied) controller.apply(applied, tileSource, theme);
  }, [controller, applied, tileSource, theme]);

  // The basemap under every layer: gray is the canvas of the theme, imagery and topo are the presenter's choice.
  const basemapId = resolveBasemap(basemap, theme);
  useEffect(() => {
    controller?.setBasemap?.(basemapId);
  }, [controller, basemapId]);

  useEffect(() => {
    controller?.setGauges(gauges);
  }, [controller, gauges]);

  useEffect(() => {
    // Fly when the map is in view; otherwise take up the new view without a flight nobody sees.
    controller?.moveTo(view, reducedMotion() || !visibleRef.current, framePadding(host.current));
    // The camera follows the view's numbers, not the object identity.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [controller, view.center[0], view.center[1], view.zoom, view.pitch, view.bearing]);

  useEffect(() => {
    if (visible) controller?.resize();
  }, [controller, visible]);

  // The draw tool: the outline being drawn and the area drawn before, on the map; the map's mouse events go to the tool.
  const draft = useSyncExternalStore(drawSession.subscribe, drawSession.get);
  const drawnState = useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get);
  const lease = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  const drawnCorners = drawnState.drawn ? drawnState.drawn.corners : null;
  const current = drawnState.active ? "drawn" : lease;
  useEffect(() => {
    controller?.setDrawing?.({ active: draft.status === "drawing", corners: draft.corners, hover: draft.hover, drawn: drawnCorners, current, send: (e) => drawSession.dispatch(e) });
  }, [controller, draft, drawnCorners, current, theme]);

  const showSlope = applied?.ids.includes("slope") ?? false;
  // The roads start at z9: a chip is shown where they can be seen.
  const showRoads = (applied?.ids.includes("roads") ?? false) && view.zoom >= ROADS_MINZOOM;
  // The layer list: a chip for each layer that needs a legend, and for each that has an under-the-hood entry (it carries the marker).
  const hood = useHood();
  const chips = (applied?.ids ?? [])
    .filter((id) => LAYER_DEFS[id] && ((id === "slope" && showSlope) || (id === "roads" && showRoads) || hood.has(id)))
    // The roads chip stays first, as it was; the others follow in the stacking order of the layers.
    .sort((a, b) => (a === "roads" ? -1 : LAYER_DEFS[a].order) - (b === "roads" ? -1 : LAYER_DEFS[b].order));

  return (
    <div
      className={`map-layer${visible ? " is-visible" : ""}${dimmed ? " is-dimmed" : ""}`}
      aria-hidden={!visible}
      data-zoom={view.zoom}
      data-center={view.center.join(",")}
      data-layers={layersKey}
      data-applied={applied ? applied.ids.join(",") : ""}
      data-wells={applied?.ids.includes("wells") ? applied.wells.length : ""}
      data-tile-source={tileSource}
      data-basemap={basemapId}
      data-map-ready={controller ? "1" : "0"}
    >
      <div ref={host} className="map-canvas" />
      {chips.length > 0 && (
        <p className="map-legend" aria-label="Legend">
          {chips.map((id) => (
            <span key={id} className="legend-chip hood-host" data-layer={id}>
              {id === "roads" && <span className="legend-swatch legend-swatch--line" style={{ background: PALETTE[theme].road }} aria-hidden="true" />}
              {id === "slope" && <span className="legend-swatch" style={{ background: SLOPE_COLOR }} aria-hidden="true" />}
              {LAYER_LABELS[id] ?? id}
              <HoodMark id={id} className="is-chip" />
            </span>
          ))}
        </p>
      )}
      {loadError && import.meta.env.DEV && <p className="map-error" role="alert">{loadError}</p>}
    </div>
  );
}
