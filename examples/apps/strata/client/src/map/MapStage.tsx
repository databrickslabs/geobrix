import { useEffect, useRef, useState, useSyncExternalStore, type ReactNode } from "react";
import { createPortal } from "react-dom";
import { aoiChoice, drawnAoi } from "../aoi";
import { drawSession } from "../draw/session";
import type { TileSource } from "../shell/Footer";
import type { View } from "../shell/types";
import type { LayerState } from "../shared";
import { resolveBasemap, type BasemapChoice } from "./basemap";
import { liveCamera } from "./liveCamera";
import type { FeatureCard } from "./featureCards";
import type { MapPoint } from "./controller";
import { prefersReducedMotion } from "./camera";
import type { ControllerFactory, MapController, Padding } from "./controller";
import { HoodMark, useHood } from "../shell/hood";
import { LAYER_DEFS, LAYER_LABELS, LAYER_TIPS, PALETTE, ROADS_MINZOOM, SLOPE_COLOR, type MapTheme } from "./layers";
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

  const live = useSyncExternalStore(liveCamera.subscribe, liveCamera.get);
  // The tooltip on hover and the pinned popup on a click: what the map says about the thing under the mouse.
  const [hover, setHover] = useState<{ card: FeatureCard; at: MapPoint } | null>(null);
  const [pinned, setPinned] = useState<{ card: FeatureCard; at: MapPoint } | null>(null);
  useEffect(() => {
    controller?.setFeatureEvents?.({
      hover: (card, at) => setHover(card ? { card, at } : null),
      pick: (card, at) => {
        setHover(null);
        setPinned(card ? { card, at } : null);
      },
    });
    return () => controller?.setFeatureEvents?.(null);
  }, [controller]);
  // A new step, or a step with the map out of sight, leaves no popup behind; Escape closes it.
  useEffect(() => {
    setPinned(null);
    setHover(null);
  }, [requestId, visible]);
  useEffect(() => {
    if (!pinned) return;
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setPinned(null);
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [pinned]);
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
      data-live-zoom={visible && live ? live.zoom : undefined}
      data-center={view.center.join(",")}
      data-layers={layersKey}
      data-applied={applied ? applied.ids.join(",") : ""}
      data-wells={applied?.ids.includes("wells") ? applied.wells.length : ""}
      data-tile-source={tileSource}
      data-basemap={basemapId}
      data-map-ready={controller ? "1" : "0"}
    >
      <div ref={host} className="map-canvas" />
      <AboveCards>
        {hover && !pinned && <MapTip card={hover.card} at={hover.at} host={host.current} />}
        {pinned && <MapPopup card={pinned.card} at={pinned.at} host={host.current} onClose={() => setPinned(null)} />}
      </AboveCards>
      {chips.length > 0 && (
        <p className="map-legend" aria-label="Legend">
          {chips.map((id) => (
            <span key={id} className="legend-chip hood-host" data-layer={id} data-tip={LAYER_TIPS[id]}>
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

/** The map's tooltips are drawn in the stage, above the cards of the step: a card over the map must not hide what a click pinned. */
function AboveCards({ children }: { children: ReactNode }) {
  const stage = typeof document === "undefined" ? null : document.querySelector(".stage-host");
  return stage ? createPortal(children, stage) : <>{children}</>;
}

const TIP_W = 240;

/** Where a card sits beside the mouse: to its right and below, flipped when it would leave the map. */
function place(at: MapPoint, host: HTMLElement | null, h = 120): { left: number; top: number } {
  const w = host?.clientWidth ?? 1280;
  const ht = host?.clientHeight ?? 720;
  const left = at.x + 16 + TIP_W > w - 8 ? Math.max(8, at.x - 16 - TIP_W) : at.x + 16;
  const top = at.y + 16 + h > ht - 8 ? Math.max(8, at.y - 16 - h) : at.y + 16;
  return { left, top };
}

function CardBody({ card }: { card: FeatureCard }) {
  return (
    <>
      <p className="tip-title">{card.title}</p>
      <dl className="tip-rows">
        {card.rows.slice(0, 3).map((r) => (
          <div key={r.l}>
            <dt>{r.l}</dt>
            <dd>{r.v}</dd>
          </div>
        ))}
      </dl>
    </>
  );
}

/** The hover tooltip of a thing on the map. It takes no mouse of its own: the map under it stays the map's. */
export function MapTip({ card, at, host }: { card: FeatureCard; at: MapPoint; host: HTMLElement | null }) {
  const pos = place(at, host);
  return (
    <div className="map-tip" role="presentation" data-layer={card.layer} style={pos}>
      <CardBody card={card} />
    </div>
  );
}

/** What a click pins: the same card, the under-the-hood marker of its layer where it has an entry, and a close button. */
export function MapPopup({ card, at, host, onClose }: { card: FeatureCard; at: MapPoint; host: HTMLElement | null; onClose: () => void }) {
  const pos = place(at, host, 150);
  return (
    <aside className="map-tip map-popup hood-host" aria-label={card.title} data-layer={card.layer} style={pos}>
      <button type="button" className="map-popup-close" aria-label="Close" onClick={onClose}>
        &times;
      </button>
      <CardBody card={card} />
      <HoodMark id={card.layer} />
    </aside>
  );
}
