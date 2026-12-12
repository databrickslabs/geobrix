import type { Layer } from "@deck.gl/core";
import { PathLayer, ScatterplotLayer } from "@deck.gl/layers";
import { MapboxOverlay } from "@deck.gl/mapbox";
import * as maplibregl from "maplibre-gl";
import type { Map as MlMap, RasterTileSource, VectorTileSource } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
// The worker as an asset of the build: left to find it next to its own module, the built app asks for a file the build never wrote.
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?url";
import { Protocol } from "pmtiles";
import escarpment from "../../../config/escarpment_aoi.json";
import hero from "../../../config/hero_aoi.json";
import type { TileSource } from "../shell/Footer";
import type { View } from "../shell/types";
import type { LayerState } from "../shared";
import { planCamera, prefersReducedMotion } from "./camera";
import { anyPulsing, gaugeLayers, PULSE_MS, type GaugeFrame } from "./liveGauges";
import { PALETTE, resolveLayers, sourceSpec, styleLayers, type MapTheme } from "./layers";
import { makeEngineProtocol, timedVolumeProtocol, tileUrls } from "./pmtilesSource";
import { telemetry } from "./telemetry";

/** What the map stage needs from the map: a seam, so a test can stand in a fake. */
export interface MapController {
  apply(state: LayerState, source: TileSource, theme: MapTheme): void;
  /** The live gauge dots. They show while the gauges layer is on; null clears them. */
  setGauges(frame: GaugeFrame | null): void;
  moveTo(view: View, jump: boolean): void;
  resize(): void;
  destroy(): void;
}

export type ControllerFactory = (container: HTMLElement, initial: View) => Promise<MapController>;

let protocolsReady = false;
function ensureProtocols(): void {
  if (protocolsReady) return;
  protocolsReady = true;
  maplibregl.setWorkerUrl(workerUrl);
  const pm = new Protocol();
  maplibregl.addProtocol("pmtiles", timedVolumeProtocol(pm.tile as never, telemetry) as never);
  maplibregl.addProtocol("strata", makeEngineProtocol(telemetry, () => window.location.origin) as never);
}

/** The outlines of the two preset leases: both are drawn, far apart, so the lease the switch picks is always outlined where the map flies. */
const RINGS = [hero, escarpment].map((a) => ({ path: a.coordinates[0] as [number, number][] }));

export const createMapController: ControllerFactory = async (container, initial) => {
  ensureProtocols();
  const map: MlMap = new maplibregl.Map({
    container,
    // No basemap: the stage gradient shows through the transparent canvas.
    style: { version: 8, sources: {}, layers: [] },
    center: initial.center,
    zoom: initial.zoom,
    pitch: initial.pitch ?? 0,
    bearing: initial.bearing ?? 0,
    attributionControl: false,
    fadeDuration: 150,
  });
  map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-left");
  // A handle for checking the camera in the browser while developing. The map the stage keeps is the one it
  // applies layers to, so apply() and moveTo() point the handle at their own map.
  const expose = () => {
    if (import.meta.env.DEV) (window as unknown as { __strataMap?: MlMap }).__strataMap = map;
  };
  expose();
  const overlay = new MapboxOverlay({ interleaved: false, layers: [] });
  map.addControl(overlay);

  const ready = new Promise<void>((resolve) => map.once("load", () => resolve()));
  let styleIds: string[] = [];
  const sourceMode = new Map<string, TileSource>();
  let pending: { state: LayerState; source: TileSource; theme: MapTheme } | null = null;
  let styleTheme: MapTheme | null = null;
  let loaded = false;

  // What deck.gl draws: the AOI outline and the wells of the step, plus the live gauge dots while the layer is on.
  let baseLayers: Layer[] = [];
  let gaugeFrame: GaugeFrame | null = null;
  let gaugesOn = false;
  let drawTheme: MapTheme = "dark";
  let raf = 0;
  let timer = 0;

  function render(): void {
    const dots = gaugesOn && gaugeFrame ? gaugeLayers(gaugeFrame, performance.now(), { theme: drawTheme, reducedMotion: prefersReducedMotion() }) : [];
    overlay.setProps({ layers: [...baseLayers, ...dots] });
  }

  /** Keeps drawing while a ring is growing, and stops when none is. With reduced motion the ring is drawn once and cleared. */
  function schedule(): void {
    cancelAnimationFrame(raf);
    window.clearTimeout(timer);
    if (!gaugesOn || !gaugeFrame || !anyPulsing(gaugeFrame, performance.now())) return;
    if (prefersReducedMotion()) {
      timer = window.setTimeout(() => {
        render();
        schedule();
      }, PULSE_MS + 20);
      return;
    }
    const tick = () => {
      render();
      if (gaugeFrame && anyPulsing(gaugeFrame, performance.now())) raf = requestAnimationFrame(tick);
      else render();
    };
    raf = requestAnimationFrame(tick);
  }

  function draw(state: LayerState, source: TileSource, theme: MapTheme): void {
    const colors = PALETTE[theme];
    const defs = resolveLayers(state.ids).filter((d) => d.tileset && state.tilesets[d.tileset]);
    const wantLayers = defs.flatMap((d) => styleLayers(d, theme));
    const wantIds = wantLayers.map((l) => l.id as string);
    const wantSources = new Set(defs.map((d) => d.tileset as string));

    if (wantIds.join("|") !== styleIds.join("|") || styleTheme !== theme) {
      for (const id of styleIds) if (map.getLayer(id)) map.removeLayer(id);
      for (const id of [...sourceMode.keys()]) {
        if (!wantSources.has(id)) {
          if (map.getSource(id)) map.removeSource(id);
          sourceMode.delete(id);
        }
      }
      for (const t of wantSources) {
        if (!map.getSource(t)) {
          map.addSource(t, sourceSpec(source, state.tilesets[t]) as never);
          sourceMode.set(t, source);
        }
      }
      for (const l of wantLayers) map.addLayer(l as never);
      styleIds = wantIds;
      styleTheme = theme;
    }
    // A change of tile source repoints the sources that are already there.
    for (const t of wantSources) {
      if (sourceMode.get(t) !== source) {
        (map.getSource(t) as VectorTileSource | RasterTileSource).setTiles(tileUrls(source, t));
        sourceMode.set(t, source);
      }
    }

    baseLayers = [
        new PathLayer({
          id: "aoi-outline",
          data: RINGS,
          getPath: (d: { path: [number, number][] }) => d.path,
          getColor: [...colors.aoi, 235],
          getWidth: theme === "light" ? 3.5 : 2.5,
          widthUnits: "pixels",
          capRounded: true,
          jointRounded: true,
        }),
        new ScatterplotLayer({
          id: "aoi-wells",
          data: state.wells,
          getPosition: (d: { lon: number; lat: number }) => [d.lon, d.lat],
          getRadius: 4,
          radiusUnits: "pixels",
          getFillColor: [...colors.well, 235],
          getLineColor: [...colors.wellEdge, 255],
          lineWidthMinPixels: 1.5,
          stroked: true,
          radiusMinPixels: 3,
        }),
    ];
    gaugesOn = state.ids.includes("gauges");
    drawTheme = theme;
    render();
    schedule();
  }

  void ready.then(() => {
    loaded = true;
    if (pending) draw(pending.state, pending.source, pending.theme);
  });

  return {
    apply(state, source, theme) {
      expose();
      if (loaded) draw(state, source, theme);
      else pending = { state, source, theme };
    },
    setGauges(frame) {
      gaugeFrame = frame;
      render();
      schedule();
    },
    moveTo(view, jump) {
      expose();
      const from: View = { center: [map.getCenter().lng, map.getCenter().lat], zoom: map.getZoom(), pitch: map.getPitch(), bearing: map.getBearing() };
      const plan = planCamera(from, view, jump);
      if (plan.method === "none") return;
      if (plan.method === "jumpTo") map.jumpTo(plan.options);
      else map.flyTo(plan.options);
    },
    resize() {
      map.resize();
    },
    destroy() {
      cancelAnimationFrame(raf);
      window.clearTimeout(timer);
      map.remove();
    },
  };
};
