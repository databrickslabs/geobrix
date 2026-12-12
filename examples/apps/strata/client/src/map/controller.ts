import { PathLayer, ScatterplotLayer } from "@deck.gl/layers";
import { MapboxOverlay } from "@deck.gl/mapbox";
import * as maplibregl from "maplibre-gl";
import type { Map as MlMap, RasterTileSource, VectorTileSource } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
import { Protocol } from "pmtiles";
import hero from "../../../config/hero_aoi.json";
import type { TileSource } from "../shell/Footer";
import type { View } from "../shell/types";
import type { LayerState } from "../shared";
import { planCamera } from "./camera";
import { AOI_COLOR, resolveLayers, sourceSpec, styleLayers, WELL_COLOR } from "./layers";
import { makeEngineProtocol, timedVolumeProtocol, tileUrls } from "./pmtilesSource";
import { telemetry } from "./telemetry";

/** What the map stage needs from the map: a seam, so a test can stand in a fake. */
export interface MapController {
  apply(state: LayerState, source: TileSource): void;
  moveTo(view: View, jump: boolean): void;
  resize(): void;
  destroy(): void;
}

export type ControllerFactory = (container: HTMLElement, initial: View) => Promise<MapController>;

let protocolsReady = false;
function ensureProtocols(): void {
  if (protocolsReady) return;
  protocolsReady = true;
  const pm = new Protocol();
  maplibregl.addProtocol("pmtiles", timedVolumeProtocol(pm.tile as never, telemetry) as never);
  maplibregl.addProtocol("strata", makeEngineProtocol(telemetry, () => window.location.origin) as never);
}

const RING = hero.coordinates[0] as [number, number][];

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
  // A handle for checking the camera in the browser while developing.
  if (import.meta.env.DEV) (window as unknown as { __strataMap?: MlMap }).__strataMap = map;
  const overlay = new MapboxOverlay({ interleaved: false, layers: [] });
  map.addControl(overlay);

  const ready = new Promise<void>((resolve) => map.once("load", () => resolve()));
  let styleIds: string[] = [];
  const sourceMode = new Map<string, TileSource>();
  let pending: { state: LayerState; source: TileSource } | null = null;
  let loaded = false;

  function draw(state: LayerState, source: TileSource): void {
    const defs = resolveLayers(state.ids).filter((d) => d.tileset && state.tilesets[d.tileset]);
    const wantLayers = defs.flatMap((d) => styleLayers(d));
    const wantIds = wantLayers.map((l) => l.id as string);
    const wantSources = new Set(defs.map((d) => d.tileset as string));

    if (wantIds.join("|") !== styleIds.join("|")) {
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
    }
    // A change of tile source repoints the sources that are already there.
    for (const t of wantSources) {
      if (sourceMode.get(t) !== source) {
        (map.getSource(t) as VectorTileSource | RasterTileSource).setTiles(tileUrls(source, t));
        sourceMode.set(t, source);
      }
    }

    overlay.setProps({
      layers: [
        new PathLayer({
          id: "aoi-outline",
          data: [{ path: RING }],
          getPath: (d: { path: [number, number][] }) => d.path,
          getColor: [...AOI_COLOR, 235],
          getWidth: 2.5,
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
          getFillColor: [...WELL_COLOR, 235],
          getLineColor: [255, 54, 33, 255],
          lineWidthMinPixels: 1.5,
          stroked: true,
          radiusMinPixels: 3,
        }),
      ],
    });
  }

  void ready.then(() => {
    loaded = true;
    if (pending) draw(pending.state, pending.source);
  });

  return {
    apply(state, source) {
      if (loaded) draw(state, source);
      else pending = { state, source };
    },
    moveTo(view, jump) {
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
      if (import.meta.env.DEV && (window as unknown as { __strataMap?: MlMap }).__strataMap === map) delete (window as unknown as { __strataMap?: MlMap }).__strataMap;
      map.remove();
    },
  };
};
