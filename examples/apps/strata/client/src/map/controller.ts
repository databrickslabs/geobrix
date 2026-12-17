import type { Layer } from "@deck.gl/core";
import { GeoJsonLayer, PathLayer, PolygonLayer, ScatterplotLayer, TextLayer } from "@deck.gl/layers";
import { MapboxOverlay } from "@deck.gl/mapbox";
import * as maplibregl from "maplibre-gl";
import type { GeoJSONSource, Map as MlMap, RasterTileSource, VectorTileSource } from "maplibre-gl";
import "maplibre-gl/dist/maplibre-gl.css";
// The worker as an asset of the build: left to find it next to its own module, the built app asks for a file the build never wrote.
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?url";
import escarpment from "../../../config/escarpment_aoi.json";
import hero from "../../../config/hero_aoi.json";
import { clientCaches } from "../cache/registry";
import { geometryClass, answerBefore, pickOrder, type Candidate } from "./pickOrder";
import { isNearFirst, type Corner, type DrawEvent } from "../draw/machine";
import type { TileSource } from "../shell/Footer";
import { fitBoundsAt, type View } from "../shell/types";
import type { ChangeRow, LayerState, PlumeRow, ScreeningCell, TilesetInfo, ViewshedRow } from "../shared";
import { BASEMAP_LAYER, BASEMAP_SOURCE, basemapSource, downWarning, Health, makeBasemapProtocol, type BasemapId } from "./basemap";
import { planCamera, prefersReducedMotion } from "./camera";
import { boundsOf, type PlaceFeature, type Places } from "./answerPlaces";
import { cellsGeoJson, CELLS_SOURCE, PICK_SOURCE } from "./cells";
import { assetsGeoJson, ASSETS_SOURCE } from "./plumeAssets";
import { archiveAlpha, insideRing, visibleAt, type AlphaTile } from "./viewshedSample";
import { archiveUrl } from "./pmtilesSource";
import { fallbackSetting } from "./engineState";
import { answerCard, cellCard, DEF_OF_SOURCE_LAYER, defOfStyleLayer, gaugeCard, hoverCardOf, isCellSource, notVisibleCard, padCard, rasterCard, tileCard, viewshedCard, wellCard, type FeatureCard } from "./featureCards";
import { liveCamera, zoomText } from "./liveCamera";
import { anyPulsing, gaugeLayers, PULSE_MS, type GaugeFrame } from "./liveGauges";
import { windowOutlines } from "./fixtureWindow";
import { countyStyle, PALETTE, QUIET_OPACITY, resolveLayers, sourceSpec, styleLayers, TERRAIN_EXAGGERATION, type MapTheme } from "./layers";
import { aheadOf, makeEngineProtocol, prefetchTiles, registerAskers, retryingPmtiles, sharedProtocol, tilePrefetch, timedVolumeProtocol, tileUrls } from "./pmtilesSource";
import { atDestination, destinationTiles, Flight, holdsFor, type Destination } from "./flight";
import { mapTileView, releaseTileView, setTileView } from "./tilePriority";
import { telemetry } from "./telemetry";
import { retryTiles as retryTilesOf } from "./retryTiles";
import { cellSelection, deckSelection, selectionData, selectionLayers, selectionOff, SELECT_LAYERS, SELECT_SOURCE, tileSelection, type Selection } from "./highlight";
import type { MapFocus } from "../agent/answerOnMap";
import type { Bounds } from "./answerPlaces";
import { FOCUS_PREFIX, FOCUS_SOURCE, focusPlan, scaleOpacity } from "./focus";
import { PULSE_MS as ANSWER_PULSE_MS, pulseAt, pulseScale, pulseWanted } from "./pulse";

/** What the map stage needs from the map: a seam, so a test can stand in a fake. */
/** What the draw tool shows on the map, and where its mouse events go while it is on. */
export interface DrawingView {
  /** The tool is on: clicks add corners, a double-click does not zoom. */
  active: boolean;
  corners: Corner[];
  hover: Corner | null;
  /** The area drawn before: bright with a light fill when it is the current AOI, thin and dim when a lease is. */
  drawn: Corner[] | null;
  /** The current AOI: only it is outlined bright; the other lease, and a drawn area that is not current, are thin and dim. */
  current: "hero" | "escarpment" | "drawn";
  send: (event: DrawEvent) => void;
}

/** Where the mouse is on the map, in pixels of the map's own box. */
export interface MapPoint {
  x: number;
  y: number;
}

/** What the map says about the thing under the mouse: the tooltip on hover, the pinned popup on a click. */
export interface FeatureEvents {
  hover(card: FeatureCard | null, at: MapPoint): void;
  /** `selection` is what to highlight for the thing picked: none for a layer that is a picture, or where nothing is picked. */
  pick(card: FeatureCard | null, at: MapPoint, selection?: Selection | null): void;
}

export interface MapController {
  /** The tooltip and popup of the things on the map; a fake in a test may leave it out. */
  setFeatureEvents?(events: FeatureEvents | null): void;
  apply(state: LayerState, source: TileSource, theme: MapTheme): void;
  /** The raster basemap under every data layer; a fake in a test may leave it out. */
  setBasemap?(id: BasemapId): void;
  /** The live gauge dots. They show while the gauges layer is on; null clears them. */
  setGauges(frame: GaugeFrame | null): void;
  /** `padding` is the room taken by what covers the map (the explainer panel on the left); a view with `fit` is framed in the rest. */
  moveTo(view: View, jump: boolean, padding?: Padding): void;
  /** The drawn area and the outline being drawn; a fake in a test may leave it out. */
  setDrawing?(view: DrawingView): void;
  /** A note beside a box that is outlined once; null takes it away. A fake may leave it out. */
  setCallout?(callout: { text: string; box: [number, number, number, number] } | null): void;
  /** The style layers the legend has turned off: hidden, not removed, so a turn back on is at once. A fake may leave it out. */
  setHiddenLayers?(styleIds: string[]): void;
  /** The raster style layers drawn quietly (at `QUIET_OPACITY`) because the step stands on them, not on them alone. A fake may leave it out. */
  setQuietLayers?(styleIds: string[]): void;
  /** The places of the Agent's answer, drawn over the map (null takes them away); a fake may leave it out. */
  setAnswer?(places: Places | null): void;
  /** The screened cell to outline brightly (null for none); a fake may leave it out. */
  setPickedCell?(cellId: string | null): void;
  /** The thing a pinned popup is about, marked on the map (null takes the mark away); a fake may leave it out. */
  setSelection?(selection: Selection | null): void;
  /** The focus of the Genie Agent's answer on a layer the step draws (null takes it away): the rest of the layer dimmed, the features it names marked. A fake may leave it out. */
  setFocus?(focus: MapFocus | null): void;
  /** The box the camera shows now, as [west, south, east, north]; with a padding, the box left of it once the padding's edges are covered (what the presenter can see). A fake may leave it out. */
  viewBounds?(padding?: Padding): Bounds | null;
  /** Where the swipe handle is, as a share of the map's width from the left: the older flight shows to its left. A fake may leave it out. */
  setCompareSplit?(split: number): void;
  /** Reloads every tile source with the URLs of the cache epoch now; returns how many. A fake may leave it out. */
  refreshSources?(): number;
  /** Asks again for the tiles of these tile sources (the tiles that came back as a gap, a slow answer or an error are tried again). */
  retryTiles?(tilesets: string[], tiles?: { tileset: string; key: string }[]): void;
  resize(): void;
  destroy(): void;
}

export interface Padding {
  top: number;
  right: number;
  bottom: number;
  left: number;
}

export type ControllerFactory = (container: HTMLElement, initial: View) => Promise<MapController>;

let protocolsReady = false;
function ensureProtocols(): void {
  if (protocolsReady) return;
  protocolsReady = true;
  maplibregl.setWorkerUrl(workerUrl);
  const pm = sharedProtocol();
  // The archives the reader holds open, each with the header and directories it has read.
  clientCaches.register("pmtiles.archives", "the PMTiles archives the map reader holds open, with their headers and directories", () => {
    const n = pm.tiles.size + tilePrefetch.clear();
    pm.tiles.clear();
    return n;
  }, { fixed: true });
  const volume = timedVolumeProtocol(retryingPmtiles(pm, pm.tile as never), telemetry);
  const engine = makeEngineProtocol(telemetry, () => window.location.origin);
  // What the page asked for ahead of the map (the destination of a flight) is answered to the map's own request for it.
  registerAskers({ pmtiles: volume as never, strata: engine as never });
  maplibregl.addProtocol("pmtiles", aheadOf(volume as never) as never);
  // The provider is asked once whether it answers (see Health); a blocked network is one warning, not an error per tile.
  maplibregl.addProtocol("basemap", makeBasemapProtocol(new Health({ onDown: (why) => console.warn(downWarning(why)) })) as never);
  maplibregl.addProtocol("strata", aheadOf(engine as never) as never);
}

/** The outlines of the two preset leases, far apart, so the lease the switch picks is outlined where the map flies. The current one is bright, the other dim. */
const RINGS = [
  { name: "hero", path: hero.coordinates[0] as [number, number][] },
  { name: "escarpment", path: escarpment.coordinates[0] as [number, number][] },
];

/** The outline of an area that is not current: a quiet grey-blue, thin, and not the colour of the current AOI or of the drawing in progress. */
const DIM: Record<MapTheme, [number, number, number]> = { dark: [150, 165, 182], light: [88, 100, 116] };

/** The ring a viewshed was computed in, as lon/lat points. */
export function ringOf(centre: [number, number], radiusKm: number, n = 120): [number, number][] {
  const [lon, lat] = centre;
  const dlat = radiusKm / 110.574;
  const dlon = radiusKm / (111.32 * Math.cos((lat * Math.PI) / 180));
  return Array.from({ length: n + 1 }, (_v, i) => {
    const a = (2 * Math.PI * i) / n;
    return [lon + dlon * Math.sin(a), lat + dlat * Math.cos(a)] as [number, number];
  });
}

/** The ring, and a dimming of what lies beyond it, so an edge of the data outside the ring reads as outside the analysis. */
function analysisRing(v: ViewshedRow, theme: MapTheme): Layer[] {
  const ring = ringOf([v.pad_lon, v.pad_lat], v.radius_km);
  const outer: [number, number][] = [[v.pad_lon - 3, v.pad_lat - 3], [v.pad_lon + 3, v.pad_lat - 3], [v.pad_lon + 3, v.pad_lat + 3], [v.pad_lon - 3, v.pad_lat + 3], [v.pad_lon - 3, v.pad_lat - 3]];
  const c = PALETTE[theme];
  return [
    new PolygonLayer({ id: `viewshed-outside-${theme}`, data: [{ polygon: [outer, [...ring].reverse()] }], getPolygon: (d: { polygon: [number, number][][] }) => d.polygon, getFillColor: theme === "light" ? [244, 241, 236, 150] : [15, 30, 36, 150], stroked: false, pickable: false }),
    new PathLayer({ id: `viewshed-ring-${theme}`, data: [{ path: ring }], getPath: (d: { path: [number, number][] }) => d.path, getColor: [...rgb(c.blue), 235], getWidth: 2, widthUnits: "pixels", jointRounded: true, pickable: false }),
  ];
}

const rgb = (hex: string): [number, number, number] => [1, 3, 5].map((i) => parseInt(hex.slice(i, i + 2), 16)) as [number, number, number];

export const createMapController: ControllerFactory = async (container, initial) => {
  ensureProtocols();
  const map: MlMap = new maplibregl.Map({
    container,
    // The basemap is added once the style is loaded (setBasemap); until then, and where a tile cannot be had, the stage
    // gradient shows through the transparent canvas.
    style: { version: 8, sources: {}, layers: [] },
    center: initial.center,
    zoom: initial.zoom,
    pitch: initial.pitch ?? 0,
    bearing: initial.bearing ?? 0,
    // The terrain step opens at 60 degrees and its Tilt up button goes further: the default ceiling is 60.
    maxPitch: 75,
    attributionControl: false,
    fadeDuration: 150,
  });
  map.addControl(new maplibregl.NavigationControl({ showCompass: false }), "top-left");
  // The zoom now, under the buttons: it follows the map (wheel, drag, buttons, a flight), never the step's starting view.
  const readout = document.createElement("div");
  readout.className = "maplibregl-ctrl maplibregl-ctrl-group zoom-readout";
  readout.dataset.tip = "Zoom level of the map now\nThe level-of-detail legend follows it";
  readout.innerHTML = '<span>z</span><b data-live-zoom></b>';
  map.addControl({ onAdd: () => readout, onRemove: () => readout.remove() }, "top-left");
  const zoomEl = readout.querySelector<HTMLElement>("[data-live-zoom]")!;
  const cameraOwner = {};
  let publishRaf = 0;
  const publish = () => {
    publishRaf = 0;
    const c = map.getCenter();
    const zoom = Math.round(map.getZoom() * 100) / 100;
    zoomEl.textContent = zoomText(zoom);
    liveCamera.set({ zoom, center: [Math.round(c.lng * 1e5) / 1e5, Math.round(c.lat * 1e5) / 1e5] }, cameraOwner);
  };
  // Once a frame at most, whatever the number of move events.
  const schedulePublish = () => {
    if (!publishRaf) publishRaf = requestAnimationFrame(publish);
  };
  map.on("move", schedulePublish);
  map.on("zoom", schedulePublish);
  publish();
  // The provider's credit stays in view (its terms ask for it): the full line, not the collapsed (i).
  map.addControl(new maplibregl.AttributionControl({ compact: false }), "bottom-right");
  // A basemap tile that fails is the protocol's warning. Any other error is still reported as MapLibre would.
  map.on("error", (e) => {
    if ((e as { sourceId?: string }).sourceId !== BASEMAP_SOURCE) console.error(e.error);
  });
  // A handle for checking the camera in the browser while developing. The map the stage keeps is the one it
  // applies layers to, so apply() and moveTo() point the handle at their own map.
  const expose = () => {
    if (import.meta.env.DEV || /[?&]e2e=1\b/.test(window.location.search)) (window as unknown as { __strataMap?: MlMap }).__strataMap = map;
  };
  expose();
  // The tiles of the view are read before the rest: every tile request is told what the camera covers now.
  const tileView = mapTileView(map as never);
  setTileView(tileView);
  const makeOverlay = () => new MapboxOverlay({ interleaved: false, layers: [], pickingRadius: 6 });
  let overlay = makeOverlay();
  let overlayOn = true;
  map.addControl(overlay);

  const ready = new Promise<void>((resolve) => map.once("load", () => resolve()));
  let styleIds: string[] = [];
  const sourceMode = new Map<string, TileSource>();
  // A flight of the camera: the tiles of where it is going are asked for at once, the tile sources are held while it flies (no tiles for the cameras on the way, which
  // MapLibre would cancel), and let go shortly before it arrives. See flight.ts.
  let flightTo: Destination | null = null;
  // MapLibre pauses a source itself when its layers change and lets it go (`resume`, then a reload of every tile) at the next frame, which would end the hold: while
  // held, a source's own `resume` does nothing, and the one reload it asked for happens when the flight lets it go.
  type Manager = { pause?: () => void; resume?: () => void; __resume?: () => void };
  const holdManager = (m: Manager): void => {
    if (!m.pause || !m.resume) return;
    if (!m.__resume) {
      m.__resume = m.resume;
      m.resume = () => undefined;
    }
    m.pause();
  };
  const releaseManager = (m: Manager): void => {
    if (m.__resume) {
      m.resume = m.__resume;
      delete m.__resume;
    }
    m.resume?.();
  };
  const tileManagers = (): Manager[] => {
    const st = (map as unknown as { style?: { tileManagers?: Record<string, unknown>; sourceCaches?: Record<string, unknown> } }).style;
    const all = st?.tileManagers ?? st?.sourceCaches ?? {};
    return Object.entries(all).filter(([id]) => sourceMode.has(id)).map(([, m]) => m as Manager);
  };
  const destinationUrls = (dest: Destination): string[] => {
    const cv = map.getCanvas();
    const urls: string[] = [];
    for (const [tileset, mode] of sourceMode) {
      const src = map.getSource(tileset) as unknown as { tileSize?: number; minzoom?: number; maxzoom?: number } | undefined;
      if (!src) continue;
      // A source whose layers are all off (the legend, or the step's own `off`) is not asked for: the map asks for its tiles when a layer is shown, not before.
      const drawing = (map.getStyle()?.layers ?? []).filter((l) => (l as { source?: string }).source === tileset);
      if (drawing.length > 0 && drawing.every((l) => map.getLayoutProperty(l.id, "visibility") === "none")) continue;
      const template = tileUrls(mode, tileset)[0];
      for (const t of destinationTiles(dest, { width: cv.clientWidth, height: cv.clientHeight }, { minzoom: src.minzoom ?? 0, maxzoom: src.maxzoom ?? 22, tileSize: src.tileSize ?? 512 })) {
        const [z, x, y] = t.split("/");
        urls.push(template.replace("{z}", z).replace("{x}", x).replace("{y}", y));
      }
    }
    return urls;
  };
  const flight = new Flight({
    hold: () => tileManagers().forEach(holdManager),
    release: () => tileManagers().forEach(releaseManager),
    prefetch: (dest) => void prefetchTiles(destinationUrls(dest)),
    arrived: (dest) => {
      const cv = map.getCanvas();
      const c = map.getCenter();
      const shapes = [...sourceMode.keys()].flatMap((id) => {
        const src = map.getSource(id) as unknown as { tileSize?: number; minzoom?: number; maxzoom?: number } | undefined;
        return src ? [{ minzoom: src.minzoom ?? 0, maxzoom: src.maxzoom ?? 22, tileSize: src.tileSize ?? 512 }] : [];
      });
      return atDestination({ center: [c.lng, c.lat], zoom: map.getZoom() }, dest, { width: cv.clientWidth, height: cv.clientHeight }, shapes);
    },
    setTimer: (fn, ms) => window.setTimeout(fn, ms),
    clearTimer: (t) => window.clearTimeout(t as number),
  });
  map.on("move", () => flight.tick());
  map.on("moveend", () => {
    if (map.isMoving()) return;
    flight.end();
    // what was slow in a part of the map that is no longer in view is not waited on
    telemetry.pruneUnserved((t) => tileView.wanted(t));
  });
  // The viewer takes the camera (a drag, the wheel, a button): the flight is over.
  map.on("movestart", (e) => {
    if ((e as { originalEvent?: unknown }).originalEvent) flight.end();
  });
  // The fallback setting the sources' tile URLs were made with: a change repoints them (the URL carries it), like a change of tile source does.
  let sourceFallback = fallbackSetting.get();
  let cmpFallback = sourceFallback;
  let pending: { state: LayerState; source: TileSource; theme: MapTheme } | null = null;
  let styleTheme: MapTheme | null = null;
  let loaded = false;
  let basemap: BasemapId | null = null;

  // What deck.gl draws: the AOI outline and the wells of the step, plus the live gauge dots while the layer is on.
  /** What the legend has turned off: style layer ids, and the names of drawn parts (`deck:wells`, ...); applied again whenever the layers are made again. */
  let hiddenStyle: string[] = [];
  // The pad of the viewshed and the lease's wells are deck layers the legend can switch (see DRAWN_PARTS): kept apart so a hidden one is left out.
  let padLayers: Layer[] = [];
  let wellLayers: Layer[] = [];
  let drawLayers: Layer[] = [];
  let drawing: DrawingView | null = null;
  let gaugeFrame: GaugeFrame | null = null;
  let gaugesOn = false;
  let drawTheme: MapTheme = "dark";
  let raf = 0;
  let timer = 0;

  // The change over AOI-S, below the first zoom of its tiles: the two counties' outlines, and a dot for each polygon until the tiles take over.
  let scaleChange: LayerState["scaleChange"] | null = null;
  // Which of the two layers that draw the counties the step names: `scale_change` (with the change dots) and `counties` (the outlines alone).
  let hasScaleChange = false;
  let hasCounties = false;
  const TILES_FROM_ZOOM = 10;
  function overviewLayers(withDots: boolean): Layer[] {
    if (!scaleChange) return [];
    const c = PALETTE[drawTheme];
    const z = map.getZoom();
    const [r, g, b] = rgb(c.lava);
    const counties = scaleChange.counties.map((k, i) => ({ ...k, style: countyStyle(k.name, i) }));
    const centre = (ring: [number, number][]): [number, number] => [ring.reduce((a, p) => a + p[0], 0) / ring.length, ring.reduce((a, p) => a + p[1], 0) / ring.length];
    return [
      // each county in its own colour (the legend names them), a light wash inside, and the name where the county is while the map is out far enough to see both
      new PolygonLayer({ id: `aois-wash-${drawTheme}`, data: counties, getPolygon: (d: { ring: [number, number][] }) => d.ring, getFillColor: (d: { style: { color: "blue" | "lilac" | "mint" | "gold" } }) => [...rgb(c[d.style.color]), 26], stroked: false, pickable: false }),
      new PathLayer({ id: `aois-outline-${drawTheme}`, data: counties, getPath: (d: { ring: [number, number][] }) => d.ring, getColor: (d: { style: { color: "blue" | "lilac" | "mint" | "gold" } }) => [...rgb(c[d.style.color]), 235], getWidth: 1.8, widthUnits: "pixels", jointRounded: true, pickable: false }),
      new TextLayer({
        id: `aois-names-${drawTheme}`,
        data: counties,
        visible: z < TILES_FROM_ZOOM + 0.4,
        getPosition: (d: { ring: [number, number][] }) => centre(d.ring),
        getText: (d: { style: { label: string } }) => d.style.label,
        getColor: (d: { style: { color: "blue" | "lilac" | "mint" | "gold" } }) => [...rgb(c[d.style.color]), 255],
        getSize: 14,
        sizeUnits: "pixels",
        getTextAnchor: "middle",
        getAlignmentBaseline: "center",
        fontFamily: "-apple-system, system-ui, sans-serif",
        fontWeight: 700,
        outlineWidth: 3,
        outlineColor: drawTheme === "light" ? [244, 241, 236, 235] : [15, 30, 36, 235],
        fontSettings: { sdf: true },
        pickable: false,
      }),
      // The dots are the change polygons: the layer of the counties alone (the Agent's map) leaves them out.
      ...(withDots
        ? [
            new ScatterplotLayer({
              id: `aois-dots-${drawTheme}`,
              data: scaleChange.dots,
              visible: z < TILES_FROM_ZOOM + 0.4,
              getPosition: (d: { lon: number; lat: number }) => [d.lon, d.lat],
              getRadius: (d: { acres: number }) => 40 + Math.sqrt(d.acres) * 14,
              radiusUnits: "meters",
              radiusMinPixels: 1.5,
              radiusMaxPixels: 7,
              getFillColor: [r, g, b, 130],
              pickable: false,
            }),
          ]
        : []),
    ];
  }
  // The places of the Agent's answer, one GeoJSON layer (`deck:answer` in the legend). The data object is kept as it is so deck.gl does not rebuild it on every frame of a zoom.
  let answer: { type: "FeatureCollection"; features: PlaceFeature[] } | null = null;
  /** The pulse of an answer that has just landed: its intensity now (0 at rest), and the paint of the focus's marks it changes and puts back. */
  let answerPulse = 0;
  let answerShown: PlaceFeature[] | null = null;
  let pulseRaf = 0;
  let pulseBase: { id: string; prop: string; was: unknown; gain: number }[] = [];
  function stopPulse(): void {
    cancelAnimationFrame(pulseRaf);
    for (const b of pulseBase) if (map.getLayer(b.id)) map.setPaintProperty(b.id, b.prop as never, b.was as never);
    pulseBase = [];
    const was = answerPulse;
    answerPulse = 0;
    delete container.dataset.pulse;
    if (was !== 0) render();
  }
  /** What the pulse changes of a focus's marks (the halo and the ring of dots, the lines and the lift of an area): a width or a radius, or an opacity. */
  const PULSED: Record<string, [string, number][]> = { circle: [["circle-radius", 0.9]], line: [["line-width", 1.2]], fill: [["fill-opacity", 1.5]] };
  /** The answer's features flash twice in the highlight colour over about 1.2 s, then rest: the marks of the focus by paint, the places of the temporary layer on the deck. Not with reduced motion. */
  function startPulse(): void {
    stopPulse();
    if (!pulseWanted(prefersReducedMotion())) return;
    for (const l of map.getStyle()?.layers ?? []) {
      if (!l.id.startsWith(`${FOCUS_PREFIX}mark-`)) continue;
      for (const [prop, gain] of PULSED[l.type] ?? []) pulseBase.push({ id: l.id, prop, was: map.getPaintProperty(l.id, prop as never), gain });
    }
    if (pulseBase.length === 0 && !answer) return;
    container.dataset.pulse = "1";
    const t0 = performance.now();
    const tick = (now: number) => {
      const elapsed = now - t0;
      if (elapsed >= ANSWER_PULSE_MS) return stopPulse();
      const p = pulseAt(elapsed);
      for (const b of pulseBase) if (map.getLayer(b.id)) map.setPaintProperty(b.id, b.prop as never, scaleOpacity(b.was ?? 1, pulseScale(p, b.gain)) as never);
      answerPulse = p;
      if (answer) render();
      pulseRaf = requestAnimationFrame(tick);
    };
    pulseRaf = requestAnimationFrame(tick);
  }
  function answerLayers(): Layer[] {
    if (!answer || drawnOff("deck:answer")) return [];
    const [r, g, b] = rgb(PALETTE[drawTheme].lava);
    const edge: [number, number, number, number] = drawTheme === "light" ? [255, 255, 255, 255] : [249, 247, 244, 255];
    return [
      new GeoJsonLayer({
        id: "answer-features",
        data: answer as never,
        pointType: "circle",
        filled: true,
        stroked: true,
        pickable: true,
        // A place is a dot with a light edge, so it reads on the dark and the light map alike. An area is an outline here: its wash is a layer of the map itself, under
        // the points and lines (placeAnswerArea); the deck's fill is one step short of clear, so the area can still be pointed at.
        getFillColor: (f: unknown) => ((f as PlaceFeature).geometry.type.endsWith("Point") ? [r, g, b, 235] : [r, g, b, 1]),
        getLineColor: (f: unknown) => ((f as PlaceFeature).geometry.type.endsWith("Point") ? edge : [r, g, b, 240]),
        getLineWidth: (f: unknown) => ((f as PlaceFeature).geometry.type.endsWith("Point") ? 1.2 : 2),
        lineWidthUnits: "pixels",
        getPointRadius: 5.5,
        pointRadiusUnits: "pixels",
        pointRadiusMinPixels: 4,
        // The pulse as the answer lands: the outlines and the dots swell twice, then rest.
        lineWidthScale: pulseScale(answerPulse, 1.6),
        pointRadiusScale: pulseScale(answerPulse, 0.9),
      }),
    ];
  }
  /**
   * The wash of the answer's areas: a fill layer of the map, put under the roads, the pipelines and the wells so that none of them is covered (the deck draws over every layer
   * of the map, so a wash on the deck could not go under them). Above the rasters and the areas of the ground. The outline stays on the deck, on top.
   */
  const ANSWER_AREA = "answer-area";
  function placeAnswerArea(): void {
    if (!loaded) return;
    const style = map.getStyle();
    if (!style) return;
    const areas = !answer || drawnOff("deck:answer") ? [] : answer.features.filter((f) => geometryClass(f.geometry.type) === 2);
    if (areas.length === 0) {
      if (map.getLayer(`${ANSWER_AREA}-fill`)) map.removeLayer(`${ANSWER_AREA}-fill`);
      if (map.getSource(ANSWER_AREA)) map.removeSource(ANSWER_AREA);
      container.dataset.answerArea = "";
      return;
    }
    const data = { type: "FeatureCollection", features: areas };
    if (!map.getSource(ANSWER_AREA)) map.addSource(ANSWER_AREA, { type: "geojson", data } as never);
    else (map.getSource(ANSWER_AREA) as GeoJSONSource).setData(data as never);
    const before = answerBefore((style.layers ?? []).map((l) => l.id));
    const lava = PALETTE[drawTheme].lava;
    if (!map.getLayer(`${ANSWER_AREA}-fill`)) map.addLayer({ id: `${ANSWER_AREA}-fill`, type: "fill", source: ANSWER_AREA, paint: { "fill-color": lava, "fill-opacity": 56 / 255 } } as never, before);
    else {
      map.setPaintProperty(`${ANSWER_AREA}-fill`, "fill-color", lava);
      map.moveLayer(`${ANSWER_AREA}-fill`, before);
    }
    container.dataset.answerArea = before ?? "top";
  }
  /** The names of the two leases, beside their outlines while the map is far enough out that an outline is a mark with no name: "Lease A" and "Lease B". */
  const LEASE_NAMES: Record<string, string> = { hero: "Lease A", escarpment: "Lease B" };
  const LABELS_BELOW_ZOOM = 11.5;
  function leaseLabels(): Layer[] {
    const c = PALETTE[drawTheme];
    return [
      new TextLayer({
        id: `lease-labels-${drawTheme}`,
        data: RINGS.map((r) => {
          const xs = r.path.map((p) => p[0]);
          const ys = r.path.map((p) => p[1]);
          return { text: LEASE_NAMES[r.name] ?? r.name, position: [Math.max(...xs), Math.max(...ys)] as [number, number] };
        }),
        visible: map.getZoom() < LABELS_BELOW_ZOOM,
        getPosition: (d: { position: [number, number] }) => d.position,
        getText: (d: { text: string }) => d.text,
        getSize: 13,
        sizeUnits: "pixels",
        getColor: [...rgb(c.gold), 255],
        getTextAnchor: "start",
        getAlignmentBaseline: "bottom",
        getPixelOffset: [5, -3],
        fontFamily: "-apple-system, system-ui, sans-serif",
        fontWeight: 700,
        outlineWidth: 3,
        outlineColor: drawTheme === "light" ? [244, 241, 236, 235] : [15, 30, 36, 235],
        fontSettings: { sdf: true },
        pickable: false,
      }),
    ];
  }
  map.on("zoom", () => render());

  function render(): void {
    const dots = gaugesOn && gaugeFrame && !drawnOff("deck:gauges") ? gaugeLayers(gaugeFrame, performance.now(), { theme: drawTheme, reducedMotion: prefersReducedMotion() }) : [];
    // The counties come with the change dots (`scale_change`) or alone (`counties`); a switched-off layer takes its part away.
    const withDots = hasScaleChange && !drawnOff("deck:scale_change");
    const overview = [...(withDots || (hasCounties && !drawnOff("deck:counties")) ? overviewLayers(withDots) : []), ...(leasesOff() ? [] : leaseLabels())];
    container.dataset.leaseLabels = !leasesOff() && map.getZoom() < LABELS_BELOW_ZOOM ? Object.values(LEASE_NAMES).join(",") : "";
    // What the overview shows now, for a check in the browser: the outlines always, the dots until the tiles take over.
    if (scaleChange) container.dataset.overview = overview.some((l) => l.id.startsWith("aois-dots") && l.props.visible) ? "outline,dots" : "outline";
    else delete container.dataset.overview;
    // A layer taken out of the overlay cannot be put back (deck.gl has finalized it): a hidden one stays, with `visible` off.
    const base = [...padLayers.map((l) => (drawnOff("deck:viewshed_pad") ? l.clone({ visible: false }) : l)), ...wellLayers.map((l) => (drawnOff("deck:wells") ? l.clone({ visible: false }) : l))];
    // The two leases' outlines are one part of the drawing (`deck:leases`): off, the rings go and the area the presenter draws stays.
    // (A layer taken out of the overlay cannot be put back, so a hidden one stays with `visible` off, like the wells.)
    const drawn = leasesOff() ? drawLayers.map((l) => (l.id.startsWith("aoi-outline-") ? l.clone({ visible: false }) : l)) : drawLayers;
    if (overlayOn) overlay.setProps({ layers: [...base, ...overview, ...drawn, ...dots, ...answerLayers()] });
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

  // 3D terrain: the ground is lifted by the terrain-RGB tiles and a small control tilts and turns the map (a mouse drag does too: right
  // button, or Ctrl, drags to tilt and turn).
  let terrainOn = false;
  /** How much taller than it is the ground is drawn now: the step's number, or 0 while the legend has the 3D terrain off (a flat map under the same view). */
  let exaggeration = TERRAIN_EXAGGERATION;
  let exaggerationFrame = 0;
  /** Takes the ground to the exaggeration it should have, in a short ease (at once with reduced motion). */
  function easeTerrain(): void {
    cancelAnimationFrame(exaggerationFrame);
    if (!terrainOn) return;
    const target = drawnOff("deck:terrain") ? 0 : TERRAIN_EXAGGERATION;
    if (target === exaggeration) return;
    const from = exaggeration;
    const started = performance.now();
    const ms = prefersReducedMotion() ? 0 : 450;
    const tick = (now: number) => {
      const k = ms === 0 ? 1 : Math.min(1, (now - started) / ms);
      exaggeration = from + (target - from) * (k * k * (3 - 2 * k));
      if (terrainOn) map.setTerrain({ source: "terrain", exaggeration });
      container.dataset.terrainExaggeration = exaggeration.toFixed(2);
      if (k < 1 && terrainOn) exaggerationFrame = requestAnimationFrame(tick);
    };
    exaggerationFrame = requestAnimationFrame(tick);
  }
  let terrainCtl: { onAdd(): HTMLElement; onRemove(): void } | null = null;
  function terrainControl() {
    const box = document.createElement("div");
    box.className = "maplibregl-ctrl maplibregl-ctrl-group terrain-ctl";
    box.setAttribute("role", "group");
    box.setAttribute("aria-label", "Tilt and turn the map");
    const btn = (label: string, glyph: string, tip: string, go: () => void) => {
      const b = document.createElement("button");
      b.type = "button";
      b.setAttribute("aria-label", label);
      b.dataset.tip = tip;
      b.textContent = glyph;
      b.addEventListener("click", go);
      box.appendChild(b);
    };
    const ease = (pitch: number, bearing: number) => map.easeTo({ pitch: Math.max(0, Math.min(75, pitch)), bearing, duration: prefersReducedMotion() ? 0 : 400 });
    btn("Tilt up", "\u25B2", "Tilt up\nLook more from the side", () => ease(map.getPitch() + 10, map.getBearing()));
    btn("Tilt down", "\u25BC", "Tilt down\nLook straight down", () => ease(map.getPitch() - 10, map.getBearing()));
    btn("Turn left", "\u25C0", "Turn left\nRotate the map", () => ease(map.getPitch(), map.getBearing() - 20));
    btn("Turn right", "\u25B6", "Turn right\nRotate the map", () => ease(map.getPitch(), map.getBearing() + 20));
    return { onAdd: () => box, onRemove: () => box.remove() };
  }
  // deck.gl's overlay reads the camera in a way a lifted map breaks (it throws on every frame), so the overlay is off while the ground is lifted;
  // the 3D step has no wells or gauges to draw.
  function applyTerrain(on: boolean): void {
    if (on) {
      // The overlay goes first, then the ground is lifted (the other way round, the overlay reads a lifted camera).
      if (overlayOn) {
        map.removeControl(overlay);
        overlayOn = false;
      }
      exaggeration = drawnOff("deck:terrain") ? 0 : TERRAIN_EXAGGERATION;
      map.setTerrain({ source: "terrain", exaggeration });
      terrainCtl = terrainControl();
      map.addControl(terrainCtl as never, "top-right");
    } else {
      map.setTerrain(null);
      if (terrainCtl) map.removeControl(terrainCtl as never);
      terrainCtl = null;
      if (!overlayOn) {
        // A new one: an overlay that has been taken off the map cannot be put back.
        overlay = makeOverlay();
        map.addControl(overlay);
        overlayOn = true;
        // Layers made for the old overlay cannot be handed to the new one: the outlines are made again (the wells are, at the end of draw).
        drawLayers = [];
        if (drawing) setDrawing(drawing);
      }
    }
  }

  // The swipe: a second map, with the older flight, sits over this one (above its picture, below the deck.gl dots) and is cut at the handle.
  // It follows this map's camera on every move and takes no mouse.
  let cmp: MlMap | null = null;
  let cmpEl: HTMLElement | null = null;
  let cmpTileset: string | null = null;
  let cmpMode: TileSource | null = null;
  let cmpSplit = 0.5;
  const COMPARE_LAYER = "strata-compare";
  const clipCompare = () => {
    if (cmpEl) cmpEl.style.clipPath = `inset(0 ${((1 - cmpSplit) * 100).toFixed(2)}% 0 0)`;
  };
  const followMain = () => cmp?.jumpTo({ center: map.getCenter(), zoom: map.getZoom(), bearing: map.getBearing(), pitch: map.getPitch() });
  function dropCompare(): void {
    if (!cmp) return;
    map.off("move", followMain);
    map.off("resize", resizeCompare);
    cmp.remove();
    cmpEl?.remove();
    cmp = null;
    cmpEl = null;
    cmpTileset = null;
    cmpMode = null;
    delete container.dataset.compare;
  }
  const resizeCompare = () => cmp?.resize();
  function syncCompare(info: TilesetInfo | null, source: TileSource): void {
    if (!info) return dropCompare();
    if (cmp && cmpTileset === info.tileset) {
      if (cmpMode !== source || cmpFallback !== fallbackSetting.get()) {
        (cmp.getSource(info.tileset) as RasterTileSource | undefined)?.setTiles(tileUrls(source, info.tileset));
        cmpMode = source;
        cmpFallback = fallbackSetting.get();
      }
      return;
    }
    dropCompare();
    const el = document.createElement("div");
    el.className = "map-compare";
    el.setAttribute("aria-hidden", "true");
    map.getCanvas().after(el);
    cmpEl = el;
    cmpTileset = info.tileset;
    cmpMode = source;
    cmp = new maplibregl.Map({
      container: el,
      style: { version: 8, sources: { [info.tileset]: sourceSpec(source, info) as never }, layers: [{ id: COMPARE_LAYER, type: "raster", source: info.tileset, paint: { "raster-fade-duration": 150 } }] },
      center: map.getCenter(),
      zoom: map.getZoom(),
      pitch: map.getPitch(),
      bearing: map.getBearing(),
      interactive: false,
      attributionControl: false,
      fadeDuration: 150,
    });
    cmp.on("error", (e) => console.error(e.error));
    map.on("move", followMain);
    map.on("resize", resizeCompare);
    clipCompare();
    container.dataset.compare = info.tileset;
    if (import.meta.env.DEV || /[?&]e2e=1\b/.test(window.location.search)) (window as unknown as { __strataCompare?: MlMap }).__strataCompare = cmp;
  }
  /** A point left of the swipe handle is over the older flight, which hides the change polygons: they are not there to be hovered. */
  const hiddenByCompare = (point: MapPoint): boolean => !!cmp && point.x < cmpSplit * container.clientWidth;
  // A note on the map: the box it is about is outlined (the line shows, and settles back, twice as the step opens) and the text sits above it.
  const CALLOUT_SOURCE = "strata-callout";
  let calloutMarker: maplibregl.Marker | null = null;
  let calloutTimers: number[] = [];
  function showCallout(next: { text: string; box: [number, number, number, number] } | null): void {
    for (const t of calloutTimers) window.clearTimeout(t);
    calloutTimers = [];
    calloutMarker?.remove();
    calloutMarker = null;
    if (map.getLayer(`${CALLOUT_SOURCE}-line`)) map.removeLayer(`${CALLOUT_SOURCE}-line`);
    if (map.getSource(CALLOUT_SOURCE)) map.removeSource(CALLOUT_SOURCE);
    delete container.dataset.callout;
    if (!next) return;
    const apply = () => {
      const [w, s, e, n] = next.box;
      map.addSource(CALLOUT_SOURCE, { type: "geojson", data: { type: "Feature", properties: {}, geometry: { type: "Polygon", coordinates: [[[w, s], [e, s], [e, n], [w, n], [w, s]]] } } } as never);
      map.addLayer({ id: `${CALLOUT_SOURCE}-line`, type: "line", source: CALLOUT_SOURCE, paint: { "line-color": PALETTE[drawTheme].gold, "line-width": 2.5, "line-opacity": 0, "line-opacity-transition": { duration: prefersReducedMotion() ? 0 : 500, delay: 0 } } } as never);
      const el = document.createElement("div");
      el.className = "map-callout";
      el.setAttribute("role", "note");
      el.textContent = next.text;
      calloutMarker = new maplibregl.Marker({ element: el, anchor: "bottom", offset: [0, -8] }).setLngLat([(w + e) / 2, n]).addTo(map);
      container.dataset.callout = next.text;
      // The box lights up, settles, lights up again and goes: once, as the step opens.
      const set = (v: number) => map.getLayer(`${CALLOUT_SOURCE}-line`) && map.setPaintProperty(`${CALLOUT_SOURCE}-line`, "line-opacity", v);
      for (const [at, v] of [[250, 1], [1500, 0.25], [2300, 1], [3600, 0]] as const) calloutTimers.push(window.setTimeout(() => set(v), at));
    };
    if (loaded) apply();
    else void ready.then(apply);
  }
  /** A part the map draws apart from its style layers (`deck:wells`, `deck:terrain`, ...) is off when the legend has turned its layer off. */
  function drawnOff(part: string): boolean {
    return hiddenStyle.includes(part);
  }
  function leasesOff(): boolean {
    return drawnOff("deck:leases");
  }
  /** The raster style layers the step draws quietly (`quiet`), and the opacity each has when it is not. */
  let quietStyle: string[] = [];
  const fullOpacity = new Map<string, number>();
  function applyQuiet(): void {
    if (!loaded) return;
    for (const id of styleIds) if (map.getLayer(id) && map.getLayer(id)!.type === "raster") map.setPaintProperty(id, "raster-opacity", quietStyle.includes(id) ? QUIET_OPACITY : (fullOpacity.get(id) ?? 1));
  }
  function applyHidden(): void {
    if (!loaded) return;
    for (const id of styleIds) if (map.getLayer(id)) map.setLayoutProperty(id, "visibility", hiddenStyle.includes(id) ? "none" : "visible");
    // The older flight's own map: out of sight, and its layer off, so its tiles are not asked for while it is hidden.
    const olderOff = drawnOff("deck:naip2012");
    if (cmpEl) cmpEl.style.display = olderOff ? "none" : "";
    if (cmp?.getLayer(COMPARE_LAYER)) cmp.setLayoutProperty(COMPARE_LAYER, "visibility", olderOff ? "none" : "visible");
    container.dataset.hiddenParts = hiddenStyle.filter((id) => id.startsWith("deck:")).join(",");
    placeAnswerArea();
    easeTerrain();
    syncSelection();
    syncFocus();
    render();
  }
  let changeById = new Map<string, ChangeRow>();
  let plumeById = new Map<string, PlumeRow>();
  let viewshedRow: ViewshedRow | null = null;
  let viewshedInfo: TilesetInfo | null = null;
  let viewshedTiles: AlphaTile | null = null;
  /** The card of the ground under a point of the viewshed: visible, or not, by the pixel of the tile; nothing outside the ring (it was never looked at). */
  async function viewshedHover(point: MapPoint): Promise<FeatureCard | null> {
    const v = viewshedRow;
    if (!v || !viewshedInfo) return null;
    const at = map.unproject([point.x, point.y]);
    if (!insideRing(at.lng, at.lat, v)) return null;
    viewshedTiles ??= archiveAlpha(archiveUrl("viewshed"));
    const seen = await visibleAt(at.lng, at.lat, map.getZoom(), viewshedInfo, viewshedTiles);
    return seen ? viewshedCard(v) : notVisibleCard(v);
  }
  if (import.meta.env.DEV || /[?&]e2e=1\b/.test(window.location.search)) {
    (window as unknown as { __strataViewshed?: (lng: number, lat: number) => Promise<boolean | null> }).__strataViewshed = async (lng, lat) =>
      viewshedInfo ? visibleAt(lng, lat, map.getZoom(), viewshedInfo, (viewshedTiles ??= archiveAlpha(archiveUrl("viewshed")))) : null;
  }
  let cellsShown: ScreeningCell[] | null = null;
  let pickedCell: string | null = null;
  /** The picked cell's outline: the one square in a source of its own, so it draws over the others. */
  function showPicked(): void {
    const one = pickedCell ? (cellsShown ?? []).filter((c) => c.cell_id === pickedCell) : [];
    (map.getSource(PICK_SOURCE) as GeoJSONSource | undefined)?.setData(cellsGeoJson(one) as never);
  }

  // The mark of the thing a pinned popup is about: style layers of its own, over the layers of the step. They are on the map only while there is a selection and its layer is
  // on, so a map with none holds none of them. They read the tiles the map already holds (a filter on the source's own layer): they ask for none.
  let selection: Selection | null = null;
  let selectionKey = "";
  function removeSelectionLayers(): void {
    for (const id of SELECT_LAYERS) if (map.getLayer(id)) map.removeLayer(id);
    if (map.getSource(SELECT_SOURCE)) map.removeSource(SELECT_SOURCE);
    selectionKey = "";
    delete container.dataset.selection;
  }
  function syncSelection(): void {
    if (!loaded) return;
    const want = selection && !selectionOff(selection, hiddenStyle) ? selection : null;
    const key = want ? `${want.label}|${drawTheme}` : "";
    if (key === selectionKey) return;
    removeSelectionLayers();
    if (!want) return mark();
    const data = selectionData(want);
    // A selection found by its id in a source the map no longer has is not drawn.
    if (want.by ? !map.getSource(want.by.source) : !data) return mark();
    if (data) map.addSource(SELECT_SOURCE, { type: "geojson", data } as never);
    for (const l of selectionLayers(want, drawTheme)) {
      // `before` is a hint of ours (a line's band goes under the line), as for the layers of the step.
      const { before, ...spec } = l as { before?: string[] } & Record<string, unknown>;
      map.addLayer(spec as never, before?.find((id) => map.getLayer(id)));
    }
    selectionKey = key;
    container.dataset.selection = want.label;
    mark();
  }

  // The focus of the Genie Agent's answer: paints of the layer's own style layers dimmed (and put back as they were), a copy of the named features and the
  // highlight over them. Made again after every draw that makes the layers again (a step, a theme), and taken off before the layers it reads go.
  let focus: MapFocus | null = null;
  let focusShown: { focus: MapFocus; theme: MapTheme } | null = null;
  let focusDimmed: { id: string; prop: string; was: unknown }[] = [];
  let pulsedFocus: MapFocus | null = null;
  function removeFocusLayers(): void {
    for (const d of focusDimmed) if (map.getLayer(d.id)) map.setPaintProperty(d.id, d.prop as never, d.was as never);
    focusDimmed = [];
    for (const l of map.getStyle()?.layers ?? []) if (l.id.startsWith(FOCUS_PREFIX)) map.removeLayer(l.id);
    if (map.getSource(FOCUS_SOURCE)) map.removeSource(FOCUS_SOURCE);
    focusShown = null;
    delete container.dataset.focus;
  }
  function syncFocus(): void {
    if (!loaded) return;
    if (focusShown && focusShown.focus === focus && focusShown.theme === drawTheme) return;
    // No focus, and none drawn: there is nothing to take off (every draw comes here, and most have no answer).
    if (!focus && !focusShown && focusDimmed.length === 0) return mark();
    removeFocusLayers();
    const plan = focus ? focusPlan(focus, drawTheme, (id) => (map.getLayer(id) ? map.getFilter(id) : undefined)) : null;
    // A focus on a layer whose style layers are not on the map yet waits: the draw that adds them comes back here (applyHidden).
    if (!focus || !plan || !plan.dim.every((d) => map.getLayer(d.id))) return mark();
    for (const d of plan.dim) {
      focusDimmed.push({ id: d.id, prop: d.prop, was: map.getPaintProperty(d.id, d.prop as never) });
      map.setPaintProperty(d.id, d.prop as never, d.value as never);
    }
    if (plan.data) map.addSource(FOCUS_SOURCE, { type: "geojson", data: plan.data } as never);
    for (const l of plan.add) {
      // `before` is a hint of ours (a line's band goes under the line), as for the selection.
      const { before, ...spec } = l as { before?: string[] } & Record<string, unknown>;
      map.addLayer(spec as never, before?.find((id) => map.getLayer(id)));
    }
    focusShown = { focus, theme: drawTheme };
    container.dataset.focus = `${focus.layer}:${focus.ids.length}`;
    // A focus that has just come flashes once; the same focus drawn again (a theme) does not.
    if (pulsedFocus !== focus) {
      pulsedFocus = focus;
      startPulse();
    }
    mark();
  }

  // A fixture run (a tileset that is a sample window): the tiles it holds, outlined faintly. A whole archive has no window, so nothing is drawn for it.
  const WINDOW_SOURCE = "strata-fixture-window";
  let windowInfos: TilesetInfo[] = [];
  function syncWindows(): void {
    if (!map.isStyleLoaded() && !map.getStyle()) return;
    const data = windowOutlines(windowInfos, map.getZoom());
    if (data.features.length === 0) {
      if (map.getLayer(`${WINDOW_SOURCE}-line`)) map.removeLayer(`${WINDOW_SOURCE}-line`);
      if (map.getSource(WINDOW_SOURCE)) map.removeSource(WINDOW_SOURCE);
      delete container.dataset.fixtureWindow;
      return;
    }
    if (!map.getSource(WINDOW_SOURCE)) map.addSource(WINDOW_SOURCE, { type: "geojson", data } as never);
    else (map.getSource(WINDOW_SOURCE) as GeoJSONSource).setData(data as never);
    if (!map.getLayer(`${WINDOW_SOURCE}-line`)) map.addLayer({ id: `${WINDOW_SOURCE}-line`, type: "line", source: WINDOW_SOURCE, paint: { "line-color": drawTheme === "light" ? "#1b3139" : "#eef2f6", "line-width": 1.2, "line-opacity": 0.38, "line-dasharray": [3, 3] } } as never);
    else map.moveLayer(`${WINDOW_SOURCE}-line`);
    container.dataset.fixtureWindow = String(data.features.length);
  }
  map.on("zoomend", () => syncWindows());

  function draw(state: LayerState, source: TileSource, theme: MapTheme): void {
    const colors = PALETTE[theme];
    drawTheme = theme;
    // A layer is drawn when what it draws from is there: its tiles' description, or for the screened cells the rows.
    const known = resolveLayers(state.ids).filter((d) => (d.tileset ? !!state.tilesets[d.tileset] : d.kind === "cells" ? !!state.cells : d.kind === "assets" ? !!state.plumeAssets : d.kind === "points" && !!state.scaleChange));
    const defs = known.filter((d) => d.kind !== "compare");
    const compareDef = known.find((d) => d.kind === "compare");
    syncCompare(compareDef ? state.tilesets[compareDef.tileset as string] : null, source);
    changeById = new Map((state.changes ?? []).map((r) => [r.id, r]));
    plumeById = new Map((state.plumes ?? []).map((r) => [r.emit_id, r]));
    viewshedRow = state.viewshed ?? null;
    scaleChange = defs.some((d) => d.kind === "points") ? (state.scaleChange ?? null) : null;
    hasScaleChange = defs.some((d) => d.id === "scale_change");
    hasCounties = defs.some((d) => d.id === "counties");
    viewshedInfo = state.tilesets.viewshed ?? null;
    const wantLayers = defs.flatMap((d) => styleLayers(d, theme));
    const wantIds = wantLayers.map((l) => l.id as string);
    const wantSources = new Set(defs.flatMap((d) => (d.tileset ? [d.tileset] : [])));
    const wantCells = defs.some((d) => d.kind === "cells");
    const wantAssets = defs.some((d) => d.kind === "assets");

    // A source read from another engine (or with the fallback changed) is made again, not repointed: a tile still loading from the old one would finish with the
    // old engine's bytes, and the map would say one engine and draw another.
    const fbNow = fallbackSetting.get();
    const stale = [...wantSources].filter((t) => sourceMode.has(t) && (sourceMode.get(t) !== source || (source !== "volume" && sourceFallback !== fbNow)));
    if (wantIds.join("|") !== styleIds.join("|") || styleTheme !== theme || stale.length > 0) {
      // The mark is taken off first (it may read a source that goes) and put on again over the new layers, in the colours of the theme.
      removeSelectionLayers();
      removeFocusLayers();
      for (const id of styleIds) if (map.getLayer(id)) map.removeLayer(id);
      if (stale.length > 0 && terrainOn) {
        // The ground is lifted by a source that goes: it is put down, and lifted again below when the step wants it.
        terrainOn = false;
        applyTerrain(false);
      }
      for (const id of stale) {
        if (map.getSource(id)) map.removeSource(id);
        sourceMode.delete(id);
      }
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
      // The screened cells are a GeoJSON source of their own; its layers were removed above, so it can go.
      if (!wantCells) {
        for (const id of [CELLS_SOURCE, PICK_SOURCE]) if (map.getSource(id)) map.removeSource(id);
        cellsShown = null;
      }
      // The wells, pads and line of the methane step are a GeoJSON source of their own.
      if (!wantAssets && map.getSource(ASSETS_SOURCE)) map.removeSource(ASSETS_SOURCE);
      if (wantAssets && !map.getSource(ASSETS_SOURCE)) map.addSource(ASSETS_SOURCE, { type: "geojson", data: assetsGeoJson(state.plumeAssets ?? null) } as never);
      if (wantCells && !map.getSource(CELLS_SOURCE)) {
        map.addSource(CELLS_SOURCE, { type: "geojson", data: cellsGeoJson(state.cells ?? []) } as never);
        map.addSource(PICK_SOURCE, { type: "geojson", data: cellsGeoJson([]) } as never);
        cellsShown = state.cells ?? null;
        showPicked();
      }
      for (const l of wantLayers) {
        // A style layer may name the layers it goes under (`before`, a hint of ours, not part of the style spec): it is added before the first of them that is on the map.
        const { before, ...spec } = l as { before?: string[] } & Record<string, unknown>;
        // A layer the legend has off (or the step opens with off) is added hidden: it is never visible to the map, so its tiles are not asked for, not even for a frame.
        const layout = hiddenStyle.includes(spec.id as string) ? { ...(spec.layout as Record<string, unknown> | undefined), visibility: "none" } : spec.layout;
        // A raster the step stands on rather than shows is drawn quietly from the first frame.
        const paint = spec.type === "raster" && quietStyle.includes(spec.id as string) ? { ...(spec.paint as Record<string, unknown> | undefined), "raster-opacity": QUIET_OPACITY } : spec.paint;
        if (spec.type === "raster") fullOpacity.set(spec.id as string, ((spec.paint as Record<string, unknown> | undefined)?.["raster-opacity"] as number | undefined) ?? 1);
        map.addLayer({ ...spec, ...(layout ? { layout } : {}), ...(paint ? { paint } : {}) } as never, before?.find((id) => map.getLayer(id)));
      }
      styleIds = wantIds;
      styleTheme = theme;
      applyHidden();
    }
    if (wantCells && state.cells && state.cells !== cellsShown) {
      (map.getSource(CELLS_SOURCE) as GeoJSONSource | undefined)?.setData(cellsGeoJson(state.cells) as never);
      cellsShown = state.cells;
      showPicked();
    }
    const wantTerrain = defs.some((d) => d.kind === "dem") && !!map.getSource("terrain");
    if (wantTerrain !== terrainOn) {
      terrainOn = wantTerrain;
      applyTerrain(wantTerrain);
    }
    // A change of tile source repoints the sources that are already there.
    for (const t of wantSources) {
      if (sourceMode.get(t) !== source) {
        (map.getSource(t) as VectorTileSource | RasterTileSource).setTiles(tileUrls(source, t));
        sourceMode.set(t, source);
      }
    }
    sourceFallback = fbNow;
    // A source made while the camera flies is held like the rest, and asks for its tiles of where the camera is going.
    flight.settle(flightTo);
    windowInfos = [...wantSources].flatMap((t) => (state.tilesets[t] ? [state.tilesets[t]] : []));
    syncWindows();

    // The proposed pad the viewshed is of: a dot over the picture, with a card of its own.
    const pad: Layer[] = state.viewshed && defs.some((d) => d.id === "viewshed")
      ? [
          // The analysis ring: what lies outside the radius was never looked at, so it is dimmed, and the ring is drawn.
          ...analysisRing(state.viewshed, theme),
          new ScatterplotLayer({
            id: "viewshed-pad",
            data: [state.viewshed],
            pickable: true,
            getPosition: (d: ViewshedRow) => [d.pad_lon, d.pad_lat],
            getRadius: 6,
            radiusUnits: "pixels",
            getFillColor: [...colors.well, 255],
            getLineColor: [...rgb(colors.blue), 255],
            lineWidthMinPixels: 2.5,
            stroked: true,
            radiusMinPixels: 5,
          }),
        ]
      : [];
    padLayers = pad;
    wellLayers = [
        new ScatterplotLayer({
          id: "aoi-wells",
          data: state.wells,
          pickable: true,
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
    mark();
    applyLeaseFilter(state.aoi);
    gaugesOn = state.ids.includes("gauges");
    applyHidden();
    render();
    schedule();
  }

  /** The lease's wells are the basin's wells cut to the area of the step: a `within` filter on the one set of tiles, so it holds under the 3D terrain too. */
  function applyLeaseFilter(aoi: LayerState["aoi"]): void {
    if (!map.getLayer("strata-lease_wells") || !aoi?.length) return;
    const poly = { type: "MultiPolygon", coordinates: aoi.map((ring) => [[...ring, ring[0]]]) };
    map.setFilter("strata-lease_wells", ["all", ["==", ["geometry-type"], "Point"], ["within", poly as never]] as never);
    if (focus?.layer === "lease_wells") focusShown = null;
  }

  // The draw tool: the map's mouse events go to it while it is on.
  const point = (e: { lngLat: { lng: number; lat: number } }): Corner => [Math.round(e.lngLat.lng * 1e6) / 1e6, Math.round(e.lngLat.lat * 1e6) / 1e6];
  map.on("click", (e) => {
    if (!drawing?.active) return;
    const first = drawing.corners[0];
    drawing.send({ type: "click", point: point(e), nearFirst: isNearFirst(first ? map.project(first) : null, e.point) });
  });
  map.on("dblclick", (e) => {
    if (!drawing?.active) return;
    e.preventDefault();
    drawing.send({ type: "finish" });
  });
  map.on("mousemove", (e) => {
    if (drawing?.active) drawing.send({ type: "move", point: point(e) });
  });

  // What is under the mouse: a deck.gl dot (a well, a gauge) first, else the top vector-tile feature. Once a frame at most.
  let events: FeatureEvents | null = null;
  const vectorLayers = (): string[] => styleIds.filter((id) => map.getLayer(id) && map.getLayer(id)!.type !== "raster");
  /** What is under the mouse: its card, and what a click marks on the map for it (nothing for a layer that is a picture). A `raster` card is the picture's own: a click shows it, a hover does not. */
  interface Found {
    card: FeatureCard;
    selection: Selection | null;
    raster?: boolean;
  }
  const found = (card: FeatureCard | null, selection: Selection | null = null): Found | null => (card ? { card, selection } : null);
  const foundRaster = (card: FeatureCard | null): Found | null => (card ? { card, selection: null, raster: true } : null);
  const pointAt = (lon: number, lat: number) => ({ type: "Point", coordinates: [lon, lat] });
  function thingAt(point: MapPoint): Found | null | Promise<Found | null> {
    // Everything under the pointer is a candidate, and the smallest is the one pointed at: a point (a well, a gauge, an answer's place), then a line, then an area, the answer's own
    // area last (pickOrder). The deck's objects are the first of their class (it is drawn over the map).
    const found_: Candidate<() => Found | null>[] = [];
    const deckHits = overlayOn ? overlay.pickMultipleObjects({ x: point.x, y: point.y, radius: 6, depth: 8 }) : [];
    for (const hit of deckHits) {
      if (!hit?.object || !hit.layer) continue;
      if (hit.layer.id === "aoi-wells") {
        const w = hit.object as { well_id: string; lon: number; lat: number };
        found_.push({ item: () => found(wellCard(w as never), deckSelection("wells", w.well_id, pointAt(w.lon, w.lat))), cls: 0, deck: true });
      } else if (hit.layer.id === "viewshed-pad") {
        const v = hit.object as ViewshedRow;
        found_.push({ item: () => found(padCard(v), deckSelection("viewshed_pad", String(v.pad_id), pointAt(v.pad_lon, v.pad_lat))), cls: 0, deck: true });
      } else if (hit.layer.id === "gauge-dots") {
        const g = hit.object as { gauge_id: string; lon: number; lat: number };
        found_.push({ item: () => found(gaugeCard(g as never, Date.now()), deckSelection("gauges", g.gauge_id, pointAt(g.lon, g.lat))), cls: 0, deck: true });
      } else if (hit.layer.id === "answer-features") {
        const a = hit.object as PlaceFeature;
        found_.push({ item: () => found(answerCard(a.properties), deckSelection("answer", `row=${a.properties.row}`, a.geometry)), cls: geometryClass(a.geometry.type), deck: true });
      }
    }
    // On lifted ground (3D) a query at one pixel finds nothing on a vector layer, so the lookup takes a few pixels around the cursor there.
    const at = (layers: string[]) => (map.getTerrain() ? map.queryRenderedFeatures([[point.x - 3, point.y - 3], [point.x + 3, point.y + 3]], { layers }) : map.queryRenderedFeatures([point.x, point.y], { layers }));
    const ids = vectorLayers().filter((id) => !(id.startsWith("strata-change") && hiddenByCompare(point)));
    // The screened cells are what the screening step is about: a hover on one answers with the cell, not with the hexagon of wells drawn over it, so they are tried as a point is
    // (after the deck's, before the other features of the map).
    const cells = ids.filter((id) => id.startsWith("strata-screening"));
    const cellOf = (f: { properties?: Record<string, unknown> | null; layer: { id: string } }) => found(cellCard(f.properties), cellSelection(String(f.properties?.cell_id ?? ""), f.layer.id));
    if (cells.length > 0) {
      for (const f of at(cells)) if (isCellSource(f.source)) found_.push({ item: () => cellOf(f), cls: 0, deck: false });
    }
    // The features of the layers that draw something to point at: the filled and stroked ones, the topmost first.
    if (ids.length > 0) {
      for (const f of at(ids)) {
        if (isCellSource(f.source)) {
          found_.push({ item: () => cellOf(f), cls: 0, deck: false });
          continue;
        }
        found_.push({
          item: () => {
            const card = tileCard(f.sourceLayer ?? "", f.properties, (id) => changeById.get(id), (id) => plumeById.get(id));
            return card && DEF_OF_SOURCE_LAYER[f.sourceLayer ?? ""] ? found(card, tileSelection({ source: f.source, sourceLayer: f.sourceLayer, layerId: f.layer.id, geometry: f.geometry, properties: f.properties })) : null;
          },
          cls: geometryClass(f.geometry?.type ?? ""),
          deck: false,
        });
      }
    }
    for (const c of pickOrder(found_)) {
      const hit = c.item();
      if (hit) return hit;
    }
    // Over nothing but a picture: the name of the raster on top. The tiles are images, not values, so it says what they show.
    const rasters = styleIds.filter((id) => map.getLayer(id)?.type === "raster" && !id.endsWith("basemap"));
    const top = rasters[rasters.length - 1];
    if (top && defOfStyleLayer(top) === "viewshed" && viewshedRow) return viewshedHover(point).then((card) => foundRaster(card));
    return top ? foundRaster(rasterCard(defOfStyleLayer(top))) : null;
  }
  let hoverRaf = 0;
  let lastMove: MapPoint | null = null;
  map.on("mousemove", (e) => {
    if (!events || drawing?.active) return;
    lastMove = { x: e.point.x, y: e.point.y };
    if (hoverRaf) return;
    hoverRaf = requestAnimationFrame(() => {
      hoverRaf = 0;
      if (!events || !lastMove || drawing?.active) return;
      const at = lastMove;
      const here = thingAt(at);
      // A picture's own card (a raster, the viewshed pixel) is for a click: a hover over it shows no tooltip and keeps the plain cursor.
      const show = (f: Found | null) => {
        const card = hoverCardOf(f);
        map.getCanvas().style.cursor = card ? "pointer" : "";
        events?.hover(card, at);
      };
      // A card that needs the pixel under the cursor arrives after it is read; it is shown only if the mouse is still where it was asked.
      if (here instanceof Promise) void here.then((f) => lastMove === at && show(f));
      else show(here);
    });
  });
  map.on("mouseout", () => events?.hover(null, { x: 0, y: 0 }));
  map.on("movestart", () => events?.hover(null, { x: 0, y: 0 }));
  map.on("click", (e) => {
    if (!events || drawing?.active) return;
    const at = { x: e.point.x, y: e.point.y };
    const here = thingAt(at);
    if (here instanceof Promise) void here.then((f) => events?.pick(f?.card ?? null, at, f?.selection ?? null));
    else events.pick(here?.card ?? null, at, here?.selection ?? null);
  });

  function setDrawing(view: DrawingView): void {
    const was = drawing?.active ?? false;
    drawing = view;
    if (view.active !== was) {
      // A double-click finishes an outline: it must not also zoom the map.
      if (view.active) map.doubleClickZoom.disable();
      else map.doubleClickZoom.enable();
      map.getCanvas().style.cursor = view.active ? "crosshair" : "";
    }
    const colors = PALETTE[drawTheme];
    const dim = DIM[drawTheme];
    const width = drawTheme === "light" ? 3.5 : 2.5;
    const layers: Layer[] = [
      // The ids carry what the colours and widths depend on: deck.gl does not see a changed accessor on its own.
      new PathLayer({
        id: `aoi-outline-${view.current}-${drawTheme}`,
        data: RINGS.map((r) => ({ path: r.path, current: r.name === view.current })),
        getPath: (d: { path: Corner[] }) => d.path,
        getColor: (d: { current: boolean }) => (d.current ? [...colors.aoi, 235] : [...dim, 120]),
        getWidth: (d: { current: boolean }) => (d.current ? width : 1),
        widthUnits: "pixels",
        capRounded: true,
        jointRounded: true,
      }),
    ];
    if (view.drawn) {
      const current = view.current === "drawn";
      layers.push(
        new PolygonLayer({
          id: `drawn-aoi-${current ? "current" : "other"}-${drawTheme}`,
          data: [{ ring: view.drawn }],
          getPolygon: (d: { ring: Corner[] }) => d.ring,
          getFillColor: current ? [...colors.aoi, 40] : [0, 0, 0, 0],
          getLineColor: current ? [...colors.aoi, 235] : [...dim, 120],
          getLineWidth: current ? width : 1,
          lineWidthUnits: "pixels",
          stroked: true,
          filled: current,
        }),
      );
    }
    if (view.active && view.corners.length > 0) {
      // The outline being drawn is blue: it is neither the current AOI nor a dim one.
      const draft = rgb(colors.blue);
      const path = view.hover ? [...view.corners, view.hover] : view.corners;
      layers.push(
        new PathLayer({ id: `draft-path-${drawTheme}`, data: [{ path }], getPath: (d: { path: Corner[] }) => d.path, getColor: [...draft, 245], getWidth: 2.5, widthUnits: "pixels", jointRounded: true, capRounded: true }),
        new ScatterplotLayer({
          id: `draft-corners-${drawTheme}`,
          data: view.corners.map((c, i) => ({ c, first: i === 0 })),
          getPosition: (d: { c: Corner }) => d.c,
          getRadius: (d: { first: boolean }) => (d.first ? 7 : 4),
          radiusUnits: "pixels",
          getFillColor: [...colors.well, 255],
          getLineColor: [...draft, 255],
          stroked: true,
          lineWidthMinPixels: 2,
        }),
      );
    }
    drawLayers = layers;
    render();
  }

  /** What the map holds, in stacking order, on its container: a check in the browser reads it, and so does a person with the inspector. */
  function mark(): void {
    container.dataset.basemap = basemap ?? "";
    container.dataset.styleLayers = (map.getStyle()?.layers ?? []).map((l) => l.id).join(",");
  }

  /** The basemap goes under the first layer of the map, whichever it is (a data layer, or the callout outline), so a layer added later is above it and one added before is too. */
  function placeBasemap(): void {
    if (!loaded || !basemap) return;
    if (map.getLayer(BASEMAP_LAYER)) map.removeLayer(BASEMAP_LAYER);
    if (map.getSource(BASEMAP_SOURCE)) map.removeSource(BASEMAP_SOURCE);
    map.addSource(BASEMAP_SOURCE, basemapSource(basemap) as never);
    const below = (map.getStyle()?.layers ?? []).find((l) => l.id !== BASEMAP_LAYER)?.id;
    map.addLayer({ id: BASEMAP_LAYER, type: "raster", source: BASEMAP_SOURCE }, below);
    mark();
  }

  /**
   * Gives every tile source the URLs of the cache epoch now and reloads its tiles, so nothing MapLibre holds (nor the browser, which has never seen these URLs)
   * is used again. Returns how many sources were reloaded.
   */
  function refreshSources(): number {
    let n = 0;
    for (const [t, mode] of sourceMode) {
      const src = map.getSource(t) as VectorTileSource | RasterTileSource | undefined;
      if (!src) continue;
      // setTiles loads the source again and reloads every tile of it, from the new URLs (a refreshTiles before the new URLs are in would ask the old ones).
      src.setTiles(tileUrls(mode, t));
      n++;
    }
    if (cmp && cmpTileset && cmpMode) {
      (cmp.getSource(cmpTileset) as RasterTileSource | undefined)?.setTiles(tileUrls(cmpMode, cmpTileset));
      n++;
    }
    if (map.getSource(BASEMAP_SOURCE)) {
      map.refreshTiles(BASEMAP_SOURCE);
      n++;
    }
    // The viewshed pixels the tooltip read are another copy of the archive.
    if (viewshedTiles) {
      viewshedTiles = null;
      n++;
    }
    return n;
  }
  const forgetCaches = clientCaches.register("map.tile-sources", "the map's tile sources: the tiles MapLibre holds are dropped and read again", refreshSources);

  void ready.then(() => {
    loaded = true;
    placeBasemap();
    if (pending) draw(pending.state, pending.source, pending.theme);
  });

  return {
    apply(state, source, theme) {
      expose();
      if (loaded) draw(state, source, theme);
      else pending = { state, source, theme };
    },
    setBasemap(id) {
      if (id === basemap) return;
      basemap = id;
      placeBasemap();
    },
    setGauges(frame) {
      gaugeFrame = frame;
      render();
      schedule();
    },
    moveTo(view, jump, padding) {
      expose();
      const from: View = { center: [map.getCenter().lng, map.getCenter().lat], zoom: map.getZoom(), pitch: map.getPitch(), bearing: map.getBearing() };
      // A view with a box is framed in the room the panels leave: the box fits whole, inside the padding.
      let target = view;
      if (view.fit) {
        const [w, s, e, n] = fitBoundsAt(view, map.getCanvas().clientWidth);
        const cam = map.cameraForBounds([[w, s], [e, n]], { padding: padding ?? { top: 28, right: 28, bottom: 28, left: 28 }, maxZoom: view.fit.maxZoom ?? 15 });
        if (cam?.center && typeof cam.zoom === "number") {
          const c = maplibregl.LngLat.convert(cam.center as never);
          target = { ...view, center: [c.lng, c.lat], zoom: cam.zoom };
        }
      }
      // An ease in place keeps the angle the presenter has the map at.
      if (view.ease) target = { ...target, pitch: from.pitch, bearing: from.bearing };
      const plan = planCamera(from, target, jump);
      if (plan.method === "none") return;
      if (plan.method === "jumpTo") map.jumpTo(plan.options);
      else {
        map.flyTo(plan.options);
        // After the call: a flight it interrupts ends as this one is made.
        flightTo = { center: plan.options.center, zoom: plan.options.zoom, pitch: plan.options.pitch, bearing: plan.options.bearing };
        if (holdsFor(from, flightTo)) flight.start(flightTo, plan.options.duration ?? 1500);
      }
    },
    setDrawing,
    setCallout(next) {
      showCallout(next);
    },
    setHiddenLayers(styleIds) {
      hiddenStyle = styleIds;
      applyHidden();
    },
    setQuietLayers(styleIds) {
      quietStyle = styleIds;
      applyQuiet();
    },
    setAnswer(places) {
      const fresh = !!places && places.features !== answerShown;
      answerShown = places ? places.features : null;
      answer = places ? { type: "FeatureCollection", features: places.features } : null;
      container.dataset.answerPlaces = places ? String(places.features.length) : "";
      // The extent of the places, for a check in the browser that the camera has fitted them.
      const extent = places ? boundsOf(places.features.map((f) => f.geometry)) : null;
      container.dataset.answerBounds = extent ? extent.join(",") : "";
      if (!places) stopPulse();
      placeAnswerArea();
      render();
      if (fresh) startPulse();
    },
    setPickedCell(cellId) {
      pickedCell = cellId;
      showPicked();
    },
    setSelection(next) {
      selection = next;
      syncSelection();
    },
    setFocus(next) {
      focus = next;
      if (!next) {
        pulsedFocus = null;
        stopPulse();
      }
      syncFocus();
    },
    viewBounds(padding) {
      if (padding) {
        // The four inset corners, unprojected: the box the presenter sees (the dock, the caption and the legend cover the rest). A padding that leaves nothing shows the canvas.
        const el = map.getContainer();
        const w = el.clientWidth - padding.right;
        const h = el.clientHeight - padding.bottom;
        if (w > padding.left && h > padding.top) {
          const corners = [map.unproject([padding.left, padding.top]), map.unproject([w, padding.top]), map.unproject([padding.left, h]), map.unproject([w, h])];
          const lngs = corners.map((c) => c.lng);
          const lats = corners.map((c) => c.lat);
          return [Math.min(...lngs), Math.min(...lats), Math.max(...lngs), Math.max(...lats)];
        }
      }
      const b = map.getBounds();
      return [b.getWest(), b.getSouth(), b.getEast(), b.getNorth()];
    },
    setCompareSplit(split) {
      cmpSplit = Math.min(1, Math.max(0, split));
      clipCompare();
    },
    setFeatureEvents(next) {
      events = next;
    },
    resize() {
      map.resize();
    },
    refreshSources,
    retryTiles(tilesets, tiles) {
      // A tile the map asked for as a stand-in (the parent of a tile that is loading) is not waited on once the camera does not cover it: the map drops it when the
      // tiles of the view land, and a tile it no longer holds is never asked for again, so it would stay waiting for good.
      telemetry.pruneUnserved((t) => tileView.wanted(t));
      retryTilesOf(map, tilesets, tiles?.filter((t) => tileView.wanted(t.tileset)?.has(t.key) ?? true));
    },
    destroy() {
      cancelAnimationFrame(pulseRaf);
      forgetCaches();
      cancelAnimationFrame(publishRaf);
      cancelAnimationFrame(hoverRaf);
      liveCamera.release(cameraOwner);
      dropCompare();
      cancelAnimationFrame(raf);
      window.clearTimeout(timer);
      releaseTileView(tileView);
      map.remove();
    },
  };
};
