import { useEffect, useMemo, useRef, useState, useSyncExternalStore, type ReactNode } from "react";
import { createPortal } from "react-dom";
import { aoiChoice, drawnAoi } from "../aoi";
import { drawSession } from "../draw/session";
import type { TileSource } from "../shell/Footer";
import type { LayerSwitch, View } from "../shell/types";
import type { LayerState } from "../shared";
import { PHOTO_BASEMAP_LABEL, resolveBasemap, underPhoto, type BasemapChoice } from "./basemap";
import { cacheEpoch } from "../cache/epoch";
import { recording } from "../recording";
import { flyRequests } from "./flyRequests";
import { mapReset } from "./mapReset";
import { GenieDock } from "../agent/GenieDock";
import { avoidDock } from "../agent/dockPlace";
import { dockStrip } from "../agent/mapArea";
import type { AnswerOnMap } from "./answerStore";
import { fitBoundsOf } from "./answerPlaces";
import { placesOutside, resolveOnMap, type OnMap } from "../agent/answerOnMap";
import { frameOf, pastWindow, WINDOW_NOTE } from "./windowNote";
import { liveCamera } from "./liveCamera";
import type { FeatureCard } from "./featureCards";
import type { MapPoint } from "./controller";
import { keepSelection, type Selection } from "./highlight";
import { prefersReducedMotion } from "./camera";
import type { ControllerFactory, MapController, Padding } from "./controller";
import { HoodMark } from "../shell/hood";
import { legendEntries, photoCovered } from "./legend";
import { MapLegend } from "./MapLegend";
import { LayersPanel } from "./LayersPanel";
import { availableIds, chooseRow, expandAdded, panelGroups, planNeeds, rowLabel, type Found } from "./addable";
import { layerNeeds, mapLayers } from "./layerChoices";
import { EngineBadge } from "./EngineBadge";
import { useFallback } from "./engineState";
import { telemetry } from "./telemetry";
import { BandSwitch, layersOf, switchLayers, type SwitchChoice } from "./MapControls";
import { LAYER_DEFS, styleLayers, type MapTheme } from "./layers";
import type { GaugeFrame } from "./liveGauges";
import type { LayerLoader } from "./loader";

export interface MapStageProps {
  view: View;
  layers: string[];
  tileSource: TileSource;
  /** The message about gaps offers another engine: it asks the page to read from it. */
  onTileSource?: (s: TileSource) => void;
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
  /** A note on the map for the step: shown with the step, outlined once. */
  callout?: { text: string; box: [number, number, number, number] };
  /** A switch between layers of one kind, over the map. */
  layerSwitch?: LayerSwitch;
  /** Layers drawn as an outline only (their fills are not drawn). */
  outlineOnly?: string[];
  /** The raster layers the step draws quietly (acts.yaml `quiet`): ground the point of the step stands on. */
  quiet?: string[];
  /** The layers that are the point of the step, and those that are the ground it stands on: the legend groups its entries by them. */
  story?: string[];
  context?: string[];
  /** Layers the step draws but opens with switched off (acts.yaml `off`): a new step, or coming back to it, starts with these hidden. */
  off?: string[];
  /** The step's lease (an id of the data, or `both` where the presenter switches it): a layer that covers the other lease only is not added for the Genie Agent. */
  stepLease?: string;
  /** Layers this step cannot read (the gauges, where the engines' burst is measured): offered off, and not added for the Genie Agent. */
  unavailable?: string[];
  /** The answer of the Genie Agent on the map, one at a time and on every step: resolved here against the layers drawn, into a focus or a temporary layer. */
  answer?: AnswerOnMap | null;
  /** The legend's Clear and ×: the answer leaves the map (the dock keeps it). */
  onClearAnswer?: () => void;
  /** The Genie Agent's dock: the step in view, its request (a presenter's open or minimize lasts until the next one) and its title. Left out, no dock (a test). */
  dock?: { stepId: string; request: number; title: string; answers?: string[]; onGoAgent?: () => void };
  /** A seam for tests; the real map is loaded on demand. */
  createController?: ControllerFactory;
  reducedMotion?: () => boolean;
}

/**
 * Where the scrim of a panel over the map has faded to a quarter of its strength, as a share of the panel's width (the 36% stop of `.stage-panel.over-map` in shell.css; a test keeps the two equal).
 * Past it the map is as it is drawn, so a frame that is to show the ground has it start there, not at the card's own edge: the card is narrower than its scrim.
 */
export const SCRIM_FADE = 0.36;
/** The closest the camera comes to frame an answer: a single pad is seen with its surroundings, not as a speck on the photo. */
export const ANSWER_MAX_ZOOM = 14;
/** How long the camera eases to an answer, and how long after it comes the frame is made (the dock has taken the height the answer gives it by then). */
export const ANSWER_EASE_MS = 800;
export const ANSWER_FRAME_DELAY_MS = 120;
/** How long the row of a layer the Genie Agent has just added pulses in the legend. */
export const FRESH_MS = 1500;
/** What the legend says of the temporary layer over lifted ground: the deck that draws it is off there (controller.ts applyTerrain). */
export const TERRAIN_ANSWER_NOTE = "Not drawn over the 3D terrain: the places show on the flat map.";

/** The room the map's frame keeps clear: a margin all round; on the left the explainer panel when one is over the map (its card and the scrim beside it); and, with `dock`, below it the open Genie Agent (an answer's frame). */
export function framePadding(el: Element | null, o: { dock?: boolean } = {}): Padding {
  const margin = 28;
  const stage = el?.closest(".stage-host");
  let left = margin;
  let bottom = margin;
  let right = margin;
  let top = margin;
  if (stage) {
    const box = stage.getBoundingClientRect();
    const edge = box.left;
    for (const part of stage.querySelectorAll(".stage-panel.over-map .panel-head, .stage-panel.over-map .panel-body")) {
      const r = part.getBoundingClientRect();
      if (r.width > 0) left = Math.max(left, r.right - edge + margin);
    }
    for (const panel of stage.querySelectorAll(".stage-panel.over-map")) {
      const r = panel.getBoundingClientRect();
      if (r.width > 0) left = Math.max(left, r.left - edge + SCRIM_FADE * r.width);
    }
    if (o.dock) {
      // The open dock is kept clear of on whichever side it is: its real rectangle, wherever it sits (the default slot at the bottom, or where the presenter moved it).
      for (const d of stage.querySelectorAll('.genie-dock[data-state="open"]')) {
        const r = d.getBoundingClientRect();
        if (r.height > 0) {
          const next = avoidDock({ width: box.width, height: box.height }, { top: margin, right: margin, bottom, left }, { left: r.left - box.left, top: r.top - box.top, width: r.width, height: r.height }, margin);
          ({ right, bottom, left } = next);
          top = next.top;
        }
      }
    }
  }
  return { top, right, bottom, left };
}

const NO_IDS: string[] = [];

const realController: ControllerFactory = (container, initial) => import("./controller").then((m) => m.createMapController(container, initial));

/**
 * The map under every step. It loads the layers a step names, and applies them only if that step is still the
 * current one when the load finishes: the presenter can step past a slow load, and its layers never land.
 */
export function MapStage({ view, layers, tileSource, onTileSource, theme = "dark", basemap = "gray", requestId, loader, wellsAoi, gauges = null, visible, dimmed, callout, layerSwitch, outlineOnly, story, context, quiet, off, stepLease, unavailable = NO_IDS, answer = null, onClearAnswer, dock, createController = realController, reducedMotion = prefersReducedMotion }: MapStageProps) {
  const host = useRef<HTMLDivElement>(null);
  const [controller, setController] = useState<MapController | null>(null);
  const [applied, setApplied] = useState<LayerState | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  // The layers the step shows, and those its switch can show: all are on the map, and the controls choose which are seen.
  const baseLayers = useMemo(() => [...new Set([...layers, ...(layerSwitch ? switchLayers(layerSwitch) : [])])], [layers.join(","), layerSwitch]); // eslint-disable-line react-hooks/exhaustive-deps
  const baseKey = baseLayers.join(",");
  // The layers switched off in the legend, for this step: a new step opens in its own default (all on, but for the layers it names in `off`), so Back never reopens a half-hidden map.
  // The default is read in the render that has the new step (no effect lags behind it), so the map is told what is off in the same commit as it is told what to draw.
  // The step is named by its own layers, not by what has been added to it: adding a layer is not a new step.
  const stepOff = off ?? [];
  const stepKey = `${baseKey}|${requestId}|${stepOff.join(",")}`;
  const [hiddenState, setHiddenState] = useState<{ key: string; ids: string[] }>(() => ({ key: stepKey, ids: stepOff }));
  const hidden = hiddenState.key === stepKey ? hiddenState.ids : stepOff;
  const setHidden = (next: (h: string[]) => string[]) => setHiddenState((prev) => ({ key: stepKey, ids: next(prev.key === stepKey ? prev.ids : stepOff) }));
  // The layers the presenter added with + Layers, for this step only: the next step opens with its own, and Reset map takes them off.
  // `genie` is the part of them the Genie Agent turned on for its question (the legend says so).
  const [addedState, setAddedState] = useState<{ key: string; ids: string[]; genie: string[] }>(() => ({ key: stepKey, ids: NO_IDS, genie: NO_IDS }));
  const added = addedState.key === stepKey ? addedState.ids : NO_IDS;
  const addedByGenie = addedState.key === stepKey ? addedState.genie : NO_IDS;
  const setAdded = (next: (a: string[]) => string[]) => setAddedState((prev) => ({ key: stepKey, ids: next(prev.key === stepKey ? prev.ids : NO_IDS), genie: prev.key === stepKey ? prev.genie : NO_IDS }));
  const addedKey = added.join(",");
  // The rows of the layers the Genie Agent has just added pulse for a moment.
  const [fresh, setFresh] = useState<string[]>(NO_IDS);
  const freshTimer = useRef<number | undefined>(undefined);
  useEffect(() => () => window.clearTimeout(freshTimer.current), []);
  const addedLayers = useMemo(() => expandAdded(added), [addedKey]); // eslint-disable-line react-hooks/exhaustive-deps
  const allLayers = useMemo(() => [...new Set([...baseLayers, ...addedLayers])], [baseKey, addedLayers.join(",")]); // eslint-disable-line react-hooks/exhaustive-deps
  const layersKey = allLayers.join(",");
  // "Clear cache" changes the epoch: the layers are loaded again (the loader has dropped what it held), and the tile sources reload their tiles.
  const epoch = useSyncExternalStore(cacheEpoch.subscribe, cacheEpoch.get);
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
  }, [loader, layersKey, requestId, wellsAoi, epoch]);

  // The tiles counted on the badge are of one source, one fallback setting and one step: a new one starts the count again.
  const fallbackOn = useFallback();
  useEffect(() => {
    telemetry.resetCounts();
  }, [tileSource, fallbackOn, requestId]);

  // The basemap under every layer: gray is the canvas of the theme, imagery and topo are the presenter's choice; a step with the NAIP photo has the Esri photo under it.
  // With the imagery switched off the photo goes with it: the theme's gray canvas shows (the footer's Basemap select still chooses).
  const imageryOff = hidden.includes("imagery");
  const photoUnder = basemap === "gray" && underPhoto(basemap, allLayers) === "imagery" && !imageryOff;
  const basemapId = resolveBasemap(imageryOff ? basemap : underPhoto(basemap, allLayers), theme);
  useEffect(() => {
    controller?.setBasemap?.(basemapId);
  }, [controller, basemapId]);

  // The note belongs to the step in view: a new request shows it again, from the start, and a step with none takes it away.
  useEffect(() => {
    if (!controller) return;
    controller.setCallout?.(visible ? (callout ?? null) : null);
    return () => controller.setCallout?.(null);
    // The note is named by its text and its box.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [controller, visible, requestId, callout?.text, callout?.box.join(",")]);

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

  // A panel over the map asks for a box (a ranked cell): the camera frames it in the room the panels leave. A request left from an earlier step is not replayed.
  const fly = useSyncExternalStore(flyRequests.subscribe, flyRequests.get);
  const flown = useRef(fly?.n ?? 0);
  useEffect(() => {
    if (!fly || fly.n === flown.current || !controller) return;
    flown.current = fly.n;
    const [w, s, e, n] = fly.bounds;
    controller.setPickedCell?.(fly.cell ?? null);
    controller.moveTo({ center: [(w + e) / 2, (s + n) / 2], zoom: 10.5, fit: { bounds: fly.bounds, maxZoom: 10.5 } }, reducedMotion() || !visibleRef.current, framePadding(host.current));
  }, [controller, fly, reducedMotion]);

  const live = useSyncExternalStore(liveCamera.subscribe, liveCamera.get);
  // The tooltip on hover and the pinned popup on a click: what the map says about the thing under the mouse.
  const [hover, setHover] = useState<{ card: FeatureCard; at: MapPoint } | null>(null);
  // `selection` is what the map marks for the popup: it lives and dies with the popup (a close, Escape, a click on nothing, another step), and with its layer's switch.
  const [pinned, setPinned] = useState<{ card: FeatureCard; at: MapPoint; selection: Selection | null } | null>(null);
  useEffect(() => {
    controller?.setFeatureEvents?.({
      hover: (card, at) => setHover(card ? { card, at } : null),
      pick: (card, at, selection) => {
        setHover(null);
        setPinned(card ? { card, at, selection: selection ?? null } : null);
      },
    });
    return () => controller?.setFeatureEvents?.(null);
  }, [controller]);
  const selection = pinned?.selection ?? null;
  useEffect(() => {
    controller?.setSelection?.(selection);
    return () => controller?.setSelection?.(null);
  }, [controller, selection]);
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
  // The swipe: the older flight on the left of the handle, the newer on the right. The handle starts in the middle for each step that has one.
  // The handle is there only where the older flight's tiles are: with none, it would move nothing.
  const swipe = (applied?.ids.includes("naip2012") ?? false) && !!applied?.tilesets.naip_2012 && !hidden.includes("naip2012");
  const [split, setSplit] = useState(0.5);
  useEffect(() => {
    if (swipe) setSplit(0.5);
  }, [swipe, requestId]);
  useEffect(() => {
    controller?.setCompareSplit?.(split);
  }, [controller, split, swipe]);
  const flights = applied?.changeYears ?? flightYears(applied?.changes);
  // In a recorded run the tiles of some tilesets are a sample window: where the frame runs past one, say so.
  const mode = useSyncExternalStore(recording.subscribe, recording.get).mode;
  const past =
    mode === "recorded" && live && applied && host.current
      ? Object.values(applied.tilesets).some((t) => pastWindow(frameOf(live.center, live.zoom, host.current!.clientWidth, host.current!.clientHeight), live.zoom, t))
      : false;
  // The legend: every layer of the step with the symbols the map draws, at the zoom the map is at. A click on an entry turns its layer off and on, for this step.
  const zoomExact = visible && live ? live.zoom : view.zoom;
  // To the quarter zoom, rounded down: the symbols change slowly with the zoom, and the legend is not redrawn for every frame of a flight.
  const zoomNow = Math.floor(zoomExact * 4) / 4;
  const [collapsed, setCollapsed] = useState(() => {
    try {
      return window.localStorage.getItem("strata-legend") === "collapsed";
    } catch {
      return false;
    }
  });
  const collapse = (c: boolean) => {
    setCollapsed(c);
    try {
      window.localStorage.setItem("strata-legend", c ? "collapsed" : "open");
    } catch {
      // storage blocked: the choice lasts for this page only
    }
  };
  // The switch (true colour, false-colour infrared, NDVI): one of its layers is seen, the others are on the map and hidden, and a choice for this step starts again with the step.
  const startChoice = (): SwitchChoice => (layerSwitch ? { option: layerSwitch.start.option, year: layerSwitch.start.year } : { option: "" });
  const [choice, setChoice] = useState<SwitchChoice>(startChoice);
  const switchKey = layerSwitch ? JSON.stringify(layerSwitch) : "";
  useEffect(() => setChoice(startChoice()), [requestId, switchKey]); // eslint-disable-line react-hooks/exhaustive-deps
  // Reset map (the dock) and Clear (the legend): the answer is off the map already; the step's layers go back to how it opens, and the dock's reset eases the camera home.
  const reset = useSyncExternalStore(mapReset.subscribe, mapReset.get);
  const seenReset = useRef(reset.n);
  useEffect(() => {
    if (reset.n === seenReset.current) return;
    seenReset.current = reset.n;
    setHiddenState({ key: stepKey, ids: stepOff });
    setChoice(startChoice());
    // The dock's Reset map puts the step back as it opens, so the layers added to it go; the legend's Clear takes the answer off and leaves them.
    if (reset.camera) {
      setAddedState({ key: stepKey, ids: NO_IDS, genie: NO_IDS });
      setNeedNote(null);
      controller?.moveTo(viewRef.current, reducedMotion() || !visibleRef.current, framePadding(host.current));
    }
  }, [reset.n]); // eslint-disable-line react-hooks/exhaustive-deps
  const selected = layerSwitch ? layersOf(layerSwitch, choice.option, choice.year) : [];
  // The choices of the step's switch that are not picked are off the map, unless the panel added them: an added layer is on.
  const stepSwitchOff = layerSwitch ? switchLayers(layerSwitch).filter((l) => !selected.includes(l)) : [];
  const switchOff = stepSwitchOff.filter((l) => !addedLayers.includes(l));

  // The answer of the Genie Agent, sorted when it came and resolved here against the layers drawn now: those the step loaded, less the ones the legend or
  // the switch has off. A focus whose layer leaves is drawn as the temporary layer, and comes back with its layer, with no new question.
  // What the dock's Suggestions go by: the layers of the step that are shown now, not those the legend or the switch has off.
  const shownLayers = useMemo(() => allLayers.filter((id) => !hidden.includes(id) && !switchOff.includes(id)), [layersKey, hidden.join(","), switchOff.join(",")]); // eslint-disable-line react-hooks/exhaustive-deps
  // The layers the step opens with: its own, less its `off` and the choices of its switch that are not the first: the dock says the map has changed when they differ.
  const startSwitch = layerSwitch ? layersOf(layerSwitch, layerSwitch.start.option, layerSwitch.start.year) : [];
  const defaultShown = useMemo(
    () => baseLayers.filter((id) => !stepOff.includes(id) && !(layerSwitch && switchLayers(layerSwitch).includes(id) && !startSwitch.includes(id))),
    [baseKey, stepOff.join(","), layerSwitch], // eslint-disable-line react-hooks/exhaustive-deps
  );
  const drawnKey = (applied?.ids ?? []).filter((id) => !hidden.includes(id) && !switchOff.includes(id)).join(",");
  // A layer that tells its features apart only from a closer zoom is a focus only from there; farther out the answer's own places are drawn. Read at whole zooms.
  const focusZoom = Math.floor(zoomNow);
  const onMap: OnMap = useMemo(() => resolveOnMap(answer?.sorted ?? null, drawnKey ? drawnKey.split(",") : [], focusZoom), [answer, drawnKey, focusZoom]);
  const answerPlaces = onMap.temporary;
  useEffect(() => {
    controller?.setAnswer?.(answerPlaces);
    return () => controller?.setAnswer?.(null);
  }, [controller, answerPlaces]);
  useEffect(() => {
    controller?.setFocus?.(onMap.focus);
    return () => controller?.setFocus?.(null);
  }, [controller, onMap.focus]);
  // What the camera frames for the answer: the places of the focused rows (a dot for each well), else those of the temporary layer.
  const answerFeatures = onMap.focus?.features.length ? onMap.focus.features : (onMap.temporary?.features ?? []);
  const frameAnswer = () => {
    const bounds = fitBoundsOf(answerFeatures);
    if (!controller || !bounds) return;
    const [w, s, e, n] = bounds;
    // More room above (the engine badge) and below (the legend) than the usual margin: a place at the edge of the frame is not under either. With the dock open its
    // room already holds the frame clear of it, so only the pill's room (the margin and the legend) is raised.
    const room = framePadding(host.current, { dock: true });
    // An ease in place: the camera keeps its angle and takes ANSWER_EASE_MS; a single place stops at ANSWER_MAX_ZOOM.
    controller.moveTo({ center: [(w + e) / 2, (s + n) / 2], zoom: 10, ease: { ms: ANSWER_EASE_MS }, fit: { bounds, maxZoom: ANSWER_MAX_ZOOM } }, reducedMotion() || !visibleRef.current, { ...room, top: room.top + 48, bottom: Math.max(room.bottom, 28 + 72) });
  };
  const framed = useRef(0);
  const frameLater = useRef<number | undefined>(undefined);
  useEffect(() => {
    if (!controller || !answer || answer.n === framed.current) return;
    framed.current = answer.n;
    // Every answer with places is fitted as it comes (a recall of an earlier one too), in the room above the open dock. The dock takes its height from the answer after this
    // render, so the frame is made once it has settled.
    if (answerFeatures.length === 0) return;
    window.clearTimeout(frameLater.current);
    frameLater.current = window.setTimeout(frameAnswer, ANSWER_FRAME_DELAY_MS);
    // The frame follows a new answer (its number), not a layer change.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [controller, answer]);
  useEffect(() => () => window.clearTimeout(frameLater.current), []);
  // The places of the temporary layer outside the view now: the dock offers to fly to them. Read again as the camera moves (the live camera re-renders this).
  // The view is what the presenter sees: what the open dock covers is outside it.
  const outside = onMap.temporary && controller?.viewBounds ? placesOutside(onMap.temporary.features, controller.viewBounds(framePadding(host.current, { dock: true }))) : 0;
  // What the legend lists: the layers of the step, less the switch's other choices, and the photo where a picture of the bands covers it.
  const covered = !!applied && photoCovered(allLayers.filter((id) => !switchOff.includes(id)), applied.tilesets);
  // The answer is listed only while it is on the map (below), though the step names it as its story.
  const listed = [...allLayers.filter((id) => id !== "answer" && !switchOff.includes(id) && !(covered && (id === "imagery" || id === "imagery_aoi_s"))).flatMap((id) => (id === "viewshed" && applied?.viewshed ? [id, "viewshed_pad"] : [id])), ...(answerPlaces ? ["answer"] : [])];
  // The layers the legend groups as Added: what the panel put on the map, and the pad that is drawn with an added viewshed.
  const addedRoles = [...addedLayers, ...(added.includes("viewshed") ? ["viewshed_pad"] : [])];
  const entries = useMemo(
    () =>
      applied
        ? legendEntries(listed.filter((id) => applied.ids.includes(id) || id === "viewshed_pad" || id === "answer" || (LAYER_DEFS[id]?.tileset && LAYER_DEFS[id].optional)), {
            theme,
            zoom: zoomNow,
            tilesets: applied.tilesets,
            hidden,
            outlineOnly,
            story,
            context,
            added: addedRoles,
            addedByGenie,
            fresh,
            answerShapes: answerPlaces?.shapes,
            focus: onMap.focus ? { layer: onMap.focus.layer, n: onMap.focus.ids.length, of: onMap.focus.of } : undefined,
            answerNote: answerPlaces && applied.ids.includes("terrain") ? TERRAIN_ANSWER_NOTE : undefined,
            hasData: (d) => (d.kind === "cells" ? !!applied.cells : d.kind === "points" ? !!applied.scaleChange : d.kind === "assets" ? !!applied.plumeAssets : true),
          })
        : [],
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [applied, listed.join(","), addedRoles.join(","), addedByGenie.join(","), fresh.join(","), theme, zoomNow, hidden, (outlineOnly ?? []).join(","), (story ?? []).join(","), (context ?? []).join(","), answerPlaces?.shapes.join(","), onMap.focus?.layer, onMap.focus?.ids.length, onMap.focus?.of],
  );
  // + Layers: the panel lists every layer the map can draw. The step's own are the legend's switches (the hidden state); the others are added for this step.
  const [panelOpen, setPanelOpen] = useState(false);
  const addButton = useRef<HTMLButtonElement>(null);
  useEffect(() => setPanelOpen(false), [requestId, visible]);
  const [found, setFound] = useState<{ epoch: unknown; tilesets: Record<string, unknown>; data: Found } | null>(null);
  useEffect(() => {
    if (!panelOpen || !loader.tilesets || (found && found.epoch === epoch)) return;
    let live = true;
    const get = <T,>(p: Promise<T>): Promise<T | undefined> => p.catch(() => undefined);
    void Promise.all([loader.tilesets(), get(loader.load(["screening"])), get(loader.load(["counties"])), get(loader.load(["emit_assets"]))]).then(([tilesets, cells, counties, assets]) => {
      if (live) setFound({ epoch, tilesets, data: { cells: cells?.cells, scaleChange: counties?.scaleChange, plumeAssets: assets?.plumeAssets } });
    }).catch(() => undefined);
    return () => {
      live = false;
    };
  }, [panelOpen, loader, epoch]); // eslint-disable-line react-hooks/exhaustive-deps
  const own = baseLayers.filter((id) => !stepSwitchOff.includes(id));
  const groups = panelGroups({ own, hidden, added, available: found ? availableIds(found.tilesets, found.data) : null, terrain: allLayers.includes("terrain"), unavailable });
  const drop = (id: string) => {
    setAddedState((prev) => ({ key: stepKey, ids: (prev.key === stepKey ? prev.ids : NO_IDS).filter((x) => x !== id), genie: (prev.key === stepKey ? prev.genie : NO_IDS).filter((x) => x !== id) }));
    setHidden((h) => h.filter((x) => x !== id));
  };
  const choose = (id: string) => {
    const c = chooseRow(id, { own, hidden, added });
    if (c.add.length > 0) setAdded((a) => [...a, ...c.add]);
    c.drop.forEach(drop);
    if (c.hide.length > 0 || c.show.length > 0) setHidden((h) => [...h.filter((x) => !c.show.includes(x) && !c.hide.includes(x)), ...c.hide]);
  };
  // The Genie Agent's question or answer needs layers: switch back on the ones on the map that are off, add the others, and say what cannot be drawn here.
  const need = useSyncExternalStore(layerNeeds.subscribe, layerNeeds.get);
  const seenNeed = useRef(need.n);
  const [needNote, setNeedNote] = useState<{ key: string; text: string } | null>(null);
  useEffect(() => {
    if (need.n === seenNeed.current) return;
    seenNeed.current = need.n;
    if (!visible) return;
    const plan = planNeeds({ tags: need.tags, layers: need.layers, own, added, hidden, lease: stepLease, terrain: allLayers.includes("terrain"), unavailable, zoom: zoomNow });
    if (plan.show.length > 0) setHidden((h) => h.filter((x) => !plan.show.includes(x)));
    if (plan.add.length > 0) {
      setFresh(plan.add);
      window.clearTimeout(freshTimer.current);
      freshTimer.current = window.setTimeout(() => setFresh(NO_IDS), FRESH_MS);
      setAddedState((prev) => {
        const ids = prev.key === stepKey ? prev.ids : NO_IDS;
        const genie = prev.key === stepKey ? prev.genie : NO_IDS;
        const fresh = plan.add.filter((x) => !ids.includes(x));
        return { key: stepKey, ids: [...ids, ...fresh], genie: [...genie, ...fresh] };
      });
    }
    setNeedNote(plan.skipped.length > 0 ? { key: stepKey, text: `The question needs ${plan.skipped.map((k) => rowLabel(k.id).toLowerCase()).join(" and ")}: ${plan.skipped[0].why.charAt(0).toLowerCase()}${plan.skipped[0].why.slice(1)}.` } : null);
  }, [need.n]); // eslint-disable-line react-hooks/exhaustive-deps
  // The page reads what is added to know what is on the map (the gauges are read only where they are drawn).
  useEffect(() => {
    mapLayers.set(addedLayers);
    return () => mapLayers.set([]);
  }, [addedKey]); // eslint-disable-line react-hooks/exhaustive-deps
  const closePanel = () => {
    setPanelOpen(false);
    addButton.current?.focus();
  };
  const styleIdsOf = (ids: string[]) => ids.flatMap((id) => (LAYER_DEFS[id] ? (styleLayers(LAYER_DEFS[id], theme) as unknown as { id: string }[]).map((l) => l.id) : []));
  const offKey = [...entries.filter((e) => e.hidden).flatMap((e) => [...e.styleIds, ...e.drawn]), ...styleIdsOf(switchOff), ...styleIdsOf(outlineOnly ?? []).filter((id) => /-fill$/.test(id))].join(",");
  useEffect(() => {
    controller?.setHiddenLayers?.(offKey ? offKey.split(",") : []);
  }, [controller, offKey, applied]);
  const quietKey = styleIdsOf(quiet ?? []).join(",");
  useEffect(() => {
    controller?.setQuietLayers?.(quietKey ? quietKey.split(",") : []);
  }, [controller, quietKey, applied]);
  // The legend switches off the layer the popup is about: its mark goes (the popup stays, and a switch back on does not bring the mark back).
  useEffect(() => {
    const off = offKey ? offKey.split(",") : [];
    setPinned((p) => (p && p.selection && keepSelection(p.selection, off) === null ? { ...p, selection: null } : p));
  }, [offKey]);
  // After the hidden set (above) is handed to the map, so a layer that is off is added hidden, in the same commit.
  useEffect(() => {
    if (controller && applied) controller.apply(applied, tileSource, theme);
  }, [controller, applied, tileSource, theme, fallbackOn]);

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
      {layerSwitch && applied && (
        <div className="map-controls">
          <BandSwitch sw={layerSwitch} choice={choice} present={(l) => !!(LAYER_DEFS[l]?.tileset && applied.tilesets[LAYER_DEFS[l].tileset as string])} onChoice={setChoice} />
        </div>
      )}
      <MapLegend entries={entries} tileSource={tileSource} foot={photoUnder && !covered ? PHOTO_BASEMAP_LABEL : undefined} collapsed={collapsed} onCollapse={collapse} onReset={() => setHidden(() => [])} onClear={onClearAnswer} onToggle={(id) => setHidden((h) => (h.includes(id) ? h.filter((x) => x !== id) : [...h, id]))} added={added.length} note={needNote?.key === stepKey ? needNote.text : undefined} onRemove={drop} layersOpen={panelOpen} onLayers={() => (panelOpen ? closePanel() : setPanelOpen(true))} addRef={addButton} />
      {panelOpen && (
        <AboveCards>
          <LayersPanel groups={groups} checking={!!loader.tilesets && !found} onChoose={choose} onClose={closePanel} />
        </AboveCards>
      )}
      {visible && <EngineBadge source={tileSource} onSwitch={onTileSource} onRetry={(ids, tiles) => controller?.retryTiles?.(ids, tiles)} />}
      {past && (
        <p className="map-window-note" role="note" data-window-note>
          {WINDOW_NOTE}
        </p>
      )}
      {swipe && <SwipeHandle split={split} onSplit={setSplit} older={flights.older} newer={flights.newer} />}
      {dock && (
        <AboveCards>
          <GenieDock {...dock} layers={shownLayers} defaultLayers={defaultShown} visible={visible} onMap={answer ? onMap : null} outside={outside} onFly={frameAnswer} viewBounds={() => controller?.viewBounds?.(dockStrip(host.current)) ?? null} />
        </AboveCards>
      )}
      {loadError && import.meta.env.DEV && <p className="map-error" role="alert">{loadError}</p>}
    </div>
  );
}

/** The two flights a set of change polygons lies between: the oldest first year and the newest last year; words where the table has none. */
export function flightYears(rows: { first_year: number | null; last_year: number | null }[] | undefined): { older: string; newer: string } {
  const a = (rows ?? []).flatMap((r) => (r.first_year == null ? [] : [r.first_year]));
  const b = (rows ?? []).flatMap((r) => (r.last_year == null ? [] : [r.last_year]));
  return { older: a.length ? String(Math.min(...a)) : "Before", newer: b.length ? String(Math.max(...b)) : "Now" };
}

const SWIPE_STEP = 0.05;

/** The handle of the swipe: a line the presenter drags (or moves with the arrow keys) to uncover the older flight on its left. */
export function SwipeHandle({ split, onSplit, older, newer }: { split: number; onSplit: (s: number) => void; older: string; newer: string }) {
  const box = useRef<HTMLDivElement>(null);
  const at = (clientX: number) => {
    const r = box.current?.getBoundingClientRect();
    if (r && r.width > 0) onSplit(Math.min(1, Math.max(0, (clientX - r.left) / r.width)));
  };
  return (
    <div className="swipe" ref={box} data-split={split.toFixed(3)}>
      <span className="swipe-year is-old" style={{ left: `${split * 100}%` }}>
        {older}
      </span>
      <span className="swipe-year is-new" style={{ left: `${split * 100}%` }}>
        {newer}
      </span>
      <div
        className="swipe-handle"
        role="slider"
        tabIndex={0}
        aria-label={`Swipe between the ${older} and ${newer} flights`}
        aria-orientation="horizontal"
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={Math.round(split * 100)}
        aria-valuetext={`${older} on the left of ${Math.round(split * 100)} percent, ${newer} on the right`}
        style={{ left: `${split * 100}%` }}
        // A drag does not take the focus: the presenter's arrow keys stay the steps' until the handle is reached with Tab.
        onMouseDown={(e) => e.preventDefault()}
        onPointerDown={(e) => {
          e.currentTarget.setPointerCapture(e.pointerId);
          at(e.clientX);
        }}
        onPointerMove={(e) => {
          if (e.currentTarget.hasPointerCapture(e.pointerId)) at(e.clientX);
        }}
        onKeyDown={(e) => {
          const to = e.key === "ArrowLeft" ? split - SWIPE_STEP : e.key === "ArrowRight" ? split + SWIPE_STEP : e.key === "Home" ? 0 : e.key === "End" ? 1 : null;
          if (to === null) return;
          e.preventDefault();
          onSplit(Math.min(1, Math.max(0, to)));
        }}
      >
        <span className="swipe-grip" aria-hidden="true">
          &#9664;&#9654;
        </span>
      </div>
    </div>
  );
}

/** The map's tooltips are drawn in the stage, above the cards of the step: a card over the map must not hide what a click pinned. */
function AboveCards({ children }: { children: ReactNode }) {
  const stage = typeof document === "undefined" ? null : document.querySelector(".stage-host");
  return stage ? createPortal(children, stage) : <>{children}</>;
}

const TIP_W = 240;
/** A card with a checklist (a screened cell's eight classes) is wider. */
const TIP_W_LIST = 300;
const tipWidth = (card: FeatureCard): number => (card.checklist ? TIP_W_LIST : TIP_W);

/** Where a card sits beside the mouse: to its right and below, flipped when it would leave the map. */
function place(at: MapPoint, host: HTMLElement | null, h = 120, tw = TIP_W): { left: number; top: number } {
  const w = host?.clientWidth ?? 1280;
  const ht = host?.clientHeight ?? 720;
  const left = at.x + 16 + tw > w - 8 ? Math.max(8, at.x - 16 - tw) : at.x + 16;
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
      {card.checklist && (
        <ul className="tip-checks" aria-label="Classes of asset in the cell">
          {card.checklist.map((c) => (
            <li key={c.label} data-on={c.on === null ? "unknown" : c.on ? "1" : "0"}>
              <span className="tip-mark" aria-hidden="true">{c.on === null ? "?" : c.on ? "\u2713" : "\u2013"}</span>
              <span className="tip-check-label">{c.label}<span className="visually-hidden">{c.on ? ": present" : c.on === null ? ": not read" : ": none"}</span></span>
              <span className="tip-check-detail">{c.detail}</span>
            </li>
          ))}
        </ul>
      )}
    </>
  );
}

/** The hover tooltip of a thing on the map. It takes no mouse of its own: the map under it stays the map's. */
export function MapTip({ card, at, host }: { card: FeatureCard; at: MapPoint; host: HTMLElement | null }) {
  const pos = place(at, host, card.checklist ? 260 : 120, tipWidth(card));
  return (
    <div className="map-tip" role="presentation" data-layer={card.layer} style={{ ...pos, ...(card.checklist ? { width: TIP_W_LIST } : {}) }}>
      <CardBody card={card} />
    </div>
  );
}

/** What a click pins: the same card, the under-the-hood marker of its layer where it has an entry, and a close button. */
export function MapPopup({ card, at, host, onClose }: { card: FeatureCard; at: MapPoint; host: HTMLElement | null; onClose: () => void }) {
  const pos = place(at, host, card.checklist ? 290 : 150, tipWidth(card));
  return (
    <aside className="map-tip map-popup hood-host" aria-label={card.title} data-layer={card.layer} style={{ ...pos, ...(card.checklist ? { width: TIP_W_LIST } : {}) }}>
      <button type="button" className="map-popup-close" aria-label="Close" onClick={onClose}>
        &times;
      </button>
      <CardBody card={card} />
      <HoodMark id={card.layer} />
    </aside>
  );
}
