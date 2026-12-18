import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { aoiChoice, chooseLease, currentDrawn, drawnAoi, stepView, wellsAoiWkt } from "./aoi";
import { attachDrawKeys, drawSession, pageOverlayOpen } from "./draw/session";
import { ShownCtx, StrataCtx } from "./context";
import { acts, explainers, functionChips, sources } from "./data";
import type { BasemapChoice } from "./map/basemap";
import { stepLayers as layersOfStep } from "./map/layers";
import { mapReset } from "./map/mapReset";
import { fixtureMode } from "./map/fixtureWindow";
import { fetchTilesetInfo, makeLayerLoader } from "./map/loader";
import { warmArchives } from "./map/pmtilesSource";
import { gaugePolling, useGauges } from "./map/useGauges";
import { mapLayers } from "./map/layerChoices";
import { answerStore } from "./map/answerStore";
import { drawsOn, genieDock, OPEN_ON } from "./agent/genieDockStore";
import { MapStage } from "./map/MapStage";
import { serving } from "./map/serving";
import { telemetry } from "./map/telemetry";
import { analyticsClient, LIVE_BASE, LIVE_KEYS, recordedClient, routedClient, switchingClient, withDefaults } from "./queries/client";
import { recorded } from "./queries/recorded";
import { recording } from "./recording";
import { ScaleProvider } from "./scale/context";
import { ActTabs } from "./shell/ActTabs";
import { PresenterMenu } from "./shell/PresenterMenu";
import { Drawer } from "./shell/Drawer";
import { Footer, type TileSource } from "./shell/Footer";
import { announcement, timerFromSearch } from "./shell/format";
import { ArchitectureStep, MapStep, PanelStep } from "./shell/Stage";
import { StepRunner } from "./shell/StepRunner";
import { applyCut, NO_CUT, normalizeCut, positionOf, setStep, stepIds, type Cut, type Preset } from "./shell/cut";
import { hashFor, resolveHash, type Notice } from "./shell/hash";
import { bootTalk } from "./shell/talk";
import { toasts } from "./shell/toast";
import { applyTheme, otherTheme, readTheme, type Theme } from "./shell/Theme";
import { labelOf, type Act, type View } from "./shell/types";
import { readBasemap, readPresets, readSkim, readStepByStep, saveBasemap, saveCut, savePresets, saveSkim, saveStepByStep } from "./shell/prefs";
import { criticalLeft, totalSeconds } from "../../server/timing";
import { useStepReport } from "./shell/stepReport";
import { HoodCtx, makeHood } from "./shell/hood";
import { TipLayer } from "./shell/TipLayer";
import { useKeys } from "./shell/useKeys";

const DEFAULT_VIEW: View = { center: [-103.6, 31.9], zoom: 7 };

/** The schema the queries read, from the server; a server that is not there leaves the recorded results to answer. */
async function fetchDefaults(): Promise<Record<string, string | number>> {
  try {
    const res = await fetch("/api/strata/config");
    if (res.ok) return (await res.json()) as Record<string, string | number>;
  } catch {
    // fall through
  }
  return { strata_schema: "strata" };
}

export function App() {
  // The talk as this audience sees it: the cut of a `?cut=` link, or the one kept from the last visit, and the step the hash names in it.
  const boot = useMemo(() => bootTalk(acts, window.location), []);
  const [talk, setTalk] = useState<{ cut: Cut; shown: Act[] }>(() => ({ cut: boot.cut, shown: boot.shown }));
  const talkRef = useRef(talk);
  talkRef.current = talk;
  const runner = useMemo(() => new StepRunner(boot.shown, boot.start, { stepByStep: readStepByStep(), all: acts }), [boot]);
  const state = useSyncExternalStore(runner.onChange, () => runner.state);
  const { act, step } = runner.current();
  const explainer = step.explainer ? explainers[step.explainer] : undefined;

  // A new cut: what is shown, kept for the next visit, and the runner moved off a step it hides (StepRunner.setActs), in the same event.
  // The cut is normalized first, so one that would hide every step is never kept, whoever asks.
  const changeCut = useCallback(
    (asked: Cut): Act[] => {
      const cut = normalizeCut(acts, asked.hidden);
      const shown = applyCut(acts, cut);
      saveCut(cut);
      runner.setActs(shown);
      setTalk({ cut, shown });
      return shown;
    },
    [runner],
  );
  // The cuts kept by name, for the Tailor dialog.
  const [presets, setPresets] = useState<Preset[]>(() => readPresets(new Set(stepIds(acts))));
  const keepPresets = useCallback((p: Preset[]) => {
    savePresets(p);
    setPresets(p);
  }, []);
  // "Show it": the hidden step a link named comes back into the cut, and the talk goes there.
  const showStep = useCallback(
    (id: string) => {
      const at = positionOf(changeCut(setStep(talkRef.current.cut, id, true)), id);
      if (at) runner.goto(at.act, at.step);
    },
    [changeCut, runner],
  );
  const say = useCallback(
    (n: Notice | undefined) => {
      if (!n) return;
      const show = n.show;
      const action = show ? { label: "Show it", run: () => showStep(show) } : n.showAll ? { label: "Show all", run: () => void changeCut(NO_CUT) } : undefined;
      toasts.show({ text: n.text, action });
    },
    [changeCut, showStep],
  );
  // A `?cut=` link becomes the presenter's cut: it is kept (unless nothing in it matched), and the param leaves the address (a reload keeps the cut, not the link). The opening note is said once
  // per page load, even if `say` changes later: a link's cut must not overwrite one chosen since in the Tailor dialog.
  const booted = useRef(false);
  useEffect(() => {
    if (booted.current) return;
    booted.current = true;
    if (boot.save) saveCut(boot.cut);
    if (boot.fromLink) {
      window.history.replaceState(null, "", `${window.location.pathname}${boot.search}${window.location.hash}`);
    }
    say(boot.notice);
  }, [boot, say]);

  const [theme, setTheme] = useState<Theme>(() => readTheme());
  const [drawerOpen, setDrawerOpen] = useState(false);
  // The component the drawer opens at (a marker's), or null for the step as a whole (the U key, the header button).
  const [drawerTarget, setDrawerTarget] = useState<string | null>(null);
  const [showTimer, setShowTimer] = useState(() => timerFromSearch(window.location.search));
  const rec = useSyncExternalStore(recording.subscribe, recording.get);
  const live = rec.mode === "live";
  const [presenterOpen, setPresenterOpen] = useState(() => new URLSearchParams(window.location.search).get("presenter") === "1");
  const [basemap, setBasemap] = useState<BasemapChoice>(() => readBasemap());
  const [skim, setSkim] = useState(() => readSkim());
  // Diagrams open fully built unless the presenter chose to build them stage by stage.
  const [stepByStep, setStepByStep] = useState(() => readStepByStep());
  const [tileSource, setTileSource] = useState<TileSource>("volume");
  // A new Tiles source starts the reading again (the page's held tiles, the times, the server's tiles for it); a step change does not. See map/serving.ts.
  const chooseSource = useCallback((s: TileSource) => {
    serving.select(s);
    setTileSource(s);
  }, []);
  useEffect(() => {
    serving.boot("volume");
  }, []);
  // A local fixture run: its tilesets are sample windows. A deployed app reads whole archives from the Volume, so this stays false there.
  const [fixtures, setFixtures] = useState(false);
  useEffect(() => {
    let live = true;
    fetchTilesetInfo().then(
      (i) => {
        if (live) setFixtures(fixtureMode(i));
        // The archives' headers are read now, while the page starts, so the first tile of a step does not wait for them.
        void warmArchives(Object.keys(i));
      },
      () => undefined,
    );
    return () => {
      live = false;
    };
  }, []);

  // The camera and the layers keep their last value across steps that have none. Derived while rendering, so a
  // map step never draws one render behind with the previous step's layers.
  const aoi = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  // While an outline is being drawn, the map takes the mouse through the cards over it (see shell.css).
  const drawing = useSyncExternalStore(drawSession.subscribe, drawSession.get).status === "drawing";
  const drawn = currentDrawn(useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get));
  const held = useRef<{ view: View; layers: string[] }>({ view: DEFAULT_VIEW, layers: [] });
  // A step with the two-lease switch frames the lease chosen (or the drawn area; the wells layer asks for it); the view object is the same each render, so the camera does not restart.
  const view = stepView(step, aoi, drawn);
  if (view && view !== held.current.view) held.current = { ...held.current, view };
  // A step about a lease draws what the lease holds as well (its wells, its pipelines, its new pads), whatever else it makes much of.
  const stepLayers = useMemo(() => (step.layers ? layersOfStep(step.layers, step.lease || step.aoi_switch ? "lease" : undefined, step.view) : undefined), [step.layers, step.lease, step.aoi_switch, step.view]);
  if (stepLayers && stepLayers !== held.current.layers) held.current = { ...held.current, layers: stepLayers };
  const camera = held.current.view;
  const layers = held.current.layers;

  // With a recording named, the server answers from it (the fetch carries its name), so the queries still go to the server;
  // with none, the results bundled with the client stand in.
  const serverAnswers = live || rec.name !== null;
  const liveRef = useRef(serverAnswers);
  liveRef.current = serverAnswers;
  const queries = useMemo(() => {
    let defaults: Promise<Record<string, string | number>> | null = null;
    return withDefaults(
      switchingClient(() => liveRef.current, routedClient(LIVE_KEYS, analyticsClient(fetch, LIVE_BASE), analyticsClient()), recordedClient(recorded)),
      () => (defaults ??= fetchDefaults()),
    );
  }, []);
  const loader = useMemo(() => makeLayerLoader({ fetchInfo: fetchTilesetInfo, queries }), [queries]);
  const guard = useMemo(() => ({ requestId: state.requestId }), [state.requestId]);
  // The live gauge dots, kept across steps; polled only where the act script wants them (see gaugePolling).
  // The layers added with + Layers (or turned on by the Genie Agent) count: the gauges added to a step are read too.
  const addedLayers = useSyncExternalStore(mapLayers.subscribe, mapLayers.get);
  const polling = gaugePolling(act.id, [...layers, ...addedLayers]);
  // A new object each render would restart the polling: it is keyed by the sources it names.
  const gauges = useGauges(queries, polling);
  const strata = useMemo(() => ({ queries, guard, tileSource, gauges }), [queries, guard, tileSource, gauges]);
  useSyncExternalStore(telemetry.subscribe, telemetry.getVersion);

  // The arrows read the flag when pressed, so it is set as it changes; the presenter's settings are kept for the next load.
  useEffect(() => {
    runner.setSkim(skim);
    saveSkim(skim);
  }, [runner, skim]);
  useEffect(() => {
    runner.setStepByStep(stepByStep);
    saveStepByStep(stepByStep);
  }, [runner, stepByStep]);
  useEffect(() => {
    saveBasemap(basemap);
  }, [basemap]);

  useEffect(() => {
    applyTheme(theme);
  }, [theme]);

  // A rehearsal keeps how long each step was on screen: the server is told which step is in view (live mode only).
  useStepReport(live, state.act, act.steps[state.step].id);

  // A step that is about one lease puts that lease on the switch as it comes into view; an area the presenter drew stays the choice.
  useEffect(() => {
    if (step.lease && !currentDrawn(drawnAoi.get())) chooseLease(step.lease);
  }, [step.id, step.lease]);

  useEffect(() => {
    const want = hashFor(act, state.step);
    if (window.location.hash !== want) window.history.replaceState(null, "", want);
  }, [act, state.step]);

  useEffect(() => {
    const onHash = () => {
      const r = resolveHash(window.location.hash, acts, talkRef.current.shown);
      // A hash that names no step leaves the talk where it is; a link to a hidden or unknown step moves it. Either way the address is put right: it says where the talk is.
      if (r && (r.act !== runner.state.act || r.step !== runner.state.step)) runner.goto(r.act, r.step);
      const want = hashFor(runner.current().act, runner.state.step);
      if (window.location.hash !== want) window.history.replaceState(null, "", want);
      say(r?.notice);
    };
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, [runner, say]);

  const drawerRef = useRef(drawerOpen);
  drawerRef.current = drawerOpen;
  const whenClosed = useCallback((fn: () => void) => () => {
    if (!drawerRef.current) fn();
  }, []);

  // While an outline is being drawn the arrows belong to the map, not the steps; Esc, Backspace and Enter belong to the tool.
  const whenIdle = useCallback((fn: () => void) => () => {
    if (!drawSession.isDrawing()) fn();
  }, []);
  useEffect(() => attachDrawKeys(window as unknown as Parameters<typeof attachDrawKeys>[0], drawSession, () => pageOverlayOpen()), []);

  // The Genie Agent's answer (MapStage resolves it into a focus or a layer of its own) is drawn on the map of the Agent step, and of the step it was asked on.
  // Every other map shows none (its pill says one is ready) and opens with its own layers.
  const onMapNow = useSyncExternalStore(answerStore.subscribe, answerStore.get);
  const shownOn = useSyncExternalStore(genieDock.subscribe, () => genieDock.get().shownOn);
  const answer = onMapNow && drawsOn({ shownOn }, step.id) ? onMapNow : null;
  // Coming to a step that draws it puts the answer on the map again, with its layers (a step change clears nothing; Clear does).
  useEffect(() => {
    genieDock.stepChanged(step.id);
  }, [step.id, state.requestId]);
  // The pill on any other map goes back to the Agent step: its place in the talk, shown again if the cut hides it.
  const toAgent = useCallback(() => {
    const at = positionOf(talkRef.current.shown, OPEN_ON);
    if (at) runner.goto(at.act, at.step);
    else showStep(OPEN_ON);
  }, [runner, showStep]);
  const overMap = step.kind === "panel" && !!step.over_map;
  const mapVisible = step.kind === "map" || overMap;

  useKeys({
    prev: whenIdle(whenClosed(() => runner.prev())),
    next: whenIdle(whenClosed(() => runner.next())),
    explain: whenClosed(() => runner.toggleExplainLive()),
    under: () => {
      setDrawerTarget(null);
      setDrawerOpen((o) => !o);
    },
    timer: whenClosed(() => setShowTimer((t) => !t)),
    live: whenClosed(() => void recording.toggle()),
    presenter: () => setPresenterOpen((o) => !o),
    // `/` asks the Genie Agent where its dock is: the map in view, and no drawer over it.
    ask: whenClosed(() => {
      if (mapVisible) genieDock.focusAsk(state.requestId);
    }),
  });

  // The markers of the step's components: only the components the act script gives an entry have one.
  const hood = useMemo(
    () =>
      makeHood(step, (id) => {
        setDrawerTarget(id ?? null);
        setDrawerOpen(true);
      }),
    [step],
  );

  const common = { act, step, explainer, reveal: state.reveal, stepByStep };

  return (
    <ScaleProvider queries={queries}>
    <ShownCtx.Provider value={talk.shown}>
    <div className="app" data-drawing={drawing ? "1" : undefined} data-kind={step.kind} data-act={act.id} data-step={step.id} data-request={state.requestId}>
      <ActTabs acts={talk.shown} active={act.id} theme={theme} onToggleTheme={() => setTheme(otherTheme(theme))} stepByStep={stepByStep} onStepByStep={setStepByStep} tailor={{ acts, cut: talk.cut, onCut: changeCut, presets, onPresets: keepPresets }} />
      <HoodCtx.Provider value={hood}>
      <main className="stage-host">
        <StrataCtx.Provider value={strata}>
        <MapStage
          view={camera}
          layers={layers}
          answer={answer}
          tileSource={tileSource}
          onTileSource={chooseSource}
          theme={theme}
          basemap={basemap}
          requestId={state.requestId}
          loader={loader}
          wellsAoi={wellsAoiWkt(step, aoi, drawn)}
          gauges={gauges.frame}
          visible={mapVisible}
          dimmed={step.kind === "panel"}
          callout={step.callout}
          layerSwitch={step.switch}
          outlineOnly={step.outline_only}
          quiet={step.quiet}
          story={step.story}
          context={step.context}
          off={step.off}
          stepLease={step.aoi_switch ? "both" : step.lease}
          unavailable={gaugePolling(act.id, ["gauges"]) ? undefined : ["gauges"]}
          onClearAnswer={() => mapReset.request(false)}
          dock={{ stepId: step.id, request: state.requestId, title: step.title, answers: step.answers, onGoAgent: toAgent }}
        />
          {step.kind === "architecture" && <ArchitectureStep {...common} />}
          {step.kind === "map" && <MapStep {...common} view={camera} />}
          {step.kind === "panel" && <PanelStep {...common} overMap={overMap} />}
        </StrataCtx.Provider>
      </main>
      </HoodCtx.Provider>
      <div className="visually-hidden" role="status" aria-live="polite">
        {announcement(act.title, labelOf(step), step.title)}
      </div>
      <Footer
        acts={talk.shown}
        act={act}
        step={state.step}
        reveal={state.reveal}
        stepByStep={stepByStep}
        live={live}
        recordingName={rec.name}
        onLive={() => void recording.toggle()}
        tileSource={tileSource}
        onTileSource={chooseSource}
        basemap={basemap}
        onBasemap={setBasemap}
        tileP50={telemetry.p50(tileSource)}
        tileCached={telemetry.cached(tileSource)}
        tileFallback={telemetry.fallback(tileSource)}
        showTimer={showTimer}
        fixtures={fixtures}
        onGoto={(i, r) => runner.goto(act.id, i, r)}
      />
      <PresenterMenu
        open={presenterOpen}
        onClose={() => setPresenterOpen(false)}
        recording={rec}
        onLive={() => recording.setLive()}
        onRecorded={() => void recording.toggle()}
        onChoose={(n) => recording.choose(n)}
        showTimer={showTimer}
        onTimer={() => setShowTimer((t) => !t)}
        skim={skim}
        onSkim={() => setSkim((k) => !k)}
        pace={{ ...totalSeconds(talk.shown), left: criticalLeft(talk.shown, act.id, state.step) }}
      />
      <TipLayer />
      <Drawer open={drawerOpen} onClose={() => setDrawerOpen(false)} step={step} explainer={explainer} sources={sources} chips={functionChips} target={drawerTarget} />
    </div>
    </ShownCtx.Provider>
    </ScaleProvider>
  );
}
