import { useCallback, useEffect, useMemo, useRef, useState, useSyncExternalStore } from "react";
import { acts, explainers, sources } from "./data";
import { ActTabs } from "./shell/ActTabs";
import { Drawer } from "./shell/Drawer";
import { Footer, type TileSource } from "./shell/Footer";
import { announcement, timerFromSearch } from "./shell/format";
import { MapLayer } from "./shell/MapLayer";
import { ArchitectureStep, MapStep, PanelStep } from "./shell/Stage";
import { StepRunner } from "./shell/StepRunner";
import { applyTheme, otherTheme, readTheme, type Theme } from "./shell/Theme";
import type { View } from "./shell/types";
import { useKeys } from "./shell/useKeys";

const DEFAULT_VIEW: View = { center: [-103.6, 31.9], zoom: 7 };

function parseHash(hash: string): { act: string; step: number } | undefined {
  const m = /^#([\w-]+)\/(\d+)$/.exec(hash);
  return m ? { act: m[1], step: Number(m[2]) } : undefined;
}

export function App() {
  const runner = useMemo(() => new StepRunner(acts, parseHash(window.location.hash)), []);
  const state = useSyncExternalStore(runner.onChange, () => runner.state);
  const { act, step } = runner.current();
  const explainer = step.explainer ? explainers[step.explainer] : undefined;

  const [theme, setTheme] = useState<Theme>(() => readTheme());
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [showTimer, setShowTimer] = useState(() => timerFromSearch(window.location.search));
  const [live, setLive] = useState(true);
  const [tileSource, setTileSource] = useState<TileSource>("volume");

  // The camera keeps its last view across steps that have none.
  const [camera, setCamera] = useState<View>(DEFAULT_VIEW);
  const [layers, setLayers] = useState<string[]>([]);
  useEffect(() => {
    if (step.view) setCamera(step.view);
    if (step.layers) setLayers(step.layers);
  }, [step]);

  useEffect(() => {
    applyTheme(theme);
  }, [theme]);

  useEffect(() => {
    const want = `#${state.act}/${state.step}`;
    if (window.location.hash !== want) window.history.replaceState(null, "", want);
  }, [state.act, state.step]);

  useEffect(() => {
    const onHash = () => {
      const h = parseHash(window.location.hash);
      if (h && (h.act !== runner.state.act || h.step !== runner.state.step)) runner.goto(h.act, h.step);
    };
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, [runner]);

  const drawerRef = useRef(drawerOpen);
  drawerRef.current = drawerOpen;
  const whenClosed = useCallback((fn: () => void) => () => {
    if (!drawerRef.current) fn();
  }, []);

  useKeys({
    prev: whenClosed(() => runner.prev()),
    next: whenClosed(() => runner.next()),
    explain: whenClosed(() => runner.toggleExplainLive()),
    under: () => setDrawerOpen((o) => !o),
    timer: whenClosed(() => setShowTimer((t) => !t)),
    live: whenClosed(() => setLive((l) => !l)),
  });

  const actNumber = acts.findIndex((a) => a.id === act.id);
  const common = { act, actNumber, stepIdx: state.step, step, explainer, reveal: state.reveal };
  const mapVisible = step.kind === "map" || (step.kind === "panel" && !!step.over_map);

  return (
    <div className="app" data-kind={step.kind} data-act={act.id} data-step={step.id} data-request={state.requestId}>
      <ActTabs acts={acts} active={act.id} theme={theme} onToggleTheme={() => setTheme(otherTheme(theme))} />
      <main className="stage-host">
        <MapLayer view={camera} layers={layers} visible={mapVisible} dimmed={step.kind === "panel"} />
        {step.kind === "architecture" && <ArchitectureStep {...common} />}
        {step.kind === "map" && <MapStep {...common} view={camera} />}
        {step.kind === "panel" && <PanelStep {...common} overMap={!!step.over_map} />}
      </main>
      <div className="visually-hidden" role="status" aria-live="polite">
        {announcement(actNumber, state.step, step.title)}
      </div>
      <Footer
        acts={acts}
        act={act}
        step={state.step}
        live={live}
        onLive={() => setLive((l) => !l)}
        tileSource={tileSource}
        onTileSource={setTileSource}
        showTimer={showTimer}
        onGoto={(i) => runner.goto(act.id, i)}
      />
      <Drawer open={drawerOpen} onClose={() => setDrawerOpen(false)} step={step} explainer={explainer} sources={sources} />
    </div>
  );
}
