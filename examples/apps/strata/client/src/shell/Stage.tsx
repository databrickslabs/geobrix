import type { ReactNode } from "react";
import { Coming, diagrams, overlays, panels } from "../registry";
import { Headline } from "./Headline";
import type { Act, Explainer, Step, View } from "./types";

interface StepProps {
  act: Act;
  actNumber: number;
  stepIdx: number;
  step: Step;
  explainer?: Explainer;
  reveal: number;
}

function kickerFor({ act, actNumber, stepIdx }: StepProps): string {
  return `Act ${actNumber} · ${act.title} · step ${stepIdx + 1}`;
}

export function ArchitectureStep(p: StepProps) {
  const { step, explainer, reveal } = p;
  const reveals = Math.max(1, step.reveals ?? 1);
  const Diagram = step.diagram ? diagrams[step.diagram] : undefined;
  return (
    <section className="stage stage-arch" aria-label={step.title}>
      <div className="dg">
        <p className="dg-kicker">{kickerFor(p)}</p>
        <h1 className="dg-headline">
          <Headline text={explainer?.headline ?? step.title} />
        </h1>
        {explainer && <p className="dg-lead">{explainer.lead}</p>}
        <div className="dg-body" data-reveal={reveal}>
          {Diagram ? <Diagram reveal={reveal} reveals={reveals} /> : step.diagram && <Coming what="diagram" name={step.diagram} />}
        </div>
        {reveals > 1 && (
          <p className="dg-progress">
            reveal {reveal + 1} of {reveals}
          </p>
        )}
      </div>
    </section>
  );
}

export function MapStep(p: StepProps & { view?: View }) {
  const { step, explainer, view } = p;
  const Overlay = overlays[step.id];
  return (
    <section className="stage stage-map" aria-label={step.title}>
      <h1 className="visually-hidden">{step.title}</h1>
      <div className="card caption">
        <p className="kicker-sm">{kickerFor(p)}</p>
        <p className="caption-title">
          <Headline text={explainer?.headline ?? step.title} />
        </p>
        {explainer && <p className="caption-lead">{explainer.lead}</p>}
      </div>
      {Overlay && <Overlay />}
      {import.meta.env.DEV && view && (
        <p className="camera-readout" aria-hidden="true">
          camera {view.center[0].toFixed(2)}, {view.center[1].toFixed(2)} · z{view.zoom}
        </p>
      )}
    </section>
  );
}

export function PanelStep(p: StepProps & { overMap: boolean; children?: ReactNode }) {
  const { step, explainer, overMap } = p;
  const Panel = step.panel ? panels[step.panel] : undefined;
  return (
    <section className={`stage stage-panel${overMap ? " over-map" : ""}${step.layout === "wide" ? " is-wide" : ""}`} aria-label={step.title}>
      <div className="panel-head">
        <p className="kicker-sm">{kickerFor(p)}</p>
        <h1 className="panel-title">
          <Headline text={explainer?.headline ?? step.title} />
        </h1>
        {explainer && <p className="panel-lead">{explainer.lead}</p>}
      </div>
      <div className="panel-body">
        {Panel ? <Panel overMap={overMap} /> : step.panel && <Coming what="panel" name={step.panel} />}
      </div>
    </section>
  );
}
