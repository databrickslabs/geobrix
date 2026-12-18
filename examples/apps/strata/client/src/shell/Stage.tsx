import { useEffect, useRef, type ReactNode } from "react";
import { Coming, diagrams, overlays, panels } from "../registry";
import { DiagramMarks } from "./DiagramMarks";
import { Headline } from "./Headline";
import { HoodButton } from "./HoodButton";
import { labelOf, type Act, type Explainer, type Step, type View } from "./types";

interface StepProps {
  act: Act;
  step: Step;
  explainer?: Explainer;
  reveal: number;
  /** Diagrams build in stages and say which. Off, a diagram is drawn built and says nothing of stages. */
  stepByStep?: boolean;
}

/** The line over a step's heading: its topic and its label. */
function kickerFor({ act, step }: StepProps): string {
  return `${act.title} · ${labelOf(step)}`;
}

export function ArchitectureStep(p: StepProps) {
  const { step, explainer, reveal, stepByStep = true } = p;
  const reveals = Math.max(1, step.reveals ?? 1);
  const Diagram = step.diagram ? diagrams[step.diagram] : undefined;
  return (
    <section className={`stage stage-arch${stepByStep ? "" : " is-built"}`} aria-label={step.title}>
      <div className="dg">
        <p className="dg-kicker">{kickerFor(p)}</p>
        <h1 className="dg-headline">
          <Headline text={explainer?.headline ?? step.title} />
        </h1>
        {explainer && <p className="dg-lead">{explainer.lead}</p>}
        <HoodButton step={step} explainer={explainer} />
        <DiagramMarks reveal={reveal} built={!stepByStep}>
          {Diagram ? <Diagram reveal={reveal} reveals={reveals} /> : step.diagram && <Coming what="diagram" name={step.diagram} />}
        </DiagramMarks>
        {stepByStep && reveals > 1 && (
          <p className="dg-progress">
            reveal {reveal + 1} of {reveals}
          </p>
        )}
      </div>
    </section>
  );
}

export function MapStep(p: StepProps & { view?: View }) {
  const { step, explainer } = p;
  const Overlay = overlays[step.id];
  // The caption card is at the bottom left of the map; the legend sits above it, so the map's stage is told how tall the card is.
  const caption = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const card = caption.current;
    const host = card?.closest<HTMLElement>(".stage-host");
    if (!card || !host) return;
    const set = () => host.style.setProperty("--caption-h", `${Math.round(card.getBoundingClientRect().height)}px`);
    set();
    const ro = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(set);
    ro?.observe(card);
    return () => {
      ro?.disconnect();
      host.style.setProperty("--caption-h", "0px");
    };
  }, [step.id]);
  return (
    <section className="stage stage-map" aria-label={step.title}>
      <h1 className="visually-hidden">{step.title}</h1>
      <div className="card caption" ref={caption}>
        <HoodButton step={step} explainer={explainer} />
        <p className="kicker-sm">{kickerFor(p)}</p>
        <p className="caption-title">
          <Headline text={explainer?.headline ?? step.title} />
        </p>
        {explainer && <p className="caption-lead">{explainer.lead}</p>}
      </div>
      {Overlay && <Overlay />}
    </section>
  );
}

export function PanelStep(p: StepProps & { overMap: boolean; children?: ReactNode }) {
  const { step, explainer, overMap } = p;
  const Panel = step.panel ? panels[step.panel] : undefined;
  return (
    <section className={`stage stage-panel${overMap ? " over-map" : ""}${step.layout === "wide" && !overMap ? " is-wide" : ""}`} aria-label={step.title}>
      <div className="panel-head">
        <div className="kicker-row">
          <p className="kicker-sm">{kickerFor(p)}</p>
          <HoodButton step={step} explainer={explainer} />
        </div>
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
