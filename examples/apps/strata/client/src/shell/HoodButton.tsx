import { CodeGlyph, hasHood, useHood } from "./hood";
import { useLiveNotes } from "./liveNotes";
import type { Explainer, Step } from "./types";

/**
 * The step's "Under the hood" button, in its heading: the same drawer U opens, at the step as a whole. Out of the layout flow
 * (it sits in the corner of the heading), so a step is the same size with it or without. Nothing to show, no button.
 */
export function HoodButton({ step, explainer }: { step: Step; explainer?: Explainer }) {
  const hood = useHood();
  const notes = useLiveNotes(step.id);
  if (!hasHood(step, explainer?.claims?.length ?? 0, notes.length)) return null;
  return (
    <button type="button" className="hood-button" onClick={() => hood.open()} title="Under the hood: the code and sources behind this step (U)">
      <CodeGlyph />
      <span>Under the hood</span>
    </button>
  );
}
