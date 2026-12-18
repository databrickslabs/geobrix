import { useEffect } from "react";
import { rehearseApi, type RehearseApi } from "../api";

/**
 * Tells the server which step is in view, so a rehearsal can keep how long each step was on screen. Only in live mode: recorded
 * mode sends nothing that could change anything, and this is a write. A failure is not the presenter's concern.
 */
export function reportStep(live: boolean, act: string, step: string, api: Pick<RehearseApi, "step"> = rehearseApi): void {
  if (!live) return;
  void api.step(act, step);
}

export function useStepReport(live: boolean, act: string, step: string): void {
  useEffect(() => {
    reportStep(live, act, step);
  }, [live, act, step]);
}
