// An optional private content file adds a roadmap step. The file (`content/private/roadmap.yaml`) is not in the repository: the server
// serves it only where STRATA_PRIVATE_CONTENT=1 is set and the file is there, and without it the step does not exist. This module is the
// design only (how a step is added and how its items are drawn); it holds no content.
import type { Act, Explainer, Step } from "../shell/types";

export interface RoadmapItem {
  quarter: string;
  title: string;
  note?: string;
}

export interface RoadmapFile {
  /** The step to add to the architecture act, in the shape of a step of acts.yaml. */
  step: Step;
  explainer: Explainer;
  items: RoadmapItem[];
}

let loaded: RoadmapItem[] = [];
export const roadmapItems = (): RoadmapItem[] => loaded;

export const ROADMAP_URL = "/api/strata/private/roadmap";

/** Asks the server for the private roadmap: null where the server does not serve it (no file, or the flag is off). */
export async function loadRoadmap(fetchFn: typeof fetch = fetch): Promise<RoadmapFile | null> {
  try {
    const res = await fetchFn(ROADMAP_URL, { headers: { accept: "application/json" } });
    if (!res.ok || res.status === 204) return null;
    const data = (await res.json()) as Partial<RoadmapFile>;
    return data && data.step && data.explainer && Array.isArray(data.items) ? (data as RoadmapFile) : null;
  } catch {
    return null;
  }
}

/** Adds the step after "what is new" in the architecture act (or at its end). With no file, nothing changes. */
export function applyRoadmap(acts: Act[], explainers: Record<string, Explainer>, file: RoadmapFile | null): boolean {
  if (!file) return false;
  const act = acts.find((a) => a.id === "architecture");
  if (!act || act.steps.some((s) => s.id === file.step.id)) return false;
  const at = act.steps.findIndex((s) => s.id === "architecture-new");
  act.steps.splice(at < 0 ? act.steps.length : at + 1, 0, { ...file.step, kind: "architecture", diagram: "whats-next", skim: true });
  explainers[file.step.explainer ?? file.step.id] = file.explainer;
  loaded = file.items;
  return true;
}
