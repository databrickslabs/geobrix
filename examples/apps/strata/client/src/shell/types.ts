export type StepKind = "architecture" | "map" | "panel";

export interface View {
  center: [number, number];
  zoom: number;
  pitch?: number;
  bearing?: number;
}

export interface DrawerSource {
  file: string;
  start: string;
  end?: string;
  lang: string;
}

export interface Step {
  id: string;
  kind: StepKind;
  title: string;
  explainer?: string;
  diagram?: string;
  reveals?: number;
  view?: View;
  layers?: string[];
  panel?: string;
  over_map?: boolean;
  drawer?: DrawerSource[];
}

export interface Act {
  id: string;
  title: string;
  minutes: number;
  steps: Step[];
}

export interface ActsFile {
  acts: Act[];
}

export interface Claim {
  text: string;
  source: string;
  reviewed: string | null;
}

export interface Explainer {
  kicker?: string;
  headline: string;
  lead: string;
  claims?: Claim[];
}

export type Explainers = Record<string, Explainer>;

export interface RunnerState {
  act: string;
  step: number;
  reveal: number;
  requestId: number;
}
