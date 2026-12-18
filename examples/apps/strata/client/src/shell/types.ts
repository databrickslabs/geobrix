export type StepKind = "architecture" | "map" | "panel";

export interface View {
  center: [number, number];
  zoom: number;
  pitch?: number;
  bearing?: number;
  /**
   * Frame this box [west, south, east, north] in the part of the map the panels leave free, instead of centring on `center` at
   * `zoom`. `center` and `zoom` stay as the answer when the map cannot measure; `maxZoom` stops a small box zooming in too far; `wide` is the box for a stage
   * `minWidth` px wide or more, which has the room to show more ground than the narrower one.
   */
  fit?: { bounds: [number, number, number, number]; maxZoom?: number; wide?: { minWidth: number; bounds: [number, number, number, number] } };
  /** An ease in place (an answer's frame): the camera keeps its pitch and bearing and takes this long, instead of the flight a step's view makes. */
  ease?: { ms: number };
}

/** The box a view with `fit` frames on a stage `width` px wide: its own, or on a stage as wide as `wide.minWidth` the wider one (a big stage has room for more ground). */
export function fitBoundsAt(v: View, width: number): [number, number, number, number] {
  const fit = v.fit!;
  return fit.wide && width >= fit.wide.minWidth ? fit.wide.bounds : fit.bounds;
}

/** A screenshot of a Databricks product for a drawer: its file in client/public/img, what it shows, and the label under it. */
export interface ProductImageRef {
  /** The file name in client/public/img, such as `lakeflow-graph.png` (1600 x 900). */
  src: string;
  alt: string;
  label: string;
}

export interface DrawerSource {
  /** A screenshot of the product that draws this component (the card's first entry carries it). */
  image?: ProductImageRef;
  /**
   * The component of the step this entry is about: an architecture diagram node (`data-target` on it), a map layer (the layer's id),
   * or a panel figure (a `HoodMark` with this id). Without it the entry is the step-level view that U opens. Entries with the same
   * target are one component's; the first of them carries the card (`headline`, `sentence`, `side`, `facts`, `tab`, `docs`, `icon`).
   */
  target?: string;
  /** What the component is called in the drawer's tabs: up to 3 words. */
  tab?: string;
  headline?: string;
  sentence?: string;
  side?: "databricks" | "geobrix";
  facts?: { v: string; l: string; size?: string }[];
  docs?: string;
  icon?: string;
  /** Functions this code calls that are not in its shown range (a name the manifest or config/product_functions.json knows); the rest are read from the code. */
  functions?: string[];
  file: string;
  start: string;
  end?: string;
  /** With `end`, keep the line `start` matches as the first line of the snippet (otherwise the snippet is the lines between). */
  inclusive?: boolean;
  lang: string;
}

/** The close views of a step: its `zoom_in`, one or several. */
export const zoomIns = (step: Pick<Step, "zoom_in">): View[] => (step.zoom_in === undefined ? [] : Array.isArray(step.zoom_in) ? step.zoom_in : [step.zoom_in]);

/** The step's short name as the viewer reads it: its label, or its title where a step has none (a test fixture, the optional private step). */
export const labelOf = (step: Pick<Step, "label" | "title">): string => step.label ?? step.title;

export interface Callout {
  text: string;
  /** [west, south, east, north] of what the note is about. */
  box: [number, number, number, number];
}

/** One choice of a layer switch: a button that shows one layer (its `layer` may name the flight with `{year}`). */
export interface SwitchOption {
  id: string;
  label: string;
  layer: string;
}

/** A switch on the map between layers of one kind (true colour, false-colour infrared, NDVI): one is shown, the others are hidden, and a choice whose tiles are not made yet says it is building. */
export interface LayerSwitch {
  label: string;
  options: SwitchOption[];
  /** The flights a `{year}` stands for, oldest first; the switch then has a second row of buttons for them. */
  years?: number[];
  /** The option and the flight it starts on. */
  start: { option: string; year?: number };
}

export interface Step {
  id: string;
  kind: StepKind;
  title: string;
  /**
   * What the step is called in 1 to 3 words (24 characters at most), unique in its topic: the footer, the caption, the Tailor dialog and the link
   * (`#<topic>/<label>`, in link form) name the step by it; `title` stays the heading. acts.yaml must give one; optional here for test fixtures.
   */
  label?: string;
  explainer?: string;
  diagram?: string;
  reveals?: number;
  /** The stage an architecture step opens at (0, the base, by default): the first stage arrows and the step's dot show, and the one Back from the next step's first stage... returns to. Stages before it are not visited. */
  reveal_start?: number;
  view?: View;
  layers?: string[];
  /** The figures the step's card or panel already shows (keys of content/answers.yaml): the Agent dock does not suggest a question that asks only for them. */
  answers?: string[];
  /**
   * A closer view the talk goes to from `view` (a zoom-in to the part worth reading). The camera starts at `view`; this is where the presenter then looks, so the
   * tiles of a recorded run must cover it. Tests keep a tile window that covers it, with a margin, at every stage size. A list is one close view for each place the talk goes to.
   */
  zoom_in?: View | View[];
  /** Layers the step does not draw, that its questions turn on (the Agent adds them when a question names them): a recorded run must find their tiles at the step's views, so the fixture cut keeps them. */
  asks_for?: string[];
  /** A note on the map: the text beside a box that is outlined once as the step opens (the notches of the survey grid, say). */
  callout?: Callout;
  /** A switch between layers of one kind, over the map (true colour, false-colour infrared and NDVI; Lease A's local relief alone or over the photo). */
  switch?: LayerSwitch;
  panel?: string;
  over_map?: boolean;
  /** `wide`: the panel uses the whole stage, two columns, with a compact heading (the engines and the agent). */
  layout?: "wide";
  drawer?: DrawerSource[];
  /** The step has the two-lease switch: while it is in view the camera frames the chosen AOI, whatever `view` says. */
  aoi_switch?: boolean;
  /** The lease the step is about: entering it chooses that lease on the switch (hero is Lease A, escarpment Lease B). */
  lease?: "hero" | "escarpment";
  /** A step the presenter can pass over quickly: lighter in the footer, and skipped by the arrows while Skim is on. */
  skim?: boolean;
  /** Functions the step calls that are in none of its drawer's ranges (the rest are read from the code the drawer shows). */
  functions?: string[];
  /** Layers of the step drawn as an outline only: their fill is not drawn, so what is under them shows (the new pads over the relief of the local-relief step). */
  outline_only?: string[];
  /** Raster layers the step draws quietly, at a fraction of their opacity: the ground the point of the step stands on (the Agent's answer over the basin's relief). */
  quiet?: string[];
  /** The layers that are the point of the step: the legend lists them first, under "The point of this step". */
  story?: string[];
  /** The layers that are the ground the step stands on: the legend lists them last, under "Context". A layer the step names in neither list is supporting. */
  context?: string[];
  /** Layers the step draws but opens with switched off in the legend (a supporting layer that hides the point): the presenter can switch them on, and the step opens with them off again. Never a `story` layer. */
  off?: string[];
  /** The honest time to land the step, in seconds. The act script must give one; the critical path and the act's minutes come from it. */
  seconds?: number;
}

export interface Act {
  id: string;
  title: string;
  /** Derived from the steps (the full run, to the nearest minute); not written in the act script. */
  minutes?: number;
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

/** A question the presenter can click to ask the agent (content/explainers.yaml, `agent-genie.questions`). */
export interface AgentQuestion {
  id: string;
  /** The chip: a few words. */
  label: string;
  /** What Genie is asked. */
  text: string;
  /** What the answer shows, for the presenter's list. */
  shows: string;
  /** About how long the answer takes: `35-45 s`, `about 1.5 min`. */
  typical: string;
  /** A slow question carries its time on the chip. */
  slow?: boolean;
  /** The id of the question whose conversation this one continues: the chip is off until that question has been asked. */
  follows?: string;
  /** `scale`: the question reads the scale tables, so the chip shows only where the scale tier is built. */
  tier?: "scale";
  /** `gauges`: the question reads the gauges' telemetry, so its chip carries "live gauges" and is off until the workspace has gauge readings. */
  needs?: "gauges";
  /** The map layers the question is about (keys of the map's layers): the Suggestions list ranks it by how many of them the step in view draws. */
  layers?: string[];
  /** The layers among `layers` the question needs on the map: off the Genie step it is offered only where the step draws all of them (default: all of `layers`). */
  requires?: string[];
  /** The figures the question asks for (keys of content/answers.yaml where a step shows one): a step that already shows all of them does not offer it. */
  figures?: string[];
}

export interface Explainer {
  kicker?: string;
  headline: string;
  lead: string;
  /** Why each engine does its job, by engine id (`dbsql`, `rt`, `lakebase`): the engine panel shows them. */
  why?: Record<string, string>;
  /** The id of the question the Agent dock starts with: its text is what the box holds. A list is read in order and the first question whose chip shows is the start, so `[q1, q12, q3]` starts with the gauge question where the workspace has gauge readings, the scale question where the scale tier is built, and q3 elsewhere. */
  start?: string | string[];
  /** A second question the presenter can click to put in the box, and a note on what its answer should be. `{lease}` in the prompt is the name of the lease on the switch. */
  followup?: { label: string; prompt: string; note: string };
  /** The questions the Agent dock offers as chips. */
  questions?: AgentQuestion[];
  /** The ids of the questions that fill the Suggestions list on a map none of them is about, strongest first. */
  general?: string[];
  claims?: Claim[];
  /** The scenario step's text: the example, the two areas, the one line on other businesses, and a line for each act after this one (each jumps to it). */
  scenario?: { example: string; areas: string; pattern: string; shows: { act: string; text: string; sides: ("databricks" | "geobrix")[] }[] };
  /** The step's own card in the under-the-hood drawer (see hoodCard.ts). */
  hood?: { headline: string; sentence: string; side: "databricks" | "geobrix"; facts: { v: string; l: string; size?: string }[]; docs?: string; icon?: string };
}

export type Explainers = Record<string, Explainer>;

export interface RunnerState {
  act: string;
  step: number;
  reveal: number;
  requestId: number;
}
