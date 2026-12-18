// "Under the hood", per component. A step's drawer entries in content/acts.yaml may name a `target`: a component of the step with
// code behind it (a diagram node, a map layer, a panel figure). Each such component gets a small marker that opens the drawer at
// its entry. No entry, no marker. Adding a component's entry is a change to the YAML alone, when the component is already
// tagged: a diagram node carries `data-target="<id>"`, a map layer is its layer id, a panel figure renders `<HoodMark id="<id>" />`.
import { createContext, useContext, type ReactNode } from "react";
import type { HoodCard } from "./hoodCard";
import { sourceKey, type FnChip, type SourceEntry } from "./sources";
import type { DrawerSource, Step } from "./types";

export interface HoodComponent {
  id: string;
  /** The component's headline: the marker's name and the drawer's title. */
  label: string;
  /** The short name on the drawer's tab. */
  tab: string;
  card: HoodCard;
}

/** The card an entry carries, when it carries a whole one. */
function cardOfEntry(d: DrawerSource): HoodCard | null {
  if (!d.headline || !d.sentence || !d.side || !d.facts) return null;
  return { headline: d.headline, sentence: d.sentence, side: d.side, facts: d.facts, docs: d.docs, icon: d.icon as HoodCard["icon"] };
}

/** The components of a step that have an entry, in the order the script first names them. */
export function componentsOf(step: Pick<Step, "drawer"> | undefined): HoodComponent[] {
  const seen = new Map<string, HoodComponent>();
  for (const d of step?.drawer ?? []) {
    if (!d.target || seen.has(d.target)) continue;
    const card = cardOfEntry(d);
    seen.set(d.target, { id: d.target, label: card?.headline ?? d.target, tab: d.tab ?? card?.headline ?? d.target, card: card ?? { headline: d.target, sentence: "", side: "databricks", facts: [] } });
  }
  return [...seen.values()];
}

/** The entries of one component, or with no target the step-level ones (those with none). */
export function entriesFor(step: Pick<Step, "drawer"> | undefined, target: string | null): DrawerSource[] {
  return (step?.drawer ?? []).filter((d) => (target === null ? d.target === undefined : d.target === target));
}

/**
 * The functions a step or one of its components calls: read from the code its entries show, then the names an entry or the step adds by hand. The overview
 * ("This step", `target` null) is the whole step: every entry's, the tabs' too.
 */
export function functionNamesFor(step: Pick<Step, "drawer" | "functions"> | undefined, target: string | null, sources: Record<string, SourceEntry>): string[] {
  const entries = (step?.drawer ?? []).filter((d) => target === null || d.target === target);
  const names = [...entries.flatMap((d) => [...(sources[sourceKey(d)]?.functions ?? []), ...(d.functions ?? [])]), ...(target === null ? (step?.functions ?? []) : [])];
  return [...new Set(names)];
}

/** The chips of those names, in order; a name with no chip is left out (the content tests fail a name the index does not know). */
export const chipsFor = (names: string[], index: Record<string, FnChip>): FnChip[] => names.flatMap((n) => (index[n] ? [index[n]] : []));

export const markerLabel = (label: string): string => `Under the hood: ${label}`;

export interface Hood {
  /** Whether the step has an entry for this component. */
  has(id: string): boolean;
  label(id: string): string | undefined;
  /** Opens the drawer at a component's entry; with none, at the step. */
  open(id?: string): void;
}

const NONE: Hood = { has: () => false, label: () => undefined, open: () => undefined };
export const HoodCtx = createContext<Hood>(NONE);
export const useHood = (): Hood => useContext(HoodCtx);

export function makeHood(step: Pick<Step, "drawer"> | undefined, open: (id?: string) => void): Hood {
  const labels = new Map(componentsOf(step).map((c) => [c.id, c.label]));
  return { has: (id) => labels.has(id), label: (id) => labels.get(id), open };
}

/** The glyph on a marker: code brackets. */
export function CodeGlyph() {
  return (
    <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true" focusable="false">
      <path d="M5.5 4.5 2 8l3.5 3.5M10.5 4.5 14 8l-3.5 3.5M9 3.5 7 12.5" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

/**
 * The marker of a component: a real button with a 24 px target and a 22 px drawn chip, there only where the step has an entry for
 * `id`. It is out of sight until its component is hovered or focused (see `.hood-mark` in hub.css), and always on in the diagrams.
 */
export function HoodMark({ id, className = "", style }: { id: string; className?: string; style?: React.CSSProperties }): ReactNode {
  const hood = useHood();
  if (!hood.has(id)) return null;
  const label = hood.label(id) ?? id;
  return (
    <button type="button" className={`hood-mark ${className}`.trim()} style={style} data-target-of={id} aria-label={markerLabel(label)} title={markerLabel(label)} onClick={() => hood.open(id)}>
      <CodeGlyph />
    </button>
  );
}

/** Whether the drawer has anything for a step as a whole or for any component of it. */
export function hasHood(step: Pick<Step, "drawer"> | undefined, claims: number, notes: number): boolean {
  return (step?.drawer?.length ?? 0) > 0 || claims > 0 || notes > 0;
}
