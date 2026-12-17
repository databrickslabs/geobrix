// The layers the legend's + Layers panel offers. The legend's own switches stay the step's curated list; this catalog is every layer the map can draw on its own,
// grouped by subject, each with a line for where its data lies when that is only part of the basin. A layer that cannot draw outside its step's machinery is in
// NOT_OFFERED with the reason, and a test holds every layer of LAYER_DEFS to being in one or the other.
import { SUBJECTS } from "../agent/fit";
import { FOCUS_FROM_ZOOM, LAYER_DEFS, LAYER_LABELS } from "./layers";

export interface AddableLayer {
  id: string;
  /** Where the layer's data lies when it is not the whole basin ("Lease A only"); empty for a layer that covers it. */
  note?: string;
  /** Layers that go on the map with this one, as a step's own do (the photo of the two lease windows and the photo of the two counties are one switch). */
  also?: string[];
  /** The one lease whose area the data covers (an id of the data, `hero` or `escarpment`): the Genie Agent does not add it to a step about the other lease. */
  only?: "hero" | "escarpment";
}

export interface AddableGroup {
  title: string;
  layers: AddableLayer[];
}

const COUNTIES = "the two counties";
const LEASE_A = "Lease A only";
const LEASES = "Leases A and B only";
const SCALE = "the scale tier";
const EMIT = "where EMIT has plumes";

/**
 * The groups, in the order the panel lists them. The notes are read from the tile builders (`lakeflow/tiles`): the `*_aoi_s` tilesets are the scale tier over Loving
 * and Ward counties (Lease B lies inside them, Lease A across the state line does not wholly); the NAIP vintages, the false-colour and NDVI pictures cover the pad
 * window of Lease A and the window of Lease B; the true-colour timelapse (`naip_lease_a_<year>`) and the local relief are Lease A's; the viewshed is the proposed pad
 * on Lease B; the methane layers are where the EMIT plumes were landed. The basin layers (`vector_basin`, the hillshade, the slope, the contours) cover it all.
 */
export const ADDABLE_GROUPS: AddableGroup[] = [
  { title: "Infrastructure", layers: [{ id: "wells" }, { id: "pipelines" }, { id: "roads" }] },
  { title: "Land and ownership", layers: [{ id: "surface" }] },
  { title: "Water", layers: [{ id: "watersheds" }] },
  {
    title: "Terrain and relief",
    layers: [
      { id: "relief_basin" },
      { id: "relief", note: "the basin; from zoom 12 near the leases only" },
      { id: "relief_aoi_s", note: `${COUNTIES}, from zoom 12` },
      { id: "hillshade" },
      { id: "slope" },
      { id: "slope_aoi_s", note: `${COUNTIES}, from zoom 12` },
      { id: "isobands" },
      { id: "contours" },
      { id: "viewshed", note: "Lease B only; draws its pad and the ring round it", only: "escarpment" },
    ],
  },
  {
    title: "Imagery and bands",
    layers: [
      { id: "imagery", note: `the two lease windows and ${COUNTIES}`, also: ["imagery_aoi_s"] },
      ...[2012, 2014, 2016, 2018, 2020, 2022, 2024].map((y): AddableLayer => ({ id: `rgb_${y}`, note: LEASE_A, only: "hero" })),
      { id: "cir_2012", note: LEASES },
      { id: "cir_2024", note: LEASES },
      { id: "ndvi_2012", note: LEASES },
      { id: "ndvi_2024", note: LEASES },
      { id: "lrm", note: `${LEASE_A}, from zoom 14`, only: "hero" },
      { id: "lrm_naip", note: `${LEASE_A}, from zoom 14`, only: "hero" },
    ],
  },
  { title: "Change", layers: [{ id: "change", note: LEASES }, { id: "change_aoi_s", note: COUNTIES }] },
  { title: "Methane", layers: [{ id: "emit_ch4", note: EMIT }, { id: "emit_plumes", note: EMIT }, { id: "emit_assets", note: `${EMIT}, within 1 km of the strongest` }] },
  { title: "Telemetry", layers: [{ id: "gauges", note: "the latest readings" }] },
  { title: "Screening and scale", layers: [{ id: "screening", note: SCALE }, { id: "counties", note: SCALE }] },
];

export const ADDABLE: AddableLayer[] = ADDABLE_GROUPS.flatMap((g) => g.layers);

/** The layers the panel does not offer, each with why: it cannot draw outside what its step does around it, or it is one of another layer's pieces. */
export const NOT_OFFERED: Record<string, string> = {
  terrain: "The 3D terrain is a lift of the ground, not a layer: the elevation tiles have no visible layer of their own, and it needs the step's tilted camera.",
  naip2012: "The older flight is drawn by a second map under the swipe's handle, which only the step that has the handle makes.",
  viewshed_pad: "The pad and the ring round it are drawn with the viewshed, and come on the map and into the legend with it.",
  answer: "The Genie Agent's answer is the dock's own temporary layer: it goes on the map when Genie answers, and the legend's x takes it off.",
  wells_dim: "The dimmed wells are the methane step's quiet variant of the wells; the panel offers the wells.",
  pipelines_dim: "The quiet pipelines are the Genie step's variant of the pipelines; the panel offers the pipelines.",
  lease_wells: "The wells of the lease are the wells cut to the area of a lease step; the panel offers the wells of the basin.",
  imagery_aoi_s: "The photo of the two counties goes with the imagery, as it does on a step, and is one switch with it.",
  scale_change: "The counties' change dots only lead into the tiles of the new ground over the two counties, which the panel offers; the counties come as their own layer.",
  leases: "The deck draws the outlines of both leases and their names on every map: the layer only gives a step a switch for them.",
};

/** The 3D terrain's deck overlay is off (it breaks on a lifted camera), so the layers drawn on it have nothing to draw with there. */
export const TERRAIN_NOTE = "Not drawn over the 3D terrain";

/** The note of a layer the step does not read. */
export const UNREAD_NOTE = "Not read on this step";

/** Layers drawn by the deck (points, cells, or a part of their own): off with it over the 3D terrain. */
export const deckOnly = (id: string): boolean => {
  const k = LAYER_DEFS[id]?.kind;
  return k === "points" || k === "cells" || k === "none";
};

/** The layers an added choice puts on the map: itself and what goes with it. */
export function expandAdded(added: readonly string[]): string[] {
  const out: string[] = [];
  for (const id of added) for (const x of [id, ...(ADDABLE.find((l) => l.id === id)?.also ?? [])]) if (!out.includes(x)) out.push(x);
  return out;
}

/** What the loader found: the tilesets the Volume holds, and the data of the layers that are not tiles. */
export interface Found {
  cells?: readonly unknown[];
  scaleChange?: unknown;
  plumeAssets?: unknown;
}

/** The offered layers whose data is there: a tile layer by its archive (as the legend decides "building"), a data layer by its rows (as MapStage's `hasData`). */
export function availableIds(tilesets: Record<string, unknown>, found: Found): Set<string> {
  const out = new Set<string>();
  for (const { id } of ADDABLE) {
    const d = LAYER_DEFS[id];
    const there = d.tileset ? !!tilesets[d.tileset] : d.kind === "cells" ? !!found.cells && found.cells.length > 0 : d.kind === "points" ? !!found.scaleChange : d.kind === "assets" ? !!found.plumeAssets : true;
    if (there) out.add(id);
  }
  return out;
}

/** The layers a step draws in place of a layer of the catalog: the panel lists the catalog's layer, checked, with this note. */
export const VARIANTS: Record<string, { base: string; note: string }> = {
  wells_dim: { base: "wells", note: "dimmed on this step" },
  lease_wells: { base: "wells", note: "this lease's" },
  pipelines_dim: { base: "pipelines", note: "dimmed on this step" },
};

/** The step's variant of a catalog layer, if the step draws one. */
const variantOf = (base: string, own: readonly string[]): string | undefined => own.find((o) => VARIANTS[o]?.base === base);

export interface PanelRow {
  id: string;
  label: string;
  note?: string;
  /** On the map and not switched off in the legend. */
  checked: boolean;
  /** The step draws it: its switch is the legend's. */
  own: boolean;
  /** It was added here. */
  added: boolean;
  /** Why it cannot be switched on here. */
  disabled?: string;
}

export interface PanelGroup {
  title: string;
  rows: PanelRow[];
}

export interface PanelInput {
  /** The layers the step draws and shows (its own, less its switch's other choices). */
  own: readonly string[];
  /** The legend's hidden state: the one place a step's layer is switched off. */
  hidden: readonly string[];
  /** The layers added with the panel. */
  added: readonly string[];
  /** The offered layers whose data is there; null while it is not known (all are listed). */
  available: ReadonlySet<string> | null;
  /** The step lifts the ground: the deck is off. */
  terrain: boolean;
  /** Layers this step cannot read (the gauges, where the engines' burst is measured): listed, and off. */
  unavailable?: readonly string[];
}

/** A legend title as a row's name: the legend writes `roads` and `slope > 10%` in lower case. */
export const rowLabel = (id: string): string => {
  const t = LAYER_LABELS[id] ?? id;
  return t.charAt(0).toUpperCase() + t.slice(1);
};

/** What a check on a row changes: layers to hide in the legend, show again, drop from the added ones, and add. */
export interface RowChoice {
  hide: string[];
  show: string[];
  drop: string[];
  add: string[];
}

/**
 * A check on a row. A step's own layer is its legend switch. Where the step draws a variant of the row's layer, the variant is that switch: unchecking hides it (and drops wells
 * added beside it), checking brings the step's variant back. Another layer is added, switched off and on again in the legend, and dropped.
 */
export function chooseRow(id: string, s: { own: readonly string[]; hidden: readonly string[]; added: readonly string[] }): RowChoice {
  const none: RowChoice = { hide: [], show: [], drop: [], add: [] };
  const variant = variantOf(id, s.own);
  const target = variant ?? (s.own.includes(id) ? id : undefined);
  if (target) {
    const added = s.added.includes(id) && !s.hidden.includes(id);
    const shown = !s.hidden.includes(target) || added;
    if (shown) return { ...none, hide: s.hidden.includes(target) ? [] : [target], drop: s.added.includes(id) ? [id] : [] };
    return { ...none, show: [target] };
  }
  if (!s.added.includes(id)) return { ...none, add: [id] };
  return s.hidden.includes(id) ? { ...none, show: [id] } : { ...none, drop: [id] };
}

/** The panel's groups: every layer the step draws or has had added, and the rest that have data here; a group with none is left out. */
export function panelGroups(i: PanelInput): PanelGroup[] {
  return ADDABLE_GROUPS.map((g) => ({
    title: g.title,
    rows: g.layers.flatMap((l): PanelRow[] => {
      // A step's variant (the dimmed wells, the wells of the lease) is its draw of the catalog's layer: the row is the step's own and is checked while the variant is shown.
      const variant = variantOf(l.id, i.own);
      const own = i.own.includes(l.id) || !!variant;
      const added = i.added.includes(l.id);
      if (!own && !added && i.available && !i.available.has(l.id)) return [];
      const shown = (own && !i.hidden.includes(variant ?? l.id)) || (added && !i.hidden.includes(l.id));
      const note = variant ? VARIANTS[variant].note : l.note;
      return [
        {
          id: l.id,
          label: rowLabel(l.id),
          ...(note ? { note } : {}),
          checked: shown,
          own,
          added,
          ...(!own && !added && i.unavailable?.includes(l.id) ? { disabled: UNREAD_NOTE } : i.terrain && !own && deckOnly(l.id) ? { disabled: TERRAIN_NOTE } : {}),
        },
      ];
    }),
  })).filter((g) => g.rows.length > 0);
}

// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// What a question of the Genie Agent turns on: the layers its subjects (and its answer) need that are not on the map.

/** The layer of the catalog that stands for each subject a question can name (content/subjects.json `words`); the two leases are places, not layers. */
export const SUBJECT_LAYER: Record<string, string> = {
  change: "change",
  wells: "wells",
  pipelines: "pipelines",
  roads: "roads",
  slope: "slope",
  relief: "relief_basin",
  imagery: "imagery",
  gauges: "gauges",
  watersheds: "watersheds",
  surface: "surface",
  emit: "emit_plumes",
  viewshed: "viewshed",
  screening: "screening",
  counties: "counties",
};

/**
 * The family a layer counts in for a question's subject: the questions' own (`families` of the subjects' table), the dimmed wells of the Genie step standing for the wells.
 * The quiet pipelines of that step do not stand for the pipelines: a question about them draws the pipelines at full strength.
 */
const familyOf = (id: string): string => (id === "pipelines_dim" ? id : (SUBJECTS.families[id] ?? id));
/** The family a layer counts in for an answer's ids: the dimmed wells have no ids to focus, so the answer brings the wells over them. */
const strictFamilyOf = (id: string): string => (id === "wells_dim" ? id : familyOf(id));

export interface PlanInput {
  /** The subjects a question names (the keys of `SUBJECT_LAYER`). */
  tags: readonly string[];
  /** Layers of the catalog the answer needs (the ids it carries). */
  layers: readonly string[];
  /** The layers the step draws and shows (its own, less its switch's other choices), and those added. */
  own: readonly string[];
  added: readonly string[];
  /** The legend's hidden state. */
  hidden: readonly string[];
  /** The step's lease (`hero`, `escarpment`, or `both` where the presenter switches it); none for the basin. */
  lease?: string;
  terrain: boolean;
  unavailable: readonly string[];
  /** The map's zoom: an answer's layer that tells its features apart only from a closer zoom is not added from further out (its places are drawn instead). */
  zoom?: number;
}

export interface Plan {
  /** Layers on the map that are switched off in the legend: switched back on. */
  show: string[];
  /** Layers of the catalog that are not: added. */
  add: string[];
  /** Layers wanted that cannot be drawn here, with why (said to the presenter). */
  skipped: { id: string; why: string }[];
}

/**
 * What to turn on for a question or an answer. A subject the map already shows (any layer of its family, as the questions' tags count them) needs nothing; one the step or
 * an earlier choice has on the map but switched off is switched on again; else its layer is added, unless its data does not cover the step's lease, the step cannot read it,
 * or it is drawn on the deck over the 3D terrain (said, not added). An answer's layer is counted the same way, with the dimmed wells not standing for the wells.
 */
export function planNeeds(i: PlanInput): Plan {
  const present = [...i.own, ...i.added];
  const shown = present.filter((l) => !i.hidden.includes(l));
  const out: Plan = { show: [], add: [], skipped: [] };
  const want = (id: string, family: (l: string) => string, answer: boolean) => {
    const fam = family(id);
    // The layer itself is on the map and switched off: on again, though another layer of its family (the wells of the lease) is shown.
    if (present.includes(id) && i.hidden.includes(id)) {
      if (!out.show.includes(id)) out.show.push(id);
      return;
    }
    if (shown.some((l) => family(l) === fam)) return;
    const off = present.find((l) => family(l) === fam && i.hidden.includes(l));
    if (off) {
      if (!out.show.includes(off)) out.show.push(off);
      return;
    }
    const only = ADDABLE.find((l) => l.id === id)?.only;
    if (only && (i.lease === "hero" || i.lease === "escarpment") && i.lease !== only) return;
    if (i.unavailable.includes(id)) return;
    if (answer && i.zoom !== undefined && i.zoom < (FOCUS_FROM_ZOOM[id] ?? 0)) return;
    if (i.terrain && deckOnly(id)) {
      if (!out.skipped.some((k) => k.id === id)) out.skipped.push({ id, why: TERRAIN_NOTE });
      return;
    }
    if (!out.add.includes(id)) out.add.push(id);
  };
  for (const id of new Set(i.tags.flatMap((t) => (SUBJECT_LAYER[t] ? [SUBJECT_LAYER[t]] : [])))) want(id, familyOf, false);
  for (const id of new Set(i.layers)) want(id, strictFamilyOf, true);
  return out;
}
