// The eight classes of asset a screened cell can hold: one point for each. The source of truth is the `classed` step of
// `examples/notebooks/strata/lakeflow/serving/scale_screening.sql`; `sql` here is the same condition, word for word, and a test reads the file and fails when the two differ.

/** What a cell row (or a cell of the map) carries of the counts. A column the query did not read is absent: the class is then unknown, not absent. */
export type ClassCounts = Partial<Record<"wells_active" | "wells_permitted" | "pipelines" | "pipeline_km" | "storage_tanks" | "powerline_km" | "buildings" | "roads_km" | "leases" | "blm_leases" | "glo_leases", number | string | null | undefined>>;

export interface ScreeningClass {
  id: string;
  /** The name on the screen. */
  label: string;
  /** The condition in the sum of `classes_hit` in scale_screening.sql, as written there. */
  sql: string;
  /** Whether the cell holds it: true or false, or null when a column it reads was not read (a recording from before the column). */
  has(c: ClassCounts): boolean | null;
  /** The count that says why the cell has it, for the tooltip. */
  detail(c: ClassCounts): string;
}

const n = (v: unknown): number | null => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? null : Number(v));
const int = (v: number) => v.toLocaleString("en-US");
const km = (v: number) => `${v < 10 ? v.toFixed(1) : Math.round(v)} km`;
/** `> 0` of one column. */
const positive = (v: unknown): boolean | null => {
  const x = n(v);
  return x === null ? null : x > 0;
};

export const SCREENING_CLASSES: readonly ScreeningClass[] = [
  { id: "wells_active", label: "Active wells", sql: "wells_active > 0", has: (c) => positive(c.wells_active), detail: (c) => int(n(c.wells_active) ?? 0) },
  { id: "wells_permitted", label: "Permitted wells", sql: "wells_permitted > 0", has: (c) => positive(c.wells_permitted), detail: (c) => int(n(c.wells_permitted) ?? 0) },
  // The table counts the pipeline segments; a row that carries only the length (the best-ten list) says the same by it.
  { id: "pipelines", label: "Pipelines", sql: "pipelines > 0", has: (c) => positive(c.pipelines) ?? positive(c.pipeline_km), detail: (c) => (n(c.pipeline_km) !== null ? km(n(c.pipeline_km) as number) : int(n(c.pipelines) ?? 0)) },
  { id: "storage_tanks", label: "Storage tanks", sql: "storage_tanks > 0", has: (c) => positive(c.storage_tanks), detail: (c) => int(n(c.storage_tanks) ?? 0) },
  { id: "powerline_km", label: "Power lines", sql: "powerline_km > 0", has: (c) => positive(c.powerline_km), detail: (c) => km(n(c.powerline_km) ?? 0) },
  { id: "buildings", label: "Buildings", sql: "buildings > 0", has: (c) => positive(c.buildings), detail: (c) => int(n(c.buildings) ?? 0) },
  { id: "roads_km", label: "Roads", sql: "roads_km > 0", has: (c) => positive(c.roads_km), detail: (c) => km(n(c.roads_km) ?? 0) },
  {
    id: "leases",
    label: "Leases (BLM or GLO)",
    sql: "blm_leases + glo_leases > 0",
    // a row carries the two counts (the best-ten list) or their sum (the cells)
    has: (c) => {
      const sum = positive(c.leases);
      if (sum !== null) return sum;
      const b = positive(c.blm_leases);
      const g = positive(c.glo_leases);
      return b || g ? true : b === null || g === null ? null : false;
    },
    detail: (c) => (n(c.leases) !== null ? int(n(c.leases) as number) : [n(c.blm_leases) ? `${int(n(c.blm_leases) as number)} BLM` : "", n(c.glo_leases) ? `${int(n(c.glo_leases) as number)} GLO` : ""].filter(Boolean).join(", ")),
  },
];

/** The names in the order of the legend, tooltip and rows. */
export const SCREENING_CLASS_NAMES: readonly string[] = SCREENING_CLASSES.map((c) => c.label);

/** How many of the eight a cell holds by its counts, or null when any class is unknown. It equals `classes_hit` of the row. */
export function countClasses(c: ClassCounts): number | null {
  let k = 0;
  for (const cls of SCREENING_CLASSES) {
    const h = cls.has(c);
    if (h === null) return null;
    if (h) k += 1;
  }
  return k;
}

/** The eight names in a line, for the legend note and the words of a step. */
const lower = (s: string): string => s.charAt(0).toLowerCase() + s.slice(1);
export const CLASSES_IN_WORDS = `${SCREENING_CLASS_NAMES.slice(0, -1).map(lower).join(", ")} and ${lower(SCREENING_CLASS_NAMES[SCREENING_CLASS_NAMES.length - 1])}`;
