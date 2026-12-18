// The places of an answer: where the rows of what the Agent returned are on the ground, read from the answer's own columns.
//
// Genie writes its own SQL, so the columns differ from one run to the next; nothing here is keyed to a question. A result's rows are placed by the first
// role its columns carry, in this order: a geometry (a GEOMETRY column, or text in WKT, EWKT or GeoJSON), `lon` and `lat`, a box (`west`, `south`, `east`,
// `north`), a screened cell (`cell_id`), and last an id the app knows (a new pad, a HUC-12 watershed, a gauge, a lease), looked up in `places.json`.
// An answer with several statements is placed from the first statement that has places. Nothing is drawn for an answer that has none (a count, a ranking by a name).
import { AOIS, AOI_NAMES } from "../aoi";
import type { GenieAnswer, GenieResult } from "../queries/genie";
import { cellBox } from "./cells";
import lookups from "./places.json";

/** What a row was placed by. */
export type PlaceRole = "geometry" | "lonlat" | "box" | "cell" | "pad" | "gauge" | "huc12" | "lease";
export type Bounds = [number, number, number, number];

/** The GeoJSON this module makes, written out so no type package is needed. */
export type Geometry =
  | { type: "Point"; coordinates: [number, number] }
  | { type: "MultiPoint"; coordinates: [number, number][] }
  | { type: "LineString"; coordinates: [number, number][] }
  | { type: "MultiLineString"; coordinates: [number, number][][] }
  | { type: "Polygon"; coordinates: [number, number][][] }
  | { type: "MultiPolygon"; coordinates: [number, number][][][] };

export interface PlaceProperties {
  /** The row of the result this feature is. */
  row: number;
  /** What the row is called: its id, or its first text value. */
  title: string;
  /** Up to three of its other values, for the tooltip. */
  facts: [string, string][];
}

export interface PlaceFeature {
  type: "Feature";
  geometry: Geometry;
  properties: PlaceProperties;
}

export interface Places {
  role: PlaceRole;
  /** The statement the places are read from (0 is the first), and how many statements the answer has. */
  result: number;
  results: number;
  features: PlaceFeature[];
  /** Rows of that statement, and how many of them have a place on the map. */
  rows: number;
  placed: number;
  /** What the map draws: dots, and outlines of areas. */
  shapes: ("point" | "outline")[];
  bounds: Bounds;
  /** The statement was cut (Genie sent fewer rows than it produced), and how many it produced. */
  truncated: boolean;
  totalRows?: number;
}

/** A geometry column is drawn as outlines when it is this few rows and this many vertices; past either the areas are drawn as a dot at their centre. */
export const OUTLINE_MAX_ROWS = 60;
export const OUTLINE_MAX_VERTICES = 20000;
/** Boxes and cells have four corners each, so more of them are drawn as areas. */
export const BOX_MAX_ROWS = 600;
/** The most places one answer puts on the map. */
export const MAX_FEATURES = 5000;

// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// Geometry in text

type Tuple = number[];
type Group = (Tuple | Group)[];

/** Reads one parenthesized group of a WKT body into nested arrays of numbers; null when it is not well formed. */
function group(s: string, at: { p: number }): Group | null {
  if (s[at.p] !== "(") return null;
  at.p++;
  const items: Group = [];
  for (;;) {
    while (s[at.p] === " ") at.p++;
    if (s[at.p] === "(") {
      const g = group(s, at);
      if (!g) return null;
      items.push(g);
    } else {
      let q = at.p;
      while (q < s.length && s[q] !== "," && s[q] !== ")") q++;
      const text = s.slice(at.p, q).trim();
      if (text) {
        const nums = text.split(/\s+/).map(Number);
        if (nums.length < 2 || nums.some((n) => !Number.isFinite(n))) return null;
        items.push(nums);
      }
      at.p = q;
    }
    while (s[at.p] === " ") at.p++;
    if (s[at.p] === ",") {
      at.p++;
      continue;
    }
    if (s[at.p] === ")") {
      at.p++;
      return items;
    }
    return null;
  }
}

const isTuple = (x: Tuple | Group): x is Tuple => typeof x[0] === "number";
const xy = (t: Tuple): [number, number] => [t[0], t[1]];
const tuples = (g: Group): [number, number][] | null => (g.every(isTuple) ? (g as Tuple[]).map(xy) : null);
const groups = (g: Group): Group[] | null => (g.every((x) => !isTuple(x)) ? (g as Group[]) : null);

/** A geometry from WKT or EWKT (`SRID=4326;POLYGON((...))`); Z and M values are dropped. Null when the text is not one of the seven simple types. */
export function parseWkt(text: string): Geometry | null {
  const s = text.trim().replace(/^SRID=\d+;/i, "");
  const m = /^(POINT|MULTIPOINT|LINESTRING|MULTILINESTRING|POLYGON|MULTIPOLYGON)\s*(?:ZM|Z|M)?\s*(\(.*\))\s*$/is.exec(s);
  if (!m) return null;
  const g = group(m[2], { p: 0 });
  if (!g) return null;
  switch (m[1].toUpperCase()) {
    case "POINT": {
      const t = g[0];
      return t && isTuple(t) ? { type: "Point", coordinates: xy(t) } : null;
    }
    case "MULTIPOINT": {
      // `MULTIPOINT((1 2),(3 4))` and `MULTIPOINT(1 2, 3 4)` are both written.
      const flat = g.flatMap((x) => (isTuple(x) ? [x] : (x as Group).filter(isTuple)));
      return flat.length ? { type: "MultiPoint", coordinates: flat.map(xy) } : null;
    }
    case "LINESTRING": {
      const c = tuples(g);
      return c && c.length >= 2 ? { type: "LineString", coordinates: c } : null;
    }
    case "MULTILINESTRING": {
      const gs = groups(g)?.map(tuples);
      return gs && gs.length && gs.every((x) => x && x.length >= 2) ? { type: "MultiLineString", coordinates: gs as [number, number][][] } : null;
    }
    case "POLYGON": {
      const rings = groups(g)?.map(tuples);
      return rings && rings.length && rings.every((r) => r && r.length >= 4) ? { type: "Polygon", coordinates: rings as [number, number][][] } : null;
    }
    default: {
      const polys = groups(g)?.map((p) => groups(p)?.map(tuples));
      return polys && polys.length && polys.every((p) => p && p.length && p.every((r) => r && r.length >= 4)) ? { type: "MultiPolygon", coordinates: polys as [number, number][][][] } : null;
    }
  }
}

const GEOJSON_TYPES = new Set(["Point", "MultiPoint", "LineString", "MultiLineString", "Polygon", "MultiPolygon"]);

/** A geometry from a value of a geometry column: WKT, EWKT or a GeoJSON string. */
export function parseGeometry(text: string | null): Geometry | null {
  if (!text) return null;
  const t = text.trim();
  if (t.startsWith("{")) {
    try {
      const g = JSON.parse(t) as { type?: string; coordinates?: unknown };
      return g.type && GEOJSON_TYPES.has(g.type) && Array.isArray(g.coordinates) ? (g as Geometry) : null;
    } catch {
      return null;
    }
  }
  return parseWkt(t);
}

/** Every vertex of a geometry. */
export function vertices(g: Geometry): [number, number][] {
  switch (g.type) {
    case "Point":
      return [g.coordinates];
    case "MultiPoint":
    case "LineString":
      return g.coordinates;
    case "MultiLineString":
    case "Polygon":
      return g.coordinates.flat();
    case "MultiPolygon":
      return g.coordinates.flat(2);
  }
}

const inRange = ([x, y]: [number, number]): boolean => Number.isFinite(x) && Number.isFinite(y) && x >= -180 && x <= 180 && y >= -90 && y <= 90;

/** The signed area and the centroid of a ring (shoelace). A ring with no area gives the mean of its vertices. */
function ringCentre(ring: [number, number][]): { area: number; at: [number, number] } {
  let a = 0;
  let cx = 0;
  let cy = 0;
  for (let i = 0; i < ring.length - 1; i++) {
    const [x0, y0] = ring[i];
    const [x1, y1] = ring[i + 1];
    const k = x0 * y1 - x1 * y0;
    a += k;
    cx += (x0 + x1) * k;
    cy += (y0 + y1) * k;
  }
  if (Math.abs(a) < 1e-12) {
    const n = Math.max(1, ring.length);
    return { area: 0, at: [ring.reduce((s, p) => s + p[0], 0) / n, ring.reduce((s, p) => s + p[1], 0) / n] };
  }
  return { area: Math.abs(a / 2), at: [cx / (3 * a), cy / (3 * a)] };
}

/** The point that stands for a geometry when only a dot is drawn: a point is itself, a line its middle vertex, an area its centroid (the largest of several). */
export function centreOf(g: Geometry): [number, number] {
  switch (g.type) {
    case "Point":
      return g.coordinates;
    case "MultiPoint": {
      const n = g.coordinates.length;
      return [g.coordinates.reduce((s, p) => s + p[0], 0) / n, g.coordinates.reduce((s, p) => s + p[1], 0) / n];
    }
    case "LineString":
      return g.coordinates[Math.floor(g.coordinates.length / 2)];
    case "MultiLineString":
      return centreOf({ type: "LineString", coordinates: g.coordinates.reduce((a, b) => (b.length > a.length ? b : a)) });
    case "Polygon":
      return ringCentre(g.coordinates[0]).at;
    case "MultiPolygon": {
      const best = g.coordinates.map((p) => ringCentre(p[0])).reduce((a, b) => (b.area > a.area ? b : a));
      return best.at;
    }
  }
}

export function boundsOf(geoms: Geometry[]): Bounds | null {
  let w = Infinity;
  let s = Infinity;
  let e = -Infinity;
  let n = -Infinity;
  for (const g of geoms) {
    for (const [x, y] of vertices(g)) {
      if (x < w) w = x;
      if (x > e) e = x;
      if (y < s) s = y;
      if (y > n) n = y;
    }
  }
  return Number.isFinite(w) ? [w, s, e, n] : null;
}

/** The least a box the camera fits has on a side, in degrees: one place, or places on one spot, have no extent, and a box of about a kilometre keeps the ground readable. */
export const MIN_FIT_HALF_SIDE = 0.01;

/** The box [west, south, east, north] the camera fits for the places of an answer: their extent, at least `MIN_FIT_HALF_SIDE` each side of the middle; null where there are none. */
export function fitBoundsOf(features: readonly PlaceFeature[]): Bounds | null {
  const b = boundsOf(features.map((f) => f.geometry));
  if (!b) return null;
  const [w, s, e, n] = b;
  const pad = Math.max(0, MIN_FIT_HALF_SIDE - (e - w) / 2, MIN_FIT_HALF_SIDE - (n - s) / 2);
  return [w - pad, s - pad, e + pad, n + pad];
}

// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// Roles

/** The ids the app can place, from `places.json` (see `fixtures_from_dev.py --only places`). */
interface Lookups {
  pads: Record<string, [number, number]>;
  gauges: Record<string, [number, number]>;
  huc12: Record<string, [number, number, string]>;
}
export const LOOKUPS = lookups as unknown as Lookups;

const norm = (s: string): string => s.trim().toLowerCase();
const num = (v: string | null | undefined): number => (v === null || v === undefined || v.trim() === "" ? NaN : Number(v));
const LON = ["lon", "lng", "long", "longitude"];
const LAT = ["lat", "latitude"];
const BOXES = [["west", "south", "east", "north"], ["xmin", "ymin", "xmax", "ymax"], ["min_lon", "min_lat", "max_lon", "max_lat"]];
const GEOMETRY_TYPES = new Set(["GEOMETRY", "GEOGRAPHY"]);
const GEOMETRY_NAME = /(^|_)(wkt|ewkt|geom|geometry|geojson|footprint|outline|polygon|circle|box|shape|buffer)(_|$)/i;

interface Draft {
  role: PlaceRole;
  /** One entry per row of the result: where it is, or null when the row has no place. */
  places: (Geometry | null)[];
  /** The columns the role read, left out of the tooltip's facts. */
  used: Set<number>;
  /** A geometry that may be drawn as an outline; with too many rows or vertices it is drawn as a dot. */
  area: boolean;
}

function findCol(r: GenieResult, names: string[]): number {
  return r.columns.findIndex((c) => names.includes(norm(c.name)));
}

function geometryRole(r: GenieResult): Draft | null {
  const cand = r.columns.map((c, i) => ({ i, typed: GEOMETRY_TYPES.has((c.type_name ?? "").toUpperCase()), named: GEOMETRY_NAME.test(c.name) }));
  // A typed column first, then a column named like a geometry, then any text column whose first value parses (a plain `st_astext` alias).
  const order = [...cand.filter((c) => c.typed), ...cand.filter((c) => !c.typed && c.named), ...cand.filter((c) => !c.typed && !c.named)];
  for (const c of order) {
    const geoms = r.rows.map((row) => {
      const g = parseGeometry(row[c.i]);
      return g && vertices(g).every(inRange) ? g : null;
    });
    if (geoms.some((g) => g !== null)) return { role: "geometry", places: geoms, used: new Set([c.i]), area: true };
  }
  return null;
}

function lonLatRole(r: GenieResult): Draft | null {
  const x = findCol(r, LON);
  const y = findCol(r, LAT);
  if (x < 0 || y < 0) return null;
  const places = r.rows.map((row): Geometry | null => {
    const p: [number, number] = [num(row[x]), num(row[y])];
    return inRange(p) ? { type: "Point", coordinates: p } : null;
  });
  return places.some(Boolean) ? { role: "lonlat", places, used: new Set([x, y]), area: false } : null;
}

const rectangle = ([w, s, e, n]: Bounds): Geometry => ({ type: "Polygon", coordinates: [[[w, s], [e, s], [e, n], [w, n], [w, s]]] });

function boxRole(r: GenieResult): Draft | null {
  for (const names of BOXES) {
    const at = names.map((n) => findCol(r, [n]));
    if (at.some((i) => i < 0)) continue;
    const places = r.rows.map((row): Geometry | null => {
      const [w, s, e, n] = at.map((i) => num(row[i]));
      return inRange([w, s]) && inRange([e, n]) && e >= w && n >= s ? rectangle([w, s, e, n]) : null;
    });
    if (places.some(Boolean)) return { role: "box", places, used: new Set(at), area: true };
  }
  return null;
}

/** The text column that holds the most values for which `hit` answers yes: its index and its count. */
function bestColumn(r: GenieResult, hit: (v: string) => boolean): { i: number; n: number } {
  let best = { i: -1, n: 0 };
  r.columns.forEach((_, i) => {
    const n = r.rows.reduce((k, row) => k + (row[i] != null && hit(row[i] as string) ? 1 : 0), 0);
    if (n > best.n) best = { i, n };
  });
  return best;
}

function cellRole(r: GenieResult): Draft | null {
  const col = bestColumn(r, (v) => cellBox(v) !== null);
  if (col.i < 0) return null;
  const places = r.rows.map((row): Geometry | null => {
    const b = row[col.i] ? cellBox(row[col.i] as string) : null;
    return b && inRange([b[0], b[1]]) && inRange([b[2], b[3]]) ? rectangle(b) : null;
  });
  return { role: "cell", places, used: new Set([col.i]), area: true };
}

/** The lease a value names: its label ("Lease A: basin floor"), its name on the data side (`hero`, `escarpment`), or "Lease A" / "Lease B" alone. */
export function leaseOf(v: string): (typeof AOI_NAMES)[number] | null {
  const t = norm(v);
  for (const n of AOI_NAMES) {
    const label = norm(AOIS[n].label);
    if (t === n || t === label || t === label.split(":")[0]) return n;
  }
  return null;
}

type Join = { role: PlaceRole; at: (v: string) => Geometry | null };
const point = (c: [number, number] | undefined): Geometry | null => (c ? { type: "Point", coordinates: [c[0], c[1]] } : null);
// The most specific first: a tie between two ids goes to the one earlier in this list.
const JOINS: Join[] = [
  { role: "pad", at: (v) => point(LOOKUPS.pads[v.trim()]) },
  { role: "gauge", at: (v) => point(LOOKUPS.gauges[v.trim()]) },
  { role: "huc12", at: (v) => point(LOOKUPS.huc12[v.trim()]?.slice(0, 2) as [number, number] | undefined) },
  {
    role: "lease",
    at: (v) => {
      const n = leaseOf(v);
      return n ? parseWkt(AOIS[n].wkt) : null;
    },
  },
];

function joinRole(r: GenieResult): Draft | null {
  let best: { join: Join; i: number; n: number } | null = null;
  for (const join of JOINS) {
    const col = bestColumn(r, (v) => join.at(v) !== null);
    if (col.n > (best?.n ?? 0)) best = { join, i: col.i, n: col.n };
  }
  if (!best) return null;
  const { join, i } = best;
  return { role: join.role, places: r.rows.map((row) => (row[i] == null ? null : join.at(row[i] as string))), used: new Set([i]), area: join.role === "lease" };
}

// ---------------------------------------------------------------------------------------------------------------------------------------------------------
// An answer's places

const pretty = (name: string): string => name.replace(/_/g, " ");

/** The column that names a row: the id the places were looked up by, else a column named like an id or a name, else the first text column. -1 when there is none. */
function titleColumn(r: GenieResult, d: Draft): number {
  const named = d.role === "geometry" || d.role === "lonlat" || d.role === "box" ? r.columns.findIndex((c, i) => !d.used.has(i) && /(^|_)(id|name)$/i.test(c.name)) : [...d.used][0];
  if (named >= 0) return named;
  return r.columns.findIndex((_, i) => !d.used.has(i) && r.rows.some((row) => row[i] && !Number.isFinite(Number(row[i]))));
}

function featuresOf(r: GenieResult, d: Draft): PlaceFeature[] {
  const shapes = d.places.filter((g): g is Geometry => g !== null);
  // Areas are drawn as outlines while there are few of them; past that a dot at each centre keeps the map readable and the page light.
  const polygons = shapes.filter((g) => g.type !== "Point" && g.type !== "MultiPoint");
  const verts = polygons.reduce((n, g) => n + vertices(g).length, 0);
  const rowsCap = d.role === "box" || d.role === "cell" ? BOX_MAX_ROWS : OUTLINE_MAX_ROWS;
  const outline = d.area && polygons.length > 0 && polygons.length <= rowsCap && verts <= OUTLINE_MAX_VERTICES;
  const out: PlaceFeature[] = [];
  const nameAt = titleColumn(r, d);
  d.places.forEach((g, k) => {
    if (!g || out.length >= MAX_FEATURES) return;
    const row = r.rows[k];
    const geometry: Geometry = outline || g.type === "Point" ? g : { type: "Point", coordinates: centreOf(g) };
    const facts = r.columns
      .flatMap((c, i): [string, string][] => (d.used.has(i) || i === nameAt || row[i] == null || row[i] === "" ? [] : [[pretty(c.name), row[i] as string]]))
      .filter(([, v]) => v.length <= 40)
      .slice(0, 3);
    out.push({ type: "Feature", geometry, properties: { row: k, title: (nameAt >= 0 ? row[nameAt] : null) || `Row ${k + 1}`, facts } });
  });
  return out;
}

/** The places of one statement's result, or null when none of its rows has one. */
export function placesOfResult(r: GenieResult): Omit<Places, "result" | "results"> | null {
  if (r.rows.length === 0) return null;
  const d = geometryRole(r) ?? lonLatRole(r) ?? boxRole(r) ?? cellRole(r) ?? joinRole(r);
  if (!d) return null;
  const features = featuresOf(r, d);
  const bounds = boundsOf(features.map((f) => f.geometry));
  if (features.length === 0 || !bounds) return null;
  const shapes: Places["shapes"] = [...new Set(features.map((f): "point" | "outline" => (f.geometry.type === "Point" || f.geometry.type === "MultiPoint" ? "point" : "outline")))];
  return {
    role: d.role,
    features,
    rows: r.rows.length,
    placed: d.places.filter(Boolean).length,
    shapes,
    bounds,
    truncated: r.truncated === true || (r.totalRows !== undefined && r.totalRows > r.rows.length),
    totalRows: r.totalRows,
  };
}

/** The statements of an answer: all of them when Genie sent them, else the one table the panel holds. */
export function resultsOf(a: Pick<GenieAnswer, "columns" | "rows" | "results">): GenieResult[] {
  return a.results && a.results.length > 0 ? a.results : a.columns.length > 0 ? [{ columns: a.columns.map((name) => ({ name })), rows: a.rows }] : [];
}

/** Where an answer is on the map: the places of the first of its statements that has any, or null when it has none (a count, an empty answer). */
export function placesOf(a: Pick<GenieAnswer, "columns" | "rows" | "results">): Places | null {
  const all = resultsOf(a);
  for (let i = 0; i < all.length; i++) {
    const p = placesOfResult(all[i]);
    if (p) return { ...p, result: i, results: all.length };
  }
  return null;
}

/** The line under the answer: how much of it is on the map. */
export function placesNote(p: Places): string {
  const of = p.truncated && p.totalRows ? `${p.rows} of ${p.totalRows}` : String(p.rows);
  const where = p.results > 1 ? `, from query ${p.result + 1} of ${p.results}` : "";
  const cut = p.truncated ? " Genie sent only part of the rows." : "";
  if (p.placed === p.rows) return `${p.rows === 1 ? "The row is" : `All ${of} rows are`} on the map${where}.${cut}`;
  return `${p.placed} of ${of} rows are on the map${where}: the others have no place the app knows.${cut}`;
}
