// What a click or a hover finds when several features are under the pointer. The smallest feature is the one pointed at: a point, then a line, then an area. The
// Genie answer's own area comes last of all, since it is drawn as a wash over the ground (and under the points and lines) and is what is left when nothing else is there.

/** A feature under the pointer, with the class of its geometry and whether the deck (drawn over the map) holds it. */
export interface Candidate<T> {
  item: T;
  /** 0 a point, 1 a line, 2 an area. */
  cls: number;
  deck: boolean;
}

/** The class of a GeoJSON geometry type: a point is 0, a line 1, an area 2 (what is not known is an area, the last resort). */
export function geometryClass(type: string): number {
  if (type === "Point" || type === "MultiPoint") return 0;
  if (type === "LineString" || type === "MultiLineString") return 1;
  return 2;
}

/**
 * The candidates in the order they are tried: by class, then within a point or a line the deck's first (it is on top of the map), within an area the map's first (so the
 * deck's, the answer's area, is the last). The order they came in is kept among equals: the topmost first.
 */
export function pickOrder<T>(list: readonly Candidate<T>[]): Candidate<T>[] {
  const rank = (c: Candidate<T>) => c.cls * 2 + (c.cls === 2 ? (c.deck ? 1 : 0) : c.deck ? 0 : 1);
  return list.map((c, i) => ({ c, i })).sort((a, b) => rank(a.c) - rank(b.c) || a.i - b.i).map((x) => x.c);
}

/** The style layers the answer's area goes under: the roads, the pipelines (quiet ones too), and the wells in all their pieces, the lease's among them. */
export const ANSWER_UNDER = /^strata-(roads|pipelines|pipelines_dim|wells|wells_dim|lease_wells)(\b|-)/;

/** The first style layer of the stack (bottom to top) that the answer's area goes under; undefined when the stack has none, and the area goes on top. */
export function answerBefore(styleLayerIds: readonly string[]): string | undefined {
  return styleLayerIds.find((id) => ANSWER_UNDER.test(id));
}
