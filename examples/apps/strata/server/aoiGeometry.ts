// The checks a drawn area must pass, on its corners [longitude, latitude]. Pure and free of Node: the map checks the
// outline as it is drawn, and the server checks the WKT it receives with the same code, so the two never disagree.

export type Corner = [number, number];

/** A drawn area is lease-sized: each preset lease is about 15 km². */
export const MAX_DRAWN_KM2 = 100;
/** Below this the outline is a sliver, not an area. */
export const MIN_DRAWN_KM2 = 0.01;
export const MAX_DRAWN_CORNERS = 200;
/**
 * The longest side of the box around a drawn area, in degrees (about 25 km at 32 N). The raster read of the screening report
 * covers the box, not the shape, so a thin strip under the area cap could still be a very long read. A span that wraps the
 * globe is far over this.
 */
export const MAX_DRAWN_SPAN_DEG = 0.25;
/** A saved area made of several parts: at most this many parts and corners in all (the tool itself draws one part). */
export const MAX_PARTS = 20;
export const MAX_PARTS_CORNERS = 400;

/** Kilometres in a degree of latitude (a sphere of the mean Earth radius). */
const KM_PER_DEG = 111.195;

/** The area of a polygon in km2. The corners are put on a flat plane around their own centre: exact enough for an area of lease size. */
export function cornersAreaKm2(corners: Corner[]): number {
  if (corners.length < 3) return 0;
  const lat0 = corners.reduce((s, c) => s + c[1], 0) / corners.length;
  const lon0 = corners.reduce((s, c) => s + c[0], 0) / corners.length;
  const kx = KM_PER_DEG * Math.cos((lat0 * Math.PI) / 180);
  let twice = 0;
  for (let i = 0; i < corners.length; i++) {
    const [x1, y1] = [(corners[i][0] - lon0) * kx, (corners[i][1] - lat0) * KM_PER_DEG];
    const [x2, y2] = [(corners[(i + 1) % corners.length][0] - lon0) * kx, (corners[(i + 1) % corners.length][1] - lat0) * KM_PER_DEG];
    twice += x1 * y2 - x2 * y1;
  }
  return Math.abs(twice) / 2;
}

const cross = (a: Corner, b: Corner, c: Corner): number => (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0]);
const sign = (n: number): number => (n > 0 ? 1 : n < 0 ? -1 : 0);
const within = (a: Corner, b: Corner, p: Corner): boolean => Math.min(a[0], b[0]) <= p[0] && p[0] <= Math.max(a[0], b[0]) && Math.min(a[1], b[1]) <= p[1] && p[1] <= Math.max(a[1], b[1]);

/** Whether two segments share a point, an end touching the other segment included. */
function segmentsMeet(a: Corner, b: Corner, c: Corner, d: Corner): boolean {
  const [o1, o2, o3, o4] = [sign(cross(a, b, c)), sign(cross(a, b, d)), sign(cross(c, d, a)), sign(cross(c, d, b))];
  if (o1 !== o2 && o3 !== o4) return true;
  return (o1 === 0 && within(a, b, c)) || (o2 === 0 && within(a, b, d)) || (o3 === 0 && within(c, d, a)) || (o4 === 0 && within(c, d, b));
}

/** Whether the outline through the corners (closed back to the first) crosses or touches itself. */
export function crossesItself(corners: Corner[]): boolean {
  const n = corners.length;
  if (n < 4) {
    // A triangle cannot cross itself, but three corners in a line fold back on themselves.
    return n === 3 && cross(corners[0], corners[1], corners[2]) === 0;
  }
  for (let i = 0; i < n; i++) {
    const [a, b] = [corners[i], corners[(i + 1) % n]];
    // A side that folds straight back over the one before it.
    const next = corners[(i + 2) % n];
    if (cross(a, b, next) === 0 && (b[0] - a[0]) * (next[0] - b[0]) + (b[1] - a[1]) * (next[1] - b[1]) < 0) return true;
    for (let j = i + 2; j < n; j++) {
      if (i === 0 && j === n - 1) continue; // the last side meets the first at the first corner
      if (segmentsMeet(a, b, corners[j], corners[(j + 1) % n])) return true;
    }
  }
  return false;
}

const fmtKm2 = (n: number): string => (n >= 1000 ? Math.round(n).toLocaleString("en-US") : n >= 10 ? n.toFixed(0) : n.toFixed(1));

export type CornersCheck = { ok: true; areaKm2: number } | { ok: false; error: string };

/** Whether the corners make a lease-sized area: three or more, in range, not crossing, between the minimum and the cap. */
export function checkCorners(corners: Corner[]): CornersCheck {
  if (corners.length < 3) return { ok: false, error: "Click at least three corners to make an area." };
  if (corners.length > MAX_DRAWN_CORNERS) return { ok: false, error: `That outline has more than ${MAX_DRAWN_CORNERS} corners. Draw it with fewer.` };
  if (corners.some(([x, y]) => !Number.isFinite(x) || !Number.isFinite(y) || Math.abs(x) > 180 || Math.abs(y) > 90)) return { ok: false, error: "A corner is outside the map." };
  if (crossesItself(corners)) return { ok: false, error: "The outline crosses itself. Draw it again without crossing." };
  const areaKm2 = cornersAreaKm2(corners);
  if (areaKm2 < MIN_DRAWN_KM2) return { ok: false, error: "That area is too small. Draw a larger one." };
  if (areaKm2 > MAX_DRAWN_KM2) return { ok: false, error: `That area is ${fmtKm2(areaKm2)} km², over the ${MAX_DRAWN_KM2} km² limit for a lease. Draw a smaller one.` };
  const xs = corners.map((c) => c[0]);
  const ys = corners.map((c) => c[1]);
  if (Math.max(...xs) - Math.min(...xs) > MAX_DRAWN_SPAN_DEG || Math.max(...ys) - Math.min(...ys) > MAX_DRAWN_SPAN_DEG) {
    return { ok: false, error: "That outline is too long. Keep it within about 25 km from end to end." };
  }
  return { ok: true, areaKm2 };
}

/**
 * The same bounds for an area of several parts (a MULTIPOLYGON): at most MAX_PARTS parts and MAX_PARTS_CORNERS corners in all,
 * each part a proper outline, the total area within the cap, and one box around all of them within the span. The parts are
 * summed, so overlapping parts count twice: the check errs on the small side.
 */
export function checkParts(parts: Corner[][]): CornersCheck {
  if (parts.length === 0) return { ok: false, error: "The area has no parts." };
  if (parts.length > MAX_PARTS) return { ok: false, error: `That area has more than ${MAX_PARTS} parts.` };
  if (parts.reduce((n, p) => n + p.length, 0) > MAX_PARTS_CORNERS) return { ok: false, error: `That area has more than ${MAX_PARTS_CORNERS} corners in all.` };
  let total = 0;
  for (const part of parts) {
    if (part.length < 3) return { ok: false, error: "A part of the area has fewer than three corners." };
    if (part.some(([x, y]) => !Number.isFinite(x) || !Number.isFinite(y) || Math.abs(x) > 180 || Math.abs(y) > 90)) return { ok: false, error: "A corner is outside the map." };
    if (crossesItself(part)) return { ok: false, error: "A part of the area crosses itself." };
    total += cornersAreaKm2(part);
  }
  if (total < MIN_DRAWN_KM2) return { ok: false, error: "That area is too small." };
  if (total > MAX_DRAWN_KM2) return { ok: false, error: `That area is ${fmtKm2(total)} km², over the ${MAX_DRAWN_KM2} km² limit for a lease.` };
  const all = parts.flat();
  const xs = all.map((c) => c[0]);
  const ys = all.map((c) => c[1]);
  if (Math.max(...xs) - Math.min(...xs) > MAX_DRAWN_SPAN_DEG || Math.max(...ys) - Math.min(...ys) > MAX_DRAWN_SPAN_DEG) {
    return { ok: false, error: "That area is too long. Keep it within about 25 km from end to end." };
  }
  return { ok: true, areaKm2: total };
}

const r6 = (n: number): number => Math.round(n * 1e6) / 1e6;

/** `POLYGON((x y, ...))` for the corners, closed back to the first, to 6 decimals (about 10 cm). */
export function cornersToWkt(corners: Corner[]): string {
  const ring = [...corners, corners[0]].map(([x, y]) => `${r6(x)} ${r6(y)}`);
  return `POLYGON((${ring.join(", ")}))`;
}

/** The rings of a POLYGON or MULTIPOLYGON in WKT: every innermost parenthesis group, as corners. For a point-in-area test with `inRings`. */
export function wktRings(wkt: string): Corner[][] {
  const rings: Corner[][] = [];
  for (const m of wkt.matchAll(/\(([^()]+)\)/g)) {
    const ring: Corner[] = [];
    for (const pair of m[1].split(",")) {
      const [x, y] = pair.trim().split(/\s+/).map(Number);
      if (Number.isFinite(x) && Number.isFinite(y)) ring.push([x, y]);
    }
    if (ring.length >= 3) rings.push(ring);
  }
  return rings;
}

/** Even-odd test across every ring: a hole is outside, and so is a notch. */
export function inRings(rings: Corner[][], x: number, y: number): boolean {
  let hit = false;
  for (const ring of rings) {
    for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
      const [xi, yi] = ring[i];
      const [xj, yj] = ring[j];
      if (yi > y !== yj > y && x < ((xj - xi) * (y - yi)) / (yj - yi) + xi) hit = !hit;
    }
  }
  return hit;
}
