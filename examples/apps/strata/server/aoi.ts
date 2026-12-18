// The AOI the app sends to an engine: a WKT polygon. It is checked here before any engine sees it.
//
// The engines take the text as a bound parameter, so nothing here is about escaping. The check keeps a stray
// request small and well formed: a size cap, Polygon or MultiPolygon only, closed rings, coordinates in range.

import { readFileSync } from "node:fs";
import path from "node:path";
import { appCaches } from "./cache/registry.js";
import { checkCorners, checkParts, type Corner } from "./aoiGeometry.js";

export const MAX_WKT_BYTES = 100 * 1024;

/** The two preset AOIs the app offers, by the `aoi_name` the data lane keys its precomputed tables with. */
export const PRESET_AOI_FILES = { hero: "hero_aoi.json", escarpment: "escarpment_aoi.json" } as const;
export type PresetAoiName = keyof typeof PRESET_AOI_FILES;

const presets = new Map<string, string>();
appCaches.register("aoi.presets", "the outline of each preset lease, read once from config/*_aoi.json", () => {
  const n = presets.size;
  presets.clear();
  return n;
}, { fixed: true });

/** `name` as a preset AOI name, or undefined when it is not one (own keys only: "constructor" is not a preset). */
export function presetAoiName(name: unknown): PresetAoiName | undefined {
  return typeof name === "string" && Object.prototype.hasOwnProperty.call(PRESET_AOI_FILES, name) ? (name as PresetAoiName) : undefined;
}

/** The WKT of a preset AOI, from config/<file>.json. Read with fs for the reason given at `heroAoiWkt`. */
export function presetAoiWkt(name: PresetAoiName, dir = process.env.STRATA_CONFIG_DIR || path.join(process.cwd(), "config")): string {
  const key = `${dir}\0${name}`;
  let wkt = presets.get(key);
  if (wkt === undefined) {
    wkt = (JSON.parse(readFileSync(path.join(dir, PRESET_AOI_FILES[name]), "utf8")) as { wkt: string }).wkt;
    presets.set(key, wkt);
  }
  return wkt;
}

let hero: string | undefined;

/**
 * The hero AOI of config/hero_aoi.json, which the clicks of a burst fall in. It is read with fs, not imported: the
 * compiled server is an ES module, and Node refuses a JSON import without an import attribute. The config folder is
 * `config/` under the app's working directory, or STRATA_CONFIG_DIR.
 */
export function heroAoiWkt(dir = process.env.STRATA_CONFIG_DIR || path.join(process.cwd(), "config")): string {
  hero ??= (JSON.parse(readFileSync(path.join(dir, "hero_aoi.json"), "utf8")) as { wkt: string }).wkt;
  return hero;
}

export type AoiType = "POLYGON" | "MULTIPOLYGON";
export type AoiCheck = { ok: true; type: AoiType; wkt: string } | { ok: false; error: string };

type Ring = [number, number][];
type Polygon = Ring[];

const HEAD = /^(POLYGON|MULTIPOLYGON)\s*\(/i;
const BODY = /^[0-9eE+\-.,\s()]*$/;

/** The polygons of a validated WKT, each a list of rings. Null when the text has no usable structure. */
function parsePolygons(wkt: string, type: AoiType): Polygon[] | null {
  const body = wkt.slice(wkt.indexOf("("));
  const polygons: Polygon[] = [];
  let depth = 0;
  let current: Polygon = [];
  let buf = "";
  const ringDepth = type === "POLYGON" ? 2 : 3;
  for (const ch of body) {
    if (ch === "(") {
      depth++;
      buf = "";
    } else if (ch === ")") {
      if (depth === ringDepth) {
        const ring: Ring = [];
        for (const pair of buf.split(",")) {
          const nums = pair.trim().split(/\s+/);
          if (nums.length !== 2) return null;
          const [x, y] = nums.map(Number);
          if (!Number.isFinite(x) || !Number.isFinite(y)) return null;
          ring.push([x, y]);
        }
        current.push(ring);
      } else if (depth === ringDepth - 1) {
        polygons.push(current);
        current = [];
      }
      buf = "";
      depth--;
      if (depth < 0) return null;
    } else {
      buf += ch;
    }
  }
  return depth === 0 && polygons.length > 0 ? polygons : null;
}

export function validateAoiWkt(wkt: unknown): AoiCheck {
  if (typeof wkt !== "string" || wkt.trim() === "") return { ok: false, error: "the AOI is empty: send a POLYGON or MULTIPOLYGON as WKT" };
  if (Buffer.byteLength(wkt, "utf8") > MAX_WKT_BYTES) return { ok: false, error: "the AOI is over 100 KB" };
  const text = wkt.trim();
  const head = HEAD.exec(text);
  if (!head) return { ok: false, error: "the AOI must be a POLYGON or MULTIPOLYGON in WKT" };
  if (!BODY.test(text.slice(head[1].length))) return { ok: false, error: "the AOI has characters that are not WKT coordinates" };
  const type = head[1].toUpperCase() as AoiType;
  const polygons = parsePolygons(text, type);
  if (!polygons) return { ok: false, error: "the AOI is not a well formed POLYGON or MULTIPOLYGON" };
  for (const poly of polygons) {
    for (const ring of poly) {
      if (ring.length < 4) return { ok: false, error: "a ring of the AOI has fewer than 4 points" };
      const [a, b] = [ring[0], ring[ring.length - 1]];
      if (a[0] !== b[0] || a[1] !== b[1]) return { ok: false, error: "a ring of the AOI is not closed" };
      for (const [x, y] of ring) {
        if (Math.abs(x) > 180 || Math.abs(y) > 90) return { ok: false, error: "a coordinate of the AOI is outside longitude -180 to 180 and latitude -90 to 90" };
      }
    }
  }
  return { ok: true, type, wkt: text };
}

/** A drawn area is one small outline: its WKT is far under the general cap. */
export const MAX_DRAWN_WKT_BYTES = 16 * 1024;

export type DrawnCheck = { ok: true; wkt: string; areaKm2: number } | { ok: false; error: string };

/**
 * An AOI the presenter drew: one POLYGON with no holes, not crossing itself, lease-sized (see aoiGeometry.ts). It passes
 * `validateAoiWkt` first, so everything that holds for an AOI holds for it.
 */
export function validateDrawnAoi(wkt: unknown): DrawnCheck {
  const base = validateAoiWkt(wkt);
  if (!base.ok) return base;
  if (Buffer.byteLength(base.wkt, "utf8") > MAX_DRAWN_WKT_BYTES) return { ok: false, error: "the drawn area is over 16 KB" };
  if (base.type !== "POLYGON") return { ok: false, error: "a drawn area is one POLYGON" };
  const polygons = parsePolygons(base.wkt, "POLYGON");
  if (!polygons || polygons.length !== 1 || polygons[0].length !== 1) return { ok: false, error: "a drawn area is one outline, with no holes" };
  const corners: Corner[] = polygons[0][0].slice(0, -1);
  const check = checkCorners(corners);
  if (!check.ok) return { ok: false, error: check.error };
  return { ok: true, wkt: base.wkt, areaKm2: check.areaKm2 };
}

const normalWkt = (w: string): string => w.replace(/\s+/g, " ").trim();

/**
 * An area to keep or to ask the wells of: a preset lease as it is, any other POLYGON must pass the checks of a drawn area, and a MULTIPOLYGON the same bounds over all its parts (a saved row is read back by
 * later queries, so a self-crossing or enormous outline has no business in the table).
 */
export function validateSavedAoi(wkt: unknown, dir?: string): AoiCheck {
  const base = validateAoiWkt(wkt);
  if (!base.ok) return base;
  for (const name of Object.keys(PRESET_AOI_FILES) as PresetAoiName[]) {
    if (normalWkt(base.wkt) === normalWkt(presetAoiWkt(name, dir))) return base;
  }
  if (base.type === "MULTIPOLYGON") {
    // Several parts: one outline each, no holes, and the same bounds over the whole (parts, corners, total area, box).
    const polygons = parsePolygons(base.wkt, "MULTIPOLYGON");
    if (!polygons || polygons.some((p) => p.length !== 1)) return { ok: false, error: "each part of the area is one outline, with no holes" };
    if (Buffer.byteLength(base.wkt, "utf8") > MAX_DRAWN_WKT_BYTES) return { ok: false, error: "the area is over 16 KB" };
    const checked = checkParts(polygons.map((p) => p[0].slice(0, -1) as Corner[]));
    return checked.ok ? base : { ok: false, error: checked.error };
  }
  const drawn = validateDrawnAoi(base.wkt);
  return drawn.ok ? base : drawn;
}

export interface Bounds {
  minLon: number;
  minLat: number;
  maxLon: number;
  maxLat: number;
}

/** The box around every vertex of a validated AOI. */
export function aoiBounds(wkt: string): Bounds {
  const b: Bounds = { minLon: Infinity, minLat: Infinity, maxLon: -Infinity, maxLat: -Infinity };
  for (const m of wkt.matchAll(/(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)\s+(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)/g)) {
    const x = Number(m[1]);
    const y = Number(m[2]);
    b.minLon = Math.min(b.minLon, x);
    b.maxLon = Math.max(b.maxLon, x);
    b.minLat = Math.min(b.minLat, y);
    b.maxLat = Math.max(b.maxLat, y);
  }
  return b;
}

/** Even-odd test across every ring, so a hole is outside and a notch is outside. */
function inside(polygons: Polygon[], x: number, y: number): boolean {
  let hit = false;
  for (const poly of polygons) {
    for (const ring of poly) {
      for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
        const [xi, yi] = ring[i];
        const [xj, yj] = ring[j];
        if (yi > y !== yj > y && x < ((xj - xi) * (y - yi)) / (yj - yi) + xi) hit = !hit;
      }
    }
  }
  return hit;
}

/** Whether a point is inside a validated AOI (a hole is outside). */
export function containsPoint(wkt: string, lon: number, lat: number): boolean {
  const type: AoiType = /^\s*MULTIPOLYGON/i.test(wkt) ? "MULTIPOLYGON" : "POLYGON";
  const polygons = parsePolygons(wkt.trim(), type);
  return polygons ? inside(polygons, lon, lat) : false;
}

/**
 * A random point of the AOI [lon, lat], by sampling its bounding box. A shape that cannot be sampled (a sliver) gives
 * the centre of its box, so a burst still has somewhere to look.
 */
export function randomPointIn(wkt: string, rng: () => number = Math.random): [number, number] {
  const b = aoiBounds(wkt);
  const type: AoiType = /^\s*MULTIPOLYGON/i.test(wkt) ? "MULTIPOLYGON" : "POLYGON";
  const polygons = parsePolygons(wkt.trim(), type);
  if (polygons) {
    for (let i = 0; i < 200; i++) {
      const x = b.minLon + rng() * (b.maxLon - b.minLon);
      const y = b.minLat + rng() * (b.maxLat - b.minLat);
      if (inside(polygons, x, y)) return [x, y];
    }
  }
  return [(b.minLon + b.maxLon) / 2, (b.minLat + b.maxLat) / 2];
}
