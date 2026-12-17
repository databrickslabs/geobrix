// The tiles a recorded run must hold: the fixture archives are cut by this plan, and a test holds them to it.
//
// The touch rule. For every map step that draws a tileset, at both stage sizes, for every view the step is shown from (its own, its zoom_in, and each preset lease of
// the two-lease switch), and for every tile level the map asks for:
//   - below the view's level, down `below` levels (not past the archive's first), the tiles the widest frame that still draws the level touches (a presenter who zooms out from the view finds
//     the tiles there: the wells turn into hexagons below z10);
//   - at the view's level, the tiles the frame touches (edges included, `coverage.ts`), the frame grown by `pan` of itself all round (the walk of the e2e pans by half a
//     frame) and by `buffer` whole tiles;
//   - above it, up to `past` levels, the tiles the view's own frame touches (a zoom in to anywhere in the view).
// How far an archive reaches is its `reach`: the first of `REACHES` whose cut fits the size the fixtures are kept to, written in the cut record. A tile is copied whole from
// the real archive; a tile the real archive has not is recorded as absent.
//
// The tiles of a clip. A pitched, close camera (the 3D terrain clip's slow move in) asks for tiles that no frame of a step names: the near ground one level finer than the
// view's, the wells a level past the view's. The tiles such a camera asks for are recorded by the capture itself as it flies the path (`fixtures/clip_needs.json`, written
// by `pnpm docs:media --record-needs`), and are one more need of the rule: kept, or recorded as absent from the real archive. Only the capture reads them; the app and the
// e2e runs never do.

import { AOI_NAMES, stepView } from "../aoi";
import { fitBoundsAt, zoomIns, type Act, type Step, type View } from "../shell/types";
import { tileRange, tilesOf, type Bounds } from "./coverage";
import { LAYER_DEFS, stepLayers } from "./layers";
import { frameOf } from "./windowNote";

/** The two stage sizes of the talk (the map area of a 1280 and a 1920 wide window). */
export const STAGES: readonly [number, number][] = [[1280, 620], [1920, 960]];
/** How far a cut reaches past the touched tiles of the view's level. */
export interface Reach {
  /** Levels below the view's that are cut over the widest frame that draws them: a zoom out. */
  below: number;
  /** Levels above the view's that are cut over the view's frame. */
  past: number;
  /** The share of the frame added all round at the view's level (0.5: a pan by half a frame stays inside). */
  pan: number;
  /** Whole tiles added all round at the view's level. */
  buffer: number;
}
/** From the widest to the strictest: an archive takes the first that fits the size the fixtures are kept to. */
export const REACHES: readonly Reach[] = [
  { below: 2, past: 2, pan: 0.5, buffer: 0 },
  { below: 2, past: 1, pan: 0.5, buffer: 0 },
  { below: 2, past: 0, pan: 0.5, buffer: 0 },
  { below: 2, past: 0, pan: 0, buffer: 1 },
  { below: 2, past: 0, pan: 0, buffer: 0 },
  { below: 1, past: 0, pan: 0, buffer: 0 },
];
/** The room round a box a view with `fit` frames (the camera's own default padding), in pixels. */
const FIT_PADDING = 28;

export interface ArchiveInfo {
  minzoom: number;
  maxzoom: number;
  /** 512 for vector tiles, 256 for raster and elevation tiles: the size they are drawn at decides the level a zoom asks for. */
  tileSize: 256 | 512;
  /** The reach of the cut (the widest when absent). */
  reach?: Reach;
}

export interface Need {
  tileset: string;
  step: string;
  /** What the frame is of: `view`, `zoom_in`, or the lease of the switch (`hero`, `escarpment`). */
  of: string;
  stage: string;
  z: number;
  /** `z/x/y` of every tile the frame touches at the level, with the buffer. */
  tiles: string[];
}

/** The layers a step asks for: its own, those its switch can show, and what a lease holds (the app's own assembly, App.tsx and MapStage). */
export function layersOf(step: Step): string[] {
  if (!step.layers) return [];
  const own = stepLayers(step.layers, step.lease || step.aoi_switch ? "lease" : undefined, step.view);
  const out = new Set(own);
  // What the step's questions turn on is held to the same views: not drawn on opening, but a recorded run of the step finds its tiles.
  for (const l of step.asks_for ?? []) out.add(l);
  const sw = step.switch;
  if (sw) for (const o of sw.options) for (const y of sw.years?.length ? sw.years : [undefined]) for (const l of o.layer.replace("{year}", String(y ?? "")).split(",")) out.add(l.trim());
  return [...out];
}

/** The tilesets a step draws. */
export function tilesetsOf(step: Step): string[] {
  return [...new Set(layersOf(step).map((l) => LAYER_DEFS[l]?.tileset).filter((t): t is string => !!t))];
}

/** The views a step is shown from, each named. */
export function viewsOf(step: Step): [string, View][] {
  const out: [string, View][] = [];
  if (step.aoi_switch) for (const a of AOI_NAMES) out.push([a, stepView(step, a)!]);
  else if (step.view) out.push(["view", step.view]);
  const close = zoomIns(step);
  close.forEach((v, i) => out.push([close.length > 1 ? `zoom_in ${i + 1}` : "zoom_in", v]));
  return out;
}

/** The zoom a `fit` view settles at in a stage: the box in the room the padding leaves, no closer than its `maxZoom`. */
export function fitZoom(bounds: Bounds, maxZoom: number, width: number, height: number): number {
  const [w, s, e, n] = bounds;
  const merc = (lat: number) => Math.log(Math.tan(Math.PI / 4 + (lat * Math.PI) / 360));
  const px = (512 * (e - w)) / 360;
  const py = (512 * (merc(n) - merc(s))) / (2 * Math.PI);
  return Math.min(maxZoom, Math.log2((width - 2 * FIT_PADDING) / px), Math.log2((height - 2 * FIT_PADDING) / py));
}

/** The centre and zoom a view settles at in a stage. */
export function settled(v: View, width: number, height: number): { center: [number, number]; zoom: number } {
  if (v.fit) {
    const bounds = fitBoundsAt(v, width);
    const [w, s, e, n] = bounds;
    return { center: [(w + e) / 2, (s + n) / 2], zoom: fitZoom(bounds, v.fit.maxZoom ?? 15, width, height) };
  }
  return { center: v.center, zoom: v.zoom };
}

/** The box of a view in a stage; a pitched view shows three times as much ground (the horizon), which only the ground layers (raster and elevation tiles) are held to: a vector archive has a tile where it has features. */
export function frameAt(v: View, zoom: number, center: [number, number], width: number, height: number, pitched = true): Bounds {
  const [w, s, e, n] = frameOf(center, zoom, width, height);
  if (!v.pitch || !pitched) return [w, s, e, n];
  const [cx, cy, hw, hh] = [(w + e) / 2, (s + n) / 2, (e - w) / 2, (n - s) / 2];
  return [cx - 3 * hw, cy - 3 * hh, cx + 3 * hw, cy + 3 * hh];
}

/** The tile levels a view asks of an archive, and the zoom of the widest frame that still draws each. */
export function levels(a: ArchiveInfo, viewZoom: number): { z: number; zoom: number; at: "below" | "view" | "above" }[] {
  const out: { z: number; zoom: number; at: "below" | "view" | "above" }[] = [];
  const view = a.tileSize === 256 ? Math.round(viewZoom + 1) : Math.floor(viewZoom);
  const { below, past } = a.reach ?? REACHES[0];
  for (let z = Math.max(a.minzoom, view - below); z <= Math.min(a.maxzoom, view + past); z++) out.push({ z, zoom: a.tileSize === 256 ? Math.max(0, z - 1.5) : z, at: z < view ? "below" : z === view ? "view" : "above" });
  return out;
}

/** The box grown by `share` of its size on every side. */
export function grown(b: Bounds, share: number): Bounds {
  const [w, s, e, n] = b;
  return [w - share * (e - w), s - share * (n - s), e + share * (e - w), n + share * (n - s)];
}

/** The tiles a clip's camera asks for: by step, then tileset, then level, the `x/y` of each tile (`fixtures/clip_needs.json`). */
export type ClipNeeds = Record<string, Record<string, Record<string, string[]>>>;

/** The stage a clip is recorded at (the capture's viewport). */
export const CLIP_STAGE = "1920x1080";

/** The tiles the clips need of each archive, as needs of the rule. */
export function clipFixtureNeeds(clip: ClipNeeds, archives: Record<string, ArchiveInfo>): Need[] {
  const out: Need[] = [];
  for (const [step, byTileset] of Object.entries(clip)) {
    for (const [tileset, byZ] of Object.entries(byTileset)) {
      if (!archives[tileset]) continue;
      for (const [z, xys] of Object.entries(byZ)) out.push({ tileset, step, of: "clip", stage: CLIP_STAGE, z: Number(z), tiles: xys.map((xy) => `${z}/${xy}`) });
    }
  }
  return out;
}

/** Every tile the steps need of each archive, by step, view, stage size and level, and the tiles the clips need. */
export function fixtureNeeds(acts: Act[], archives: Record<string, ArchiveInfo>, clip: ClipNeeds = {}): Need[] {
  const out: Need[] = clipFixtureNeeds(clip, archives);
  for (const act of acts) {
    for (const step of act.steps) {
      if (step.kind === "architecture") continue;
      const views = viewsOf(step);
      if (!views.length) continue;
      for (const tileset of tilesetsOf(step)) {
        const a = archives[tileset];
        if (!a) continue;
        for (const [of, v] of views) {
          for (const [w, h] of STAGES) {
            const here = settled(v, w, h);
            const reach = a.reach ?? REACHES[0];
            const pitched = a.tileSize === 256;
            for (const { z, zoom, at } of levels(a, here.zoom)) {
              // below the view's level the widest frame that draws the level; at it and above it the view's own frame, grown at the view's level only
              const base = at === "below" ? frameAt(v, Math.min(zoom, here.zoom), here.center, w, h, pitched) : frameAt(v, here.zoom, here.center, w, h, pitched);
              const frame = at === "view" ? grown(base, reach.pan) : base;
              out.push({ tileset, step: step.id, of, stage: `${w}x${h}`, z, tiles: tilesOf(tileRange(frame, z, at === "view" ? reach.buffer : 0)) });
            }
          }
        }
      }
    }
  }
  return out;
}

/** The boxes of the views themselves (at their own zoom): a sample window's bounds hold them, so a planned view never shows the sample-window note. */
export function viewFrames(acts: Act[], tileSize: Record<string, number>): Record<string, Bounds[]> {
  const out: Record<string, Bounds[]> = {};
  for (const act of acts) {
    for (const step of act.steps) {
      if (step.kind === "architecture") continue;
      const views = viewsOf(step);
      for (const tileset of tilesetsOf(step)) {
        for (const [, v] of views) {
          for (const [w, h] of STAGES) {
            const here = settled(v, w, h);
            // a hair wider than the model of the camera (the stage is a few pixels shorter than its nominal size, and a fit rounds)
            (out[tileset] ??= []).push(grown(frameAt(v, here.zoom, here.center, w, h, tileSize[tileset] === 256), 0.02));
          }
        }
      }
    }
  }
  return out;
}

/** The plan of a cut: for each tileset, the tiles to copy by level (`x/y`), and the boxes of the views. */
export function planOf(acts: Act[], archives: Record<string, ArchiveInfo>, clip: ClipNeeds = {}): { tiles: Record<string, Record<number, string[]>>; frames: Record<string, Bounds[]> } {
  const sets: Record<string, Record<number, Set<string>>> = {};
  for (const n of fixtureNeeds(acts, archives, clip)) {
    const byZ = (sets[n.tileset] ??= {});
    const s = (byZ[n.z] ??= new Set());
    for (const t of n.tiles) s.add(t.split("/").slice(1).join("/"));
  }
  const tiles: Record<string, Record<number, string[]>> = {};
  for (const [name, byZ] of Object.entries(sets)) tiles[name] = Object.fromEntries(Object.entries(byZ).map(([z, s]) => [z, [...s].sort()]));
  const frames = viewFrames(acts, Object.fromEntries(Object.entries(archives).map(([n, a]) => [n, a.tileSize])));
  return { tiles, frames: Object.fromEntries(Object.keys(archives).filter((n) => frames[n]).map((n) => [n, frames[n]])) };
}
