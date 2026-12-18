// How soon each tile is wanted. The map asks for the tiles of the view it shows, and with them the parents it keeps as stand-ins, the tiles of other zooms while
// the camera flies, and the neighbours past the edge: the server reads the tiles in view first when the request says which they are (server/tiles/priority.ts).
//
//   view   a tile the map covers at its zoom now: what the viewer is waiting for
//   near   a tile next to one of those at the same zoom: just off the screen
//   later  everything else: another zoom, a source the map does not draw
//
// The page decides at the moment the request goes out, from the camera as it is then. A tile that was in view when it was asked for and is not now is still
// asked for as it was; the map cancels what it no longer wants.
export type TilePriority = "view" | "near" | "later";

/** The request header that carries it (server `PRIORITY_HEADER`). A request without it is a view request. */
export const PRIORITY_HEADER = "x-strata-priority";

/** What the map covers: the `z/x/y` of the tiles its camera needs from each source, or null for a source it does not have (the compare map's). */
export interface TileView {
  wanted(tileset: string): ReadonlySet<string> | null;
}

let current: TileView | null = null;

/** The map that is on the page tells it what it covers; null when there is none (every tile is then a view tile). */
export function setTileView(view: TileView | null): void {
  current = view;
}

/** The map that was on the page goes: the page's view is left alone when another map has taken its place. */
export function releaseTileView(view: TileView): void {
  if (current === view) current = null;
}

/** The priority of tile `z/x/y` given the tiles the map covers. Nothing known of the source: every tile is wanted at once. */
export function classifyTile(z: number, x: number, y: number, wanted: ReadonlySet<string> | null): TilePriority {
  if (!wanted || wanted.size === 0) return "view";
  if (wanted.has(`${z}/${x}/${y}`)) return "view";
  for (let dx = -1; dx <= 1; dx++) for (let dy = -1; dy <= 1; dy++) if (wanted.has(`${z}/${x + dx}/${y + dy}`)) return "near";
  return "later";
}

/** The priority of a tile the map is asking for now. */
export function priorityOf(tileset: string, z: number, x: number, y: number): TilePriority {
  return classifyTile(z, x, y, current?.wanted(tileset) ?? null);
}

/** What the request adds: nothing for a view tile, the header and the browser's own hint for the rest, so a fetch that is not for the view waits behind the ones that are. */
export function priorityInit(p: TilePriority): { headers: Record<string, string>; priority?: "auto" | "low" } {
  if (p === "view") return { headers: {} };
  return { headers: { [PRIORITY_HEADER]: p }, priority: p === "near" ? "auto" : "low" };
}

/** The priority of the tile a `strata://<source>/<tileset>/z/x/y` or `pmtiles://<archive>/z/x/y` URL names. */
export function priorityOfUrl(url: string): TilePriority {
  const m = /([a-z0-9_]+)(?:\.pmtiles)?\/(\d+)\/(\d+)\/(\d+)(?:\?.*)?$/.exec(url);
  return m ? priorityOf(m[1], Number(m[2]), Number(m[3]), Number(m[4])) : "view";
}

/** What the map exposes of its camera and sources (MapLibre's `Map`, in the part this needs). */
export interface CoveringMap {
  getSource(id: string): unknown;
  coveringTiles(o: { tileSize: number; minzoom?: number; maxzoom?: number; roundZoom?: boolean }): { canonical: { z: number; x: number; y: number } }[];
  getCenter(): { lng: number; lat: number };
  getZoom(): number;
  getPitch(): number;
  getBearing(): number;
  getCanvas(): { width: number; height: number };
}

/**
 * The tiles a map's camera needs from each of its sources, from the map itself (`coveringTiles`, which is right for a tilted view too, where the far tiles are
 * of a lower zoom). They are worked out once for a camera, not for every request.
 */
export function mapTileView(map: CoveringMap): TileView {
  const held = new Map<string, { sig: string; tiles: Set<string> }>();
  return {
    wanted(tileset) {
      const src = map.getSource(tileset) as { tileSize?: number; minzoom?: number; maxzoom?: number; roundZoom?: boolean } | undefined;
      if (!src) return null;
      const c = map.getCenter();
      const cv = map.getCanvas();
      const sig = [c.lng, c.lat, map.getZoom(), map.getPitch(), map.getBearing(), cv.width, cv.height].join(",");
      const known = held.get(tileset);
      if (known?.sig === sig) return known.tiles;
      const tiles = new Set<string>();
      try {
        for (const t of map.coveringTiles({ tileSize: src.tileSize ?? 512, minzoom: src.minzoom, maxzoom: src.maxzoom, roundZoom: src.roundZoom })) tiles.add(`${t.canonical.z}/${t.canonical.x}/${t.canonical.y}`);
      } catch {
        // A map that is being made or taken down cannot say what it covers: its tiles are wanted at once, as they were before the priority.
        return null;
      }
      held.set(tileset, { sig, tiles });
      return tiles;
    },
  };
}
