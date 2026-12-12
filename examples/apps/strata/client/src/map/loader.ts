import hero from "../../../config/hero_aoi.json";
import type { QueryClient, Row } from "../queries/client";
import type { LayerState, TilesetInfo, WellPoint } from "../shared";
import { resolveLayers, tilesetsOf } from "./layers";

/** Resolves a set of layer ids to what the map needs to draw them. */
export interface LayerLoader {
  load(ids: string[]): Promise<LayerState>;
}

export const HERO_AOI_WKT: string = hero.wkt;

export function toWells(rows: Row[]): WellPoint[] {
  return rows
    .filter((r) => Number.isFinite(Number(r.lon)) && Number.isFinite(Number(r.lat)))
    .map((r) => ({ well_id: String(r.well_id ?? ""), operator: String(r.operator ?? ""), lon: Number(r.lon), lat: Number(r.lat) }));
}

export interface LoaderDeps {
  /** GET /api/tiles/info: the tilesets the Volume holds. */
  fetchInfo: () => Promise<Record<string, TilesetInfo>>;
  queries: QueryClient;
}

/**
 * The production loader: the tileset descriptions (read once from the archive headers) and, when the wells layer
 * is on, the wells inside the hero AOI, which deck.gl draws over the tiles.
 */
export function makeLayerLoader({ fetchInfo, queries }: LoaderDeps): LayerLoader {
  let info: Promise<Record<string, TilesetInfo>> | null = null;
  const inflight = new Map<string, Promise<LayerState>>();

  const infos = () => {
    if (!info) {
      info = fetchInfo();
      // Do not keep a failure: the next request asks again.
      info.catch(() => {
        info = null;
      });
    }
    return info;
  };

  async function resolve(ids: string[]): Promise<LayerState> {
    const defs = resolveLayers(ids);
    const all = await infos();
    const tilesets: Record<string, TilesetInfo> = {};
    for (const t of tilesetsOf(defs)) if (all[t]) tilesets[t] = all[t];
    let wells: WellPoint[] = [];
    if (defs.some((d) => d.id === "wells")) {
      wells = await queries
        .run("aoi_wells", { aoi_wkt: HERO_AOI_WKT })
        .then((r) => toWells(r.rows))
        .catch(() => []);
    }
    return { ids: defs.map((d) => d.id), tilesets, wells };
  }

  return {
    load(ids) {
      const key = [...ids].sort().join(",");
      let p = inflight.get(key);
      if (!p) {
        p = resolve(ids).finally(() => inflight.delete(key));
        inflight.set(key, p);
      }
      return p;
    },
  };
}

export async function fetchTilesetInfo(fetchFn: typeof fetch = fetch): Promise<Record<string, TilesetInfo>> {
  const res = await fetchFn("/api/tiles/info");
  if (!res.ok) throw new Error(`tile info ${res.status}`);
  return (await res.json()) as Record<string, TilesetInfo>;
}
