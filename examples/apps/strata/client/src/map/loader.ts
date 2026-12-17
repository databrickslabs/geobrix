import hero from "../../../config/hero_aoi.json";
import type { QueryClient, Row } from "../queries/client";
import { toPlumeAssets } from "./plumeAssets";
import type { ChangeRow, LayerState, PlumeAssets, PlumeRow, ScreeningCell, TilesetInfo, ViewshedRow, WellPoint } from "../shared";
import { toCell } from "./cells";
import { resolveLayers, tilesetsOf } from "./layers";
import { clientCaches } from "../cache/registry";
import { cacheEpoch, withEpoch } from "../cache/epoch";
import { LruMap } from "./lru";
import { wktRings } from "../../../server/aoiGeometry";

/** Resolves a set of layer ids to what the map needs to draw them. */
export interface LayerLoader {
  /** `aoiWkt` is the area the wells layer asks for (the hero area when left out). */
  load(ids: string[], aoiWkt?: string): Promise<LayerState>;
  /** The tilesets the Volume holds, all of them: the + Layers panel offers those whose archive is there. A loader without it offers every layer. */
  tilesets?(): Promise<Record<string, TilesetInfo>>;
}

export const HERO_AOI_WKT: string = hero.wkt;

export function toWells(rows: Row[]): WellPoint[] {
  return rows
    .filter((r) => Number.isFinite(Number(r.lon)) && Number.isFinite(Number(r.lat)))
    .map((r) => {
      const year = r.spud_year == null || r.spud_year === "" ? NaN : Number(r.spud_year);
      return {
        well_id: String(r.well_id ?? ""),
        operator: r.operator == null ? "" : String(r.operator),
        state: r.state == null ? "" : String(r.state),
        status: r.status == null ? "" : String(r.status),
        spud_year: Number.isFinite(year) ? year : null,
        lon: Number(r.lon),
        lat: Number(r.lat),
      };
    });
}

/** The change polygons' rows; a polygon with no id is left out. */
export function toChanges(rows: Row[]): ChangeRow[] {
  const n = (v: unknown): number | null => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? null : Number(v));
  const b = (v: unknown): boolean => v === true || v === "true" || v === 1;
  return rows
    .filter((r) => r.id != null && String(r.id) !== "")
    .map((r) => ({ id: String(r.id), acres: n(r.acres), first_year: n(r.first_year), last_year: n(r.last_year), nearest_well_m: n(r.nearest_well_m), has_well_100m: b(r.has_well_100m), is_pad: b(r.is_pad) }));
}

/** The screened cells from the `scale_screening_cells` rows and the size of a cell (`cell_deg` of the run row, 0.04 degrees). */
export function toCells(rows: Row[], deg: number): ScreeningCell[] {
  return rows.flatMap((r) => {
    const c = toCell(r, deg);
    return c ? [c] : [];
  });
}

/** The outer rings of GeoJSON polygons and multipolygons (text, as `st_asgeojson` gives them): the outlines of the counties. A row that does not parse is left out. */
export function toRings(rows: Row[]): [number, number][][] {
  const rings: [number, number][][] = [];
  for (const r of rows) {
    try {
      const g = JSON.parse(String(r.geojson)) as { type: string; coordinates: unknown };
      const polys = g.type === "Polygon" ? [g.coordinates as number[][][]] : g.type === "MultiPolygon" ? (g.coordinates as number[][][][]) : [];
      for (const p of polys) if (p[0]) rings.push(p[0].map(([x, y]) => [x, y] as [number, number]));
    } catch {
      // not GeoJSON: no outline for this row
    }
  }
  return rings;
}

/** The outer ring of each county of the rows, with the county's name: the two counties are drawn each in its own colour and named. A row that does not parse is left out. */
export function toCounties(rows: Row[]): { name: string; ring: [number, number][] }[] {
  return rows.flatMap((r) => toRings([r]).map((ring) => ({ name: String(r.name ?? ""), ring })));
}

/** A dot for each change polygon: its place and its acres. */
export function toDots(rows: Row[]): { lon: number; lat: number; acres: number }[] {
  return rows.flatMap((r) => {
    const lon = Number(r.lon);
    const lat = Number(r.lat);
    return Number.isFinite(lon) && Number.isFinite(lat) ? [{ lon, lat, acres: Number.isFinite(Number(r.acres)) ? Number(r.acres) : 0 }] : [];
  });
}

/** The pad's viewshed row; null when the row lacks the pad's place or its area. */
export function toViewshed(row: Row | undefined): ViewshedRow | null {
  if (!row) return null;
  const n = (v: unknown): number => (v === null || v === undefined || v === "" ? NaN : Number(v));
  const v = { pad_id: String(row.pad_id ?? ""), pad_lon: n(row.pad_lon), pad_lat: n(row.pad_lat), elevation_m: n(row.elevation_m), observer_height_m: n(row.observer_height_m), target_height_m: n(row.target_height_m), radius_km: n(row.radius_km), visible_acres: n(row.visible_acres), visible_km2: n(row.visible_km2) };
  return Number.isFinite(v.pad_lon) && Number.isFinite(v.pad_lat) && Number.isFinite(v.visible_acres) ? v : null;
}

export interface LoaderDeps {
  /** GET /api/tiles/info: the tilesets the Volume holds. */
  fetchInfo: () => Promise<Record<string, TilesetInfo>>;
  queries: QueryClient;
  /** How long a resolved result is reused. A rerun of the pipeline shows up after this. */
  ttlMs?: number;
  now?: () => number;
}

export const LOADER_TTL_MS = 10 * 60 * 1000;
/** How many areas the loader keeps wells for: each drawn area is a new one, so the oldest go. */
export const LOADER_AREAS = 16;

/**
 * The production loader: the tileset descriptions (read once from the archive headers) and, when the wells layer
 * is on, the wells inside the AOI of the step (the hero AOI, or the lease chosen on the switch), which deck.gl draws over the tiles.
 *
 * What it resolves is kept for the TTL: a step that keeps the layers of the step before it does not load them
 * again, and the wells query runs once per AOI, not on every key press.
 */
export function makeLayerLoader({ fetchInfo, queries, ttlMs = LOADER_TTL_MS, now = () => Date.now() }: LoaderDeps): LayerLoader {
  type Held<T> = { at: number; value: Promise<T> };
  let info: Held<Record<string, TilesetInfo>> | null = null;
  const wellsByAoi = new LruMap<string, Held<WellPoint[]>>(LOADER_AREAS);
  let changeRows: Held<ChangeRow[]> | null = null;
  let aoiSRows: Held<{ rings: [number, number][][]; counties: { name: string; ring: [number, number][] }[]; dots: { lon: number; lat: number; acres: number }[] }> | null = null;
  let aoiSMeta: Held<ChangeRow[]> | null = null;
  let plumeRows: Held<PlumeRow[]> | null = null;
  let plumeAssetRows: Held<PlumeAssets | null> | null = null;
  let yearRows: Held<{ older: string; newer: string } | null> | null = null;
  let cellRows: Held<ScreeningCell[]> | null = null;
  const layerSets = new LruMap<string, Held<LayerState>>(LOADER_AREAS);

  clientCaches.register("map.layer-data", "the tileset descriptions and the well, change, plume and screening rows the layers loaded (kept 10 minutes)", () => {
    const single = [info, changeRows, aoiSRows, aoiSMeta, plumeRows, plumeAssetRows, yearRows, cellRows].filter((h) => h !== null).length;
    info = changeRows = aoiSRows = aoiSMeta = plumeRows = plumeAssetRows = yearRows = cellRows = null;
    return single + wellsByAoi.clear() + layerSets.clear();
  });

  /** A held promise while it is pending or fresh; a failure is dropped so the next call asks again. */
  function hold<T>(held: Held<T> | null | undefined, make: () => Promise<T>, set: (h: Held<T> | null) => void): Promise<T> {
    if (held && now() - held.at < ttlMs) return held.value;
    const value = make();
    const entry: Held<T> = { at: now(), value };
    set(entry);
    value.catch(() => {
      set(null);
    });
    return value;
  }

  const infos = () =>
    hold(info, fetchInfo, (h) => {
      info = h;
    });

  const wells = (aoi: string) =>
    hold(
      wellsByAoi.get(aoi),
      () => queries.run("aoi_wells", { aoi_wkt: aoi }).then((r) => toWells(r.rows)),
      (h) => (h ? wellsByAoi.set(aoi, h) : wellsByAoi.delete(aoi)),
    );

  const changes = () =>
    hold(
      changeRows,
      () => queries.run("change_polygons").then((r) => toChanges(r.rows)),
      (h) => {
        changeRows = h;
      },
    );

  const years = () =>
    hold(
      yearRows,
      () =>
        queries.run("change_summary").then((r) => {
          const row = r.rows.find((x) => String(x.aoi_name) === "hero") ?? r.rows[0];
          return row && row.since_year != null && row.to_year != null ? { older: String(row.since_year), newer: String(row.to_year) } : null;
        }),
      (h) => {
        yearRows = h;
      },
    );

  const scaleChange = () =>
    hold(
      aoiSRows,
      async () => {
        const [outline, dots] = await Promise.all([queries.run("scale_aoi_s_outline"), queries.run("scale_change_centroids")]);
        return { rings: toRings(outline.rows), counties: toCounties(outline.rows), dots: toDots(dots.rows) };
      },
      (h) => {
        aoiSRows = h;
      },
    );
  const scaleChangeMeta = () =>
    hold(
      aoiSMeta,
      () => queries.run("scale_change_polygons_meta").then((r) => toChanges(r.rows)),
      (h) => {
        aoiSMeta = h;
      },
    );

  const n = (v: unknown): number | null => (v == null || v === "" || !Number.isFinite(Number(v)) ? null : Number(v));
  const plumeAssets = () =>
    hold(
      plumeAssetRows,
      async () => {
        const [rows, ring] = await Promise.all([queries.run("emit_plume_assets"), queries.run("emit_plume_ring")]);
        // No rows (the plumes are not made in this workspace yet): nothing to halo, and the layer says it is building.
        return rows.rows.length === 0 && ring.rows.length === 0 ? null : toPlumeAssets(rows.rows, ring.rows);
      },
      (h) => {
        plumeAssetRows = h;
      },
    );
  const plumes = () =>
    hold(
      plumeRows,
      () =>
        queries.run("emit_plumes_meta").then((r) =>
          r.rows
            .filter((x) => x.emit_id != null)
            .map((x) => ({ emit_id: String(x.emit_id), nearest_well_m: n(x.nearest_well_m), active_wells_near: n(x.active_wells_near), max_conc_ppmm: n(x.max_conc_ppmm), wells_near: n(x.wells_near), pads_near: n(x.pads_near) })),
        ),
      (h) => {
        plumeRows = h;
      },
    );

  const cells = () =>
    hold(
      cellRows,
      async () => {
        const [run, rows] = await Promise.all([queries.run("scale_screening_run"), queries.run("scale_screening_cells")]);
        return toCells(rows.rows, Number(run.rows[0]?.cell_deg));
      },
      (h) => {
        cellRows = h;
      },
    );

  async function resolve(ids: string[], aoiWkt: string, forget: () => void): Promise<LayerState> {
    const defs = resolveLayers(ids);
    const all = await infos();
    const tilesets: Record<string, TilesetInfo> = {};
    for (const t of tilesetsOf(defs)) if (all[t]) tilesets[t] = all[t];
    let points: WellPoint[] = [];
    if (defs.some((d) => d.id === "wells")) {
      // The wells are drawn over the tiles: a failed query leaves the tiles to draw, and is asked again next time.
      points = await wells(aoiWkt).catch(() => {
        forget();
        return [];
      });
    }
    const state: LayerState = { ids: defs.map((d) => d.id), tilesets, wells: points };
    if (defs.some((d) => d.id === "lease_wells")) state.aoi = wktRings(aoiWkt);
    // The tooltip of a change polygon reads the table: a failed query leaves the tiles to draw, and is asked again next time.
    if (defs.some((d) => d.id === "change")) {
      state.changes = await changes().catch(() => {
        forget();
        return [];
      });
      const y = await years().catch(() => null);
      if (y) state.changeYears = y;
    }
    // The change over Loving and Ward: the tiles carry each polygon's acres and flags, the table gives the flights and the nearest well, and a data layer
    // draws the counties and a dot for each polygon below the first zoom of the tiles. A failed query leaves the tiles to draw.
    if (defs.some((d) => d.id === "change_aoi_s")) {
      const meta = await scaleChangeMeta().catch(() => {
        forget();
        return [];
      });
      state.changes = [...(state.changes ?? []), ...meta];
    }
    // The tooltip of a methane plume reads the table for its distance to the nearest well: a failed query (the table is only where the plumes are made) leaves the tiles to draw.
    if (defs.some((d) => d.id === "emit_plumes")) {
      state.plumes = await plumes().catch(() => {
        forget();
        return [];
      });
    }
    // The wells and pads within 1 km of the strongest plume, and the line 1 km from it: a failed query leaves the tiles to draw.
    if (defs.some((d) => d.id === "emit_assets")) {
      const a = await plumeAssets().catch(() => {
        forget();
        return null;
      });
      if (a) state.plumeAssets = a;
    }
    if (defs.some((d) => d.id === "scale_change" || d.id === "counties")) {
      const over = await scaleChange().catch(() => {
        forget();
        return null;
      });
      if (over) state.scaleChange = over;
    }
    // The pad's viewshed: its place and its numbers. A failed query leaves the tiles to draw, and is asked again next time.
    if (defs.some((d) => d.id === "viewshed")) {
      const row = await queries
        .run("viewshed_summary")
        .then((r) => toViewshed(r.rows[0]))
        .catch(() => {
          forget();
          return null;
        });
      if (row) state.viewshed = row;
    }
    // The screened cells: a failed query leaves the rest to draw, and is asked again next time.
    if (defs.some((d) => d.id === "screening")) {
      state.cells = await cells().catch(() => {
        forget();
        return [];
      });
    }
    return state;
  }

  return {
    tilesets: () => infos(),
    load(ids, aoiWkt = HERO_AOI_WKT) {
      const defs = resolveLayers(ids);
      // The wells depend on the area, so a layer set with them is kept per area.
      const key = defs.map((d) => d.id).join(",") + (defs.some((d) => d.id === "wells" || d.id === "lease_wells") ? `@${aoiWkt}` : "");
      return hold(
        layerSets.get(key),
        () => resolve(ids, aoiWkt, () => void Promise.resolve().then(() => layerSets.delete(key))),
        (h) => (h ? layerSets.set(key, h) : layerSets.delete(key)),
      );
    },
  };
}

export async function fetchTilesetInfo(fetchFn: typeof fetch = fetch): Promise<Record<string, TilesetInfo>> {
  const res = await fetchFn(withEpoch("/api/tiles/info", cacheEpoch.get()));
  if (!res.ok) throw new Error(`tile info ${res.status}`);
  return (await res.json()) as Record<string, TilesetInfo>;
}
