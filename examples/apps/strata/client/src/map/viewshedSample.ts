// Whether the ground under the cursor is one the pad can be seen from. The viewshed tiles are pictures, so the map cannot say; the tile under
// the cursor is read from the same archive and its pixel looked at: a pixel with colour is visible, a clear one is not.
import { PMTiles } from "pmtiles";
import { RetryingSource } from "./pmtilesSource";
import type { TilesetInfo, ViewshedRow } from "../shared";

/** The least alpha of a visible pixel: the tiles draw it at 150 of 255 and leave the rest clear; a low zoom blends the edge, so the half of it counts. */
export const VISIBLE_ALPHA = 64;
const TILE = 256;

/** The tile of a point at a zoom, and the pixel of that tile it falls on. */
export function pixelOf(lng: number, lat: number, z: number): { z: number; x: number; y: number; px: number; py: number } {
  const n = 2 ** z;
  const fx = ((lng + 180) / 360) * n;
  const rad = (lat * Math.PI) / 180;
  const fy = ((1 - Math.log(Math.tan(rad) + 1 / Math.cos(rad)) / Math.PI) / 2) * n;
  const x = Math.min(n - 1, Math.max(0, Math.floor(fx)));
  const y = Math.min(n - 1, Math.max(0, Math.floor(fy)));
  return { z, x, y, px: Math.min(TILE - 1, Math.max(0, Math.floor((fx - x) * TILE))), py: Math.min(TILE - 1, Math.max(0, Math.floor((fy - y) * TILE))) };
}

/** The zoom of the tiles to read: the map's, rounded, held to the tileset's own. */
export const tileZoom = (mapZoom: number, info: Pick<TilesetInfo, "minzoom" | "maxzoom">): number => Math.min(info.maxzoom, Math.max(info.minzoom, Math.round(mapZoom)));

/** Whether a point is inside the ring the viewshed was computed in (an equirectangular distance, as the ring is drawn). */
export function insideRing(lng: number, lat: number, v: Pick<ViewshedRow, "pad_lon" | "pad_lat" | "radius_km">): boolean {
  const km = Math.hypot((lng - v.pad_lon) * 111.32 * Math.cos((v.pad_lat * Math.PI) / 180), (lat - v.pad_lat) * 110.574);
  return km <= v.radius_km;
}

/** The alpha channel of a tile, or null where the tile is not in the archive (the viewshed has no tile there: no pixel is visible). */
export type AlphaTile = (z: number, x: number, y: number) => Promise<Uint8Array | null>;

/** Whether the pixel of a point is visible, from a source of tiles. */
export async function visibleAt(lng: number, lat: number, mapZoom: number, info: Pick<TilesetInfo, "minzoom" | "maxzoom">, tile: AlphaTile): Promise<boolean> {
  const p = pixelOf(lng, lat, tileZoom(mapZoom, info));
  const a = await tile(p.z, p.x, p.y);
  return a ? a[p.py * TILE + p.px] >= VISIBLE_ALPHA : false;
}

/** Tiles of an archive as alpha channels, kept for a while: the picture is decoded in the browser. */
export function archiveAlpha(url: string, keep = 48): AlphaTile {
  const archive = new PMTiles(new RetryingSource(url));
  const held = new Map<string, Promise<Uint8Array | null>>();
  return (z, x, y) => {
    const key = `${z}/${x}/${y}`;
    const have = held.get(key);
    if (have) return have;
    const p = archive
      .getZxy(z, x, y)
      .then(async (r) => {
        if (!r) return null;
        const bitmap = await createImageBitmap(new Blob([r.data], { type: "image/png" }));
        const canvas = document.createElement("canvas");
        canvas.width = canvas.height = TILE;
        const ctx = canvas.getContext("2d", { willReadFrequently: true })!;
        ctx.drawImage(bitmap, 0, 0, TILE, TILE);
        const px = ctx.getImageData(0, 0, TILE, TILE).data;
        const alpha = new Uint8Array(TILE * TILE);
        for (let i = 0; i < alpha.length; i++) alpha[i] = px[i * 4 + 3];
        return alpha;
      })
      .catch(() => null);
    held.set(key, p);
    if (held.size > keep) held.delete(held.keys().next().value as string);
    return p;
  };
}
