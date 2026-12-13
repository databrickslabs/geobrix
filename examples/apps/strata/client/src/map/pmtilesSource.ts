import type { TileSource } from "../shell/Footer";
import { parseSourceHeader, type TileTelemetry } from "./telemetry";

/** The archive a tileset is read from with the pmtiles protocol (a range route on the server). */
export function archiveUrl(tileset: string): string {
  return `/api/pmtiles/${tileset}.pmtiles`;
}

/**
 * The tile URL template MapLibre gets for a source.
 * Volume: the pmtiles protocol on the archive. Engines: the `strata` protocol, which asks the tile route.
 */
export function tileUrls(source: TileSource, tileset: string): string[] {
  return source === "volume" ? [`pmtiles://${archiveUrl(tileset)}/{z}/{x}/{y}`] : [`strata://${source}/${tileset}/{z}/{x}/{y}`];
}

export const TILE_URL = /(\d+)\/(\d+)\/(\d+)$/;

const CLEAR_PNG = Uint8Array.from(
  atob("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg=="),
  (c) => c.charCodeAt(0),
);

/** Whether a tileset is drawn from images, so an empty tile needs a transparent image rather than no bytes. */
export const VECTOR_TILESETS: readonly string[] = ["vector_basin", "change", "change_aoi_s", "contours"];
export function isRaster(tileset: string): boolean {
  return !VECTOR_TILESETS.includes(tileset);
}

interface ProtocolParams {
  url: string;
}
type ProtocolResult = { data: ArrayBuffer | Uint8Array };

/**
 * The `strata://<source>/<tileset>/z/x/y` handler: one GET on the tile route. It records the latency and the
 * x-strata-source header, so the footer can say when an engine tile came from the Volume instead.
 */
export function makeEngineProtocol(telemetry: TileTelemetry, origin: () => string, fetchFn: typeof fetch = fetch) {
  return async (params: ProtocolParams, abort?: AbortController): Promise<ProtocolResult> => {
    const m = /^strata:\/\/(\w+)\/(\w+)\/(\d+)\/(\d+)\/(\d+)$/.exec(params.url);
    if (!m) throw new Error(`bad tile url ${params.url}`);
    const [, source, tileset, z, x, y] = m;
    const t0 = performance.now();
    const res = await fetchFn(`${origin()}/api/tiles/${source}/${tileset}/${z}/${x}/${y}`, { signal: abort?.signal });
    const ms = performance.now() - t0;
    const { servedBy, fallback } = parseSourceHeader(res.headers.get("x-strata-source"));
    telemetry.record({ requested: source as TileSource, servedBy, fallback, ms });
    if (res.status === 204) return { data: isRaster(tileset) ? CLEAR_PNG : new Uint8Array(0) };
    if (!res.ok) throw new Error(`tile ${res.status}`);
    return { data: await res.arrayBuffer() };
  };
}

/** Wraps a pmtiles protocol handler to time each tile read for the telemetry. */
export function timedVolumeProtocol(
  inner: (params: ProtocolParams, abort: AbortController) => Promise<ProtocolResult>,
  telemetry: TileTelemetry,
) {
  return async (params: ProtocolParams, abort: AbortController): Promise<ProtocolResult> => {
    const isTile = TILE_URL.test(params.url);
    const t0 = performance.now();
    const out = await inner(params, abort);
    if (isTile) telemetry.record({ requested: "volume", servedBy: "volume", fallback: null, ms: performance.now() - t0 });
    return out;
  };
}
