import { FetchSource, PMTiles, Protocol } from "pmtiles";
import { cacheEpoch, EPOCH_PARAM, withEpoch } from "../cache/epoch";
import type { TileSource } from "../shell/Footer";
import { FALLBACK_PARAM, fallbackSetting } from "./engineState";
import { parseSourceHeader, type TileTelemetry } from "./telemetry";
import { TilePrefetch } from "./flight";
import { priorityInit, priorityOf, priorityOfUrl, type TilePriority } from "./tilePriority";

/**
 * The archive a tileset is read from with the pmtiles protocol (a range route on the server). After "Clear cache" the URL carries the cache epoch, so the
 * browser's kept ranges of the old URL are never asked for again (and the reader opens the archive afresh).
 */
export function archiveUrl(tileset: string, epoch: string = cacheEpoch.get()): string {
  return withEpoch(`/api/pmtiles/${tileset}.pmtiles`, epoch);
}

/**
 * The tile URL template MapLibre gets for a source.
 * Volume: the pmtiles protocol on the archive. Engines: the `strata` protocol, which asks the tile route.
 * Both carry the cache epoch once there is one (see cache/epoch.ts).
 */
export function tileUrls(source: TileSource, tileset: string, epoch: string = cacheEpoch.get(), fallback: boolean = fallbackSetting.get()): string[] {
  if (source === "volume") return [`pmtiles://${archiveUrl(tileset, epoch)}/{z}/{x}/{y}`];
  // With the fallback off the URL says so, so the map asks again when the setting changes and the route does not give the Volume's tile.
  const q = [epoch ? `${EPOCH_PARAM}=${epoch}` : "", fallback ? "" : `${FALLBACK_PARAM}=0`].filter(Boolean).join("&");
  return [`strata://${source}/${tileset}/{z}/{x}/{y}${q ? `?${q}` : ""}`];
}

export const TILE_URL = /(\d+)\/(\d+)\/(\d+)$/;

/** The request header that turns the route's fallback off (server `FALLBACK_HEADER`). */
export const FALLBACK_HEADER = "x-strata-fallback";

/** A `strata://<source>/<tileset>/z/x/y` URL, with the cache epoch after it once there is one. */
const ENGINE_URL = new RegExp(`^strata:\\/\\/(\\w+)\\/(\\w+)\\/(\\d+)\\/(\\d+)\\/(\\d+)(?:\\?(?:${EPOCH_PARAM}=([a-z0-9]+))?&?(?:${FALLBACK_PARAM}=(0))?)?$`);

/** Whether a tileset is drawn from images (or heights), not vector features: an empty tile of it is no tile, not zero bytes. */
export const VECTOR_TILESETS: readonly string[] = ["vector_basin", "change", "change_aoi_s", "contours"];
export function isRaster(tileset: string): boolean {
  return !VECTOR_TILESETS.includes(tileset);
}

/** What a hop in front of the app answers when it is busy or drops a call: a moment later the same read works. A 4xx is the app's real answer and is never tried again. */
export const RETRY_STATUS: ReadonlySet<number> = new Set([502, 503, 504]);
export const RETRY_TRIES = 3;
export const RETRY_BASE_MS = 200;

/** The wait before try `n` (1 for the second): 200 ms, then 400 ms, each stretched or shortened by up to 30% so a room of browsers does not come back together. */
export const backoffMs = (n: number, random: () => number = Math.random): number => RETRY_BASE_MS * 2 ** (n - 1) * (0.7 + random() * 0.6);

const wait = (ms: number, signal?: AbortSignal) =>
  new Promise<void>((resolve, reject) => {
    if (signal?.aborted) return reject(new DOMException("aborted", "AbortError"));
    const t = setTimeout(resolve, ms);
    signal?.addEventListener("abort", () => (clearTimeout(t), reject(new DOMException("aborted", "AbortError"))), { once: true });
  });

/** A GET that is tried again (three tries in all, jittered) when the answer is a 502, 503 or 504, or the call fails outright; an answer of any other status is returned as it is. */
export async function fetchRetrying(fetchFn: typeof fetch, url: string, init: RequestInit = {}, sleep: (ms: number, s?: AbortSignal) => Promise<void> = wait): Promise<Response> {
  let last: Response | undefined;
  for (let n = 0; n < RETRY_TRIES; n++) {
    if (n > 0) await sleep(backoffMs(n), init.signal ?? undefined);
    try {
      last = await fetchFn(url, init);
    } catch (e) {
      if (init.signal?.aborted || n === RETRY_TRIES - 1) throw e;
      continue;
    }
    if (!RETRY_STATUS.has(last.status)) return last;
  }
  return last as Response;
}

/** The priority of the tile a read of an archive is for, by the abort signal the map gave that tile (the reader hands it to the read). The header and directory reads have none: they are always wanted at once. */
const rangePriority = new WeakMap<AbortSignal, TilePriority>();

/** A PMTiles archive read from the app, with a busy answer (502, 503, 504) of the range route tried again; any other bad answer is still the error the reader raises. */
export class RetryingSource extends FetchSource {
  /**
   * The first bytes of the archive, as the reader's first read returned them: the header and the root directory, and often the first leaf directory too, lie
   * inside it. A later read that falls wholly inside is answered from here, without a round trip (the reader would ask the Volume for the leaf directory again
   * before the first tile, a serial hop of its own).
   */
  private head: { data: ArrayBuffer; etag?: string; cacheControl?: string; expires?: string } | null = null;

  /** One read, with the priority of the tile it is for (see `rangePriority`). The reader builds the request's headers before its first wait, so they are the source's only for the call. */
  private read(offset: number, length: number, signal?: AbortSignal, etag?: string) {
    const p = signal ? rangePriority.get(signal) : undefined;
    if (!p || p === "view") return super.getBytes(offset, length, signal, etag);
    this.setHeaders(new Headers(priorityInit(p).headers));
    try {
      return super.getBytes(offset, length, signal, etag);
    } finally {
      this.setHeaders(new Headers());
    }
  }

  async getBytes(offset: number, length: number, signal?: AbortSignal, etag?: string) {
    const h = this.head;
    if (h && offset > 0 && offset + length <= h.data.byteLength && (!etag || !h.etag || etag === h.etag)) {
      return { ...h, data: h.data.slice(offset, offset + length) };
    }
    for (let n = 0; ; n++) {
      try {
        const got = await this.read(offset, length, signal, etag);
        if (offset === 0 && !this.head) this.head = got;
        return got;
      } catch (e) {
        const busy = e instanceof Error && /^Bad response code: (502|503|504)$/.test(e.message);
        if (!busy || n >= RETRY_TRIES - 1 || signal?.aborted) throw e;
        await wait(backoffMs(n + 1), signal);
      }
    }
  }
}

let protocol: Protocol | null = null;

/** The one pmtiles protocol of the page: the archives it holds open (each with its header and directories) are what the map's reads and the warm-up share. */
export function sharedProtocol(): Protocol {
  return (protocol ??= new Protocol());
}

/**
 * Opens every archive of the catalog and reads its header, once, as the page starts: the header and the root directory (and the leaf directory inside the first
 * read) are then held, and the first tile of a step is one round trip, not three. They do not change for an archive (the URL carries the cache epoch), so a step
 * that comes later finds them. A failure is of no concern here: the map asks again when it needs the tile.
 */
export async function warmArchives(tilesets: readonly string[], pm: Protocol = sharedProtocol(), epoch: string = cacheEpoch.get()): Promise<number> {
  const done = await Promise.all(
    tilesets.map(async (t) => {
      const url = archiveUrl(t, epoch);
      if (!pm.tiles.has(url)) pm.add(new PMTiles(new RetryingSource(url)));
      try {
        await pm.tiles.get(url)?.getHeader();
        return 1;
      } catch {
        return 0;
      }
    }),
  );
  return done.reduce<number>((a, b) => a + b, 0);
}

/** The archive a `pmtiles://<archive url>[/z/x/y]` URL names. */
export const archiveOfUrl = (url: string): string => url.replace(/^pmtiles:\/\//, "").replace(/\/\d+\/\d+\/\d+$/, "");

/** The pmtiles protocol handler with every archive opened over a retrying source, so a busy range read does not leave a hole in the map. */
export function retryingPmtiles<P extends { url: string }, R>(pm: Protocol, handler: (p: P, a: AbortController) => Promise<R>) {
  return (params: P, abort: AbortController): Promise<R> => {
    const url = archiveOfUrl(params.url);
    if (!pm.tiles.has(url)) pm.add(new PMTiles(new RetryingSource(url)));
    if (TILE_URL.test(params.url) && !rangePriority.has(abort.signal)) rangePriority.set(abort.signal, priorityOfUrl(params.url));
    return handler(params, abort);
  };
}

interface ProtocolParams {
  url: string;
}
type ProtocolResult = { data: ArrayBuffer | Uint8Array | null };

/**
 * The `strata://<source>/<tileset>/z/x/y` handler: one GET on the tile route. It records the latency and the
 * x-strata-source header, so the footer can say when an engine tile came from the Volume instead.
 */
export function makeEngineProtocol(telemetry: TileTelemetry, origin: () => string, fetchFn: typeof fetch = fetch) {
  return async (params: ProtocolParams, abort?: AbortController, hint?: TilePriority): Promise<ProtocolResult> => {
    const m = ENGINE_URL.exec(params.url);
    if (!m) throw new Error(`bad tile url ${params.url}`);
    const [, source, tileset, z, x, y, epoch, off] = m;
    const t0 = performance.now();
    // The tiles of the view go first: a tile that is not says so, and the server reads it after them.
    const priority = hint ?? priorityOf(tileset, Number(z), Number(x), Number(y));
    const wanted = priorityInit(priority);
    const headers = { ...(off ? { [FALLBACK_HEADER]: "off" } : {}), ...wanted.headers };
    const res = await fetchRetrying(fetchFn, withEpoch(`${origin()}/api/tiles/${source}/${tileset}/${z}/${x}/${y}`, epoch ?? ""), {
      signal: abort?.signal,
      ...(Object.keys(headers).length ? { headers } : {}),
      ...(wanted.priority ? { priority: wanted.priority } : {}),
    });
    const ms = performance.now() - t0;
    const { servedBy, fallback, failed, layers } = parseSourceHeader(res.headers.get("x-strata-source"));
    telemetry.record({ requested: source as TileSource, servedBy, fallback, failed, layers, tileset, key: `${z}/${x}/${y}`, ms, priority, recorded: res.headers.get("x-strata-recorded") === "hit" });
    // An empty tile is answered as the pmtiles protocol answers a tile its archive does not hold: an empty vector tile, and for an image or an elevation tile no tile (never an
    // image of our own: the one that stood here was a half-opaque blue pixel, and drew a blue band past the edge of the data on every engine but the Volume).
    if (res.status === 204) return { data: isRaster(tileset) ? null : new Uint8Array(0) };
    if (!res.ok) throw new Error(`tile ${res.status}`);
    return { data: await res.arrayBuffer() };
  };
}

/** Wraps a pmtiles protocol handler to time each tile read for the telemetry. */
export function timedVolumeProtocol(
  inner: (params: ProtocolParams, abort: AbortController) => Promise<ProtocolResult>,
  telemetry: TileTelemetry,
) {
  return async (params: ProtocolParams, abort: AbortController, hint?: TilePriority): Promise<ProtocolResult> => {
    const isTile = TILE_URL.test(params.url);
    const priority = hint ?? (isTile ? priorityOfUrl(params.url) : "view");
    if (isTile) rangePriority.set(abort.signal, priority);
    const t0 = performance.now();
    const out = await inner(params, abort);
    if (isTile) telemetry.record({ requested: "volume", servedBy: "volume", fallback: null, tileset: /\/([a-z0-9_]+)\.pmtiles/.exec(params.url)?.[1], ms: performance.now() - t0, priority });
    return out;
  };
}

type Handler = (params: ProtocolParams, abort: AbortController, hint?: TilePriority) => Promise<ProtocolResult>;

/** The tiles the page asked for ahead of the map (the destination of a flight), each answered once to the map's own request for it. */
export const tilePrefetch = new TilePrefetch<ProtocolResult>();

/** A protocol handler that answers from what was asked for ahead when it has the tile, and asks otherwise. */
export function aheadOf(handler: Handler): Handler {
  return (params, abort, hint) => tilePrefetch.take(params.url) ?? handler(params, abort, hint);
}

const askers: Record<string, Handler> = {};

/** The handlers a prefetch asks through, by the scheme of the tile URL (`pmtiles`, `strata`). */
export function registerAskers(handlers: Record<string, Handler>): void {
  Object.assign(askers, handlers);
}

/** Asks for tiles now, in view priority whatever the camera is doing, to be answered when the map asks for them. Returns how many were asked for. */
export function prefetchTiles(urls: readonly string[]): number {
  let n = 0;
  for (const url of urls) {
    const ask = askers[url.slice(0, url.indexOf(":"))];
    if (!ask || tilePrefetch.has(url)) continue;
    tilePrefetch.put(url, ask({ url }, new AbortController(), "view"));
    n++;
  }
  return n;
}
