import type { Theme } from "../shell/Theme";

/** The basemaps the stage can show: the two gray canvases follow the theme, imagery and topo are the presenter's choice. */
export type BasemapId = "light" | "dark" | "imagery" | "topo";
/** What the presenter picks: gray follows the theme (light gray on the light stage, dark gray on the dark one). */
export type BasemapChoice = "gray" | "imagery" | "topo";

export const BASEMAP_CHOICES: { id: BasemapChoice; label: string }[] = [
  { id: "gray", label: "Gray" },
  { id: "imagery", label: "Imagery" },
  { id: "topo", label: "Topo" },
];

/** The ArcGIS services these are served from. Keyless; they are the providers GeoBrix's own static maps use. */
export const BASEMAP_HOST = "https://services.arcgisonline.com";

export interface BasemapSpec {
  id: BasemapId;
  label: string;
  /** The service's folder and name under /ArcGIS/rest/services. */
  service: string;
  /** The deepest level the service has tiles for. Deeper than this the map stretches this level instead of asking. */
  maxzoom: number;
  /** The credit the service's own metadata names. */
  credit: string;
}

export const BASEMAPS: Record<BasemapId, BasemapSpec> = {
  light: { id: "light", label: "World Light Gray Base", service: "Canvas/World_Light_Gray_Base", maxzoom: 16, credit: "Esri, HERE, Garmin, © OpenStreetMap contributors, and the GIS user community" },
  dark: { id: "dark", label: "World Dark Gray Base", service: "Canvas/World_Dark_Gray_Base", maxzoom: 16, credit: "Esri, HERE, Garmin, © OpenStreetMap contributors, and the GIS user community" },
  imagery: { id: "imagery", label: "World Imagery", service: "World_Imagery", maxzoom: 19, credit: "Source: Esri, Vantor, Earthstar Geographics, and the GIS User Community" },
  topo: {
    id: "topo",
    label: "World Topo",
    service: "World_Topo_Map",
    maxzoom: 19,
    credit:
      "Sources: Esri, HERE, Garmin, Intermap, increment P Corp., GEBCO, USGS, FAO, NPS, NRCAN, GeoBase, IGN, Kadaster NL, Ordnance Survey, Esri Japan, METI, Esri China (Hong Kong), © OpenStreetMap contributors, and the GIS User Community",
  },
};

/** The legend's words for the photo under the NAIP flights. */
export const PHOTO_BASEMAP_LABEL = "Esri World Imagery, outside the NAIP flights";

/** A step that draws the NAIP photo has the Esri photo basemap under it where the flights do not reach, so no edge of the data shows as a void; the presenter's own pick (topo) stays. */
export function underPhoto(choice: BasemapChoice, layers: readonly string[]): BasemapChoice {
  return choice === "gray" && layers.includes("imagery") ? "imagery" : choice;
}

/** The basemap on show: an explicit choice stays through a theme change; gray follows the theme. */
export function resolveBasemap(choice: BasemapChoice, theme: Theme): BasemapId {
  return choice === "gray" ? (theme === "light" ? "light" : "dark") : choice;
}

/** The tile URL of the service, in the form Esri's tile route takes: level, row, column. */
export function basemapTileUrl(id: BasemapId, z: number, y: number, x: number): string {
  return `${BASEMAP_HOST}/ArcGIS/rest/services/${BASEMAPS[id].service}/MapServer/tile/${z}/${y}/${x}`;
}

/** The URL template MapLibre gets: the `basemap` protocol, so a tile that cannot be had becomes a clear tile. */
export function basemapTemplate(id: BasemapId): string {
  return `basemap://${id}/{z}/{y}/{x}`;
}

/** The credit line: the provider's required "Powered by Esri", then the service's own source credits. The service names Esri first ("Esri, HERE, ..."): after "Powered by Esri" that is said once, so it is left off. */
export function basemapAttribution(id: BasemapId): string {
  const sources = BASEMAPS[id].credit.replace(/^(?:Sources?: )?Esri, /, "");
  return `Powered by <a href="https://www.esri.com" target="_blank" rel="noopener noreferrer">Esri</a> | ${sources}`;
}

/** The MapLibre source of a basemap. */
export function basemapSource(id: BasemapId) {
  return { type: "raster" as const, tiles: [basemapTemplate(id)], tileSize: 256, maxzoom: BASEMAPS[id].maxzoom, attribution: basemapAttribution(id) };
}

export const BASEMAP_SOURCE = "basemap";
export const BASEMAP_LAYER = "strata-basemap";

// A 1 x 1 transparent PNG, every channel 0: the stage shows through where a tile could not be had. (The one that stood here, `...mNkYPhfDwAChwGA60e6kg...`, was the
// pixel rgba(0, 0, 255, 127): a half-opaque blue, drawn wherever a basemap tile failed.)
export const CLEAR = Uint8Array.from(atob("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAAC0lEQVR4nGNgAAIAAAUAAXpeqz8AAAAASUVORK5CYII="), (c) => c.charCodeAt(0));

/** How long the provider is left alone after it failed to answer. */
export const RETRY_MS = 30_000;
/** Tiles that fail in a row, once the provider has answered, before it is left alone. */
export const FAILURES_BEFORE_PAUSE = 3;

export interface HealthOpts {
  now?: () => number;
  /** Told once each time the provider is given up on. */
  onDown?: (why: string) => void;
}

/**
 * Whether the provider answers. The first tile asked for is a probe, and the others wait for it, so a blocked network costs
 * one failed request, not one per tile. After a failure the provider is left alone for RETRY_MS (tiles come back clear), then
 * the next tile is a probe again. Once it answers, a run of failures pauses it the same way.
 */
export class Health {
  private state: "unknown" | "up" | "down" = "unknown";
  private until = 0;
  private misses = 0;
  private probe: Promise<void> | null = null;
  private release: () => void = () => undefined;
  private readonly now: () => number;
  private readonly onDown: (why: string) => void;

  constructor(o: HealthOpts = {}) {
    this.now = o.now ?? (() => Date.now());
    this.onDown = o.onDown ?? (() => undefined);
  }

  /** Whether to ask the provider for this tile. May wait for the probe that is out. */
  async admit(): Promise<boolean> {
    if (this.state === "down" && this.now() >= this.until) this.state = "unknown";
    if (this.state === "down") return false;
    if (this.state === "up") return true;
    if (this.probe) {
      await this.probe;
      return this.admit();
    }
    // This tile is the probe: the others wait on `probe` until it is answered.
    let done!: () => void;
    this.probe = new Promise<void>((r) => (done = r));
    this.release = () => {
      this.probe = null;
      done();
    };
    return true;
  }

  /** The provider answered. */
  ok(): void {
    this.state = "up";
    this.misses = 0;
    this.release();
  }

  /** The provider did not answer (a network failure, or a server error). */
  fail(why: string): void {
    this.misses += 1;
    if (this.state === "unknown" || this.misses >= FAILURES_BEFORE_PAUSE) {
      this.state = "down";
      this.until = this.now() + RETRY_MS;
      this.misses = 0;
      this.onDown(why);
    }
    this.release();
  }

  /** A tile the service does not have (a 404 beyond its coverage): the service is fine. */
  missing(): void {
    if (this.state === "unknown") this.state = "up";
    this.release();
  }

  /** The tile was cancelled before the provider answered: it says nothing, and the next tile asked for is the probe. */
  cancelled(): void {
    this.release();
  }

  get status(): "unknown" | "up" | "down" {
    return this.state;
  }
}

interface ProtocolParams {
  url: string;
}
type ProtocolResult = { data: ArrayBuffer | Uint8Array };

const URL_RE = /^basemap:\/\/(light|dark|imagery|topo)\/(\d+)\/(\d+)\/(\d+)$/;

/**
 * The `basemap://<id>/z/y/x` handler. A tile the network cannot give, or the service does not have, is a clear tile, so the
 * map shows the stage behind it and the data layers keep working; the first failure is one console warning.
 */
export function makeBasemapProtocol(health: Health, fetchFn: typeof fetch = fetch) {
  return async (params: ProtocolParams, abort?: AbortController): Promise<ProtocolResult> => {
    const m = URL_RE.exec(params.url);
    if (!m) throw new Error(`bad basemap url ${params.url}`);
    if (!(await health.admit())) return { data: CLEAR };
    try {
      const res = await fetchFn(basemapTileUrl(m[1] as BasemapId, Number(m[2]), Number(m[3]), Number(m[4])), { signal: abort?.signal });
      if (res.status === 400 || res.status === 404) {
        health.missing();
        return { data: CLEAR };
      }
      if (!res.ok) throw new Error(`tile ${res.status}`);
      const data = await res.arrayBuffer();
      health.ok();
      return { data };
    } catch (e) {
      // The map moved on and cancelled the tile: not the provider's fault.
      if (abort?.signal.aborted) {
        health.cancelled();
        throw e;
      }
      health.fail(e instanceof Error ? e.message : String(e));
      return { data: CLEAR };
    }
  };
}

/** The one warning when the provider cannot be reached. */
export function downWarning(why: string): string {
  return `Basemap tiles are not reachable (${why}). The map shows the stage background and the data layers carry on. Trying again in ${RETRY_MS / 1000} s.`;
}
