import { describe, expect, test, vi } from "vitest";
import {
  BASEMAPS,
  basemapAttribution,
  basemapSource,
  basemapTemplate,
  basemapTileUrl,
  downWarning,
  FAILURES_BEFORE_PAUSE,
  Health,
  makeBasemapProtocol,
  resolveBasemap,
  RETRY_MS,
} from "../map/basemap";

const png = () => new Uint8Array([137, 80, 78, 71]).buffer;
const reply = (status: number) => ({ ok: status >= 200 && status < 300, status, arrayBuffer: async () => png() }) as unknown as Response;
const url = (z = 5, y = 12, x = 9, id = "dark") => ({ url: `basemap://${id}/${z}/${y}/${x}` });

describe("which basemap is on show", () => {
  test("gray is the canvas of the theme", () => {
    expect(resolveBasemap("gray", "light")).toBe("light");
    expect(resolveBasemap("gray", "dark")).toBe("dark");
  });
  test("imagery and topo stay through a theme change", () => {
    for (const choice of ["imagery", "topo"] as const) for (const theme of ["light", "dark"] as const) expect(resolveBasemap(choice, theme)).toBe(choice);
  });
});

describe("the Esri services", () => {
  test("the four tile URLs are the services' own, level then row then column", () => {
    expect(basemapTileUrl("light", 7, 3, 4)).toBe("https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/7/3/4");
    expect(basemapTileUrl("dark", 7, 3, 4)).toBe("https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/7/3/4");
    expect(basemapTileUrl("imagery", 7, 3, 4)).toBe("https://services.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/7/3/4");
    expect(basemapTileUrl("topo", 7, 3, 4)).toBe("https://services.arcgisonline.com/ArcGIS/rest/services/World_Topo_Map/MapServer/tile/7/3/4");
  });
  test("only the one host, so one host is all a content policy needs to allow", () => {
    for (const id of Object.keys(BASEMAPS) as (keyof typeof BASEMAPS)[]) expect(new URL(basemapTileUrl(id, 1, 0, 0)).host).toBe("services.arcgisonline.com");
  });
  test("the template gives the row before the column, the order of the service", () => {
    expect(basemapTemplate("topo")).toBe("basemap://topo/{z}/{y}/{x}");
  });
  test("the gray canvases stop at level 16, so the map stretches that level and asks for no missing tile", () => {
    expect(basemapSource("light").maxzoom).toBe(16);
    expect(basemapSource("dark").maxzoom).toBe(16);
    expect(basemapSource("imagery").maxzoom).toBeGreaterThan(16);
    expect(basemapSource("topo").tileSize).toBe(256);
  });
  test("each credit says Powered by Esri, links to Esri, and names the service's sources", () => {
    for (const id of Object.keys(BASEMAPS) as (keyof typeof BASEMAPS)[]) {
      const html = basemapAttribution(id);
      expect(html).toMatch(/^Powered by <a href="https:\/\/www\.esri\.com"[^>]*>Esri<\/a> \| /);
      // Esri is named once, by the required credit: the service's own list does not open with it again.
      const [before, after] = html.split(" | ");
      expect(before.replace(/<[^>]*>/g, "")).toBe("Powered by Esri");
      expect(after).not.toMatch(/^(Sources?: )?Esri\b/);
      expect(after).toBe(BASEMAPS[id].credit.replace(/^(?:Sources?: )?Esri, /, ""));
    }
    expect(basemapAttribution("light")).toMatch(/\| HERE, Garmin, © OpenStreetMap contributors, and the GIS user community$/);
    expect(basemapAttribution("imagery")).toMatch(/\| Vantor, Earthstar Geographics, and the GIS User Community$/);
    // Other Esri-named entities in the topo list stay.
    expect(basemapAttribution("topo")).toContain("Esri Japan");
    expect(basemapAttribution("topo")).toContain("Esri China (Hong Kong)");
    expect(basemapAttribution("imagery")).toContain("Earthstar Geographics");
    expect(basemapAttribution("light")).toContain("OpenStreetMap");
  });
});

describe("the protocol", () => {
  test("a tile that the provider gives is the bytes it gave", async () => {
    const fetchFn = vi.fn(async () => reply(200));
    const out = await makeBasemapProtocol(new Health(), fetchFn as never)(url(5, 12, 9, "imagery"));
    expect(fetchFn).toHaveBeenCalledWith("https://services.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/5/12/9", { signal: undefined });
    expect(new Uint8Array(out.data as ArrayBuffer)[0]).toBe(137);
  });

  test("a url that is not a basemap tile is refused", async () => {
    await expect(makeBasemapProtocol(new Health(), (async () => reply(200)) as never)({ url: "basemap://nowhere/1/2/3" })).rejects.toThrow(/bad basemap url/);
  });

  test("a tile the service does not have is a clear tile, and the service is not given up on", async () => {
    const down = vi.fn();
    const health = new Health({ onDown: down });
    const fetchFn = vi.fn(async () => reply(404));
    const p = makeBasemapProtocol(health, fetchFn as never);
    for (let i = 0; i < 5; i++) {
      const out = await p(url(5, i, 0));
      expect((out.data as Uint8Array).byteLength).toBeGreaterThan(0);
    }
    expect(fetchFn).toHaveBeenCalledTimes(5);
    expect(down).not.toHaveBeenCalled();
    expect(health.status).toBe("up");
  });

  test("a blocked network is one request, one warning, and clear tiles after it", async () => {
    const down = vi.fn();
    const health = new Health({ onDown: down });
    const fetchFn = vi.fn(async () => {
      throw new TypeError("Failed to fetch");
    });
    const p = makeBasemapProtocol(health, fetchFn as never);
    // Twenty tiles ask at once: the first is the probe, the rest wait for it.
    const outs = await Promise.all(Array.from({ length: 20 }, (_, i) => p(url(6, i, i))));
    expect(fetchFn).toHaveBeenCalledTimes(1);
    expect(down).toHaveBeenCalledTimes(1);
    expect(down).toHaveBeenCalledWith("Failed to fetch");
    for (const o of outs) expect((o.data as Uint8Array).byteLength).toBeGreaterThan(0);
    // Later tiles are not asked for either.
    await p(url(7, 1, 1));
    await p(url(7, 1, 2));
    expect(fetchFn).toHaveBeenCalledTimes(1);
    expect(down).toHaveBeenCalledTimes(1);
    expect(health.status).toBe("down");
  });

  test("tiles that wait for a probe that works all go on to the provider", async () => {
    const fetchFn = vi.fn(async () => reply(200));
    const health = new Health();
    const p = makeBasemapProtocol(health, fetchFn as never);
    await Promise.all(Array.from({ length: 8 }, (_, i) => p(url(6, i, i))));
    expect(fetchFn).toHaveBeenCalledTimes(8);
    expect(health.status).toBe("up");
  });

  test("a server error counts as a failure: 503 on the probe pauses the provider", async () => {
    const down = vi.fn();
    const health = new Health({ onDown: down });
    await makeBasemapProtocol(health, (async () => reply(503)) as never)(url());
    expect(down).toHaveBeenCalledWith("tile 503");
    expect(health.status).toBe("down");
  });

  test("after the pause the next tile is a new probe, and a working provider is back", async () => {
    let now = 1_000;
    const health = new Health({ now: () => now });
    let up = false;
    const fetchFn = vi.fn(async () => {
      if (!up) throw new TypeError("offline");
      return reply(200);
    });
    const p = makeBasemapProtocol(health, fetchFn as never);
    await p(url());
    expect(health.status).toBe("down");
    now += RETRY_MS - 1;
    await p(url());
    expect(fetchFn).toHaveBeenCalledTimes(1);
    up = true;
    now += 2;
    const out = await p(url());
    expect(fetchFn).toHaveBeenCalledTimes(2);
    expect(new Uint8Array(out.data as ArrayBuffer)[0]).toBe(137);
    expect(health.status).toBe("up");
  });

  test("a probe that fails again after the pause pauses it again, with a second warning", async () => {
    let now = 0;
    const down = vi.fn();
    const health = new Health({ now: () => now, onDown: down });
    const p = makeBasemapProtocol(health, (async () => {
      throw new TypeError("offline");
    }) as never);
    await p(url());
    now += RETRY_MS;
    await p(url());
    expect(down).toHaveBeenCalledTimes(2);
  });

  test("once it answers, a run of failures pauses it, and one failure does not", async () => {
    const down = vi.fn();
    const health = new Health({ onDown: down });
    let fail = false;
    const fetchFn = vi.fn(async () => {
      if (fail) throw new TypeError("reset");
      return reply(200);
    });
    const p = makeBasemapProtocol(health, fetchFn as never);
    await p(url());
    fail = true;
    for (let i = 0; i < FAILURES_BEFORE_PAUSE - 1; i++) await p(url(6, i, 0));
    expect(down).not.toHaveBeenCalled();
    // A tile that works clears the run.
    fail = false;
    await p(url(6, 9, 9));
    fail = true;
    for (let i = 0; i < FAILURES_BEFORE_PAUSE - 1; i++) await p(url(6, i, 1));
    expect(down).not.toHaveBeenCalled();
    await p(url(6, 5, 5));
    expect(down).toHaveBeenCalledTimes(1);
    expect(health.status).toBe("down");
  });

  test("a tile the map cancelled says nothing about the provider, and the next tile probes", async () => {
    const health = new Health();
    const abort = new AbortController();
    const fetchFn = vi.fn(async (_u: string, o?: RequestInit) => {
      if (o?.signal?.aborted || fetchFn.mock.calls.length === 1) {
        abort.abort();
        throw new DOMException("aborted", "AbortError");
      }
      return reply(200);
    });
    const p = makeBasemapProtocol(health, fetchFn as never);
    const first = p(url(), abort);
    const second = p(url(6, 1, 1));
    await expect(first).rejects.toThrow();
    const out = await second;
    expect(new Uint8Array(out.data as ArrayBuffer)[0]).toBe(137);
    expect(health.status).toBe("up");
  });

  test("the warning says what the map does", () => {
    expect(downWarning("Failed to fetch")).toMatch(/stage background.*data layers carry on.*30 s/);
  });
});
