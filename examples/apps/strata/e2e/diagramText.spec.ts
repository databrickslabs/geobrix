// A diagram is read from the back of a room: its text is at least 13 px rendered at 1280 wide and 16 px at 1920, in every reveal of
// every architecture step. Where larger words do not fit, the drawing cuts the least important ones (see diagrams/fitText.ts); this
// checks the result: no word under the floor, no two words on top of each other, none hanging out of the card it sits in.
import { expect, test, type Page } from "@playwright/test";
import { AVAILABLE, PREVIEW } from "../client/src/diagrams/whatsNewItems";
import { openApp, positions, press, topicHash, VIEWPORTS, watch } from "./helpers";

/** The words that name a product, a function, a concept or a badge in the last part of each redesigned drawing: every one is drawn, whole. */
const MUST_SHOW: Record<string, string[]> = {
  "architecture-overview": ["GIS & Maps", "Genie · agents", "Partner tools", "OPTIONAL", "UNITY CATALOG · one governed copy", "Lakeflow", "Spatial ETL · streaming", "Declarative pipelines (SDP)", "Connectors · Zerobus", "Lakehouse", "+ //RT · Public Preview", "GEOMETRY · GEOGRAPHY", "ST_ and H3 functions", "Lakebase", "Managed Postgres + PostGIS", "Synced tables", "DELTA LAKE  ·  ICEBERG", "GeoBrix readers & writers", "Shapefile", "GeoJSON", "GeoPackage", "GeoTIFF · COG", "GeoParquet", "LiDAR · LAZ", "PMTiles", "FileGDB"],
  "architecture-new": ["AVAILABLE NOW", "IN PREVIEW", ...[...AVAILABLE, ...PREVIEW].flatMap((i) => [i.name, i.status, i.what])],
  "architecture-line": ["RasterX", "GridX", "VectorX", "UC-friendly expressions", "Readers & writers", "Virtual tiles", "≈100 B / row", "Recipes + examples", "GDAL", "rasterio", "xarray", "GeoPandas", "Shapely", "H3", "Lakeflow", "Spatial SQL", "AI & agents", "GEOMETRY · GEOGRAPHY", "GEOGRAPHY: Public Preview", "GEOMETRY", "H3 · grid cells", "FILE", "BETA", "Bronze", "Silver", "Gold", "Classic", "Serverless", "Databricks SQL"],
  "ras-file": ["Source", "Distributed load", "readers", "Operate", "raster functions", "Write", "Delta table", "strata.rasters", "FILE", "BETA", "uri", "offset", "size", "content_type", "checksum", "VIRTUAL", "MATERIALIZED", "materialize ↓", "↑ virtualize_dir", "FILE MANAGED", "FILE EXTERNAL", "COG", "GeoTIFF", "range / stream · selective bytes", "FUSE · path-based, lazy access"],
};
MUST_SHOW["eng-app"] = ["Browser", "React · MapLibre · deck.gl", "App server", "AppKit · Node.js · a Databricks App", "own service principal", "AppKit plugins", "UNITY CATALOG · the app's grants", "SQL warehouse", "Lakehouse//RT", "Public Preview", "Lakebase", "UC Volume", "Genie space", "GET /api/pmtiles/<tileset>.pmtiles", "PMTiles reader", "GET /api/tiles/:source/:tileset/:z/:x/:y", "x-strata-source: rt", "One statement per tileset", "Volume fallback", "Tiles in view first", "tile data"];
MUST_SHOW["agent-wiring"] = ["BUILT IN STRATA", "Agent panel", "Genie Agent", "Unity Catalog", "grants to the app's service principal", "GeoBrix raster functions", "SQL warehouse", "ON DATABRICKS · NOT WIRED HERE", "UNITY GATEWAY", "UC permissions · guardrails · routing", "models · agents · MCP servers · tools · skills", "Managed MCP servers", "checked available", "Custom MCP server", "Your own agent", "External MCP servers", "Unity Gateway models"];
MUST_SHOW["ras-pipeline"] = ["Land", "readers", "NAIP 2012 · 2024", "3DEP DEM", "raster_gbx", "mint_vrt", "Operate", "functions", "gbx_rst_ndvi", "gbx_rst_mapalgebra", "gbx_rst_polygonize", "gbx_rst_viewshed", "gbx_rst_contour", "Products", "Delta · COG", "change_polygons", "viewshed_area", "contours", "dem_10m.cog", "Tiles", "PMTiles", "gbx_rst_xyzpyramid", "gbx_rst_terrainpyramid", "gbx_st_asmvt_pyramid", "tiles/*.pmtiles", "Serve", "one copy", "Unity Catalog", "Lakehouse//RT", "Lakebase", "this app"];

/** Words known to cross the card they sit in, still to be moved (none now: any crossing the check finds fails it). */
const OPEN_CROSSINGS: string[] = [];

const FLOOR = { 1280: 13, 1920: 16 } as const;

interface Report {
  step: string;
  small: string[];
  overlaps: string[];
  hanging: string[];
  /** Words with less than 3 drawing units between them and the right or bottom edge of the card (any card up to 460 x 440) they sit in, or past it, with the gap: they run into its border. */
  crowded: string[];
  /** Words that cross the right or bottom edge of the card they sit in: the gap is negative. */
  crossing: string[];
  /** Words marked `data-keep` (a product, a function, a concept, a badge) that were cut: there must be none. */
  keptCut: string[];
  /** Every `data-keep` word that is drawn at this part (not in a part still to come), and is on screen. */
  keptShown: string[];
  cut: number;
  shown: number;
}

async function measure(page: Page, floor: number): Promise<Report> {
  return page.evaluate((floor) => {
    const step = document.querySelector(".app")!.getAttribute("data-step") ?? "";
    const svg = document.querySelector<SVGSVGElement>(".stage svg[role]")!;
    const scale = svg.getScreenCTM()!.a;
    const texts = [...svg.querySelectorAll<SVGTextElement>("text")].filter((t) => !t.closest(".gone, defs") && t.getAttribute("data-cut") !== "1" && getComputedStyle(t).display !== "none" && t.getBoundingClientRect().width > 0);
    const small = texts.filter((t) => parseFloat(getComputedStyle(t).fontSize) * scale < floor - 0.06).map((t) => `${t.textContent!.trim()} (${(parseFloat(getComputedStyle(t).fontSize) * scale).toFixed(1)} px)`);
    // The text outside the drawing (the legend, a credit) is in the same room.
    for (const el of document.querySelectorAll<HTMLElement>(".stage .dg-body > .legend, .stage .dg-body > .legend *")) {
      if (el.childNodes.length && [...el.childNodes].some((n) => n.nodeType === 3 && n.textContent!.trim()) && parseFloat(getComputedStyle(el).fontSize) < floor - 0.06) small.push(`${el.textContent!.trim().slice(0, 30)} (${getComputedStyle(el).fontSize})`);
    }
    const boxes = texts.map((t) => ({ t, r: t.getBoundingClientRect() }));
    const overlaps: string[] = [];
    for (let i = 0; i < boxes.length; i++)
      for (let j = i + 1; j < boxes.length; j++) {
        const a = boxes[i].r;
        const b = boxes[j].r;
        if (a.left < b.right - 1 && b.left < a.right - 1 && a.top < b.bottom - 1 && b.top < a.bottom - 1) overlaps.push(`${boxes[i].t.textContent!.trim()} / ${boxes[j].t.textContent!.trim()}`);
      }
    const holders = [...svg.querySelectorAll<SVGRectElement>("rect")]
      .filter((r) => !r.closest(".gone, defs, clipPath, pattern, mask") && getComputedStyle(r).display !== "none")
      .map((r) => r.getBoundingClientRect())
      .filter((r) => r.width > 20 * scale && r.height > 10 * scale && r.width < 420 * scale && r.height < 260 * scale);
    const hanging: string[] = [];
    for (const { t, r } of boxes) {
      const cx = r.left + 3;
      const cy = r.top + r.height / 2;
      const h = holders.filter((o) => cx >= o.left && cx <= o.right && cy >= o.top && cy <= o.bottom).sort((a, b) => a.width * a.height - b.width * b.height)[0];
      if (h && (r.right > h.right + 1.5 || r.bottom > h.bottom + 1.5)) hanging.push(t.textContent!.trim());
    }
    // Every card, the big ones too: a line that ends within 3 drawing units of the card's right or bottom edge (the descender included) touches its border.
    const cards = [...svg.querySelectorAll<SVGRectElement>("rect")]
      .filter((r) => !r.closest(".gone, defs, clipPath, pattern, mask") && getComputedStyle(r).display !== "none")
      .map((r) => r.getBoundingClientRect())
      .filter((r) => r.width > 20 * scale && r.height > 10 * scale && r.width < 460 * scale && r.height < 440 * scale);
    const inset = 3 * scale;
    const crowded: string[] = [];
    const crossing: string[] = [];
    for (const { t, r } of boxes) {
      const cx = r.left + 3;
      const cy = r.top + r.height / 2;
      const h = cards.filter((o) => cx >= o.left && cx <= o.right && cy >= o.top && cy <= o.bottom).sort((a, b) => a.width * a.height - b.width * b.height)[0];
      if (!h) continue;
      const gap = Math.min(h.right - r.right, h.bottom - r.bottom) / scale;
      if (gap < inset / scale) crowded.push(`${t.textContent!.trim()} (${gap.toFixed(1)})`);
      if (gap < 0) crossing.push(`${t.textContent!.trim()} (${gap.toFixed(1)})`);
    }
    const keptCut = [...svg.querySelectorAll<SVGTextElement>('text[data-keep][data-cut="1"]')].filter((t) => !t.closest(".gone")).map((t) => t.textContent!.trim());
    const keptShown = [...svg.querySelectorAll<SVGTextElement>("text[data-keep]")].filter((t) => !t.closest(".gone") && getComputedStyle(t).display !== "none" && t.getBoundingClientRect().width > 0).map((t) => t.textContent!.trim());
    return { step, small, overlaps, hanging, crowded, crossing, keptCut, keptShown, cut: Number(svg.dataset.cut ?? 0), shown: texts.length };
  }, floor);
}

/**
 * Walks every diagram. Stepping (the setting on): every reveal of it, by the arrow keys. Built (the default): the diagram opens at its last stage and one arrow press
 * goes on to the next step, so the last reveal of each is what is measured.
 */
for (const built of [false, true]) {
  for (const vp of VIEWPORTS) {
    test(`diagram text is at least ${FLOOR[vp.width]} px at ${vp.width} wide, ${built ? "built, as a diagram opens by default" : "in every reveal of every diagram"}`, async ({ page }) => {
      test.setTimeout(240_000);
      const w = watch(page);
      await page.setViewportSize(vp);
      const all = positions().filter((p) => !built || p.reveal === p.reveals - 1);
      const arch = all.filter((p) => p.kind === "architecture");
      const acts = [...new Set(arch.map((p) => p.act))];
      const cuts: string[] = [];
      const crowded: string[] = [];
      const crossing: string[] = [];
      for (const act of acts) {
        const inAct = all.filter((p) => p.act === act);
        await openApp(page, { hash: topicHash(act), query: "reduce=1", stepByStep: !built });
        for (let i = 0; i < inAct.length; i++) {
          const here = inAct[i];
          await expect(page.locator(".app")).toHaveAttribute("data-step", here.id);
          if (here.kind === "architecture") {
            if (built) await expect(page.locator(".dg-body")).toHaveAttribute("data-reveal", String(here.reveals - 1));
            // The drawing has been fitted after its last reveal settled.
            await page.waitForTimeout(1900);
            const r = await measure(page, FLOOR[vp.width]);
            const where = `${here.id} part ${here.reveal + 1} of ${here.reveals} at ${vp.width}`;
            expect(r.small, `${where}: words under the floor`).toEqual([]);
            expect(r.overlaps, `${where}: words on top of each other`).toEqual([]);
            expect(r.hanging, `${where}: words hanging out of their card`).toEqual([]);
            crowded.push(...r.crowded.map((c) => `${where}: ${c}`));
            crossing.push(...r.crossing.filter((c) => !OPEN_CROSSINGS.some((o) => c.startsWith(o))).map((c) => `${where}: ${c}`));
            expect(r.keptCut, `${where}: a word that names a product, function or concept was cut`).toEqual([]);
            expect(r.shown, `${where}: words shown`).toBeGreaterThan(3);
            // The pipeline graph is laid out so that nothing is cut at either size: a card never shows half of what it says.
            if (here.id === "architecture-pipeline") expect(r.cut, `${where}: words cut`).toBe(0);
            // The last part of a redesigned drawing shows every word that names something, whole (the exact words, not a count).
            if (here.reveal === here.reveals - 1 && MUST_SHOW[here.id]) {
              const shown = new Set(r.keptShown.map((x) => x.replace(/\s+/g, " ")));
              const missing = MUST_SHOW[here.id].filter((w) => !shown.has(w.replace(/\s+/g, " ")));
              expect(missing, `${where}: words that name a product, function or concept are not drawn`).toEqual([]);
            }
            cuts.push(`${here.id}#${here.reveal + 1}: ${r.shown} shown, ${r.cut} cut`);
          }
          if (i < inAct.length - 1) await press(page, "ArrowRight");
        }
      }
      expect(crossing, "words that cross the border of their card (the gap to its right or bottom edge, in drawing units, is in brackets)").toEqual([]);
      // Words within 3 drawing units of the border without crossing it (a badge or a pill label) are told, not failed.
      test.info().annotations.push({ type: "tight", description: crowded.join("; ") });
      test.info().annotations.push({ type: "cuts", description: cuts.join("; ") });
      expect(w.errors).toEqual([]);
    });
  }
}
