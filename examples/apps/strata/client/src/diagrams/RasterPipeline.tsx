import { type DiagramProps, at, Legend } from "./util";

const TITLE = "From pixels to the map";
const DESC =
  "From pixels to the map, in five steps. Land: two NAIP flights and a 10 m elevation grid are read by the GeoBrix raster readers and mint_vrt. Operate: GeoBrix raster functions compute NDVI and map algebra for the change, a viewshed, contours and polygons. Products: the results are Delta tables and COG files, such as change_polygons (new ground since the older flight), viewshed_area (the ground that sees the pad), contours (lines of equal height) and dem_10m.cog (the 10 m elevation grid). Tiles: gbx_rst_xyzpyramid, gbx_rst_terrainpyramid and gbx_st_asmvt_pyramid cut PMTiles archives. Serve: the governed copy is read by Unity Catalog functions, Lakehouse RT, Lakebase and this app.";

const LEGEND = [
  { cls: "sw-coral", text: "GeoBrix function or reader" },
  { cls: "sw-blue", text: "table, file or archive" },
  { cls: "sw-teal", text: "engine" },
];

type Tone = "gbx" | "data" | "engine";
const COLOR: Record<Tone, string> = { gbx: "#ff8a73", data: "#9fc3d6", engine: "#98c9b8" };

interface Stage {
  target: string;
  name: string;
  tag: string;
  tone: Tone;
  /** The reveal at which the stage shows. */
  at: number;
  items: { text: string; tone: Tone; /** What the product is, in a few words under its name. */ note?: string; /** A card of its own: a click on the chip opens it. */ target?: string }[];
}

/** The older NAIP flight the change is measured from (the other is 2024): the `first_year` of every row of `change_polygons`, tied to the data in a test. */
export const CHANGE_SINCE = 2012;

// Five steps of what the raster act did, left to right: the names are the real ones (the readers, the functions, the tables and the archives), the
// numbers and the longer descriptions are in the cards under the hood.
const STAGES: Stage[] = [
  { target: "land", name: "Land", tag: "readers", tone: "gbx", at: 0, items: [{ text: "NAIP 2012 · 2024", tone: "data" }, { text: "3DEP DEM", tone: "data" }, { text: "raster_gbx", tone: "gbx" }, { text: "mint_vrt", tone: "gbx" }] },
  { target: "operate", name: "Operate", tag: "functions", tone: "gbx", at: 0, items: [{ text: "gbx_rst_ndvi", tone: "gbx" }, { text: "gbx_rst_mapalgebra", tone: "gbx" }, { text: "gbx_rst_polygonize", tone: "gbx" }, { text: "gbx_rst_viewshed", tone: "gbx" }, { text: "gbx_rst_contour", tone: "gbx" }] },
  { target: "products", name: "Products", tag: "Delta · COG", tone: "data", at: 1, items: [{ text: "change_polygons", tone: "data", note: `new ground since ${CHANGE_SINCE}`, target: "product-change_polygons" }, { text: "viewshed_area", tone: "data", note: "ground that sees the pad", target: "product-viewshed_area" }, { text: "contours", tone: "data", note: "lines of equal height", target: "product-contours" }, { text: "dem_10m.cog", tone: "data", note: "10 m elevation grid", target: "product-dem" }] },
  { target: "tiles", name: "Tiles", tag: "PMTiles", tone: "gbx", at: 1, items: [{ text: "gbx_rst_xyzpyramid", tone: "gbx" }, { text: "gbx_rst_terrainpyramid", tone: "gbx" }, { text: "gbx_st_asmvt_pyramid", tone: "gbx" }, { text: "tiles/*.pmtiles", tone: "data" }] },
  { target: "serve", name: "Serve", tag: "one copy", tone: "engine", at: 2, items: [{ text: "Unity Catalog", tone: "engine" }, { text: "Lakehouse//RT", tone: "engine" }, { text: "Lakebase", tone: "engine" }, { text: "this app", tone: "engine" }] },
];

const COL_W = 228;
const GAP = 20;
const TOP = 10;
const HEAD_H = 76;
const ROW = 56;

/** The pipeline of the raster act in five columns; the three reveals bring the steps in: read and operate, then the products and tiles, then the engines that serve them. */
export function RasterPipeline({ reveal }: DiagramProps) {
  const height = TOP + HEAD_H + 5 * ROW + 24;
  return (
    <>
      <svg viewBox="0 0 1240 510" role="img" aria-labelledby="dg-pipe-t dg-pipe-d">
        <title id="dg-pipe-t">{TITLE}</title>
        <desc id="dg-pipe-d">{DESC}</desc>
        <defs>
          <linearGradient id="tilePipe" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841" /><stop offset="1" stopColor="#16282f" /></linearGradient>
          <linearGradient id="bandPipe" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#173843" /><stop offset="1" stopColor="#0f2a33" /></linearGradient>
          <filter id="shdPipe" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35" /></filter>
          <pattern id="gratPipe" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55" /></pattern>
          <marker id="ahPipe" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#a7b6ba" /></marker>
        </defs>
        <rect width="1240" height="510" fill="url(#gratPipe)" opacity=".45" />
        {STAGES.map((s, i) => {
          const x = 10 + i * (COL_W + GAP);
          const c = COLOR[s.tone];
          return (
            <g key={s.target} className={at(reveal, s.at, `reveal r${s.at + 1}`)}>
              <g className="node" data-target={s.target}>
                <rect className="box" x={x} y={TOP} width={COL_W} height={height - TOP} rx="14" fill="url(#tilePipe)" stroke={c} strokeOpacity=".7" strokeWidth="1.5" filter="url(#shdPipe)" />
                <circle cx={x + 26} cy={TOP + 30} r="13" fill={c} />
                <text x={x + 26} y={TOP + 36} fontSize="16" fontWeight="800" fill="#0f1e24" textAnchor="middle">{i + 1}</text>
                <text data-keep="1" x={x + 48} y={TOP + 37} fontSize="20" fontWeight="700" fill="#f9f7f4">{s.name}</text>
                <rect x={x + 16} y={TOP + 46} width={Math.max(72, s.tag.length * 8.4 + 22)} height="24" rx="12" fill={c} fillOpacity=".22" stroke={c} strokeOpacity=".7" />
                <text data-keep="1" x={x + 16 + Math.max(72, s.tag.length * 8.4 + 22) / 2} y={TOP + 63} fontSize="14" fill="#f9f7f4" textAnchor="middle">{s.tag}</text>
                {s.items.map((it, k) => {
                  const top = TOP + HEAD_H + 8 + k * ROW;
                  return (
                    <g key={it.text} className={it.target ? "node" : undefined} data-target={it.target}>
                      <rect x={x + 12} y={top} width={COL_W - 24} height={it.note ? 48 : 44} rx="10" fill="#0f1e24" fillOpacity=".55" stroke={COLOR[it.tone]} strokeOpacity=".55" />
                      <text data-keep="1" x={x + 22} y={it.note ? top + 20 : top + 28} fontSize="14" fill={it.tone === "gbx" ? "#ffd2c9" : "#cfe0e6"} fontFamily="ui-monospace,Menlo,monospace">{it.text}</text>
                      {it.note && (
                        <text x={x + 22} y={top + 38} fontSize="13" fill="#a7b6ba">{it.note}</text>
                      )}
                    </g>
                  );
                })}
              </g>
              {i > 0 && <path d={`M${x - GAP},${TOP + 30} L${x - 2},${TOP + 30}`} fill="none" stroke="#a7b6ba" strokeWidth="1.6" markerEnd="url(#ahPipe)" />}
            </g>
          );
        })}
        <g className="reveal r1">
          <rect x="10" y={height + 12} width="1220" height="64" rx="14" fill="url(#bandPipe)" stroke="#9fc3d6" strokeOpacity=".45" strokeWidth="1.3" />
          <text data-keep="1" x="28" y={height + 40} fontSize="16" fontWeight="700" fill="#f9f7f4">Unity Catalog</text>
          <text data-keep="1" x="156" y={height + 40} fontSize="14" fill="#a7b6ba">· every step reads and writes governed Volumes and Delta tables</text>
          <text data-keep="1" x="28" y={height + 62} fontSize="14" fill="#86999f">Lakeflow jobs run the steps; GeoBrix is the library they call</text>
        </g>
      </svg>
      <Legend items={LEGEND} end="The names are the ones the pipeline runs" />
    </>
  );
}
