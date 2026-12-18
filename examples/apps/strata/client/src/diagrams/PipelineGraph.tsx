// The pipeline as a dataset graph, from the pipeline's own source: land, bronze (Auto Loader finds the files, a GeoBrix reader turns each into rows), silver,
// the registry and gold, tiles and serving, with the telemetry path under it. The datasets and their counts are content/pipeline_graph.json (scripts/pipeline_graph.py reads the transformations); a test fails when
// the file is not what the source says.
import graph from "../../../content/pipeline_graph.json";
import { type DiagramProps, at, Legend } from "./util";

export interface PipelineDataset {
  name: string;
  kind: string;
  file: string;
  stage: string;
  expectations: string[];
}
export const datasets = graph.datasets as PipelineDataset[];
export const inStage = (stage: string): PipelineDataset[] => datasets.filter((d) => d.stage === stage);
export const expectationCount = (stage: string): number => inStage(stage).reduce((n, d) => n + d.expectations.length, 0);

const TITLE = "The pipeline, dataset by dataset";
const DESC = "Files land on a volume as published. In bronze, Auto Loader finds each new or changed file, then a GeoBrix reader turns it into rows, one for each feature, keeping its source path; every version of a file is kept and what cannot be read is set aside. Most bronze tables are made this way; at the scale tier the raster files are listed, one row for each file, with no pixel read. Silver tables clean the rows to valid geometry in one CRS and check them with expectations, the registry and gold tables describe them, tiles are cut from them, and the serving layer reads the tiles and tables. Telemetry arrives through Zerobus into a raw table, and a streaming silver table checks it.";

const COL = { land: "#98c9b8", bronze: "#c98a5a", silver: "#b8c4c9", gold: "#e8c46a", tiles: "#ff8a73", serve: "#9fc3d6", tel: "#c8b6e2" } as const;
const MONO = "ui-monospace,Menlo,monospace";

function Stage({ x, y, w, h, color, title, sub, target, children }: { x: number; y: number; w: number; h: number; color: string; title: string; sub: string; target: string; children?: React.ReactNode }) {
  return (
    <g className="node" data-target={target}>
      <rect className="box" x={x} y={y} width={w} height={h} rx="12" fill="#1f3841" stroke={color} strokeWidth="1.5" />
      <text data-keep="1" x={x + 12} y={y + 24} fontSize="16" fontWeight="700" fill="#f9f7f4">
        {title}
      </text>
      <text x={x + 12} y={y + 44} fontSize="13.5" fill={color}>
        {sub}
      </text>
      {children}
    </g>
  );
}

/** One of the two steps inside bronze: a numbered pill, its name, and what it does. A pill with a `target` has its own drawer card. */
function Step({ x, y, w, n, color, name, what, target }: { x: number; y: number; w: number; n: string; color: string; name: string; what: string; target?: string }) {
  return (
    <g className={target ? "node" : undefined} data-target={target}>
      <rect x={x} y={y} width={w} height="40" rx="9" fill="#16282f" stroke={color} strokeOpacity=".7" />
      <circle cx={x + 20} cy={y + 20} r="10.5" fill={color} />
      <text data-keep="1" x={x + 20} y={y + 25} fontSize="14" fontWeight="800" fill="#0f1e24" textAnchor="middle">
        {n}
      </text>
      <text data-keep="1" x={x + 40} y={y + 16} fontSize="15" fontWeight="700" fill="#f9f7f4">
        {name}
      </text>
      <text x={x + 40} y={y + 34} fontSize="13.5" fill="#a7b6ba">
        {what}
      </text>
    </g>
  );
}

const names = (stage: string, n: number): string[] => inStage(stage).slice(0, n).map((d) => d.name);

/** The row 1 stages are this tall: bronze draws the two steps by which a file becomes rows, and the raster listing under them. */
const H = 236;
const TOP = 20;
const MID = TOP + H / 2;

export function PipelineGraph({ reveal }: DiagramProps) {
  const bronzeSets = inStage("bronze");
  const bronze = bronzeSets.length;
  const ingest = bronzeSets.filter((d) => d.kind.includes("declare_ingest")).length;
  const silver = inStage("silver").length;
  const gold = inStage("gold").length;
  const tel = inStage("telemetry");
  const rules = expectationCount("silver");
  const row = (x: number, y: number, items: string[], color: string) =>
    items.map((t, i) => (
      <text key={t} x={x} y={y + i * 19} fontSize="13.5" fill="#dbe3e6" fontFamily={MONO}>
        <tspan fill={color}>· </tspan>
        {t}
      </text>
    ));
  const foot = (x: number, lines: string[], mono = false) =>
    lines.map((t, i) => (
      <text key={t} x={x} y={TOP + H - 19 * (lines.length - i) + 0} fontSize="13.5" fill={mono ? "#f9f7f4" : "#a7b6ba"} fontFamily={mono ? MONO : undefined}>
        {t}
      </text>
    ));
  return (
    <>
      <svg viewBox="0 0 1240 498" role="img" aria-labelledby="dg-pipe-t dg-pipe-d">
        <title id="dg-pipe-t">{TITLE}</title>
        <desc id="dg-pipe-d">{DESC}</desc>

        <g className="reveal r1">
          <Stage x={16} y={TOP} w={164} h={H} color={COL.land} title="Land" sub="files as published" target="stage-land">
            {row(28, 84, ["GeoJSON", "Shapefile", "FileGDB", "GeoParquet", "NAIP · DEM COGs"], COL.land)}
            {foot(28, ["one Volume folder", "for each source"])}
          </Stage>
          <Stage x={200} y={TOP} w={366} h={H} color={COL.bronze} title="Bronze" sub={`${bronze} tables · ${ingest} by declare_ingest`} target="stage-bronze">
            <Step x={212} y={72} w={342} n="1" color={COL.bronze} name="Auto Loader" what="finds each new or changed file" target="stage-ingest" />
            <path d="M383,112 V124" stroke="#a7b6ba" strokeWidth="2" fill="none" markerEnd="url(#pa)" />
            <Step x={212} y={126} w={342} n="2" color={COL.land} name="GeoBrix reader" what="one row per feature, source path kept" />
            <text x="212" y="184" fontSize="13.5" fill="#a7b6ba">
              versions kept (SCD2) · bad records set aside
            </text>
            <rect x="212" y="192" width="342" height="48" rx="8" fill="none" stroke="#a7b6ba" strokeOpacity=".6" strokeDasharray="4 4" />
            <text x="222" y="210" fontSize="13.5" fill="#dbe3e6">
              Rasters, scale tier: Auto Loader lists
            </text>
            <text x="222" y="229" fontSize="13.5" fill="#dbe3e6">
              each file, one row per file, no pixels
            </text>
          </Stage>
          <Stage x={586} y={TOP} w={226} h={H} color={COL.silver} title="Silver" sub={`${silver} tables · ${rules} expectations`} target="stage-silver">
            {row(598, 84, [...names("silver", 5), `+ ${silver - 5} more`], COL.silver)}
            {foot(598, ["valid geometry, one CRS;", "expectations count failures"])}
          </Stage>
        </g>

        <g className={at(reveal, 1, "reveal r2")}>
          <Stage x={832} y={TOP} w={184} h={H} color={COL.gold} title="Registry, gold" sub={`${gold} registries · parts`} target="stage-gold">
            {row(844, 84, [...names("gold", 2), "complex_parts"], COL.gold)}
            <g className="node" data-target="stage-lod">
              <rect x="840" y="127" width="168" height="50" rx="9" fill="#0f1e24" fillOpacity=".55" stroke={COL.gold} strokeOpacity=".55" />
              <text data-keep="1" x="850" y="146" fontSize="13.5" fill="#dbe3e6" fontFamily={MONO}>
                <tspan fill={COL.gold}>· </tspan>lod_*
              </text>
              <text x="850" y="168" fontSize="13.5" fill="#a7b6ba">
                four bands of zoom
              </text>
            </g>
            {row(844, 198, ["rasters (FILE)"], COL.gold)}
            {foot(844, ["gbx_st_subdivide,", "gbx_file_write"], true)}
          </Stage>
          <Stage x={1036} y={TOP} w={188} h={H} color={COL.tiles} title="Tiles" sub="PMTiles and tile tables" target="stage-tiles">
            {row(1048, 84, ["tiles_mvt", "tiles_png", "tiles_webp", "tiles (view)"], COL.tiles)}
            {foot(1048, ["gbx_rst_xyzpyramid", "gbx_st_asmvt_pyramid", "gbx_tiles_to_pmtiles"], true)}
          </Stage>
        </g>

        <g className={at(reveal, 1, "reveal r3")}>
          <path d={`M180,${MID} H200 M566,${MID} H586 M812,${MID} H832 M1016,${MID} H1036`} stroke="#a7b6ba" strokeWidth="2" fill="none" markerEnd="url(#pa)" />
          <path d={`M1130,${TOP + H} V${TOP + H + 24}`} stroke={COL.tiles} strokeWidth="2.5" fill="none" strokeDasharray="4 4" />
          <g transform="translate(0,-20)">
            <Stage x={756} y={300} w={468} h={96} color={COL.serve} title="Serving" sub="one governed copy, served by every engine" target="stage-serve">
              <text x="768" y="372" fontSize="13.5" fill="#dbe3e6">
                tile(), assets_near(), screen_aoi(), Lakebase synced tables
              </text>
            </Stage>
          </g>
        </g>

        <g className={at(reveal, 2, "reveal r4")}>
          <g transform="translate(0,-20)">
          <Stage x={16} y={300} w={620} h={202} color={COL.tel} title="Telemetry" sub="streaming, from a producer to a checked table" target="stage-telemetry">
            <g transform="translate(0,18)">
            <g fontFamily={MONO} fontSize="14" fill="#f9f7f4">
              <rect x="28" y="334" width="112" height="34" rx="8" fill="#16282f" stroke={COL.tel} strokeOpacity=".6" />
              <text x="40" y="356">Zerobus</text>
              <rect x="168" y="334" width="156" height="34" rx="8" fill="#16282f" stroke={COL.tel} strokeOpacity=".6" />
              <text x="180" y="356">telemetry_raw</text>
              <rect x="352" y="334" width="112" height="34" rx="8" fill="#16282f" stroke={COL.tel} strokeOpacity=".6" />
              <text x="364" y="356">{tel.find((d) => d.name === "telemetry")?.name}</text>
              <rect x="492" y="334" width="132" height="34" rx="8" fill="#16282f" stroke={COL.tel} strokeOpacity=".6" />
              <text x="504" y="356">gauges_latest</text>
              <rect x="352" y="384" width="190" height="34" rx="8" fill="#16282f" stroke={COL.tel} strokeOpacity=".6" />
              <text x="364" y="406">telemetry_rejects</text>
            </g>
            <path d="M140,351 H168 M324,351 H352 M464,351 H492 M408,368 V384" stroke="#a7b6ba" strokeWidth="2" fill="none" />
            <text x="28" y="450" fontSize="13.5" fill="#a7b6ba">
              A payload field of the wrong type, or a value off the globe, is set aside
            </text>
            <text x="28" y="470" fontSize="13.5" fill="#a7b6ba">
              in telemetry_rejects and counted; the rest is each gauge's latest reading.
            </text>
            </g>
          </Stage>
          </g>
        </g>
        {/* The app's pointer to its drawer: shown in the app, left out of the exported diagram (data-docs-omit). */}
        <g className={at(reveal, 2, "reveal r4")} data-docs-omit="">
          <g transform="translate(0,-20)">
          <Stage x={756} y={408} w={468} h={90} color={COL.land} title="The graph in Lakeflow" sub="the same datasets, as the product draws them" target="pipeline-ui">
            <text x="768" y="478" fontSize="13.5" fill="#a7b6ba">
              Open the drawer for the screenshot
            </text>
          </Stage>
          </g>
        </g>
        <defs>
          <marker id="pa" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto">
            <path d="M0,0 L10,5 L0,10 z" fill="#a7b6ba" />
          </marker>
        </defs>
      </svg>
      <Legend items={[{ cls: "sw-teal", text: "land and bronze" }, { cls: "sw-gold", text: "silver, registry, gold" }, { cls: "sw-coral", text: "tiles" }]} end={`${datasets.length} datasets read from the pipeline source`} />
    </>
  );
}
