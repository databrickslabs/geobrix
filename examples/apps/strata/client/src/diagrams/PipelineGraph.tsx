// The pipeline as a dataset graph, from the pipeline's own source: land, bronze, silver, the registry and gold, tiles and serving, with the telemetry
// path under it. The datasets and their counts are content/pipeline_graph.json (scripts/pipeline_graph.py reads the transformations); a test fails when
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
const DESC = "Files land on a volume, bronze streaming tables read them with the GeoBrix readers and keep a FILE row for each, silver tables clean and check them with expectations, the registry and gold tables describe them, tiles are cut from them, and the serving layer reads the tiles and tables. Telemetry arrives through Zerobus into a raw table, and a streaming silver table checks it.";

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

const names = (stage: string, n: number): string[] => inStage(stage).slice(0, n).map((d) => d.name);

export function PipelineGraph({ reveal }: DiagramProps) {
  const bronze = inStage("bronze").length;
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
  return (
    <>
      <svg viewBox="0 0 1240 496" role="img" aria-labelledby="dg-pipe-t dg-pipe-d">
        <title id="dg-pipe-t">{TITLE}</title>
        <desc id="dg-pipe-d">{DESC}</desc>

        <g className="reveal r1">
          <Stage x={16} y={20} w={180} h={206} color={COL.land} title="Land" sub="files on a volume" target="stage-land">
            {row(28, 84, ["GeoJSON", "Shapefile", "FileGDB", "GeoParquet", "NAIP · DEM COGs"], COL.land)}
            <text x="28" y="188" fontSize="13.5" fill="#a7b6ba">
              read by the GeoBrix
            </text>
            <text x="28" y="207" fontSize="13.5" fill="#f9f7f4" fontFamily={MONO}>
              *_gbx readers
            </text>
          </Stage>
          <Stage x={216} y={20} w={250} h={206} color={COL.bronze} title="Bronze" sub={`${bronze} streaming tables`} target="stage-bronze">
            {row(228, 84, [...names("bronze", 4), `+ ${bronze - 4} more`], COL.bronze)}
            <text x="228" y="188" fontSize="13.5" fill="#a7b6ba">
              Auto Loader, a FILE
            </text>
            <text x="228" y="207" fontSize="13.5" fill="#a7b6ba">
              row for each file
            </text>
          </Stage>
          <Stage x={486} y={20} w={250} h={206} color={COL.silver} title="Silver" sub={`${silver} tables · ${rules} expectations`} target="stage-silver">
            {row(498, 84, [...names("silver", 4), `+ ${silver - 4} more`], COL.silver)}
            <text x="498" y="188" fontSize="13.5" fill="#a7b6ba">
              valid geometry, one CRS,
            </text>
            <text x="498" y="207" fontSize="13.5" fill="#a7b6ba">
              rows kept and counted
            </text>
          </Stage>
        </g>

        <g className={at(reveal, 1, "reveal r2")}>
          <Stage x={756} y={20} w={220} h={206} color={COL.gold} title="Registry, gold" sub={`${gold} registries · parts`} target="stage-gold">
            {row(768, 84, [...names("gold", 2), "complex_parts", "lod_*", "rasters (FILE)"], COL.gold)}
            <text x="768" y="188" fontSize="13.5" fill="#a7b6ba">
              gbx_st_subdivide,
            </text>
            <text x="768" y="207" fontSize="13.5" fill="#f9f7f4" fontFamily={MONO}>
              gbx_file_write
            </text>
          </Stage>
          <Stage x={996} y={20} w={228} h={206} color={COL.tiles} title="Tiles" sub="PMTiles and tile tables" target="stage-tiles">
            {row(1008, 84, ["tiles_mvt", "tiles_png", "tiles_webp", "tiles (view)"], COL.tiles)}
            <text x="1008" y="170" fontSize="13.5" fill="#f9f7f4" fontFamily={MONO}>
              gbx_rst_xyzpyramid
            </text>
            <text x="1008" y="189" fontSize="13.5" fill="#f9f7f4" fontFamily={MONO}>
              gbx_st_asmvt_pyramid
            </text>
            <text x="1008" y="208" fontSize="13.5" fill="#f9f7f4" fontFamily={MONO}>
              gbx_tiles_to_pmtiles
            </text>
          </Stage>
        </g>

        <g className={at(reveal, 1, "reveal r3")}>
          <path d="M196,145 H216 M466,145 H486 M736,145 H756 M976,145 H996" stroke="#a7b6ba" strokeWidth="2" fill="none" markerEnd="url(#pa)" />
          <path d="M1110,226 V256" stroke={COL.tiles} strokeWidth="2.5" fill="none" strokeDasharray="4 4" />
          <g transform="translate(0,-44)">
          <Stage x={756} y={300} w={468} h={96} color={COL.serve} title="Serving" sub="one governed copy, served by every engine" target="stage-serve">
            <text x="768" y="372" fontSize="13.5" fill="#dbe3e6">
              tile(), assets_near(), screen_aoi(), Lakebase synced tables
            </text>
          </Stage>
          </g>
        </g>

        <g className={at(reveal, 2, "reveal r4")}>
          <g transform="translate(0,-44)">
          <Stage x={16} y={300} w={620} h={222} color={COL.tel} title="Telemetry" sub="streaming, from a producer to a checked table" target="stage-telemetry">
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
              A payload field of the wrong type, or a value off the globe,
            </text>
            <text x="28" y="470" fontSize="13.5" fill="#a7b6ba">
              is set aside in telemetry_rejects and counted; the rest is the
            </text>
            <text x="28" y="490" fontSize="13.5" fill="#a7b6ba">
              latest reading of each gauge.
            </text>
            </g>
          </Stage>
          </g>
        </g>
        {/* The app's pointer to its drawer: shown in the app, left out of the exported diagram (data-docs-omit). */}
        <g className={at(reveal, 2, "reveal r4")} data-docs-omit="">
          <g transform="translate(0,-44)">
          <Stage x={756} y={410} w={468} h={94} color={COL.land} title="The graph in Lakeflow" sub="the same datasets, as the product draws them" target="pipeline-ui">
            <text x="768" y="480" fontSize="13.5" fill="#a7b6ba">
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
