// The serving layer as an entity diagram: what each engine reads, with the columns of the real tables. Every name, type and key in it comes from
// content/serving_schema.json (scripts/schema_from_dev.py reads it from the workspace); a test fails when the drawing drifts from the file.
import schemaJson from "../../../content/serving_schema.json";
import { type DiagramProps, at, Legend } from "./util";

export interface Col {
  name: string;
  type: string;
  nullable: boolean;
}
export interface Table {
  name: string;
  group: string;
  kind: string;
  comment: string;
  columns: Col[];
  keys: string[];
  engines: string[];
  definition?: string;
}
export interface Fn {
  name: string;
  comment: string;
  params: { name: string; type: string }[];
  returns: string;
  returns_columns: { name: string; type: string }[];
  engines: string[];
}
export interface Synced {
  synced: string;
  source: string;
  key: string;
  view: string;
  index: string;
}
export interface Native {
  name: string;
  columns: Col[];
  keys: string[];
}
export interface Archive {
  name: string;
  bytes: number;
}
export interface ServingSchemaJson {
  read: string;
  schema: string;
  volume: string;
  tables: Table[];
  functions: Fn[];
  archives: Archive[];
  tileset_formats: Record<string, string>;
  lakebase: { schema: string; synced: Synced[]; native: Native[] };
}
export const schema = schemaJson as unknown as ServingSchemaJson;

const TITLE = "The serving layer: tables, keys and functions, by the engine that reads them";
const DESC = "Lakehouse//RT reads the tiles view, with its PMTiles archives on the volume, and the lookup tables by key, through three functions. A SQL warehouse reads the scale tables and runs the report functions. Lakebase holds synced copies of the wells, the federal land and the watersheds as WKB, with a view and an expression index that rebuild the PostGIS geometry, and two native tables for saved areas and their notes.";

const RT = "#ff8a73";
const SQL = "#e8c46a";
const PG = "#98c9b8";

export const byName = (n: string): Table => schema.tables.find((t) => t.name === n)!;

/** The columns an entity box lists: its keys first, then the others in the table's order, up to `max`; the rest are counted. */
export function shownColumns(cols: Col[], keys: string[], max: number): { shown: Col[]; more: number } {
  const key = cols.filter((c) => keys.includes(c.name));
  const rest = cols.filter((c) => !keys.includes(c.name));
  const shown = [...key, ...rest.slice(0, Math.max(0, max - key.length))];
  return { shown, more: cols.length - shown.length };
}

/** The type as the box prints it: a parameterised type is cut to its name. */
const typeText = (t: string): string => t.replace(/\(.*$/, "").toLowerCase();

export const signature = (f: Fn): string => `${f.name}(${f.params.map((p) => p.name).join(", ")})`;

/** The pitch of a row of an entity box, in drawing units: a label lifted to the floor of the stage still has its own line. */
const ROW = 21;

/** The height of an entity box. */
const entityH = (shown: number, more: number): number => 34 + shown * ROW + (more ? ROW : 0) + 8;

function Entity({ t, x, y, w, max, accent, badge }: { t: Table; x: number; y: number; w: number; max: number; accent: string; badge?: string }) {
  const { shown, more } = shownColumns(t.columns, t.keys, max);
  const h = entityH(shown.length, more);
  let ry = y + 34;
  return (
    <g className="node" data-target={`schema-${t.name}`} data-table={t.name}>
      <rect className="box" x={x} y={y} width={w} height={h} rx="10" fill="#1f3841" stroke={accent} strokeWidth="1.4" />
      <text data-keep="1" x={x + 10} y={y + 22} fontSize="15" fontWeight="700" fill="#f9f7f4" fontFamily="ui-monospace,Menlo,monospace">
        {t.name}
      </text>
      {(badge ?? (t.kind === "view" ? "view" : "")) && (
        <text x={x + w - 10} y={y + 22} fontSize="13.5" fill={accent} textAnchor="end">
          {badge ?? "view"}
        </text>
      )}
      {shown.map((c) => {
        ry += ROW;
        const key = t.keys.includes(c.name);
        return (
          <g key={c.name} data-col={c.name} data-key={key ? "1" : undefined}>
            <text x={x + 10} y={ry - 6} fontSize="13.5" fill={key ? accent : "#dbe3e6"} fontFamily="ui-monospace,Menlo,monospace">
              {c.name}
            </text>
            <text x={x + w - 10} y={ry - 6} fontSize="13.5" fill={key ? accent : "#a7b6ba"} textAnchor="end">
              {`${key ? "key " : ""}${typeText(c.type)}`}
            </text>
          </g>
        );
      })}
      {more > 0 && (
        <text x={x + 10} y={ry + ROW - 6} fontSize="13.5" fill="#a7b6ba" data-more={more}>
          {`+${more} more`}
        </text>
      )}
    </g>
  );
}

const entityHeight = (t: Table, max: number): number => {
  const { shown, more } = shownColumns(t.columns, t.keys, max);
  return entityH(shown.length, more);
};

function Functions({ names, x, y, w, accent }: { names: string[]; x: number; y: number; w: number; accent: string }) {
  const fns = names.map((n) => schema.functions.find((f) => f.name === n)!);
  return (
    <g>
      <line x1={x} x2={x + w} y1={y} y2={y} stroke={accent} strokeOpacity=".4" strokeDasharray="4 5" />
      {fns.map((f, i) => (
        <g key={f.name} className="node" data-target={`schema-fn-${f.name}`} data-fn={f.name}>
          <rect className="box" x={x - 6} y={y + 8 + i * 33} width={w + 6} height={30} rx="7" fill="#16282f" stroke={accent} strokeOpacity=".35" />
          <text x={x + 2} y={y + 28 + i * 33} fontSize="14" fill="#f9f7f4" fontFamily="ui-monospace,Menlo,monospace">
            <tspan fill={accent}>ƒ </tspan>
            {signature(f)}
            <tspan fill="#a7b6ba" fontFamily="inherit">{f.returns === "TABLE" ? "  table" : `  ${f.returns.toLowerCase()}`}</tspan>
          </text>
        </g>
      ))}
    </g>
  );
}

const mb = (n: number) => (n >= 1e9 ? `${(n / 1e9).toFixed(1)} GB` : `${Math.round(n / 1e6)} MB`);

/** The largest archives, as the box lists them. */
export const topArchives = (n: number): Archive[] => [...schema.archives].sort((a, b) => b.bytes - a.bytes).slice(0, n);

/** How many archives the box names; the rest are counted. */
export const ARCHIVES_SHOWN = 2;

function Archives({ x, y, w }: { x: number; y: number; w: number }) {
  const top = topArchives(ARCHIVES_SHOWN);
  const rest = schema.archives.length - top.length;
  return (
    <g className="node" data-target="schema-archives">
      <rect className="box" x={x} y={y} width={w} height={34 + top.length * ROW + 26} rx="10" fill="#1f3841" stroke={RT} strokeWidth="1.4" strokeDasharray="6 4" />
      <text data-keep="1" x={x + 10} y={y + 22} fontSize="15" fontWeight="700" fill="#f9f7f4">
        PMTiles files
      </text>
      {top.map((a, i) => (
        <g key={a.name}>
          <text x={x + 10} y={y + 34 + ROW * (i + 1) - 6} fontSize="13.5" fill="#dbe3e6" fontFamily="ui-monospace,Menlo,monospace">
            {a.name.replace(".pmtiles", "")}
          </text>
          <text x={x + w - 10} y={y + 34 + ROW * (i + 1) - 6} fontSize="13.5" fill="#a7b6ba" textAnchor="end">
            {mb(a.bytes)}
          </text>
        </g>
      ))}
      <text x={x + 10} y={y + 34 + ROW * top.length + 17} fontSize="13.5" fill="#a7b6ba" data-more={rest}>
        {`+${rest} archives`}
      </text>
    </g>
  );
}

const MONO = "ui-monospace,Menlo,monospace";

export function ServingSchema({ reveal }: DiagramProps) {
  const tiles = byName("tiles");
  const lookups = ["wells_h3", "gauges_latest"].map(byName);
  const scale = ["scale_screening", "scale_stats", "scale_aoi", "wells_slope"].map(byName);
  const lb = schema.lakebase;
  const Y = 64;
  const archiveH = 34 + ARCHIVES_SHOWN * ROW + 26;
  const tilesY = Y + archiveH + 14;
  const rtFns = schema.functions.filter((f) => f.engines.includes("rt")).map((f) => f.name);
  const sqlFns = schema.functions.filter((f) => f.engines.includes("dbsql")).map((f) => f.name);
  let ry = Y;
  const rtRight = lookups.map((t) => {
    const y = ry;
    ry += entityHeight(t, 3) + 12;
    return { t, y };
  });
  const rtEnd = Math.max(ry, tilesY + entityHeight(tiles, 5) + 12);
  let sy = Y;
  const sqlBoxes = scale.map((t, i) => {
    const y = sy;
    if (i % 2 === 1) sy += Math.max(entityHeight(scale[i - 1], 3), entityHeight(t, 3)) + 12;
    return { t, y, x: 456 + (i % 2) * 180 };
  });
  return (
    <>
      <svg viewBox="0 0 1240 540" role="img" aria-labelledby="dg-serving-t dg-serving-d">
        <title id="dg-serving-t">{TITLE}</title>
        <desc id="dg-serving-d">{DESC}</desc>

        <g className="reveal r1">
          <rect x="16" y="12" width="412" height="516" rx="16" fill="rgba(255,138,115,.04)" stroke={RT} strokeOpacity=".6" strokeWidth="1.4" strokeDasharray="7 6" />
          <text data-keep="1" x="32" y="42" fontSize="17" fontWeight="700" fill="#f9f7f4">
            Lakehouse//RT
          </text>
          <text data-keep="1" x="412" y="42" fontSize="13.5" fill={RT} textAnchor="end">
            lookups · Public Preview
          </text>
          <Archives x={30} y={Y} w={190} />
          <path d={`M125,${Y + archiveH} v14`} stroke={RT} strokeWidth="1.6" strokeDasharray="3 4" fill="none" />
          <Entity t={tiles} x={30} y={tilesY} w={190} max={5} accent={RT} />
          {rtRight.map(({ t, y }) => (
            <Entity key={t.name} t={t} x={232} y={y} w={184} max={3} accent={RT} />
          ))}
          <Functions names={rtFns} x={30} y={rtEnd + 4} w={380} accent={RT} />
        </g>

        <g className={at(reveal, 1, "reveal r2")}>
          <rect x="444" y="12" width="372" height="516" rx="16" fill="rgba(232,196,106,.04)" stroke={SQL} strokeOpacity=".6" strokeWidth="1.4" strokeDasharray="7 6" />
          <text data-keep="1" x="460" y="42" fontSize="17" fontWeight="700" fill="#f9f7f4">
            SQL warehouse
          </text>
          <text data-keep="1" x="802" y="42" fontSize="13.5" fill={SQL} textAnchor="end">
            reports · scale
          </text>
          {sqlBoxes.map(({ t, y, x }) => (
            <Entity key={t.name} t={t} x={x} y={y} w={168} max={3} accent={SQL} />
          ))}
          <Functions names={sqlFns} x={458} y={sy + 4} w={346} accent={SQL} />
        </g>

        <g className={at(reveal, 2, "reveal r3")}>
          <rect x="832" y="12" width="392" height="516" rx="16" fill="rgba(152,201,184,.05)" stroke={PG} strokeOpacity=".6" strokeWidth="1.4" strokeDasharray="7 6" />
          <text data-keep="1" x="848" y="42" fontSize="17" fontWeight="700" fill="#f9f7f4">
            Lakebase
          </text>
          <text data-keep="1" x="1210" y="42" fontSize="13.5" fill={PG} textAnchor="end">
            Postgres + PostGIS
          </text>
          {lb.synced.map((g, i) => {
            const y = Y + i * 98;
            const src = byName(g.source);
            return (
              <g key={g.synced} className="node" data-target={`schema-${g.synced}`} data-synced={g.synced}>
                <rect className="box" x="846" y={y} width="364" height="90" rx="10" fill="#1f3841" stroke={PG} strokeWidth="1.4" />
                <text data-keep="1" x="856" y={y + 20} fontSize="15" fontWeight="700" fill="#f9f7f4" fontFamily={MONO}>
                  {g.synced}
                </text>
                <text x="1200" y={y + 20} fontSize="13.5" fill={PG} textAnchor="end">
                  synced from {g.source}
                </text>
                <text x="856" y={y + 40} fontSize="13.5" fill={PG}>
                  {`key: ${g.key}`}
                  <tspan fill="#a7b6ba">{`  ·  ${src.columns.length} columns, geometry as wkb`}</tspan>
                </text>
                <text x="856" y={y + 60} fontSize="13.5" fill="#dbe3e6">
                  <tspan fill={PG}>view </tspan>
                  <tspan fontFamily={MONO}>{g.view}</tspan>
                  <tspan fill="#a7b6ba">{" adds geom from wkb"}</tspan>
                </text>
                <text x="856" y={y + 80} fontSize="13.5" fill="#dbe3e6">
                  <tspan fill={PG}>index </tspan>
                  <tspan fontFamily={MONO}>{g.index}</tspan>
                </text>
              </g>
            );
          })}
          {lb.native.map((t, i) => {
            const tb: Table = { name: t.name, group: "lakebase", kind: "table", comment: "", columns: t.columns, keys: t.keys, engines: ["lakebase"] };
            return <Entity key={t.name} t={tb} x={846 + i * 186} y={Y + 3 * 98 + 4} w={178} max={3} accent={PG} badge="native" />;
          })}
        </g>
      </svg>
      <Legend
        items={[
          { cls: "sw-coral", text: "Lakehouse//RT: lookups by key" },
          { cls: "sw-gold", text: "SQL warehouse: reports and the scale tier" },
          { cls: "sw-teal", text: "Lakebase: synced copies and saved areas" },
        ]}
        end={`Columns read from ${schema.schema} on ${schema.read}`}
      />
    </>
  );
}

/** The short version, for the architecture act: the tables and functions of each engine by name, with what keys them. A function line opens its card. */
export function ServingSchemaShort({ reveal }: DiagramProps) {
  const names = (g: string[]) => g.map(byName);
  const cols: { x: number; w: number; accent: string; title: string; sub: string; tables: Table[]; fns: string[]; extra?: string[] }[] = [
    { x: 16, w: 392, accent: RT, title: "Lakehouse//RT", sub: "lookups by key", tables: names(["tiles", "wells_h3", "gauges_latest", "assets"]), fns: schema.functions.filter((f) => f.engines.includes("rt")).map((f) => f.name) },
    { x: 424, w: 392, accent: SQL, title: "SQL warehouse", sub: "reports · scale tier", tables: names(["scale_screening", "scale_change_polygons", "scale_aoi", "scale_stats"]), fns: ["screen_aoi", "wells_on_slope", "scale_screened"] },
    { x: 832, w: 392, accent: PG, title: "Lakebase", sub: "Postgres + PostGIS", tables: [], fns: [], extra: [...schema.lakebase.synced.map((g) => `${g.synced} → ${g.view}`), ...schema.lakebase.native.map((t) => t.name)] },
  ];
  return (
    <>
      <svg viewBox="0 0 1240 430" role="img" aria-labelledby="dg-serving-s-t dg-serving-s-d">
        <title id="dg-serving-s-t">The serving layer by engine</title>
        <desc id="dg-serving-s-d">Lakehouse//RT reads the tiles view and three lookup tables, through three functions. A SQL warehouse reads the scale tables and runs the report functions. Lakebase holds three synced tables with PostGIS views, and two native tables.</desc>
        {cols.map((c, i) => (
          <g key={c.title} className={at(reveal, 0, `reveal r${i + 1}`)}>
            <rect x={c.x} y="16" width={c.w} height="396" rx="16" fill="rgba(255,255,255,.03)" stroke={c.accent} strokeOpacity=".6" strokeWidth="1.4" strokeDasharray="7 6" />
            <text data-keep="1" x={c.x + 16} y="50" fontSize="17" fontWeight="700" fill="#f9f7f4">
              {c.title}
            </text>
            <text data-keep="1" x={c.x + c.w - 16} y="50" fontSize="13.5" fill={c.accent} textAnchor="end">
              {c.sub}
            </text>
            {c.tables.map((t, j) => (
              <g key={t.name} className="node" data-target={`schema-${t.name}`}>
                <rect className="box" x={c.x + 14} y={66 + j * 42} width={c.w - 28} height="34" rx="9" fill="#1f3841" stroke={c.accent} strokeWidth="1.2" />
                <text x={c.x + 26} y={88 + j * 42} fontSize="14.5" fontWeight="700" fill="#f9f7f4" fontFamily={MONO}>
                  {t.name}
                </text>
                <text x={c.x + c.w - 26} y={88 + j * 42} fontSize="13.5" fill="#a7b6ba" textAnchor="end">
                  {t.keys.length ? `key ${t.keys.join(", ")}` : `${t.columns.length} columns`}
                </text>
              </g>
            ))}
            {c.extra?.map((e, j) => (
              <g key={e} className="node">
                <rect className="box" x={c.x + 14} y={66 + j * 42} width={c.w - 28} height="34" rx="9" fill="#1f3841" stroke={c.accent} strokeWidth="1.2" />
                <text x={c.x + 26} y={88 + j * 42} fontSize="14.5" fontWeight="700" fill="#f9f7f4" fontFamily={MONO}>
                  {e}
                </text>
              </g>
            ))}
            {c.fns.map((n, j) => {
              const f = schema.functions.find((x) => x.name === n)!;
              // A function line opens its drawer card like a table box: a transparent box gives it a hit area (and the marker) of its own.
              const y = 66 + (c.tables.length || 5) * 42 + 30 + j * 24;
              return (
                <g key={n} className="node" data-target={`schema-fn-${n}`}>
                  <rect className="box" x={c.x + 14} y={y - 18} width={c.w - 28} height="26" rx="7" fill="rgba(255,255,255,0)" stroke={c.accent} strokeOpacity="0" strokeWidth="1.2" />
                  <text x={c.x + 20} y={y} fontSize="14" fill="#f9f7f4" fontFamily={MONO}>
                    <tspan fill={c.accent}>ƒ </tspan>
                    {signature(f)}
                  </text>
                </g>
              );
            })}
          </g>
        ))}
      </svg>
      <Legend items={[{ cls: "sw-coral", text: "one copy of the tables" }, { cls: "sw-gold", text: "three engines read it" }]} end={`Read from ${schema.schema} on ${schema.read}`} />
    </>
  );
}
