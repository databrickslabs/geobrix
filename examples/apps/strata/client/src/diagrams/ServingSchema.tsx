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

/** The Postgres tables the Lakebase card lists, with the label each carries. The serving task creates others (`annotation`) that the app never reads or writes, so they stay in the file and off the drawing. */
export const NATIVE_SHOWN: Record<string, string> = { saved_aoi: "saved areas, with a note" };
/** The native tables of the file that the drawing shows, in the file's order. */
export const shownNative = (): Native[] => schema.lakebase.native.filter((t) => t.name in NATIVE_SHOWN);

const TITLE = "The serving layer: one governed copy of the tables, and what Strata sends to each engine";
const DESC = "The tables and functions are one governed copy in a Unity Catalog schema. A SQL warehouse reads every table and runs the full SQL, Lakehouse//RT reads the plain-column tables and runs light SQL, and Lakebase, Postgres with PostGIS, reads only the copies that synced tables keep current and its own native tables. The engine cards show what Strata sends to each engine because it fits best: keyed lookups and tiles to Lakehouse//RT, reports and the scale tier to the warehouse, saved areas and PostGIS to Lakebase.";
const SHORT_DESC = "The tables and functions are one governed copy in a Unity Catalog schema, shown here as a selection. A SQL warehouse reads every table, Lakehouse//RT reads the plain-column tables, and Lakebase reads only the synced copies of three tables and its own native tables. The engine cards show what Strata sends to each engine because it fits best.";

const RT = "#ff8a73";
const SQL = "#e8c46a";
const PG = "#98c9b8";

export const byName = (n: string): Table => schema.tables.find((t) => t.name === n)!;

export const signature = (f: Fn): string => `${f.name}(${f.params.map((p) => p.name).join(", ")})`;


const MONO = "ui-monospace,Menlo,monospace";
const MUTED = "#a7b6ba";
const WHITE = "#f9f7f4";
/** A table before the engine that Strata sends it to has appeared. */
const IDLE = "rgba(167,182,186,.4)";

type Engine = "rt" | "dbsql" | "lakebase";
const ACCENT: Record<Engine, string> = { rt: RT, dbsql: SQL, lakebase: PG };
const TINT: Record<Engine, string> = { rt: "rgba(255,138,115,.05)", dbsql: "rgba(232,196,106,.05)", lakebase: "rgba(152,201,184,.06)" };

/** The engine Strata sends a table to: Lakehouse//RT for what it serves, else the warehouse; a table Lakebase copies is the source of its synced copy. */
const routedTo = (t: Table): Engine => (t.engines.includes("rt") ? "rt" : t.engines.includes("dbsql") ? "dbsql" : "lakebase");

/** The tables of the schema in the order the band lists them: RT's, then the warehouse's, then the sources of Lakebase's synced copies. */
const bandTables = (): Table[] => (["rt", "dbsql", "lakebase"] as Engine[]).flatMap((e) => schema.tables.filter((t) => routedTo(t) === e));

const detailOf = (t: Table): string => (t.keys.length ? `key ${t.keys.join(", ")}` : `${t.columns.length} columns`);

/** The line under a table's name in the full drawing: its columns and key; the word "key" goes where the whole would not fit the box (a table of two key columns). */
const fullDetail = (t: Table): string => {
  const whole = `${t.columns.length} columns${t.keys.length ? ` · ${detailOf(t)}` : ""}`;
  return whole.length > 30 ? `${t.columns.length} columns · ${t.keys.join(", ")}` : whole;
};

/** What the band says about the schema: counted from the file. */
const bandLabel = `${schema.schema} · one governed copy · ${schema.tables.length} tables and views, ${schema.functions.length} functions`;

const FOOTER = "One governed copy of the tables. Strata sends each workload to the engine that fits it best.";

/** Where the whole schema is drawn: the step "Serving schema" of the Engines topic (links read #<topic>/<step>). */
export const FULL_SCHEMA_HASH = "#engines/serving-schema";

const LEGEND = [
  { cls: "sw-coral", text: "Lakehouse//RT: lookups by key" },
  { cls: "sw-gold", text: "SQL warehouse: reports and the scale tier" },
  { cls: "sw-teal", text: "Lakebase: synced copies and saved areas" },
];

/** An engine card: a solid outline (a card is what Strata sends to the engine, not a wall round what it can read), its scope in one line, then its workload. */
function Card({ x, y, w, h, engine, title, tag, uses }: { x: number; y: number; w: number; h: number; engine: Engine; title: string; tag: string; uses: string }) {
  const accent = ACCENT[engine];
  return (
    <>
      <rect x={x} y={y} width={w} height={h} rx="14" fill={TINT[engine]} stroke={accent} strokeOpacity=".75" strokeWidth="1.4" />
      <text data-keep="1" x={x + 16} y={y + 30} fontSize="17" fontWeight="700" fill={WHITE}>
        {title}
      </text>
      <text x={x + 16} y={y + 52} fontSize="13.5" fill={accent}>
        {tag}
      </text>
      <text x={x + 16} y={y + 76} fontSize="13.5" fill={MUTED}>
        {"Strata uses it for: "}
        <tspan fill="#dbe3e6">{uses}</tspan>
      </text>
    </>
  );
}

/** A function line: it opens its drawer card like a table box, and a transparent box gives it a hit area (and the marker) of its own. */
function FnRow({ f, x, y, w, accent }: { f: Fn; x: number; y: number; w: number; accent: string }) {
  return (
    <g className="node" data-target={`schema-fn-${f.name}`} data-fn={f.name}>
      <rect className="box" x={x} y={y - 18} width={w} height="26" rx="7" fill="rgba(255,255,255,0)" stroke={accent} strokeOpacity="0" strokeWidth="1.2" />
      <text x={x + 8} y={y} fontSize="14" fill={WHITE} fontFamily={MONO}>
        <tspan fill={accent}>ƒ </tspan>
        {signature(f)}
      </text>
    </g>
  );
}

/** A table in the band: Strata's routing is its outline, drawn once its engine has appeared. */
function Chip({ t, x, y, w, accent, full }: { t: Table; x: number; y: number; w: number; accent?: string; full: boolean }) {
  return (
    <g className="node" data-target={`schema-${t.name}`} data-table={t.name}>
      <rect className="box" x={x} y={y} width={w} height={full ? 48 : 34} rx="9" fill="#1f3841" stroke={accent ?? IDLE} strokeWidth="1.3" />
      <text x={x + 12} y={y + (full ? 18 : 22)} fontSize="14.5" fontWeight="700" fill={WHITE} fontFamily={MONO}>
        {t.name}
      </text>
      <text x={full ? x + 12 : x + w - 12} y={y + (full ? 40 : 22)} fontSize="13.5" fill={MUTED} textAnchor={full ? "start" : "end"}>
        {full ? fullDetail(t) : detailOf(t)}
      </text>
    </g>
  );
}

/** An arrow head at (x, y) pointing down or up. */
const head = (x: number, y: number, up: boolean, fill: string) => <path d={up ? `M${x - 6},${y + 9} L${x},${y} L${x + 6},${y + 9} Z` : `M${x - 6},${y - 9} L${x},${y} L${x + 6},${y - 9} Z`} fill={fill} />;

/** The band that is the one governed copy: its label, and a frame that every engine reads from. */
function Band({ x, y, w, h, children }: { x: number; y: number; w: number; h: number; children: React.ReactNode }) {
  return (
    <>
      <rect x={x} y={y} width={w} height={h} rx="14" fill="rgba(255,255,255,.035)" stroke="rgba(167,182,186,.5)" strokeWidth="1.4" />
      <text data-keep="1" x={x + 16} y={y + 24} fontSize="14.5" fontWeight="700" fill={WHITE}>
        {bandLabel}
      </text>
      {children}
    </>
  );
}

export function ServingSchema({ reveal }: DiagramProps) {
  const lb = schema.lakebase;
  const rtFns = schema.functions.filter((f) => f.engines.includes("rt"));
  const sqlFns = schema.functions.filter((f) => f.engines.includes("dbsql"));
  const STAGE: Record<Engine, number> = { rt: 0, dbsql: 1, lakebase: 2 };
  const accentOf = (e: Engine) => (reveal >= STAGE[e] ? ACCENT[e] : undefined);
  const CY = 8;
  const CH = 250;
  const BT = 284;
  const CW = 233.6;
  const colX = (i: number) => 20 + i * (CW + 8);
  const rowY = (r: number) => BT + 44 + r * 52;
  // The sources of the synced copies sit at the right of the first row, under the Lakebase card; the rest follow in the order of the band.
  const ordered = bandTables();
  const sources = ordered.filter((t) => routedTo(t) === "lakebase");
  const others = ordered.filter((t) => routedTo(t) !== "lakebase");
  const slots: { key: string; i: number; r: number; t?: Table }[] = [];
  let n = 0;
  const place = (key: string, t?: Table) => {
    const k = n++;
    slots.push({ key, i: k % 5, r: Math.floor(k / 5), t });
  };
  others.slice(0, 2).forEach((t) => place(t.name, t));
  sources.forEach((t) => place(t.name, t));
  others.slice(2).forEach((t) => place(t.name, t));
  place("archives");
  const syncX = colX(2) - 6;
  const syncW = colX(4) + CW + 6 - syncX;
  return (
    <>
      <svg viewBox="0 0 1240 570" role="img" aria-labelledby="dg-serving-t dg-serving-d">
        <title id="dg-serving-t">{TITLE}</title>
        <desc id="dg-serving-d">{DESC}</desc>

        <Band x={8} y={BT} w={1224} h={252}>
          <rect x={syncX} y={rowY(0) - 6} width={syncW} height="56" rx="10" fill="rgba(152,201,184,.09)" className={at(reveal, STAGE.lakebase)} />
          {slots.map(({ key, i, r, t }) =>
            t ? (
              <Chip key={key} t={t} x={colX(i)} y={rowY(r)} w={CW} accent={accentOf(routedTo(t))} full />
            ) : (
              <g key={key} className="node" data-target="schema-archives">
                <rect className="box" x={colX(i)} y={rowY(r)} width={CW} height="48" rx="9" fill="#1f3841" stroke={accentOf("rt") ?? IDLE} strokeWidth="1.3" strokeDasharray="6 4" />
                <text x={colX(i) + 12} y={rowY(r) + 18} fontSize="14.5" fontWeight="700" fill={WHITE}>
                  PMTiles files
                </text>
                <text x={colX(i) + 12} y={rowY(r) + 40} fontSize="13.5" fill={MUTED}>
                  {`${schema.archives.length} archives on the volume`}
                </text>
              </g>
            ),
          )}
        </Band>

        <g className="reveal r1">
          <Card x={8} y={CY} w={320} h={CH} engine="rt" title="Lakehouse//RT" tag="plain-column tables, light SQL" uses="keyed lookups and tiles" />
          {rtFns.map((f, j) => (
            <FnRow key={f.name} f={f} x={16} y={CY + 100 + j * 26} w={304} accent={RT} />
          ))}
          <path d={`M168,${CY + CH} V${BT - 9}`} stroke={RT} strokeWidth="1.8" fill="none" />
          {head(168, BT, false, RT)}
        </g>

        <g className={at(reveal, 1, "reveal r2")}>
          <Card x={340} y={CY} w={490} h={CH} engine="dbsql" title="SQL warehouse" tag="every table, full SQL" uses="reports and the scale tier" />
          {sqlFns.map((f, j) => (
            <FnRow key={f.name} f={f} x={348} y={CY + 100 + j * 26} w={474} accent={SQL} />
          ))}
          <path d={`M585,${CY + CH} V${BT - 9}`} stroke={SQL} strokeWidth="1.8" fill="none" />
          {head(585, BT, false, SQL)}
        </g>

        <g className={at(reveal, 2, "reveal r3")}>
          <Card x={842} y={CY} w={390} h={CH} engine="lakebase" title="Lakebase" tag="synced copies + its own tables" uses="saved areas and PostGIS" />
          {lb.synced.map((g, i) => {
            const y = CY + 90 + i * 40;
            return (
              <g key={g.synced} className="node" data-target={`schema-${g.synced}`} data-synced={g.synced}>
                <rect className="box" x="852" y={y} width="370" height="34" rx="9" fill="#1f3841" stroke={PG} strokeWidth="1.3" />
                <text data-keep="1" x="864" y={y + 22} fontSize="14" fill={WHITE} fontFamily={MONO}>
                  {g.synced}
                  <tspan fill={PG}>{" → "}</tspan>
                  {g.view}
                </text>
              </g>
            );
          })}
          {shownNative().map((t, i) => (
            <g key={t.name} className="node" data-target={`schema-${t.name}`} data-table={t.name}>
              <rect className="box" x="852" y={CY + 90 + (lb.synced.length + i) * 40} width="370" height="34" rx="9" fill="#1f3841" stroke={PG} strokeWidth="1.3" />
              <text data-keep="1" x="864" y={CY + 90 + (lb.synced.length + i) * 40 + 22} fontSize="14" fill={WHITE} fontFamily={MONO}>
                {t.name}
              </text>
              <text x="1210" y={CY + 90 + (lb.synced.length + i) * 40 + 22} fontSize="13.5" fill={MUTED} textAnchor="end">
                {NATIVE_SHOWN[t.name]}
              </text>
            </g>
          ))}
          <path d={`M${syncX + syncW / 2},${rowY(0) - 8} V${CY + CH + 9}`} stroke={PG} strokeWidth="1.8" fill="none" />
          {head(syncX + syncW / 2, CY + CH, true, PG)}
          <text x={syncX + syncW / 2 + 12} y={BT - 8} fontSize="13.5" fill={PG}>
            synced tables
          </text>
        </g>

        <text data-keep="1" x="16" y="562" fontSize="15" fill={WHITE}>
          {FOOTER}
        </text>
      </svg>
      <Legend items={LEGEND} end={`Read from ${schema.schema} on ${schema.read}`} />
    </>
  );
}

/** The tables the short version names, in the band's order: what Strata sends to RT and to the warehouse, then the sources Lakebase copies. */
const SHORT_RT = ["tiles", "wells_h3", "gauges_latest", "assets"];
const SHORT_SQL = ["scale_screening", "scale_change_polygons", "scale_aoi", "scale_stats"];
/** The functions of the warehouse the short version lists; the rest are counted. */
const SHORT_SQL_FNS = ["screen_aoi", "wells_on_slope", "scale_screened"];

/** The short version, for the architecture act: one governed copy of the tables as a band, a selection of its tables, and what Strata sends to each engine. */
export function ServingSchemaShort({ reveal }: DiagramProps) {
  const lb = schema.lakebase;
  const rtFns = schema.functions.filter((f) => f.engines.includes("rt"));
  const sqlAll = schema.functions.filter((f) => f.engines.includes("dbsql"));
  const sqlFns = SHORT_SQL_FNS.map((n) => schema.functions.find((f) => f.name === n)!);
  const sources = lb.synced.map((g) => byName(g.source));
  const left = [...SHORT_RT, ...SHORT_SQL].map(byName);
  const shown = left.length + sources.length;
  const more = schema.tables.length - shown;
  const CY = 8;
  const CH = 222;
  const BT = 256;
  const CW = 290;
  const colX = (i: number) => 28 + i * (CW + 8);
  const rowY = (r: number) => BT + 44 + r * 42;
  const accentOf = (t: Table) => ACCENT[routedTo(t)];
  const syncX = colX(3) - 6;
  const arrowX = colX(3) + CW / 2;
  return (
    <>
      <svg viewBox="0 0 1240 462" role="group" aria-labelledby="dg-serving-s-t dg-serving-s-d">
        <title id="dg-serving-s-t">The serving layer by engine</title>
        <desc id="dg-serving-s-d">{SHORT_DESC}</desc>

        <g className={at(reveal, 0, "reveal r1")}>
          <Band x={16} y={BT} w={1208} h={170}>
            <a href={FULL_SCHEMA_HASH}>
              <text x={900} y={BT + 24} fontSize="13.5" textAnchor="end" fill={RT} textDecoration="underline">
                Full list: Engines · Serving schema
              </text>
            </a>
            <rect x={syncX} y={rowY(0) - 6} width={CW + 12} height={3 * 42 + 4} rx="10" fill="rgba(152,201,184,.09)" />
            {left.map((t, k) => (
              <Chip key={t.name} t={t} x={colX(k % 3)} y={rowY(Math.floor(k / 3))} w={CW} accent={accentOf(t)} full={false} />
            ))}
            <g>
              <rect x={colX(2)} y={rowY(2)} width={CW} height="34" rx="9" fill="rgba(255,255,255,0)" stroke={IDLE} strokeWidth="1.3" strokeDasharray="6 4" />
              <text x={colX(2) + 12} y={rowY(2) + 22} fontSize="14.5" fill={MUTED}>
                {`+${more} more tables`}
              </text>
            </g>
            {sources.map((t, k) => (
              <Chip key={t.name} t={t} x={colX(3)} y={rowY(k)} w={CW} accent={PG} full={false} />
            ))}
          </Band>
        </g>

        <g className={at(reveal, 0, "reveal r2")}>
          <Card x={16} y={CY} w={392} h={CH} engine="rt" title="Lakehouse//RT" tag="plain-column tables, light SQL" uses="keyed lookups and tiles" />
          {rtFns.map((f, j) => (
            <FnRow key={f.name} f={f} x={24} y={CY + 100 + j * 26} w={376} accent={RT} />
          ))}
          <path d={`M212,${CY + CH} V${BT - 9}`} stroke={RT} strokeWidth="1.8" fill="none" />
          {head(212, BT, false, RT)}

          <Card x={424} y={CY} w={392} h={CH} engine="dbsql" title="SQL warehouse" tag="every table, full SQL" uses="reports and the scale tier" />
          {sqlFns.map((f, j) => (
            <FnRow key={f.name} f={f} x={432} y={CY + 100 + j * 26} w={376} accent={SQL} />
          ))}
          <text x={448} y={CY + 100 + 3 * 26} fontSize="13.5" fill={MUTED}>
            {`+${sqlAll.length - sqlFns.length} more functions`}
          </text>
          <path d={`M620,${CY + CH} V${BT - 9}`} stroke={SQL} strokeWidth="1.8" fill="none" />
          {head(620, BT, false, SQL)}

          <Card x={832} y={CY} w={392} h={CH} engine="lakebase" title="Lakebase" tag="synced copies + its own tables" uses="saved areas and PostGIS" />
          {lb.synced.map((g, j) => (
            <text key={g.synced} x={852} y={CY + 100 + j * 26} fontSize="14" fill={WHITE} fontFamily={MONO}>
              {g.synced}
              <tspan fill={PG}>{" → "}</tspan>
              {g.view}
            </text>
          ))}
          {shownNative().map((t, j) => (
            <text key={t.name} x={852} y={CY + 100 + (lb.synced.length + j) * 26} fontSize="14" fill={WHITE} fontFamily={MONO}>
              {t.name}
              <tspan fill={MUTED} fontFamily="inherit">{`  ${NATIVE_SHOWN[t.name]}`}</tspan>
            </text>
          ))}
          <path d={`M${arrowX},${rowY(0) - 8} V${CY + CH + 9}`} stroke={PG} strokeWidth="1.8" fill="none" />
          {head(arrowX, CY + CH, true, PG)}
          <text x={arrowX + 12} y={BT - 8} fontSize="13.5" fill={PG}>
            synced tables
          </text>
        </g>

        <text data-keep="1" x="16" y="454" fontSize="15" fill={WHITE}>
          {FOOTER}
        </text>
      </svg>
      <Legend items={LEGEND} end={`Read from ${schema.schema} on ${schema.read}`} />
    </>
  );
}
