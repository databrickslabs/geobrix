// How the app serves the map: the browser, the app server (a Databricks App with its own service principal) and the resources it is granted, then the
// Volume's PMTiles read by byte range, the tile route that reads an engine instead, and what keeps it quick. Every number it draws is the code's own or
// a measured one: appServing.test.tsx holds the words below to the server's constants, and the p50 is the probe's file (scripts/probe_tiles.ts).
import timings from "../../../fixtures/queries/tile_timings.json";
import { type DiagramProps, at, Legend } from "./util";

const TITLE = "How the app serves the map";
const DESC =
  "The browser runs the React and MapLibre client. The app server is a Databricks App that runs as its own service principal, with Unity Catalog grants on its resources: a SQL warehouse, Lakehouse//RT (Public Preview), Lakebase, a Unity Catalog Volume and a Genie space. A tile of the Volume is a byte range of one PMTiles file: the browser's reader turns z/x/y into a range, and the server reads that range through the Files API. The same tile route can read the warehouse, RT or Lakebase instead, names its source in a header, batches the tiles of a view into one statement, and serves the tiles in view first.";

/** What the drawing states, each the code's own value (held to it by appServing.test.tsx). */
export const DRAWN = {
  /** The first read of an archive: the header and the root directory (server `HEADER_READ`). */
  firstReadKiB: 16,
  /** The ranges the server keeps for one archive (server `RANGE_CACHE_BYTES`). */
  keptMiB: 64,
  /** The window a batch gathers in, and its largest size (server `BATCH_WINDOW_MS`, `BATCH_MAX`). */
  batchMs: 15,
  batchMax: 64,
  /** How soon a tile is wanted, most wanted first (server `PRIORITIES`). */
  priorities: ["view", "near", "later"],
  /** The tile sources of the route (server `TILE_SOURCES`). */
  sources: ["volume", "dbsql", "rt", "lakebase"],
  /** The route of an engine tile, and of the Volume's archive. */
  tileRoute: "/api/tiles/:source/:tileset/:z/:x/:y",
  rangeRoute: "/api/pmtiles/<tileset>.pmtiles",
} as const;

/** The measured p50 of one Volume tile, in the workspace's region. */
export const VOLUME_P50_MS = (timings as { timings: { source: string; p50_ms: number }[] }).timings.find((t) => t.source === "volume")!.p50_ms;

// The tile cache line. It says what the page keeps between steps and what the speed shown counts; keep it in step with the client's tile cache.
export const CACHE_LINES = ["Read tiles stay in the page,", "until the tile source changes;", "the speed counts real reads."];

const MONO = "ui-monospace,Menlo,monospace";
const BLUE = "#9fc3d6";
const LILAC = "#c8b6e2";
const GOLD = "#e8c46a";
const CORAL = "#ff8a73";
const TEAL = "#98c9b8";

const RES = [
  { name: "SQL warehouse", sub: "queries, reports, tiles by key", color: GOLD, y: 60 },
  { name: "Lakehouse//RT", sub: "lookups and tiles by key", color: CORAL, y: 126, preview: true },
  { name: "Lakebase", sub: "Postgres + PostGIS, saved areas", color: TEAL, y: 192 },
  { name: "UC Volume", sub: "tiles/<tileset>.pmtiles", color: BLUE, y: 258, mono: true },
  { name: "Genie space", sub: "asked as the signed-in user", color: LILAC, y: 324 },
] as const;
const RX = 808;
const RW = 400;
const RH = 58;
const mid = (y: number) => y + RH / 2;

/** The parts of the archive, in file order, as the strip draws them. */
const PARTS = [
  { label: "header", x: 318, w: 82 },
  { label: "root dir", x: 402, w: 104 },
  { label: "metadata", x: 508, w: 104 },
  { label: "leaf dirs", x: 614, w: 110 },
];

export function AppServing({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 520" role="img" aria-labelledby="dg-app-t dg-app-d">
        <title id="dg-app-t">{TITLE}</title>
        <desc id="dg-app-d">{DESC}</desc>
        <defs>
          <radialGradient id="apGlow" cx="62%" cy="55%" r="60%"><stop offset="0" stopColor="#9fc3d6" stopOpacity=".12" /><stop offset="1" stopColor="#9fc3d6" stopOpacity="0" /></radialGradient>
          <linearGradient id="apFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841" /><stop offset="1" stopColor="#16282f" /></linearGradient>
          <filter id="apShd" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35" /></filter>
          <filter id="apGlowF" x="-400%" y="-400%" width="900%" height="900%"><feGaussianBlur stdDeviation="6" result="b" /><feMerge><feMergeNode in="b" /><feMergeNode in="SourceGraphic" /></feMerge></filter>
          <clipPath id="apCB"><rect x="16" y="56" width="280" height="380" rx="16" /></clipPath>
          <clipPath id="apCS"><rect x="318" y="56" width="440" height="380" rx="16" /></clipPath>
          <pattern id="apGrat" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55" /></pattern>
          <pattern id="apMap" width="22" height="22" patternUnits="userSpaceOnUse"><path d="M22 0H0V22" fill="none" stroke="#2b4650" strokeWidth=".7" /></pattern>
        </defs>
        <rect width="1240" height="520" fill="url(#apGrat)" opacity=".45" />
        <rect width="1240" height="520" fill="url(#apGlow)" />

        {/* the browser */}
        <g className="reveal r1">
          <g className="node">
            <rect className="box" x="16" y="56" width="280" height="380" rx="16" fill="url(#apFill)" stroke={LILAC} strokeOpacity=".75" strokeWidth="1.5" filter="url(#apShd)" />
            <rect x="16" y="56" width="280" height="5" fill={LILAC} clipPath="url(#apCB)" />
            <circle cx="36" cy="82" r="4" fill="#ff3621" /><circle cx="50" cy="82" r="4" fill={GOLD} /><circle cx="64" cy="82" r="4" fill={TEAL} />
            <text data-keep="1" x="80" y="88" fontSize="19" fontWeight="700" fill="#f9f7f4">Browser</text>
            <text data-keep="1" x="32" y="112" fontSize="14.5" fill="#a7b6ba">React · MapLibre · deck.gl</text>
            <rect x="32" y="124" width="248" height="88" rx="10" fill="#0f1e24" stroke="#2b4650" />
            <rect x="32" y="124" width="248" height="88" rx="10" fill="url(#apMap)" opacity=".8" />
            <path d="M36,190 C 70,160 104,196 140,170 S 210,146 268,160" fill="none" stroke={BLUE} strokeOpacity=".5" strokeWidth="1.5" />
            <path d="M74,140 L120,152 L150,138 L196,170 L170,200 L96,196 Z" fill="rgba(200,182,226,.10)" stroke={LILAC} strokeOpacity=".6" />
          </g>
        </g>
        <rect className={at(reveal, 1)} x="142" y="146" width="22" height="22" fill="rgba(15,30,36,.35)" stroke={BLUE} strokeWidth="2.4" />

        {/* the app server */}
        <g className="reveal r1">
          <g className="node">
            <rect className="box" x="318" y="56" width="440" height="380" rx="16" fill="url(#apFill)" stroke="#ff3621" strokeOpacity=".8" strokeWidth="1.6" filter="url(#apShd)" />
            <rect x="318" y="56" width="440" height="5" fill="#ff3621" clipPath="url(#apCS)" />
            <path d="M336,84 h22 v14 h-22 z M340,88 h4 M340,93 h8" fill="none" stroke="#ff3621" strokeWidth="1.8" strokeLinejoin="round" />
            <text data-keep="1" x="368" y="92" fontSize="19" fontWeight="700" fill="#f9f7f4">App server</text>
            <text data-keep="1" x="336" y="114" fontSize="14.5" fill="#a7b6ba">AppKit · Node.js · a Databricks App</text>
            <rect x="562" y="76" width="180" height="22" rx="11" fill="#0f1e24" stroke="#ff3621" strokeOpacity=".7" />
            <text data-keep="1" x="652" y="91.5" fontSize="14" fill={CORAL} textAnchor="middle">own service principal</text>
          </g>
          <rect x="334" y="126" width="408" height="48" rx="9" fill="#16282f" stroke="#2b4650" />
          <text data-keep="1" x="346" y="146" fontSize="15" fontWeight="700" fill="#f9f7f4">AppKit plugins</text>
          <text x="346" y="166" fontSize="14" fill="#a7b6ba">analytics · genie · lakebase · server</text>
        </g>

        {/* the Volume's range route */}
        <g className={at(reveal, 1, "reveal r2 node")} data-target="volume-read">
          <rect className="box" x="334" y="184" width="408" height="74" rx="9" fill="#16282f" stroke={BLUE} strokeWidth="1.5" />
          <text data-keep="1" x="346" y="205" fontSize="14.5" fontWeight="700" fill={BLUE} fontFamily={MONO}>{`GET ${DRAWN.rangeRoute}`}</text>
          <text x="346" y="227" fontSize="14" fill="#f9f7f4">one Range read of the file, no warehouse</text>
          <text x="346" y="248" fontSize="14" fill="#a7b6ba">{`ranges kept by archive version, ${DRAWN.keptMiB} MiB`}</text>
        </g>

        {/* the tile route */}
        <g className={at(reveal, 2, "reveal r3 node")} data-target="tile-route">
          <rect className="box" x="334" y="268" width="408" height="76" rx="9" fill="#16282f" stroke={GOLD} strokeOpacity=".8" strokeWidth="1.5" />
          <text data-keep="1" x="346" y="289" fontSize="14.5" fontWeight="700" fill={GOLD} fontFamily={MONO}>{`GET ${DRAWN.tileRoute}`}</text>
          <text x="346" y="311" fontSize="14" fill="#f9f7f4">{`source: ${DRAWN.sources.join(" · ")}`}</text>
          <rect x="346" y="318" width="176" height="20" rx="10" fill="#0f1e24" stroke="#f9f7f4" strokeOpacity=".35" />
          <text data-keep="1" x="434" y="332.5" fontSize="13.5" fill="#f9f7f4" textAnchor="middle" fontFamily={MONO}>x-strata-source: rt</text>
          <text x="534" y="332.5" fontSize="14" fill="#a7b6ba">names who served it</text>
        </g>

        {/* what keeps it quick */}
        <g className={at(reveal, 3, "reveal r4")}>
          <g className="node" data-target="batcher">
            <rect className="box" x="334" y="354" width="240" height="70" rx="9" fill="#16282f" stroke={GOLD} strokeOpacity=".6" strokeWidth="1.3" />
            <text data-keep="1" x="346" y="375" fontSize="15" fontWeight="700" fill="#f9f7f4">One statement per tileset</text>
            <text x="346" y="395" fontSize="14" fill="#a7b6ba" fontFamily={MONO}>tile_id IN (…)</text>
            <text x="346" y="414" fontSize="14" fill="#a7b6ba">{`${DRAWN.batchMs} ms window, ≤ ${DRAWN.batchMax} tiles`}</text>
          </g>
          <rect x="582" y="354" width="160" height="70" rx="9" fill="#16282f" stroke="#a7b6ba" strokeOpacity=".5" strokeWidth="1.3" />
          <text data-keep="1" x="594" y="375" fontSize="15" fontWeight="700" fill="#f9f7f4">Volume fallback</text>
          <text x="594" y="395" fontSize="14" fill="#a7b6ba">off until the</text>
          <text x="594" y="414" fontSize="14" fill="#a7b6ba">presenter turns it on</text>
        </g>

        {/* the browser's own part of the Volume read, then of the speed */}
        <g className={at(reveal, 1, "reveal r2")}>
          <rect x="32" y="222" width="248" height="78" rx="10" fill="#16282f" stroke={BLUE} strokeWidth="1.4" />
          <text data-keep="1" x="44" y="243" fontSize="15" fontWeight="700" fill={BLUE}>PMTiles reader</text>
          <text x="44" y="265" fontSize="14" fill="#f9f7f4">z/x/y becomes a byte range</text>
          <text x="44" y="286" fontSize="14" fill="#a7b6ba">header, directories kept</text>
        </g>
        <g className={at(reveal, 3, "reveal r4")}>
          <rect x="32" y="310" width="248" height="114" rx="10" fill="#16282f" stroke={LILAC} strokeOpacity=".6" strokeWidth="1.3" />
          <text data-keep="1" x="44" y="331" fontSize="15" fontWeight="700" fill="#f9f7f4">Tiles in view first</text>
          <text x="44" y="351" fontSize="14" fill={LILAC}>{DRAWN.priorities.map((p, i) => (i ? `then ${p}` : p)).join(", ")}</text>
          {CACHE_LINES.map((l, i) => (
            <text key={l} x="44" y={373 + i * 18} fontSize="14" fill="#a7b6ba" data-cache="1">
              {l}
            </text>
          ))}
        </g>

        {/* Unity Catalog and the app's resources */}
        <g className="reveal r1 node" data-target="app-resources">
          <rect x="792" y="34" width="432" height="362" rx="20" fill="rgba(249,247,244,.015)" stroke="#a7b6ba" strokeOpacity=".45" strokeWidth="1.3" strokeDasharray="7 7" />
          <rect x="812" y="22" width="300" height="24" rx="12" fill="#0f1e24" stroke="#a7b6ba" strokeOpacity=".5" />
          <text data-keep="1" x="962" y="39" fontSize="14" fill="#a7b6ba" textAnchor="middle" letterSpacing=".4">UNITY CATALOG · the app's grants</text>
          {RES.map((r) => (
            <g key={r.name}>
              <rect className="box" x={RX} y={r.y} width={RW} height={RH} rx="12" fill="url(#apFill)" stroke={r.color} strokeWidth="1.5" filter="url(#apShd)" />
              <rect x={RX} y={r.y + 10} width="4" height={RH - 20} rx="2" fill={r.color} />
              <text data-keep="1" x={RX + 20} y={r.y + 24} fontSize="17" fontWeight="700" fill="#f9f7f4">{r.name}</text>
              {"preview" in r && (
                <>
                  <rect x={RX + 160} y={r.y + 10} width="118" height="19" rx="9.5" fill="#0f1e24" stroke={CORAL} strokeOpacity=".7" />
                  <text data-keep="1" x={RX + 219} y={r.y + 23.5} fontSize="13" fill={CORAL} textAnchor="middle">Public Preview</text>
                </>
              )}
              <text x={RX + 20} y={r.y + 46} fontSize="14" fill="#a7b6ba" fontFamily={"mono" in r ? MONO : undefined}>{r.sub}</text>
            </g>
          ))}
        </g>
        {/* the Volume, lit when its read is told */}
        <rect className={at(reveal, 1)} x={RX - 3} y={RES[3].y - 3} width={RW + 6} height={RH + 6} rx="14" fill="none" stroke={BLUE} strokeWidth="2.6" filter="url(#apGlowF)" />

        {/* the flows */}
        <g fill="none" strokeLinecap="round">
          <path id="apB0" d="M296,150 C 308,150 312,150 334,150" stroke={LILAC} strokeOpacity=".55" strokeWidth="2" strokeDasharray="4 6" />
          {RES.map((r) => (
            <path key={r.name} d={`M758,150 C 780,150 786,${mid(r.y)} ${RX},${mid(r.y)}`} stroke="#a7b6ba" strokeOpacity=".22" strokeWidth="1.4" />
          ))}
          <path className={at(reveal, 1)} id="apB1" d="M280,262 C 304,262 308,221 334,221" stroke={BLUE} strokeWidth="2.6" strokeOpacity=".85" />
          <path className={at(reveal, 1, "draw")} id="apV" pathLength="1" d={`M742,221 C 780,221 776,${mid(RES[3].y)} ${RX},${mid(RES[3].y)}`} stroke={BLUE} strokeWidth="3.2" />
          <path className={at(reveal, 2)} id="apB2" d="M296,306 C 308,306 312,306 334,306" stroke={GOLD} strokeWidth="2.2" strokeOpacity=".7" />
          <path className={at(reveal, 2)} id="apE1" d={`M742,300 C 782,300 772,${mid(RES[0].y)} ${RX},${mid(RES[0].y)}`} stroke={GOLD} strokeWidth="2.4" strokeOpacity=".75" />
          <path className={at(reveal, 2)} id="apE2" d={`M742,306 C 786,306 774,${mid(RES[1].y)} ${RX},${mid(RES[1].y)}`} stroke={CORAL} strokeWidth="2.6" strokeOpacity=".85" />
          <path className={at(reveal, 2)} id="apE3" d={`M742,312 C 790,312 776,${mid(RES[2].y)} ${RX},${mid(RES[2].y)}`} stroke={TEAL} strokeWidth="2.4" strokeOpacity=".75" />
        </g>

        {/* one PMTiles file on the Volume, part by part */}
        <g className={at(reveal, 1, "reveal r2")}>
          <g className="node" data-target="archive">
            <text data-keep="1" x="318" y="456" fontSize="14" fill={BLUE}>{`first read, ${DRAWN.firstReadKiB} KiB: header and root directory`}</text>
            <path d="M318,464 v-2 h188 v2" fill="none" stroke={BLUE} strokeWidth="1.4" />
            {PARTS.map((p) => (
              <g key={p.label}>
                <rect className="box" x={p.x} y="468" width={p.w} height="34" rx="6" fill="#1f3841" stroke={BLUE} strokeOpacity=".75" />
                <text x={p.x + p.w / 2} y="490" fontSize="14" fill="#cfe0e6" textAnchor="middle">{p.label}</text>
              </g>
            ))}
          </g>
          <text data-keep="1" x="1196" y="456" fontSize="14" fill="#f9f7f4" textAnchor="end">{`then one range for most tiles · p50 ${VOLUME_P50_MS} ms`}</text>
          <rect x="726" y="468" width="498" height="34" rx="6" fill="#0f1e24" stroke={BLUE} strokeOpacity=".75" />
          {Array.from({ length: 40 }, (_, i) => (
            <path key={i} d={`M${962 + i * 6.4},472 v26`} stroke={BLUE} strokeOpacity=".3" strokeWidth="1" />
          ))}
          <rect x="1124" y="470" width="20" height="30" rx="3" fill={BLUE} opacity=".85" />
          <text data-keep="1" x="740" y="490" fontSize="14" fontWeight="700" fill="#f9f7f4">tile data</text>
          <text x="822" y="490" fontSize="14" fill="#a7b6ba">in tile-id order</text>
          <path d="M1134,462 v5" stroke="#f9f7f4" strokeWidth="1.4" />
        </g>

        <g className="particles">
          <circle r="3.4" fill="#c4e4d8" opacity=".7"><animateMotion dur="2.4s" repeatCount="indefinite"><mpath href="#apB0" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="4" fill={BLUE}><animateMotion dur="1.3s" repeatCount="indefinite"><mpath href="#apB1" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="5" fill="#fff" filter="url(#apGlowF)"><animateMotion dur="1.1s" repeatCount="indefinite"><mpath href="#apV" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="4" fill={BLUE}><animateMotion dur="1.1s" begin=".55s" repeatCount="indefinite"><mpath href="#apV" /></animateMotion></circle>
          <circle className={at(reveal, 2)} r="3.8" fill="#f3d98f"><animateMotion dur="1.6s" repeatCount="indefinite"><mpath href="#apB2" /></animateMotion></circle>
          <circle className={at(reveal, 2)} r="3.8" fill="#f3d98f"><animateMotion dur="2.4s" repeatCount="indefinite"><mpath href="#apE1" /></animateMotion></circle>
          <circle className={at(reveal, 2)} r="4.2" fill="#ffd2c9"><animateMotion dur=".9s" repeatCount="indefinite"><mpath href="#apE2" /></animateMotion></circle>
          <circle className={at(reveal, 2)} r="3.8" fill="#c4e4d8"><animateMotion dur="1.4s" repeatCount="indefinite"><mpath href="#apE3" /></animateMotion></circle>
        </g>
      </svg>
      <Legend
        items={[
          { cls: "sw-lilac", text: "the browser" },
          { cls: "sw-blue", text: "the Volume's PMTiles, by range" },
          { cls: "sw-gold", text: "SQL warehouse" },
          { cls: "sw-coral", text: "Lakehouse//RT (Public Preview)" },
          { cls: "sw-teal", text: "Lakebase" },
        ]}
        end="Resources as databricks.yml declares them"
      />
    </>
  );
}
