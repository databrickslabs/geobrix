import { type DiagramProps, at, Legend } from "./util";
import { logos } from "./logos";
import { ASSETS, compact, logBar, shownAssets } from "./registryRows";

const SHOWN_COUNT = shownAssets().length;
const TITLE = "Every format into one registry";
const DESC = `FileGDB, Shapefile, GeoJSON and GeoParquet files sit in a volume as published, each in its own CRS. A declarative pipeline picks most of them up with Auto Loader (the GeoParquet roads are read directly), reads every one with a GeoBrix reader and cleans them with native SQL. Rows a reader rejects are quarantined in their own table. It records one row per asset in the registry table: layer, format, source CRS, row and vertex counts and what was fixed. The drawing lists ${SHOWN_COUNT} of its ${ASSETS.length} assets, with each one's row count as a bar on a log scale.`;

/**
 * Strata's own sources, from the registry itself (registryRows.ts): layer, format and source CRS. Every one is read with a GeoBrix reader: Databricks
 * Spark reads the Overture GeoParquet (GeoParquet 1.x, WKB with `geo` metadata) as BINARY, so the roads need `gbx_geoparquet_read`.
 */
const SHOWN = shownAssets();
const FILES = SHOWN.map((a) => ({ layer: a.label, format: a.format, crs: a.source_crs }));
const TOP = Math.max(...SHOWN.map((a) => a.rows));

const LEGEND = [
  { cls: "sw-gold", text: "published file, read with a GeoBrix reader" },
  { cls: "sw-coral", text: "Databricks" },
  { cls: "sw-teal", text: "GeoBrix" },
];

export function Registry({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 520" role="img" aria-labelledby="dg-registry-t dg-registry-d">
        <title id="dg-registry-t">{TITLE}</title>
        <desc id="dg-registry-d">{DESC}</desc>
        <defs>
          <radialGradient id="gReg" cx="55%" cy="50%" r="55%">
            <stop offset="0" stopColor="#ff3621" stopOpacity=".12" />
            <stop offset="1" stopColor="#ff3621" stopOpacity="0" />
          </radialGradient>
          <linearGradient id="tileReg" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0" stopColor="#1f3841" />
            <stop offset="1" stopColor="#16282f" />
          </linearGradient>
          <linearGradient id="flowReg" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0" stopColor="#e8c46a" />
            <stop offset=".55" stopColor="#ff8a73" />
            <stop offset="1" stopColor="#ff3621" />
          </linearGradient>
          <filter id="glowReg" x="-400%" y="-400%" width="900%" height="900%">
            <feGaussianBlur stdDeviation="6" result="b" />
            <feMerge>
              <feMergeNode in="b" />
              <feMergeNode in="SourceGraphic" />
            </feMerge>
          </filter>
          <filter id="shdReg" x="-10%" y="-10%" width="120%" height="140%">
            <feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35" />
          </filter>
          <pattern id="gratReg" width="62" height="62" patternUnits="userSpaceOnUse">
            <path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55" />
          </pattern>
        </defs>
        <rect width="1240" height="520" fill="url(#gratReg)" opacity=".45" />
        <rect width="1240" height="520" fill="url(#gReg)" />

        {/* stage 0: the files, as published */}
        <g className="reveal r1">
          <text data-keep="1" x="40" y="52" fontSize="14" fill="#86999f" letterSpacing="1.6">
            PUBLISHED FORMATS
          </text>
          {FILES.map(({ layer, format, crs }, i) => {
            const tone = "#e8c46a";
            return (
              <g key={layer} className="node" transform={`translate(40,${66 + i * 62})`}>
                <rect className="box" width="270" height="56" rx="12" fill="url(#tileReg)" stroke={tone} strokeOpacity=".7" strokeWidth="1.4" filter="url(#shdReg)" />
                <path d="M16,16 h13 l7,7 v18 h-20 z" fill="none" stroke={tone} strokeWidth="1.5" />
                <text data-keep="1" x="48" y="24" fontSize="16.5" fontWeight="700" fill="#f9f7f4">{layer}</text>
                <g className="mono">
                  <text data-keep="1" x="48" y="46" fontSize="14" fill="#cfe0e6">{format}</text>
                </g>
                <rect x="158" y="18" width="100" height="22" rx="11" fill="#0f1e24" stroke={tone} strokeOpacity=".6" />
                <g className="mono">
                  <text data-keep="1" x="208" y="33" fontSize="14" fill={tone} textAnchor="middle">{crs}</text>
                </g>
              </g>
            );
          })}
          <rect x="40" y="446" width="270" height="30" rx="10" fill="rgba(232,196,106,.08)" stroke="#e8c46a" strokeOpacity=".5" strokeDasharray="5 4" />
          <g className="mono">
            <text data-keep="1" x="175" y="466" fontSize="14" fill="#e8c46a" textAnchor="middle">Volume · raw/&lt;source&gt;/</text>
          </g>
        </g>

        {/* stage 1: the pipeline */}
        <g className={at(reveal, 1)}>
          <path d="M316,230 C 340,218 366,242 392,230" fill="none" stroke="#ff3621" strokeOpacity=".25" strokeWidth="14" filter="url(#glowReg)" />
          <path id="pRegA" className="draw" pathLength="1" d="M316,230 C 340,218 366,242 392,230" fill="none" stroke="url(#flowReg)" strokeWidth="5" strokeLinecap="round" />
        </g>
        <g className={at(reveal, 1, "reveal r1")}>
          <rect x="396" y="52" width="410" height="380" rx="18" fill="rgba(255,138,115,.04)" stroke="#ff8a73" strokeOpacity=".6" strokeWidth="1.4" strokeDasharray="7 6" />
          <text data-keep="1" x="416" y="82" fontSize="17.5" fontWeight="700" fill="#f9f7f4">Declarative pipeline</text>
          <text x="416" y="100" fontSize="13.5" fill="#a7b6ba">Spark Declarative Pipelines · batch and streaming</text>

          <g className="node">
            <rect className="box" x="416" y="118" width="370" height="84" rx="12" fill="url(#tileReg)" stroke="#ff8a73" strokeWidth="1.5" filter="url(#shdReg)" />
            <circle cx="442" cy="146" r="12" fill="#ff8a73" />
            <text data-keep="1" x="442" y="151" fontSize="16.5" fontWeight="800" fill="#0f1e24" textAnchor="middle">1</text>
            <text data-keep="1" x="464" y="151" fontSize="16" fontWeight="700" fill="#f9f7f4">Auto Loader</text>
            <text data-keep="1" x="436" y="176" fontSize="14" fill="#a7b6ba">picks up most new files as they arrive</text>
            <text x="436" y="192" fontSize="13" fill="#86999f">source path, hash and version kept with every row</text>
          </g>
          <g className="node">
            <rect className="box" x="416" y="214" width="370" height="112" rx="12" fill="url(#tileReg)" stroke="#98c9b8" strokeWidth="1.5" filter="url(#shdReg)" />
            <circle cx="442" cy="242" r="12" fill="#98c9b8" />
            <text data-keep="1" x="442" y="247" fontSize="16.5" fontWeight="800" fill="#0f1e24" textAnchor="middle">2</text>
            <image href={logos.geobrixMark} x="462" y="230" width="24" height="24" role="img" aria-label="GeoBrix mark" />
            <text data-keep="1" x="494" y="247" fontSize="16" fontWeight="700" fill="#f9f7f4">GeoBrix readers</text>
            <text x="436" y="272" fontSize="14" fill="#a7b6ba">where the product stops: the vector file formats</text>
            <g className="mono">
              <text x="436" y="292" fontSize="13.5" fill="#cfe0e6">file_gdb_gbx · shapefile_gbx · geojson_gbx</text>
              <text data-keep="1" x="436" y="310" fontSize="13.5" fill="#cfe0e6">gbx_geoparquet_read · GeoParquet 1.x</text>
            </g>
          </g>
          <g className="node">
            <rect className="box" x="416" y="338" width="370" height="84" rx="12" fill="url(#tileReg)" stroke="#ff8a73" strokeWidth="1.5" filter="url(#shdReg)" />
            <circle cx="442" cy="366" r="12" fill="#ff8a73" />
            <text data-keep="1" x="442" y="371" fontSize="16.5" fontWeight="800" fill="#0f1e24" textAnchor="middle">3</text>
            <text data-keep="1" x="464" y="371" fontSize="16" fontWeight="700" fill="#f9f7f4">Native SQL</text>
            <g className="mono">
              <text data-keep="1" x="436" y="396" fontSize="13.5" fill="#cfe0e6">st_transform → 4326 · st_makevalid</text>
            </g>
            <text x="436" y="412" fontSize="13" fill="#86999f">rows a reader rejects are quarantined in their own table</text>
          </g>
        </g>

        {/* stage 2: the registry */}
        <g className={at(reveal, 2)}>
          <path d="M812,230 C 834,218 856,242 876,230" fill="none" stroke="#ff3621" strokeOpacity=".25" strokeWidth="14" filter="url(#glowReg)" />
          <path id="pRegB" className="draw" pathLength="1" d="M812,230 C 834,218 856,242 876,230" fill="none" stroke="url(#flowReg)" strokeWidth="5" strokeLinecap="round" />
        </g>
        <g className={at(reveal, 2, "reveal r1")}>
          <rect x="880" y="52" width="330" height="440" rx="16" fill="url(#tileReg)" stroke="#9fc3d6" strokeOpacity=".6" strokeWidth="1.4" filter="url(#shdReg)" />
          <text data-keep="1" x="900" y="82" fontSize="16.5" fontWeight="700" fill="#f9f7f4">Registry</text>
          <text data-keep="1" x="972" y="82" fontSize="14" fill="#a7b6ba">· Unity Catalog table</text>
          <rect x="880" y="98" width="330" height="26" fill="#0f1e24" />
          <g className="mono" fontSize="13" fill="#a7b6ba">
            <text data-keep="1" x="900" y="115">layer</text>
            <text data-keep="1" x="1006" y="115">format</text>
            <text data-keep="1" x="1090" y="115" fill="#ff8a73" fontWeight="700">rows · log</text>
          </g>
          {SHOWN.map((a, i) => {
            const bar = logBar(a.rows, TOP, 66);
            return (
              <g key={a.layer} transform={`translate(0,${130 + i * 36})`}>
                {i === 0 && <rect x="888" y="-4" width="314" height="30" rx="8" fill="rgba(255,54,33,.14)" stroke="#ff3621" strokeWidth="1.2" />}
                <g className="mono" fontSize="13" fill={i === 0 ? "#fff" : "#cfe0e6"}>
                  <text data-keep="1" x="900" y="16">{a.layer}</text>
                </g>
                <text data-keep="1" x="1006" y="16" fontSize="13" fill="#a7b6ba">{a.format}</text>
                <rect x="1090" y="8" width={bar} height="8" rx="4" fill={i === 0 ? "#ff3621" : "#ff8a73"} fillOpacity={i === 0 ? 1 : 0.55} />
                <g className="mono" fontSize="13" fill="#cfe0e6">
                  <text x={1090 + bar + 6} y="16">{compact(a.rows)}</text>
                </g>
              </g>
            );
          })}
          <path d="M890,164 H1200 M890,200 H1200 M890,236 H1200 M890,272 H1200 M890,308 H1200" stroke="#2b4650" strokeWidth="1" />
          <g fontSize="13" fill="#f9f7f4">
            <rect x="900" y="358" width="152" height="24" rx="12" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6" />
            <text data-keep="1" x="976" y="374.5" textAnchor="middle">source CRS · fixes</text>
            <rect x="900" y="388" width="210" height="24" rx="12" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6" />
            <text data-keep="1" x="1005" y="404.5" textAnchor="middle">lineage · comments · tags</text>
          </g>
          <text x="900" y="436" fontSize="13" fill="#86999f">{`${SHOWN_COUNT} of ${ASSETS.length} assets shown · bar = rows, log scale`}</text>
          <text data-keep="1" x="900" y="458" fontSize="14" fill="#a7b6ba">One row per asset. It says what each</text>
          <text x="900" y="476" fontSize="14" fill="#a7b6ba">file is before anyone draws it.</text>
        </g>

        <g className="particles">
          <circle className={at(reveal, 1)} r="4.5" fill="#fff" filter="url(#glowReg)">
            <animateMotion dur="1.2s" repeatCount="indefinite"><mpath href="#pRegA" /></animateMotion>
          </circle>
          <circle className={at(reveal, 1)} r="4" fill="#ffd2c9">
            <animateMotion dur="1.2s" begin=".6s" repeatCount="indefinite"><mpath href="#pRegA" /></animateMotion>
          </circle>
          <circle className={at(reveal, 2)} r="4.5" fill="#fff" filter="url(#glowReg)">
            <animateMotion dur="1.2s" repeatCount="indefinite"><mpath href="#pRegB" /></animateMotion>
          </circle>
          <circle className={at(reveal, 2)} r="4" fill="#ffd2c9">
            <animateMotion dur="1.2s" begin=".6s" repeatCount="indefinite"><mpath href="#pRegB" /></animateMotion>
          </circle>
        </g>

        <text x="620" y="490" fontSize="16.5" fill="#a7b6ba" textAnchor="middle">
          Land as published · read once · <tspan fill="#ff8a73" fontWeight="600">know every asset</tspan>
        </text>
      </svg>
      <Legend items={LEGEND} />
    </>
  );
}
