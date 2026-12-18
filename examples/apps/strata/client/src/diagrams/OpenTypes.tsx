import { type DiagramProps, at, Legend } from "./util";
import { logos } from "./logos";

/** The rail grows with the stages: it starts at the first layer and climbs one layer per reveal. */
const RAIL_TOP = [430, 318, 206, 80];

const TITLE = "GEOMETRY and GEOGRAPHY, native from file to function";
const DESC = "The spatial types play a role at every layer. SQL: built-in functions. Data type: Databricks Runtime and DBSQL, with native GEOMETRY and GEOGRAPHY. Column: Delta Lake tables. Logical type: Apache Parquet. Data written once is read anywhere, with no WKB or WKT round-trips.";

const LEGEND = [
        { cls: "sw-blue", text: "open formats" },
        { cls: "sw-lava", text: "Databricks" },
        { cls: "sw-rail", text: "the role the spatial types play at each layer" },
];

export function OpenTypes({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 560" role="group" aria-labelledby="dg-types-t dg-types-d">
        <title id="dg-types-t">{TITLE}</title>
        <desc id="dg-types-d">{DESC}</desc>

    <defs>
      <clipPath id="railClip">
        <rect x="20" y={RAIL_TOP[Math.min(reveal, 3)]} width="64" height="500" />
      </clipPath>
      <linearGradient id="railG" x1="0" y1="1" x2="0" y2="0"><stop offset="0" stopColor="#9fc3d6"/><stop offset=".55" stopColor="#ff8a73"/><stop offset="1" stopColor="#ff3621"/></linearGradient>
      <linearGradient id="layerG" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841"/><stop offset="1" stopColor="#16282f"/></linearGradient>
      <linearGradient id="dbrG" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stopColor="#2c2a2a"/><stop offset=".5" stopColor="#33241f"/><stop offset="1" stopColor="#2c2a2a"/></linearGradient>
      <linearGradient id="dbxG" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stopColor="#3a2420"/><stop offset="1" stopColor="#1f2628"/></linearGradient>
      <linearGradient id="sparkG" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#2d2620"/><stop offset="1" stopColor="#1b2326"/></linearGradient>
      <radialGradient id="g3a" cx="45%" cy="45%" r="55%"><stop offset="0" stopColor="#ff3621" stopOpacity=".12"/><stop offset="1" stopColor="#ff3621" stopOpacity="0"/></radialGradient>
      <filter id="glow3" x="-400%" y="-400%" width="900%" height="900%"><feGaussianBlur stdDeviation="5" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>
      <filter id="shd3" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35"/></filter>
      <pattern id="grat3" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55"/></pattern>
    </defs>
    <rect width="1240" height="560" fill="url(#grat3)" opacity=".45"/>
    <rect width="1240" height="560" fill="url(#g3a)"/>

    
    <g>
      <path id="railPath" d="M52,452 C 53,340 51,230 52,102" fill="none" stroke="url(#railG)" strokeWidth="2.5" strokeLinecap="round" clipPath="url(#railClip)"/>
      
      <g strokeDasharray="2 5" strokeWidth="1.4" fill="none">
        <path className={at(reveal, 3)} d="M206,102 L246,102" stroke="#ff3621" strokeOpacity=".6"/>
        <path className={at(reveal, 2)} d="M206,230 L246,230" stroke="#ff8a73" strokeOpacity=".6"/>
        <path className={at(reveal, 1)} d="M206,342 L246,342" stroke="#9fc3d6" strokeOpacity=".6"/>
        <path d="M206,452 L246,452" stroke="#9fc3d6" strokeOpacity=".6"/>
      </g>
      
      <g className={at(reveal, 3, "reveal r4")}><circle cx="52" cy="102" r="15" fill="#0f1e24" stroke="#ff3621" strokeWidth="2.2"/><text data-keep="1" x="52" y="107" fontSize="15.5" fontWeight="800" fill="#ff3621" textAnchor="middle">4</text>
        <text data-keep="1" x="80" y="98" fontSize="21" fontWeight="800" fill="#ff3621">SQL</text><text data-keep="1" x="80" y="122" fontSize="14" fill="#86999f" letterSpacing="1.3">BUILT IN</text></g>
      <g className={at(reveal, 2, "reveal r3")}><circle cx="52" cy="230" r="15" fill="#0f1e24" stroke="#ff8a73" strokeWidth="2.2"/><text data-keep="1" x="52" y="235" fontSize="15.5" fontWeight="800" fill="#ff8a73" textAnchor="middle">3</text>
        <text data-keep="1" x="80" y="214" fontSize="18.5" fontWeight="800" fill="#ff8a73">Data type</text><text x="80" y="236" fontSize="15.5" fontWeight="700" fill="#ff8a73">+ optimization</text><text data-keep="1" x="80" y="258" fontSize="14" fill="#86999f" letterSpacing="1.3">ENGINE</text></g>
      <g className={at(reveal, 1, "reveal r2")}><circle cx="52" cy="342" r="15" fill="#0f1e24" stroke="#9fc3d6" strokeWidth="2.2"/><text data-keep="1" x="52" y="347" fontSize="15.5" fontWeight="800" fill="#9fc3d6" textAnchor="middle">2</text>
        <text data-keep="1" x="80" y="336" fontSize="21" fontWeight="800" fill="#cfe0e6">Column</text><text data-keep="1" x="80" y="360" fontSize="14" fill="#86999f" letterSpacing="1.3">TABLE FORMATS</text></g>
      <g className="reveal r1"><circle cx="52" cy="452" r="15" fill="#0f1e24" stroke="#9fc3d6" strokeWidth="2.2"/><text data-keep="1" x="52" y="457" fontSize="15.5" fontWeight="800" fill="#9fc3d6" textAnchor="middle">1</text>
        <text data-keep="1" x="80" y="446" fontSize="21" fontWeight="800" fill="#cfe0e6">Logical type</text><text data-keep="1" x="80" y="470" fontSize="14" fill="#86999f" letterSpacing="1.3">FILE FORMAT</text></g>
    </g>

    
    <g className={at(reveal, 3, "reveal r4")}>
      <rect x="250" y="50" width="800" height="104" rx="18" fill="url(#dbxG)" stroke="#ff3621" strokeOpacity=".75" strokeWidth="1.6" filter="url(#shd3)"/>
      <text data-keep="1" x="274" y="78" fontSize="16.5" fontWeight="700" fill="#f9f7f4">Databricks</text>
      <text data-keep="1" x="274" y="102" fontSize="14" fill="#ff8a73">Unity Catalog governed</text>
      <text data-keep="1" x="1026" y="78" fontSize="14" fill="#a7b6ba" textAnchor="end">GEOMETRY <tspan fill="#98c9b8">GA</tspan> · GEOGRAPHY <tspan fill="#e8c46a">Public Preview</tspan></text>
      <text x="1026" y="102" fontSize="14" fill="#a7b6ba" textAnchor="end">Lakehouse · Lakehouse//RT (Public Preview)</text>
      <g fontSize="14.5" fill="#f9f7f4">
        <g transform="translate(274,112)"><rect width="134" height="28" rx="14" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6"/><text data-keep="1" x="67" y="18" textAnchor="middle">ST_ functions</text></g>
        <g transform="translate(416,112)"><rect width="114" height="28" rx="14" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6"/><text data-keep="1" x="57" y="18" textAnchor="middle">H3 functions</text></g>
        <g transform="translate(538,112)"><rect width="100" height="28" rx="14" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6"/><text data-keep="1" x="50" y="18" textAnchor="middle">Spatial joins</text></g>
        <g transform="translate(646,112)"><rect width="72" height="28" rx="14" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6"/><text data-keep="1" x="36" y="18" textAnchor="middle">Genie</text></g>
      </g>
    </g>

    
    <g className={at(reveal, 2, "reveal r3 node")}>
      <rect className="box" x="250" y="186" width="800" height="88" rx="16" fill="url(#dbrG)" stroke="#ff8a73" strokeOpacity=".85" strokeWidth="1.6" filter="url(#shd3)"/>
      <path d="M276,218 l12,-7 l12,7 l-12,7 z M276,228 l12,7 l12,-7 M276,238 l12,7 l12,-7" fill="none" stroke="#ff3621" strokeWidth="1.8" strokeLinejoin="round"/>
      <text data-keep="1" x="314" y="216" fontSize="17.5" fontWeight="700" fill="#f9f7f4">Databricks Runtime · DBSQL</text>
      <text data-keep="1" x="314" y="238" fontSize="14" fill="#a7b6ba">Native GEOMETRY / GEOGRAPHY data types</text>
      <text x="314" y="260" fontSize="14" fill="#a7b6ba">Built-in ST_ and H3 functions · spatial joins</text>
      <text x="1026" y="226" fontSize="14.5" fill="#ff8a73" textAnchor="end" fontWeight="600">Databricks Runtime 17.1 and above · DBSQL</text>
      <text x="1026" y="250" fontSize="14" fill="#a7b6ba" textAnchor="end">GEOMETRY also runs on Lakehouse//RT (Public Preview)</text>
    </g>
    <g className={at(reveal, 2)} fill="none" stroke="#ff8a73" strokeOpacity=".55" strokeWidth="1.6" strokeDasharray="4 5"><path d="M445,274 L445,300"/><path d="M855,274 L855,300"/></g>
    <path className={at(reveal, 2)} d="M445,296 l-4,-6 h8 z M855,296 l-4,-6 h8 z" fill="#ff8a73" opacity=".7"/>

    
    <g className={at(reveal, 1, "reveal r2")}>
      <g className="node"><rect className="box" x="250" y="302" width="800" height="80" rx="16" fill="url(#layerG)" stroke="#9fc3d6" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shd3)"/>
        <a href="https://delta.io/" target="_blank" rel="noopener noreferrer" aria-label="Delta Lake"><image className="dark-only" href={logos.deltaDark} x="272" y="314" width="128" height="27" aria-hidden="true"/><image className="light-only" href={logos.deltaLight} x="272" y="314" width="128" height="27" aria-hidden="true"/></a>
        <text x="272" y="354" fontSize="14" fill="#a7b6ba">GEOMETRY and GEOGRAPHY columns in Delta Lake tables and managed Iceberg v3 tables</text>
        <text data-keep="1" x="272" y="376" fontSize="14" fill="#86999f">Governed by Unity Catalog</text></g>
    </g>

    
    <g className="reveal r1 node">
      <rect className="box" x="250" y="412" width="800" height="80" rx="16" fill="url(#layerG)" stroke="#9fc3d6" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shd3)"/>
      
      <text data-keep="1" x="272" y="442" fontSize="16.5" fontWeight="700" fill="#f9f7f4">Apache Parquet</text>
      <text x="272" y="464" fontSize="14" fill="#a7b6ba">GEOMETRY and GEOGRAPHY read and written in the file</text>
      <text data-keep="1" x="272" y="486" fontSize="14" fill="#86999f">the columnar foundation under Delta Lake</text>
      
    </g>

    <g className="particles" clipPath="url(#railClip)">
      <circle r="4" fill="#fff" filter="url(#glow3)"><animateMotion dur="3s" repeatCount="indefinite"><mpath href="#railPath"/></animateMotion></circle>
      <circle r="3.2" fill="#ffd2c9"><animateMotion dur="3s" begin="1.5s" repeatCount="indefinite"><mpath href="#railPath"/></animateMotion></circle>
    </g>

    <text className={at(reveal, 3)} x="650" y="536" fontSize="16.5" fill="#a7b6ba" textAnchor="middle">Logical type  →  column  →  data type  →  SQL  ·  <tspan fill="#ff8a73" fontWeight="600">standards over silos</tspan></text>
  
      </svg>
      <Legend items={LEGEND} end="Apache Parquet is a trademark of the Apache Software Foundation. Delta Lake is a Linux Foundation project." />
    </>
  );
}
