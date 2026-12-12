import { type DiagramProps, at, Legend } from "./util";
import { logos } from "./logos";

const TITLE = "Where the product stops and GeoBrix helps";
const DESC = "Where the product stops and GeoBrix helps. Right: Databricks under Unity Catalog, with Lakeflow for spatial ETL, spatial SQL with GEOMETRY, GEOGRAPHY, ST and H3 functions, and AI and agents, over Delta Lake and Iceberg tables. Left: GeoBrix, a Databricks Labs library with RasterX for raster, GridX for discrete global grids and VectorX extending the ST functions, plus readers, writers, virtual tiles and recipes. A hand-off passes results to native GEOMETRY, H3 and FILE types with no export and no copy, and both sides run on the same Databricks compute.";

const LEGEND = [
  { cls: "sw-teal", text: "GeoBrix (Databricks Labs)" },
  { cls: "sw-hand", text: "hand-off to native types" },
  { cls: "sw-coral", text: "Databricks platform" },
  { cls: "sw-blue", text: "open storage" },
  { cls: "sw-gold", text: "shared compute" },
];

// Drawn for the projector: a 1240 x 524 canvas whose smallest word is 14 units. Every word that names a product, a function, a type or a
// badge is `data-keep` and fits; the longer descriptions that used to sit under each name are in the step's card.
export function ProductAndGeoBrix({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 524" role="group" aria-labelledby="dg-geobrix-t dg-geobrix-d">
        <title id="dg-geobrix-t">{TITLE}</title>
        <desc id="dg-geobrix-d">{DESC}</desc>
        <defs>
          <radialGradient id="g5a" cx="22%" cy="40%" r="45%"><stop offset="0" stopColor="#98c9b8" stopOpacity=".12" /><stop offset="1" stopColor="#98c9b8" stopOpacity="0" /></radialGradient>
          <radialGradient id="g5b" cx="76%" cy="48%" r="50%"><stop offset="0" stopColor="#ff3621" stopOpacity=".13" /><stop offset=".6" stopColor="#ff3621" stopOpacity=".03" /><stop offset="1" stopColor="#ff3621" stopOpacity="0" /></radialGradient>
          <linearGradient id="tile5" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841" /><stop offset="1" stopColor="#16282f" /></linearGradient>
          <linearGradient id="store5" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#173843" /><stop offset="1" stopColor="#0f2a33" /></linearGradient>
          <linearGradient id="uc5" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stopColor="#3a2420" /><stop offset="1" stopColor="#2a2422" /></linearGradient>
          <linearGradient id="hand5" gradientUnits="userSpaceOnUse" x1="600" y1="0" x2="644" y2="0"><stop offset="0" stopColor="#98c9b8" /><stop offset=".55" stopColor="#ff8a73" /><stop offset="1" stopColor="#ff3621" /></linearGradient>
          <filter id="glow5" x="-400%" y="-400%" width="900%" height="900%"><feGaussianBlur stdDeviation="6" result="b" /><feMerge><feMergeNode in="b" /><feMergeNode in="SourceGraphic" /></feMerge></filter>
          <filter id="hoverGlow" x="-30%" y="-30%" width="160%" height="160%"><feDropShadow dx="0" dy="0" stdDeviation="7" floodColor="#ff3621" floodOpacity=".55" /></filter>
          <filter id="shd5" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35" /></filter>
          <marker id="ah5" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#a7b6ba" /></marker>
          <pattern id="grat5" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55" /></pattern>
          <clipPath id="cRx"><rect x="22" y="92" width="196" height="138" rx="14" /></clipPath><clipPath id="cGx"><rect x="228" y="92" width="176" height="138" rx="14" /></clipPath><clipPath id="cVx"><rect x="414" y="92" width="176" height="138" rx="14" /></clipPath><clipPath id="cLf"><rect x="648" y="64" width="172" height="126" rx="14" /></clipPath><clipPath id="cSq"><rect x="830" y="64" width="220" height="126" rx="14" /></clipPath><clipPath id="cAi"><rect x="1060" y="64" width="160" height="126" rx="14" /></clipPath>
        </defs>
        <rect width="1240" height="524" fill="url(#grat5)" opacity=".45" /><rect width="1240" height="524" fill="url(#g5a)" /><rect width="1240" height="524" fill="url(#g5b)" />

        {/* GeoBrix */}
        <g className={at(reveal, 1, "reveal r1")}>
          <rect x="10" y="8" width="590" height="460" rx="22" fill="rgba(152,201,184,.025)" stroke="#98c9b8" strokeOpacity=".55" strokeWidth="1.5" strokeDasharray="1 6" strokeLinecap="round" />
          <image className="dark-only" href={logos.geobrixReverse} x="26" y="18" width="80" height="38" role="img" aria-label="GeoBrix logo" /><image className="light-only" href={logos.geobrix} x="26" y="18" width="80" height="38" role="img" aria-label="GeoBrix logo" />
          <text data-keep="1" x="120" y="36" fontSize="17" fill="#f9f7f4" fontWeight="700">Spatial functions, readers &amp; writers</text>
          <text data-keep="1" x="120" y="56" fontSize="14" fill="#a7b6ba">Databricks Labs · open source · SQL + Python</text>
          <text data-keep="1" x="24" y="84" fontSize="14" fill="#86999f" letterSpacing="1.4">PACKAGES</text>
        </g>
        <g className={at(reveal, 1, "reveal r2")}>
          <g className="node"><rect className="box" x="22" y="92" width="196" height="138" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeWidth="1.6" filter="url(#shd5)" /><rect x="22" y="92" width="196" height="4" fill="#98c9b8" clipPath="url(#cRx)" /><rect x="38" y="108" width="18" height="18" rx="3" fill="none" stroke="#98c9b8" strokeWidth="1.5" /><path d="M44,108v18M50,108h0M38,114h18M38,120h18" stroke="#98c9b8" strokeWidth="1.1" fill="none" /><text data-keep="1" x="66" y="124" fontSize="18" fill="#f9f7f4" fontWeight="700">RasterX</text><text data-keep="1" x="38" y="152" fontSize="14.5" fill="#98c9b8" fontWeight="600">full-spectrum raster</text><text data-keep="1" x="38" y="174" fontSize="14" fill="#a7b6ba">GDAL · algebra</text><text data-keep="1" x="38" y="194" fontSize="14" fill="#a7b6ba">terrain · indices</text><text data-keep="1" x="38" y="214" fontSize="14" fill="#a7b6ba">XYZ tiles</text></g><g className="node"><rect className="box" x="228" y="92" width="176" height="138" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeWidth="1.6" filter="url(#shd5)" /><rect x="228" y="92" width="176" height="4" fill="#98c9b8" clipPath="url(#cGx)" /><rect x="244" y="108" width="18" height="18" rx="3" fill="none" stroke="#98c9b8" strokeWidth="1.5" /><path d="M250,108v18M256,108h0M244,114h18M244,120h18" stroke="#98c9b8" strokeWidth="1.1" fill="none" /><text data-keep="1" x="272" y="124" fontSize="18" fill="#f9f7f4" fontWeight="700">GridX</text><text data-keep="1" x="244" y="152" fontSize="14.5" fill="#98c9b8" fontWeight="600">global grids</text><text data-keep="1" x="244" y="174" fontSize="14" fill="#a7b6ba">BNG · quadbin</text><text data-keep="1" x="244" y="194" fontSize="14" fill="#a7b6ba">custom grids</text><text data-keep="1" x="244" y="214" fontSize="14" fill="#a7b6ba">pairs with H3</text></g><g className="node"><rect className="box" x="414" y="92" width="176" height="138" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeWidth="1.6" filter="url(#shd5)" /><rect x="414" y="92" width="176" height="4" fill="#98c9b8" clipPath="url(#cVx)" /><rect x="430" y="108" width="18" height="18" rx="3" fill="none" stroke="#98c9b8" strokeWidth="1.5" /><path d="M436,108v18M442,108h0M430,114h18M430,120h18" stroke="#98c9b8" strokeWidth="1.1" fill="none" /><text data-keep="1" x="458" y="124" fontSize="18" fill="#f9f7f4" fontWeight="700">VectorX</text><text data-keep="1" x="430" y="152" fontSize="14.5" fill="#98c9b8" fontWeight="600">extends ST_</text><text data-keep="1" x="430" y="174" fontSize="14" fill="#a7b6ba">MVT · TIN</text><text data-keep="1" x="430" y="194" fontSize="14" fill="#a7b6ba">subdivide</text><text data-keep="1" x="430" y="214" fontSize="14" fill="#a7b6ba">legacy migration</text></g>
        </g>
        <g className={at(reveal, 2, "reveal r3")}>
          <text data-keep="1" x="24" y="258" fontSize="14" fill="#86999f" letterSpacing="1.4">WHAT YOU GET</text>
          <g className="node"><rect className="box" x="22" y="266" width="278" height="52" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="1.3" filter="url(#shd5)" /><text data-keep="1" x="38" y="288" fontSize="16.5" fill="#f9f7f4" fontWeight="700">UC-friendly expressions</text><text data-keep="1" x="38" y="309" fontSize="14" fill="#a7b6ba">SQL + Python functions</text></g><g className="node"><rect className="box" x="312" y="266" width="278" height="52" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="1.3" filter="url(#shd5)" /><text data-keep="1" x="328" y="288" fontSize="16.5" fill="#f9f7f4" fontWeight="700">Readers &amp; writers</text><text data-keep="1" x="328" y="309" fontSize="14" fill="#cfe0e6" fontFamily="ui-monospace,Menlo,monospace">cog_gbx · gtiff_gbx · …</text></g><g className="node"><rect className="box" x="22" y="326" width="278" height="52" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="1.3" filter="url(#shd5)" /><text data-keep="1" x="38" y="348" fontSize="16.5" fill="#f9f7f4" fontWeight="700">Virtual tiles</text><text data-keep="1" x="38" y="369" fontSize="14" fill="#a7b6ba">windowed reads of FILE refs</text><rect x="174" y="334" width="112" height="22" rx="11" fill="#98c9b8" /><text data-keep="1" x="230" y="349.5" fontSize="14" fontWeight="800" fill="#0f1e24" textAnchor="middle">≈100 B / row</text></g><g className="node"><rect className="box" x="312" y="326" width="278" height="52" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="1.3" filter="url(#shd5)" /><text data-keep="1" x="328" y="348" fontSize="16.5" fill="#f9f7f4" fontWeight="700">Recipes + examples</text><text data-keep="1" x="328" y="369" fontSize="14" fill="#a7b6ba">runnable notebooks</text></g>
        </g>
        <g className={at(reveal, 2, "reveal r4")}>
          <text data-keep="1" x="24" y="404" fontSize="14" fill="#86999f" letterSpacing="1.4">WORKS WITH</text>
          <g transform="translate(22,412)"><rect width="56" height="26" rx="13" fill="#0f1e24" stroke="#2b4650" /><text data-keep="1" x="28.0" y="18" fontSize="14" fill="#cfe0e6" textAnchor="middle">GDAL</text></g><g transform="translate(86,412)"><rect width="84" height="26" rx="13" fill="#0f1e24" stroke="#2b4650" /><text data-keep="1" x="42.0" y="18" fontSize="14" fill="#cfe0e6" textAnchor="middle">rasterio</text></g><g transform="translate(178,412)"><rect width="68" height="26" rx="13" fill="#0f1e24" stroke="#2b4650" /><text data-keep="1" x="34.0" y="18" fontSize="14" fill="#cfe0e6" textAnchor="middle">xarray</text></g><g transform="translate(254,412)"><rect width="94" height="26" rx="13" fill="#0f1e24" stroke="#2b4650" /><text data-keep="1" x="47.0" y="18" fontSize="14" fill="#cfe0e6" textAnchor="middle">GeoPandas</text></g><g transform="translate(356,412)"><rect width="76" height="26" rx="13" fill="#0f1e24" stroke="#2b4650" /><text data-keep="1" x="38.0" y="18" fontSize="14" fill="#cfe0e6" textAnchor="middle">Shapely</text></g><g transform="translate(440,412)"><rect width="42" height="26" rx="13" fill="#0f1e24" stroke="#2b4650" /><text data-keep="1" x="21.0" y="18" fontSize="14" fill="#cfe0e6" textAnchor="middle">H3</text></g>
        </g>

        {/* Databricks */}
        <g className="reveal r1">
          <rect x="632" y="40" width="598" height="428" rx="22" fill="rgba(249,247,244,.015)" stroke="#a7b6ba" strokeOpacity=".35" strokeWidth="1.3" strokeDasharray="7 7" />
          <rect x="632" y="12" width="598" height="38" rx="14" fill="url(#uc5)" stroke="#ff3621" strokeOpacity=".75" strokeWidth="1.4" />
          <g fill="none" stroke="#ff8a73" strokeWidth="1.5" strokeLinejoin="round"><path d="M658,21 l10,4 v7 c0,6 -4,9 -10,11 c-6,-2 -10,-5 -10,-11 v-7 z" /><path d="M653.5,31.5 l3.2,3.2 l6,-6" /></g>
          <text data-keep="1" x="680" y="37" fontSize="15" fill="#f9f7f4" fontWeight="700" letterSpacing=".4">UNITY CATALOG · one governed copy</text>
          <text data-keep="1" x="1214" y="37" fontSize="14" fill="#d9c7c2" textAnchor="end">lineage · access control</text>
        </g>
        <g className={at(reveal, 1, "reveal r2")}>
          <g className="node"><rect className="box" x="648" y="64" width="172" height="126" rx="14" fill="url(#tile5)" stroke="#e8c46a" strokeWidth="1.6" filter="url(#shd5)" /><rect x="648" y="64" width="172" height="4" fill="#e8c46a" clipPath="url(#cLf)" /><path d="M664,92c5,-5 10,5 15,0s10,5 15,0M664,101c5,-5 10,5 15,0s10,5 15,0" fill="none" stroke="#e8c46a" strokeWidth="1.8" /><text data-keep="1" x="702" y="92" fontSize="18" fill="#f9f7f4" fontWeight="700">Lakeflow</text><text data-keep="1" x="664" y="122" fontSize="14.5" fill="#e8c46a" fontWeight="600">spatial ETL</text><text data-keep="1" x="664" y="144" fontSize="14" fill="#a7b6ba">pipelines</text><text data-keep="1" x="664" y="166" fontSize="14" fill="#a7b6ba">batch + streaming</text></g><g className="node"><rect className="box" x="830" y="64" width="220" height="126" rx="14" fill="url(#tile5)" stroke="#ff8a73" strokeWidth="1.6" filter="url(#shd5)" /><rect x="830" y="64" width="220" height="4" fill="#ff8a73" clipPath="url(#cSq)" /><path d="M846,100l8,-9l8,9m-14,-2v8h12v-8" fill="none" stroke="#ff8a73" strokeWidth="1.8" /><text data-keep="1" x="884" y="92" fontSize="18" fill="#f9f7f4" fontWeight="700">Spatial SQL</text><text data-keep="1" x="846" y="122" fontSize="14.5" fill="#ff8a73" fontWeight="600">GEOMETRY · GEOGRAPHY</text><text data-keep="1" x="846" y="144" fontSize="14" fill="#a7b6ba">ST_ and H3 functions</text><text data-keep="1" x="846" y="166" fontSize="14" fill="#a7b6ba">GEOGRAPHY: Public Preview</text></g><g className="node"><rect className="box" x="1060" y="64" width="160" height="126" rx="14" fill="url(#tile5)" stroke="#c8b6e2" strokeWidth="1.6" filter="url(#shd5)" /><rect x="1060" y="64" width="160" height="4" fill="#c8b6e2" clipPath="url(#cAi)" /><path d="M1076,94a8,8 0 1,0 0.1,0z" fill="none" stroke="#c8b6e2" strokeWidth="1.8" /><text data-keep="1" x="1114" y="92" fontSize="18" fill="#f9f7f4" fontWeight="700">AI &amp; agents</text><text data-keep="1" x="1076" y="122" fontSize="14.5" fill="#c8b6e2" fontWeight="600">geospatial AI</text><text data-keep="1" x="1076" y="144" fontSize="14" fill="#a7b6ba">Genie · agents</text><text data-keep="1" x="1076" y="166" fontSize="14" fill="#a7b6ba">models</text></g>
        </g>
        <g fill="none" strokeLinecap="round">
          <path className={at(reveal, 1)} d="M600,248 L1222,248" stroke="#ff8a73" strokeOpacity=".0" strokeWidth="2" />
          <path className={at(reveal, 1)} d="M600,248 C 612,244 628,252 640,248" stroke="#ff3621" strokeOpacity=".25" strokeWidth="14" filter="url(#glow5)" />
          <path className={at(reveal, 1, "draw")} id="pHand" pathLength="1" d="M600,248 C 612,244 628,252 640,248" stroke="url(#hand5)" strokeWidth="5" />
          <path className={at(reveal, 1)} id="pRail" d="M600,248 L640,248" stroke="none" />
        </g>
        <text data-keep="1" className={at(reveal, 1)} x="620" y="232" fontSize="14.5" fontWeight="700" fill="#ff8a73" textAnchor="middle">hand-off</text>
        <text data-keep="1" className={at(reveal, 1)} x="620" y="274" fontSize="14" fill="#a7b6ba" textAnchor="middle">no copy</text>
        <g className={at(reveal, 1, "reveal r3")}>
          <text data-keep="1" x="648" y="212" fontSize="14" fill="#86999f" letterSpacing="1.4">HANDED TO NATIVE TYPES</text>
          <g className="node"><rect className="box" x="648" y="222" width="172" height="52" rx="10" fill="url(#tile5)" stroke="#ff8a73" strokeOpacity=".85" strokeWidth="1.4" /><text data-keep="1" x="662" y="243" fontSize="15" fill="#f9f7f4" fontWeight="800">GEOMETRY</text><text data-keep="1" x="662" y="264" fontSize="14" fill="#a7b6ba">vector ↔ raster</text></g><g className="node"><rect className="box" x="830" y="222" width="220" height="52" rx="10" fill="url(#tile5)" stroke="#ff8a73" strokeOpacity=".85" strokeWidth="1.4" /><text data-keep="1" x="844" y="243" fontSize="15" fill="#f9f7f4" fontWeight="800">H3 · grid cells</text><text data-keep="1" x="844" y="264" fontSize="14" fill="#a7b6ba">← grid aggregations</text></g><g className="node"><rect className="box" x="1060" y="222" width="160" height="52" rx="10" fill="url(#tile5)" stroke="#ff3621" strokeOpacity=".85" strokeWidth="1.4" /><text data-keep="1" x="1074" y="243" fontSize="15" fill="#f9f7f4" fontWeight="800">FILE</text><rect x="1120" y="229" width="48" height="18" rx="9" fill="none" stroke="#ff8a73" strokeOpacity=".8" /><text data-keep="1" x="1144" y="242" fontSize="14" fill="#ffd2c9" textAnchor="middle">BETA</text><text data-keep="1" x="1074" y="264" fontSize="14" fill="#a7b6ba">← COG + XYZ tiles</text></g>
        </g>

        <g className="reveal r4">
          <g className="node"><rect className="box" x="648" y="292" width="572" height="164" rx="16" fill="url(#store5)" stroke="#9fc3d6" strokeOpacity=".5" strokeWidth="1.3" />
            <a href="https://delta.io/" target="_blank" rel="noopener noreferrer" aria-label="Delta Lake"><image className="dark-only" href={logos.deltaDark} x="666" y="304" width="114" height="24" aria-hidden="true" /><image className="light-only" href={logos.deltaLight} x="666" y="304" width="114" height="24" aria-hidden="true" /></a>
            <text x="792" y="322" fontSize="14" fill="#9fc3d6" textAnchor="middle">+</text>
            <a href="https://iceberg.apache.org/" target="_blank" rel="noopener noreferrer" aria-label="Apache Iceberg"><image href={logos.iceberg} x="804" y="302" width="96" height="26" aria-hidden="true" /></a>
            <rect x="1000" y="304" width="204" height="24" rx="12" fill="#0f1e24" stroke="#ff3621" strokeOpacity=".75" />
            <text data-keep="1" x="1102" y="321" fontSize="14" fill="#ffd2c9" textAnchor="middle">FILE (Beta) · raster files</text>
          </g>
          <g fill="none" strokeWidth="1.7">
            <circle cx="740" cy="372" r="22" stroke="#d08b5b" fill="rgba(208,139,91,.08)" />
            <circle cx="934" cy="372" r="22" stroke="#cfd8dc" fill="rgba(207,216,220,.06)" />
            <circle cx="1128" cy="372" r="22" stroke="#e8c46a" fill="rgba(232,196,106,.08)" />
          </g>
          <text data-keep="1" x="740" y="416" fontSize="15" fill="#f9f7f4" fontWeight="700" textAnchor="middle">Bronze</text><text data-keep="1" x="740" y="436" fontSize="14" fill="#a7b6ba" textAnchor="middle">raw files · FILE refs</text>
          <text data-keep="1" x="934" y="416" fontSize="15" fill="#f9f7f4" fontWeight="700" textAnchor="middle">Silver</text><text data-keep="1" x="934" y="436" fontSize="14" fill="#a7b6ba" textAnchor="middle">GEOMETRY · tiles</text>
          <text data-keep="1" x="1128" y="416" fontSize="15" fill="#f9f7f4" fontWeight="700" textAnchor="middle">Gold</text><text data-keep="1" x="1128" y="436" fontSize="14" fill="#a7b6ba" textAnchor="middle">H3 aggregates</text>
          <text data-keep="1" x="837" y="360" fontSize="14" fill="#a7b6ba" textAnchor="middle">read · tile</text><text data-keep="1" x="1031" y="360" fontSize="14" fill="#a7b6ba" textAnchor="middle">aggregate</text>
          <g fill="none" stroke="#a7b6ba" strokeOpacity=".7" strokeWidth="1.6" strokeDasharray="5 5" markerEnd="url(#ah5)">
            <path id="pMedA" d="M766,376 L908,376" /><path id="pMedB" d="M960,376 L1102,376" />
          </g>
        </g>

        <g className="reveal r1">
          <g className="node"><rect className="box" x="10" y="478" width="1220" height="40" rx="14" fill="url(#tile5)" stroke="#e8c46a" strokeOpacity=".55" strokeWidth="1.4" />
            <text data-keep="1" x="28" y="503" fontSize="14" fill="#86999f" letterSpacing="1.2">DATABRICKS COMPUTE</text>
            <g fontSize="14" fill="#f9f7f4" textAnchor="middle">
              <rect x="236" y="486" width="70" height="24" rx="12" fill="#0f1e24" stroke="#e8c46a" strokeOpacity=".6" /><text data-keep="1" x="271" y="503">Classic</text>
              <rect x="314" y="486" width="94" height="24" rx="12" fill="#0f1e24" stroke="#e8c46a" strokeOpacity=".6" /><text data-keep="1" x="361" y="503">Serverless</text>
              <rect x="416" y="486" width="128" height="24" rx="12" fill="#0f1e24" stroke="#e8c46a" strokeOpacity=".6" /><text data-keep="1" x="480" y="503">Databricks SQL</text>
              <rect x="552" y="486" width="88" height="24" rx="12" fill="#0f1e24" stroke="#e8c46a" strokeOpacity=".6" /><text data-keep="1" x="596" y="503">Lakeflow</text>
            </g>
            <text data-keep="1" x="1214" y="503" fontSize="14" fill="#a7b6ba" textAnchor="end">GeoBrix and ST_ / H3 functions side by side</text></g>
        </g>
        <g className="particles">
          <circle r="5" fill="#f3d98f" filter="url(#glow5)"><animateMotion dur="1.4s" repeatCount="indefinite"><mpath href="#pRail" /></animateMotion></circle>
          <circle r="3.4" fill="#d9c7a0"><animateMotion dur="1.8s" repeatCount="indefinite"><mpath href="#pMedA" /></animateMotion></circle>
          <circle r="3.4" fill="#f3d98f"><animateMotion dur="1.8s" begin=".9s" repeatCount="indefinite"><mpath href="#pMedB" /></animateMotion></circle>
        </g>
      </svg>
      <Legend items={LEGEND} end="Apache Iceberg is a trademark of the Apache Software Foundation. Delta Lake is a Linux Foundation project." />
    </>
  );
}
