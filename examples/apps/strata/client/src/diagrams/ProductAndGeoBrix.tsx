import { type DiagramProps, at, Legend } from "./util";
import { logos } from "./logos";

const TITLE = "Where the product stops and GeoBrix helps";
const DESC = "Where the product stops and GeoBrix helps. Right: Databricks under Unity Catalog, with Lakeflow for spatial ETL, spatial SQL with GEOMETRY, GEOGRAPHY, ST and H3 functions, and AI and agents, over Delta Lake and Iceberg tables. Left: GeoBrix, a Databricks Labs library with RasterX for raster, GridX for discrete global grids and VectorX extending the ST functions, plus readers, writers and virtual tiles. A hand-off passes GeoBrix results to native GEOMETRY, H3 and FILE columns. Both run on the same Databricks compute.";

const LEGEND = [
        { cls: "sw-teal", text: "GeoBrix (Databricks Labs)" },
        { cls: "sw-hand", text: "hand-off to native types" },
        { cls: "sw-coral", text: "Databricks platform" },
        { cls: "sw-blue", text: "open storage" },
        { cls: "sw-gold", text: "shared compute" },
];

export function ProductAndGeoBrix({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 590" role="img" aria-labelledby="dg-geobrix-t dg-geobrix-d">
        <title id="dg-geobrix-t">{TITLE}</title>
        <desc id="dg-geobrix-d">{DESC}</desc>

    <defs>
      <radialGradient id="g5a" cx="22%" cy="40%" r="45%"><stop offset="0" stopColor="#98c9b8" stopOpacity=".12"/><stop offset="1" stopColor="#98c9b8" stopOpacity="0"/></radialGradient>
      <radialGradient id="g5b" cx="76%" cy="48%" r="50%"><stop offset="0" stopColor="#ff3621" stopOpacity=".13"/><stop offset=".6" stopColor="#ff3621" stopOpacity=".03"/><stop offset="1" stopColor="#ff3621" stopOpacity="0"/></radialGradient>
      <linearGradient id="tile5" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841"/><stop offset="1" stopColor="#16282f"/></linearGradient>
      <linearGradient id="store5" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#173843"/><stop offset="1" stopColor="#0f2a33"/></linearGradient>
      <linearGradient id="uc5" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stopColor="#3a2420"/><stop offset="1" stopColor="#2a2422"/></linearGradient>
      <linearGradient id="hand5" gradientUnits="userSpaceOnUse" x1="600" y1="0" x2="692" y2="0"><stop offset="0" stopColor="#98c9b8"/><stop offset=".55" stopColor="#ff8a73"/><stop offset="1" stopColor="#ff3621"/></linearGradient>
      <filter id="glow5" x="-400%" y="-400%" width="900%" height="900%"><feGaussianBlur stdDeviation="6" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>
      <filter id="hoverGlow" x="-30%" y="-30%" width="160%" height="160%"><feDropShadow dx="0" dy="0" stdDeviation="7" floodColor="#ff3621" floodOpacity=".55"/></filter>
      <filter id="shd5" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35"/></filter>
      <marker id="ah5" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#a7b6ba"/></marker>
      <pattern id="grat5" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55"/></pattern>
      <clipPath id="cRx"><rect x="32" y="100" width="216" height="120" rx="14"/></clipPath>
      <clipPath id="cGx"><rect x="258" y="100" width="166" height="120" rx="14"/></clipPath>
      <clipPath id="cVx"><rect x="434" y="100" width="154" height="120" rx="14"/></clipPath>
      <clipPath id="cLf"><rect x="696" y="72" width="160" height="134" rx="14"/></clipPath>
      <clipPath id="cSq"><rect x="867" y="72" width="170" height="134" rx="14"/></clipPath>
      <clipPath id="cAi"><rect x="1048" y="72" width="156" height="134" rx="14"/></clipPath>
    </defs>

    
    <rect width="1240" height="590" fill="url(#grat5)" opacity=".45"/>
    <rect width="1240" height="590" fill="url(#g5a)"/><rect width="1240" height="590" fill="url(#g5b)"/>

    
    <g className={at(reveal, 1, "reveal r1")}>
      <rect x="20" y="20" width="580" height="456" rx="22" fill="rgba(152,201,184,.025)" stroke="#98c9b8" strokeOpacity=".55" strokeWidth="1.5" strokeDasharray="1 6" strokeLinecap="round"/>
      <image className="dark-only" href={logos.geobrixReverse} x="38" y="30" width="80" height="38" role="img" aria-label="GeoBrix logo"/><image className="light-only" href={logos.geobrix} x="38" y="30" width="80" height="38" role="img" aria-label="GeoBrix logo"/>
      <text x="132" y="47" fontSize="13.5" fontWeight="700" fill="#f9f7f4">Spatial functions, readers &amp; writers for Spark</text>
      <text x="132" y="64" fontSize="10.5" fill="#a7b6ba">Databricks Labs · open source · Spark SQL + Python</text>
      <text x="40" y="92" fontSize="11" fill="#86999f" letterSpacing="1.6">PACKAGES</text>
    </g>

    <g className={at(reveal, 1, "reveal r2")}>
      
      <g className="node"><rect className="box" x="32" y="100" width="216" height="120" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeWidth="1.6" filter="url(#shd5)"/>
        <rect x="32" y="100" width="216" height="4" fill="#98c9b8" clipPath="url(#cRx)"/>
        <g fill="none" stroke="#98c9b8" strokeWidth="1.4"><rect x="48" y="116" width="20" height="20" rx="2"/><path d="M54.7,116v20M61.3,116v20M48,122.7h20M48,129.3h20"/></g><rect x="54.7" y="122.7" width="6.6" height="6.6" fill="#98c9b8" opacity=".7"/>
        <text x="76" y="132" fontSize="16" fontWeight="700" fill="#f9f7f4">RasterX</text>
        <text x="48" y="152" fontSize="11" fontWeight="600" fill="#98c9b8">full-spectrum raster</text>
        <text x="48" y="168" fontSize="10.5" fill="#a7b6ba">GDAL formats · raster algebra</text>
        <text x="48" y="182" fontSize="10.5" fill="#a7b6ba">terrain · spectral indices</text>
        <text x="48" y="196" fontSize="10.5" fill="#cfe0e6">vector ↔ raster bridge</text>
        <text x="48" y="210" fontSize="10.5" fill="#cfe0e6">H3 / quadbin aggs · XYZ tiles</text></g>
      
      <g className="node"><rect className="box" x="258" y="100" width="166" height="120" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeWidth="1.6" filter="url(#shd5)"/>
        <rect x="258" y="100" width="166" height="4" fill="#98c9b8" clipPath="url(#cGx)"/>
        <g fill="none" stroke="#98c9b8" strokeWidth="1.4"><path d="M284,116l8.7,5v10l-8.7,5l-8.7,-5v-10z"/><path d="M284,121l4.3,2.5v5l-4.3,2.5l-4.3,-2.5v-5z" fill="#98c9b8" fillOpacity=".7" stroke="none"/></g>
        <text x="302" y="132" fontSize="16" fontWeight="700" fill="#f9f7f4">GridX</text>
        <text x="274" y="152" fontSize="11" fontWeight="600" fill="#98c9b8">discrete global grids</text>
        <text x="274" y="168" fontSize="10.5" fill="#a7b6ba">BNG · quadbin</text>
        <text x="274" y="182" fontSize="10.5" fill="#a7b6ba">custom grids</text>
        <text x="274" y="196" fontSize="10.5" fill="#cfe0e6">pairs with native H3</text></g>
      
      <g className="node"><rect className="box" x="434" y="100" width="154" height="120" rx="14" fill="url(#tile5)" stroke="#98c9b8" strokeWidth="1.6" filter="url(#shd5)"/>
        <rect x="434" y="100" width="154" height="4" fill="#98c9b8" clipPath="url(#cVx)"/>
        <g fill="none" stroke="#98c9b8" strokeWidth="1.5" strokeLinejoin="round"><path d="M451,134 L455,119 L468,116 L470,131 Z"/></g><g fill="#98c9b8"><circle cx="451" cy="134" r="2"/><circle cx="455" cy="119" r="2"/><circle cx="468" cy="116" r="2"/><circle cx="470" cy="131" r="2"/></g>
        <text x="478" y="132" fontSize="16" fontWeight="700" fill="#f9f7f4">VectorX</text>
        <text x="450" y="152" fontSize="11" fontWeight="600" fill="#98c9b8">extends native ST_</text>
        <text x="450" y="168" fontSize="10.5" fill="#a7b6ba">MVT · TIN surfaces</text>
        <text x="450" y="182" fontSize="10.5" fill="#a7b6ba">subdivide · tile pyramids</text>
        <text x="450" y="196" fontSize="10.5" fill="#a7b6ba">legacy geometry migration</text></g>
    </g>

    
    <g className={at(reveal, 2, "reveal r3")}>
      <text x="40" y="240" fontSize="11" fill="#86999f" letterSpacing="1.6">WHAT YOU GET</text>
      <g className="node"><rect className="box" x="32" y="248" width="273" height="44" rx="10" fill="rgba(152,201,184,.08)" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="1.3"/>
        <rect x="42" y="258" width="3.5" height="24" rx="1.75" fill="#98c9b8"/>
        <text x="56" y="267" fontSize="13" fontWeight="700" fill="#f9f7f4">UC-friendly expressions</text>
        <text x="56" y="283" fontSize="10.5" fill="#a7b6ba">Spark SQL + Python functions</text></g>
      <g className="node"><rect className="box" x="315" y="248" width="273" height="44" rx="10" fill="rgba(152,201,184,.08)" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="1.3"/>
        <rect x="325" y="258" width="3.5" height="24" rx="1.75" fill="#98c9b8"/>
        <text x="339" y="267" fontSize="13" fontWeight="700" fill="#f9f7f4">Readers &amp; writers</text>
        <text x="339" y="283" fontSize="10" fill="#cfe0e6" fontFamily="ui-monospace,Menlo,monospace">cog_gbx · gtiff_gbx · netcdf_gbx · …</text></g>
      <g className="node"><rect className="box" x="32" y="300" width="273" height="44" rx="10" fill="rgba(152,201,184,.08)" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="1.3"/>
        <rect x="42" y="310" width="3.5" height="24" rx="1.75" fill="#98c9b8"/>
        <text x="56" y="319" fontSize="13" fontWeight="700" fill="#f9f7f4">Virtual tiles</text>
        <rect x="200" y="307" width="94" height="17" rx="8.5" fill="#98c9b8"/><text x="247" y="319.5" fontSize="10" fontWeight="800" fill="#0f1e24" textAnchor="middle">≈100 B / row</text>
        <text x="56" y="335" fontSize="10" fill="#a7b6ba">bytes-free windowed reads over FILE references</text></g>
      <g className="node"><rect className="box" x="315" y="300" width="273" height="44" rx="10" fill="rgba(152,201,184,.08)" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="1.3"/>
        <rect x="325" y="310" width="3.5" height="24" rx="1.75" fill="#98c9b8"/>
        <text x="339" y="319" fontSize="13" fontWeight="700" fill="#f9f7f4">Recipes + examples</text>
        <text x="339" y="335" fontSize="10" fill="#a7b6ba">runnable example notebooks, raw files to maps</text></g>
    </g>

    
    <g className={at(reveal, 2, "reveal r4")}>
      <text x="40" y="366" fontSize="11" fill="#86999f" letterSpacing="1.6">WORKS WITH</text>
      <text x="40" y="390" fontSize="10.5" fill="#a7b6ba">open source</text>
      
      <g fontSize="11" fill="#cfe0e6" textAnchor="middle">
        <g transform="translate(118,374)"><rect width="48" height="24" rx="12" fill="#0f1e24" stroke="#2b4650"/><text x="24" y="16">GDAL</text></g>
        <g transform="translate(174,374)"><rect width="68" height="24" rx="12" fill="#0f1e24" stroke="#2b4650"/><text x="34" y="16">rasterio</text></g>
        <g transform="translate(250,374)"><rect width="60" height="24" rx="12" fill="#0f1e24" stroke="#2b4650"/><text x="30" y="16">xarray</text></g>
        <g transform="translate(318,374)"><rect width="80" height="24" rx="12" fill="#0f1e24" stroke="#2b4650"/><text x="40" y="16">GeoPandas</text></g>
        <g transform="translate(406,374)"><rect width="66" height="24" rx="12" fill="#0f1e24" stroke="#2b4650"/><text x="33" y="16">Shapely</text></g>
        <g transform="translate(480,374)"><rect width="38" height="24" rx="12" fill="#0f1e24" stroke="#2b4650"/><text x="19" y="16">H3</text></g>
      </g>
      <path d="M40,438 H580" stroke="#98c9b8" strokeOpacity=".18"/>
      <text x="40" y="458" fontSize="10.5" fill="#a7b6ba"><tspan fill="#cfe0e6" fontWeight="600">Python functions</tspan> Serverless-ready  ·  <tspan fill="#cfe0e6" fontWeight="600">JVM engine</tspan> with the JAR, on dedicated compute</text>
    </g>

    
    <g className="reveal r1">
      <rect x="680" y="40" width="540" height="436" rx="22" fill="rgba(249,247,244,.015)" stroke="#a7b6ba" strokeOpacity=".35" strokeWidth="1.3" strokeDasharray="7 7"/>
      <rect x="680" y="20" width="540" height="38" rx="14" fill="url(#uc5)" stroke="#ff3621" strokeOpacity=".75" strokeWidth="1.4"/>
      <g fill="none" stroke="#ff8a73" strokeWidth="1.5" strokeLinejoin="round"><path d="M706,29 l10,4 v7 c0,6 -4,9 -10,11 c-6,-2 -10,-5 -10,-11 v-7 z"/><path d="M701.5,39.5 l3.2,3.2 l6,-6"/></g>
      <text x="726" y="44" fontSize="12.5" fontWeight="700" fill="#f9f7f4" letterSpacing=".6">UNITY CATALOG · one governed copy</text>
      <text x="1204" y="43" fontSize="10.5" fill="#d9c7c2" textAnchor="end">lineage · access control</text>
    </g>

    
    <g className="reveal r2">
      
      <g className="node"><rect className="box" x="696" y="72" width="160" height="134" rx="14" fill="url(#tile5)" stroke="#e8c46a" strokeWidth="1.6" filter="url(#shd5)"/>
        <rect x="696" y="72" width="160" height="4" fill="#e8c46a" clipPath="url(#cLf)"/>
        <path d="M712,99c5,-5 10,5 15,0s10,5 15,0M712,108c5,-5 10,5 15,0s10,5 15,0" fill="none" stroke="#e8c46a" strokeWidth="1.8"/>
        <text x="750" y="108" fontSize="15" fontWeight="700" fill="#f9f7f4">Lakeflow</text>
        <text x="712" y="134" fontSize="10.5" fontWeight="600" fill="#e8c46a">spatial ETL &amp; real-time</text>
        <text x="712" y="154" fontSize="10.5" fill="#a7b6ba">spatial formats in</text>
        <text x="712" y="171" fontSize="10.5" fill="#a7b6ba">declarative pipelines</text>
        <text x="712" y="188" fontSize="10.5" fill="#a7b6ba">batch + streaming</text></g>
      
      <g className="node"><rect className="box" x="867" y="72" width="170" height="134" rx="14" fill="url(#tile5)" stroke="#ff8a73" strokeWidth="1.6" filter="url(#shd5)"/>
        <rect x="867" y="72" width="170" height="4" fill="#ff8a73" clipPath="url(#cSq)"/>
        <g fill="none" stroke="#ff8a73" strokeWidth="1.7" strokeLinecap="round"><path d="M884,112v-6M890,112v-12M896,112v-9M902,112v-15"/><path d="M881,114h25" strokeWidth="1.3"/></g>
        <text x="914" y="108" fontSize="15" fontWeight="700" fill="#f9f7f4">Spatial SQL</text>
        <text x="883" y="134" fontSize="10.5" fontWeight="600" fill="#ff8a73">GEOMETRY · GEOGRAPHY</text>
        <text x="883" y="154" fontSize="10.5" fill="#a7b6ba">ST_ and H3 functions</text>
        <text x="883" y="171" fontSize="10.5" fill="#a7b6ba">Lakehouse · Databricks SQL</text>
        <text x="883" y="188" fontSize="10" fill="#86999f">GEOGRAPHY: Public Preview</text></g>
      
      <g className="node"><rect className="box" x="1048" y="72" width="156" height="134" rx="14" fill="url(#tile5)" stroke="#c8b6e2" strokeWidth="1.6" filter="url(#shd5)"/>
        <rect x="1048" y="72" width="156" height="4" fill="#c8b6e2" clipPath="url(#cAi)"/>
        <g fill="none" stroke="#c8b6e2" strokeWidth="1.4"><path d="M1067,95 L1078,104 L1069,114 M1078,104 L1089,97 M1078,104 L1088,112"/></g><g fill="#c8b6e2"><circle cx="1078" cy="104" r="3.4"/><circle cx="1067" cy="95" r="2.3"/><circle cx="1069" cy="114" r="2.3"/><circle cx="1089" cy="97" r="2.3"/><circle cx="1088" cy="112" r="2.3"/></g>
        <text x="1098" y="108" fontSize="15" fontWeight="700" fill="#f9f7f4">AI &amp; agents</text>
        <text x="1064" y="134" fontSize="10.5" fontWeight="600" fill="#c8b6e2">geospatial AI</text>
        <text x="1064" y="154" fontSize="10.5" fill="#a7b6ba">Genie · agents · models</text>
        <text x="1064" y="171" fontSize="10.5" fill="#a7b6ba">on governed spatial data</text></g>
    </g>

    
    <g fill="none" strokeLinecap="round">
      <path className={at(reveal, 1)} d="M600,257 L1196,257" stroke="#ff8a73" strokeOpacity=".35" strokeWidth="2"/>
      <path className={at(reveal, 1)} d="M600,257 C 628,250 664,264 692,257" stroke="#ff3621" strokeOpacity=".25" strokeWidth="16" filter="url(#glow5)"/>
      <path className={at(reveal, 1, "draw")} id="pHand" pathLength="1" d="M600,257 C 628,250 664,264 692,257" stroke="url(#hand5)" strokeWidth="5"/>
      <path className={at(reveal, 1)} id="pRail" d="M600,257 L1196,257" stroke="none"/>
    </g>
    <g className="particles">
      <circle className={at(reveal, 1)} r="5" fill="#fff" filter="url(#glow5)"><animateMotion dur="3s" repeatCount="indefinite"><mpath href="#pRail"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="4" fill="#ffd2c9"><animateMotion dur="3s" begin="1s" repeatCount="indefinite"><mpath href="#pRail"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="4" fill="#c4e4d8"><animateMotion dur="3s" begin="2s" repeatCount="indefinite"><mpath href="#pRail"/></animateMotion></circle>
    </g>
    <text className={at(reveal, 1)} x="640" y="244" fontSize="11.5" fontWeight="700" fill="#ff8a73" textAnchor="middle">hand-off</text>
    <text className={at(reveal, 1)} x="640" y="278" fontSize="10" fill="#a7b6ba" textAnchor="middle">no export</text>
    <text className={at(reveal, 1)} x="640" y="291" fontSize="10" fill="#a7b6ba" textAnchor="middle">no copy</text>

    <g className={at(reveal, 1, "reveal r3")}>
      <text x="696" y="226" fontSize="11" fill="#86999f" letterSpacing="1.6">HANDED TO NATIVE TYPES</text>
      <g fontFamily="ui-monospace,Menlo,monospace">
        <g className="node"><rect className="box" x="696" y="234" width="160" height="46" rx="10" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".8" strokeWidth="1.4"/>
          <text x="710" y="253" fontSize="11.5" fontWeight="700" fill="#f9f7f4">GEOMETRY</text>
          <text x="710" y="270" fontFamily="-apple-system,system-ui,sans-serif" fontSize="10" fill="#a7b6ba">← vector ↔ raster bridge</text></g>
        <g className="node"><rect className="box" x="867" y="234" width="170" height="46" rx="10" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".8" strokeWidth="1.4"/>
          <text x="881" y="253" fontSize="11.5" fontWeight="700" fill="#f9f7f4">H3 · grid cells</text>
          <text x="881" y="270" fontFamily="-apple-system,system-ui,sans-serif" fontSize="10" fill="#a7b6ba">← grid aggregations</text></g>
        <g className="node"><rect className="box" x="1048" y="234" width="156" height="46" rx="10" fill="#0f1e24" stroke="#ff3621" strokeWidth="1.6"/>
          <text x="1062" y="253" fontSize="11.5" fontWeight="800" fill="#ff3621">FILE</text>
          <rect x="1096" y="242" width="40" height="15" rx="7.5" fill="none" stroke="#ff8a73" strokeOpacity=".8"/><text x="1116" y="253" fontFamily="-apple-system,system-ui,sans-serif" fontSize="10" fill="#ff8a73" textAnchor="middle" letterSpacing=".6">BETA</text>
          <text x="1062" y="270" fontFamily="-apple-system,system-ui,sans-serif" fontSize="10" fill="#a7b6ba">← COG + XYZ tiles out</text></g>
      </g>
    </g>

    
    <g className="reveal r4">
      <g className="node"><rect className="box" x="696" y="296" width="508" height="166" rx="16" fill="url(#store5)" stroke="#9fc3d6" strokeOpacity=".5" strokeWidth="1.3"/>
        <a href="https://delta.io/" target="_blank" rel="noopener noreferrer"><image className="dark-only" href={logos.deltaDark} x="714" y="309" width="114" height="24" role="img" aria-label="Delta Lake logo"/></a><a href="https://delta.io/" target="_blank" rel="noopener noreferrer"><image className="light-only" href={logos.deltaLight} x="714" y="309" width="114" height="24" role="img" aria-label="Delta Lake logo"/></a>
        <text x="840" y="327" fontSize="14" fill="#9fc3d6" textAnchor="middle">+</text>
        <a href="https://iceberg.apache.org/" target="_blank" rel="noopener noreferrer"><image href={logos.iceberg} x="852" y="307" width="96" height="26" role="img" aria-label="Apache Iceberg logo"/></a>
        <rect x="1038" y="310" width="152" height="22" rx="11" fill="#0f1e24" stroke="#ff3621" strokeOpacity=".75"/>
        <text x="1114" y="325" fontSize="10.5" fill="#ffd2c9" textAnchor="middle">FILE (Beta) · raster files</text>
      </g>
      
      <g fill="none" strokeWidth="1.7">
        <circle cx="790" cy="382" r="24" stroke="#d08b5b" fill="rgba(208,139,91,.08)"/>
        <circle cx="950" cy="382" r="24" stroke="#cfd8dc" fill="rgba(207,216,220,.06)"/>
        <circle cx="1110" cy="382" r="24" stroke="#e8c46a" fill="rgba(232,196,106,.08)"/>
      </g>
      <g fill="none" stroke="#d08b5b" strokeWidth="1.3"><circle cx="780" cy="372" r="3.2"/><rect x="793" y="366" width="6" height="6"/><path d="M777,392 l4,-7 l4,7 z"/><circle cx="799" cy="390" r="3"/><rect x="786" y="378" width="5" height="5"/></g>
      <g fill="none" stroke="#cfd8dc" strokeWidth="1.3"><circle cx="941" cy="373" r="3"/><circle cx="950" cy="373" r="3"/><circle cx="959" cy="373" r="3"/><rect x="938" y="379" width="6" height="6"/><rect x="947" y="379" width="6" height="6"/><rect x="956" y="379" width="6" height="6"/><path d="M938,395 l3,-5 l3,5 z M947,395 l3,-5 l3,5 z M956,395 l3,-5 l3,5 z"/></g>
      <g fill="none" stroke="#e8c46a" strokeWidth="1.3"><path d="M1110,368l6.1,3.5v7l-6.1,3.5l-6.1,-3.5v-7z M1098,375l6.1,3.5v7l-6.1,3.5l-6.1,-3.5v-7z M1122,375l6.1,3.5v7l-6.1,3.5l-6.1,-3.5v-7z M1104,386l6.1,3.5v7l-6.1,3.5l-6.1,-3.5v-7z M1116,386l6.1,3.5v7l-6.1,3.5l-6.1,-3.5v-7z" transform="translate(0,-4)"/></g>
      <g fill="none" stroke="#a7b6ba" strokeOpacity=".7" strokeWidth="1.6" strokeDasharray="5 5" markerEnd="url(#ah5)">
        <path id="pMedA" d="M820,382 L918,382"/><path id="pMedB" d="M980,382 L1078,382"/>
      </g>
      <text x="869" y="372" fontSize="10" fill="#a7b6ba" textAnchor="middle">read · tile · clean</text>
      <text x="1029" y="372" fontSize="10" fill="#a7b6ba" textAnchor="middle">aggregate to H3</text>
      <g textAnchor="middle">
        <text x="790" y="426" fontSize="11.5" fontWeight="700" fill="#d08b5b">Bronze</text><text x="790" y="442" fontSize="10" fill="#a7b6ba">raw files · FILE refs</text>
        <text x="950" y="426" fontSize="11.5" fontWeight="700" fill="#cfd8dc">Silver</text><text x="950" y="442" fontSize="10" fill="#a7b6ba">GEOMETRY · virtual tiles</text>
        <text x="1110" y="426" fontSize="11.5" fontWeight="700" fill="#e8c46a">Gold</text><text x="1110" y="442" fontSize="10" fill="#a7b6ba">H3 aggregates · tiles</text>
      </g>
    </g>

    
    <g fill="none" strokeLinecap="round">
      <path id="pRiseG" d="M310,492 L310,478" stroke="#e8c46a" strokeOpacity=".8" strokeWidth="2.4" strokeDasharray="3 4"/>
      <path id="pRiseP" d="M950,492 L950,478" stroke="#e8c46a" strokeOpacity=".8" strokeWidth="2.4" strokeDasharray="3 4"/>
    </g>
    <g className="reveal r1">
      <g className="node"><rect className="box" x="20" y="492" width="1200" height="44" rx="14" fill="url(#tile5)" stroke="#e8c46a" strokeOpacity=".55" strokeWidth="1.4"/>
        <text x="40" y="518" fontSize="11" fill="#86999f" letterSpacing="1.6">DATABRICKS COMPUTE</text>
        <g fontSize="11.5" fill="#f9f7f4" textAnchor="middle">
          <rect x="210" y="502" width="66" height="24" rx="12" fill="#0f1e24" stroke="#e8c46a" strokeOpacity=".6"/><text x="243" y="518">Classic</text>
          <rect x="284" y="502" width="84" height="24" rx="12" fill="#0f1e24" stroke="#e8c46a" strokeOpacity=".6"/><text x="326" y="518">Serverless</text>
          <rect x="376" y="502" width="114" height="24" rx="12" fill="#0f1e24" stroke="#e8c46a" strokeOpacity=".6"/><text x="433" y="518">Databricks SQL</text>
          <rect x="498" y="502" width="78" height="24" rx="12" fill="#0f1e24" stroke="#e8c46a" strokeOpacity=".6"/><text x="537" y="518">Lakeflow</text>
        </g>
        <text x="1200" y="518" fontSize="10.5" fill="#a7b6ba" textAnchor="end">GeoBrix and native ST_ / H3 functions run side by side on the same compute</text></g>
    </g>

    
    <g className="particles">
      <circle r="3.4" fill="#d9c7a0"><animateMotion dur="1.8s" repeatCount="indefinite"><mpath href="#pMedA"/></animateMotion></circle>
      <circle r="3.4" fill="#f3d98f"><animateMotion dur="1.8s" begin=".9s" repeatCount="indefinite"><mpath href="#pMedB"/></animateMotion></circle>
      <circle r="3" fill="#f3d98f"><animateMotion dur="1.1s" repeatCount="indefinite"><mpath href="#pRiseG"/></animateMotion></circle>
      <circle r="3" fill="#f3d98f"><animateMotion dur="1.1s" begin=".55s" repeatCount="indefinite"><mpath href="#pRiseP"/></animateMotion></circle>
    </g>

    <text className={at(reveal, 2)} x="620" y="574" fontSize="13" fill="#a7b6ba" textAnchor="middle">Bring the libraries to the data, hand the results to native types  ·  <tspan fill="#ff8a73" fontWeight="600">one governed copy, every workload</tspan></text>
  
      </svg>
      <Legend items={LEGEND} end="Apache Iceberg is a trademark of the Apache Software Foundation. Delta Lake is a Linux Foundation project." />
    </>
  );
}
