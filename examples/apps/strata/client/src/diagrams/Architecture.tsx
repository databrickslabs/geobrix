import { type DiagramProps, at, Legend } from "./util";
import { logos } from "./logos";

const TITLE = "Architecture of one governed copy of spatial data";
const DESC = "Spatial sources flow through Lakeflow into one open-format data lake governed by Unity Catalog. A Lakehouse runs analytics on it, synced tables keep Lakebase Postgres with PostGIS current for transactions, and maps, GIS tools, apps and agents sit on top.";

const LEGEND = [
        { cls: "sw-gold", text: "ingest" },
        { cls: "sw-coral", text: "analytics" },
        { cls: "sw-sync", text: "synced tables" },
        { cls: "sw-teal", text: "transactions" },
        { cls: "sw-lilac", text: "interface bus (Lakehouse and Lakebase)" },
];

export function Architecture({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 650" role="img" aria-labelledby="dg-arch-t dg-arch-d">
        <title id="dg-arch-t">{TITLE}</title>
        <desc id="dg-arch-d">{DESC}</desc>

    <defs>
      <radialGradient id="bgGlow1" cx="50%" cy="62%" r="60%"><stop offset="0" stopColor="#ff3621" stopOpacity=".16"/><stop offset=".55" stopColor="#ff3621" stopOpacity=".03"/><stop offset="1" stopColor="#ff3621" stopOpacity="0"/></radialGradient>
      <radialGradient id="bgGlow2" cx="85%" cy="15%" r="40%"><stop offset="0" stopColor="#98c9b8" stopOpacity=".12"/><stop offset="1" stopColor="#98c9b8" stopOpacity="0"/></radialGradient>
      <linearGradient id="lakeFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1d4a57"/><stop offset="1" stopColor="#0f2a33"/></linearGradient>
      <linearGradient id="tileFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841"/><stop offset="1" stopColor="#16282f"/></linearGradient>
      <linearGradient id="syncG" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stopColor="#ff8a73"/><stop offset=".5" stopColor="#ff3621"/><stop offset="1" stopColor="#98c9b8"/></linearGradient>
      <filter id="glow" x="-400%" y="-400%" width="900%" height="900%"><feGaussianBlur stdDeviation="6" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>
      <filter id="hoverGlow" x="-30%" y="-30%" width="160%" height="160%"><feDropShadow dx="0" dy="0" stdDeviation="7" floodColor="#ff3621" floodOpacity=".55"/></filter>
      <filter id="shd" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35"/></filter>
      <marker id="ah" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#86999f"/></marker>
      <clipPath id="cLF"><rect x="168" y="208" width="240" height="132" rx="16"/></clipPath>
      <clipPath id="cLH"><rect x="448" y="208" width="250" height="132" rx="16"/></clipPath>
      <clipPath id="cLB"><rect x="880" y="208" width="204" height="132" rx="16"/></clipPath>
      <pattern id="grat" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55"/></pattern>
    </defs>

    
    <rect width="1240" height="650" fill="url(#grat)" opacity=".5"/>
    <g fill="none" stroke="#2b4650" strokeWidth="1" opacity=".55">
      <path d="M-20,560 C 200,500 330,600 560,540 S 930,470 1260,540"/>
      <path d="M-20,600 C 220,540 360,640 600,580 S 960,510 1260,585"/>
      <path d="M900,40 C 980,10 1120,30 1180,90 S 1150,200 1060,190 S 900,120 900,40 Z"/>
      <path d="M930,60 C 990,40 1100,55 1140,95 S 1120,170 1060,165 S 935,115 930,60 Z"/>
    </g>
    <rect width="1240" height="650" fill="url(#bgGlow1)"/><rect width="1240" height="650" fill="url(#bgGlow2)"/>

    
    <g className={at(reveal, 3, "reveal r4")}>
      <text x="160" y="34" fontSize="14" fill="#86999f" letterSpacing="1.6">SPATIAL INTERFACES</text>
      <g className="node"><rect className="box" x="160" y="46" width="280" height="66" rx="14" fill="url(#tileFill)" stroke="#c8b6e2" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shd)"/>
        <circle cx="188" cy="79" r="11" fill="none" stroke="#c8b6e2" strokeWidth="1.6"/><path d="M177,79h22M188,68c-6,7-6,15,0,22M188,68c6,7,6,15,0,22" stroke="#c8b6e2" strokeWidth="1.2" fill="none"/>
        <text x="210" y="75" fontSize="16" fontWeight="700" fill="#f9f7f4">GIS &amp; Maps</text><text x="210" y="94" fontSize="14" fill="#a7b6ba">Tiling · Analysis · Raster · Databricks Apps</text></g>
      <g className="node"><rect className="box" x="480" y="46" width="280" height="66" rx="14" fill="url(#tileFill)" stroke="#c8b6e2" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shd)"/>
        <circle cx="508" cy="79" r="10" fill="none" stroke="#c8b6e2" strokeWidth="1.6"/><circle cx="508" cy="79" r="3.5" fill="#c8b6e2"/><path d="M508,64v-4M508,98v-4M493,79h-4M527,79h-4" stroke="#c8b6e2" strokeWidth="1.6"/>
        <text x="532" y="75" fontSize="16" fontWeight="700" fill="#f9f7f4">Agents</text><text x="532" y="94" fontSize="14" fill="#a7b6ba">Genie · agents · models</text></g>
      
      <rect x="790" y="38" width="300" height="82" rx="20" fill="none" stroke="#a7b6ba" strokeOpacity=".6" strokeWidth="1.2" strokeDasharray="4 4"/>
      <rect x="1014" y="31" width="66" height="14" rx="7" fill="#0f1e24" stroke="#a7b6ba" strokeOpacity=".6"/>
      <text x="1047" y="41.5" fontSize="13" fill="#a7b6ba" textAnchor="middle" letterSpacing="1.2">OPTIONAL</text>
      <g className="node"><rect className="box" x="800" y="46" width="280" height="66" rx="14" fill="url(#tileFill)" stroke="#c8b6e2" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shd)"/>
        <path d="M816,70h20v20h-20z M840,70h8 M840,80h8 M840,90h8" stroke="#c8b6e2" strokeWidth="1.6" fill="none"/>
        <text x="860" y="75" fontSize="16" fontWeight="700" fill="#f9f7f4">Partner tools</text><text x="860" y="94" fontSize="14" fill="#a7b6ba">GIS desktop · BI · web maps</text></g>
    </g>

    
    <g className="reveal r1">
      <rect x="140" y="150" width="960" height="470" rx="22" fill="rgba(249,247,244,.015)" stroke="#a7b6ba" strokeOpacity=".35" strokeWidth="1.3" strokeDasharray="7 7"/>
      <rect x="160" y="138" width="262" height="24" rx="12" fill="#0f1e24" stroke="#a7b6ba" strokeOpacity=".45"/>
      <text x="291" y="154" fontSize="14.5" fill="#a7b6ba" textAnchor="middle" letterSpacing=".6">UNITY CATALOG · one governed copy</text>
    </g>

    
    <g className="reveal r1">
      <text x="14" y="200" fontSize="14" fill="#86999f" letterSpacing="1.6">ANY SOURCE</text>
      
      <g transform="translate(30,212)"><rect x="12" y="6" width="16" height="16" rx="3" fill="none" stroke="#e8c46a" strokeWidth="1.6"/><rect x="-6" y="10" width="14" height="8" fill="none" stroke="#e8c46a" strokeWidth="1.4"/><rect x="32" y="10" width="14" height="8" fill="none" stroke="#e8c46a" strokeWidth="1.4"/></g>
      <text x="14" y="248" fontSize="14" fill="#a7b6ba">Satellite &amp; drone</text>
      
      <g transform="translate(42,276)"><circle r="4" fill="#e8c46a"/><path d="M-10,-8a14,14 0 0,0 0,16M10,-8a14,14 0 0,1 0,16M-16,-13a22,22 0 0,0 0,26M16,-13a22,22 0 0,1 0,26" fill="none" stroke="#e8c46a" strokeWidth="1.4"/></g>
      <text x="14" y="306" fontSize="14" fill="#a7b6ba">IoT · GPS</text>
      
      <g transform="translate(42,330)"><ellipse cx="0" cy="0" rx="12" ry="4.5" fill="none" stroke="#e8c46a" strokeWidth="1.6"/><path d="M-12,0v18c0,6,24,6,24,0v-18M-12,9c0,6,24,6,24,0" fill="none" stroke="#e8c46a" strokeWidth="1.6"/></g>
      <text x="14" y="368" fontSize="14" fill="#a7b6ba">Tables</text>
      
      <g transform="translate(30,382)"><path d="M0,0h18l8,8v22h-26z" fill="none" stroke="#e8c46a" strokeWidth="1.5"/><path d="M8,6h18l8,8v22" fill="none" stroke="#e8c46a" strokeWidth="1.2" opacity=".6"/></g>
      <text x="14" y="430" fontSize="14" fill="#a7b6ba">Files</text>
    </g>

    
    <g fill="none" strokeLinecap="round">
      
      <path className={at(reveal, 1)} id="pSrc1" d="M78,230 C 120,230 122,262 168,264" stroke="#e8c46a" strokeOpacity=".5" strokeWidth="1.8" strokeDasharray="4 6"/>
      <path className={at(reveal, 1)} id="pSrc2" d="M66,276 C 118,276 122,280 168,280" stroke="#e8c46a" strokeOpacity=".5" strokeWidth="1.8" strokeDasharray="4 6"/>
      <path className={at(reveal, 1)} id="pSrc4" d="M62,338 C 118,338 124,298 168,296" stroke="#e8c46a" strokeOpacity=".5" strokeWidth="1.8" strokeDasharray="4 6"/>
      <path className={at(reveal, 1)} id="pSrc3" d="M64,398 C 124,398 124,314 168,312" stroke="#e8c46a" strokeOpacity=".5" strokeWidth="1.8" strokeDasharray="4 6"/>
      
      <path className={at(reveal, 1)} id="pIngest" d="M288,340 L288,452" stroke="#e8c46a" strokeOpacity=".7" strokeWidth="2.2" markerEnd="url(#ah)"/>
      
      <path className={at(reveal, 1)} id="pAnaUp" d="M563,452 L563,340" stroke="#ff8a73" strokeOpacity=".7" strokeWidth="2.2" markerEnd="url(#ah)"/>
      <path className={at(reveal, 1)} id="pAnaDn" d="M583,340 L583,452" stroke="#ff8a73" strokeOpacity=".35" strokeWidth="2.2"/>
      
      <path className={at(reveal, 1)} id="pTxUp" d="M972,452 L972,340" stroke="#98c9b8" strokeOpacity=".7" strokeWidth="2.2" markerEnd="url(#ah)"/>
      <path className={at(reveal, 1)} id="pTxDn" d="M992,340 L992,452" stroke="#98c9b8" strokeOpacity=".35" strokeWidth="2.2"/>
      
      
      <path className={at(reveal, 3)} d="M190,128 L1050,128" stroke="#c8b6e2" strokeOpacity=".55" strokeWidth="2.2"/>
      <path className={at(reveal, 3)} d="M300,112 L300,128 M620,112 L620,128 M940,112 L940,128" stroke="#c8b6e2" strokeOpacity=".55" strokeWidth="2.2"/>
      <path className={at(reveal, 3)} id="pRiseLH" d="M573,208 L573,129" stroke="#ff8a73" strokeOpacity=".6" strokeWidth="2" strokeDasharray="3 6"/>
      <path className={at(reveal, 3)} id="pRiseLB" d="M982,208 L982,129" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="2" strokeDasharray="3 6"/>
      <path id="pBusA" d="M573,128 C 480,127 380,129 300,128" stroke="none"/>
      <path id="pBusB" d="M573,128 C 590,127 605,129 620,128" stroke="none"/>
      <path id="pBusC" d="M982,128 C 860,127 740,129 620,128" stroke="none"/>
      <path id="pBusD" d="M982,128 C 982,127.5 981,128.5 980,128" stroke="none"/>
      <path id="pBusE" d="M573,128 C 500,127 420,129 300,128" stroke="none"/>
      <path id="pBusF" d="M982,128 C 965,127 952,129 940,128" stroke="none"/>
      
      <path className={at(reveal, 2)} d="M702,274 C 760,262 820,286 876,274" stroke="#ff3621" strokeOpacity=".25" strokeWidth="16" filter="url(#glow)"/>
      <path className={at(reveal, 2, "draw")} id="pSync" pathLength="1" d="M702,274 C 760,262 820,286 876,274" stroke="url(#syncG)" strokeWidth="5"/>
    </g>
    <text className={at(reveal, 3)} x="1060" y="132" fontSize="13" fill="#a7b6ba">interfaces may</text><text className={at(reveal, 3)} x="1060" y="145" fontSize="13" fill="#a7b6ba">read both engines</text>
    <text data-keep="1" className={at(reveal, 2)} x="789" y="250" fontSize="16" fontWeight="700" fill="#ff8a73" textAnchor="middle">Synced tables</text>
    <text className={at(reveal, 2)} x="789" y="303" fontSize="13.5" fill="#a7b6ba" textAnchor="middle">continuous · triggered</text>
    <text className={at(reveal, 1)} x="300" y="402" fontSize="14" fill="#e8c46a">Ingest · spatial ETL</text>
    <text className={at(reveal, 1)} x="596" y="402" fontSize="14" fill="#ff8a73">Real-time + batch analytics</text>
    <text className={at(reveal, 1)} x="1004" y="402" fontSize="14" fill="#98c9b8">Transactions</text>

    
    <g className={at(reveal, 1, "reveal r2")}>
      <text x="168" y="196" fontSize="14" fill="#86999f" letterSpacing="1.6">SPATIAL ENGINES · separate storage &amp; compute</text>
      
      <g className="node"><rect className="box" x="168" y="208" width="240" height="132" rx="16" fill="url(#tileFill)" stroke="#e8c46a" strokeWidth="1.6" filter="url(#shd)"/>
        <rect x="168" y="208" width="240" height="5" fill="#e8c46a" clipPath="url(#cLF)"/>
        <path d="M188,246c8-8,16,8,24,0s16,8,24,0M188,258c8-8,16,8,24,0s16,8,24,0" fill="none" stroke="#e8c46a" strokeWidth="2"/>
        <text x="248" y="252" fontSize="20" fontWeight="700" fill="#f9f7f4">Lakeflow</text>
        <text x="188" y="286" fontSize="15.5" fill="#e8c46a" fontWeight="600">Spatial ETL · streaming</text>
        <text x="188" y="304" fontSize="14.5" fill="#a7b6ba">Declarative pipelines (SDP)</text>
        <text x="188" y="321" fontSize="14.5" fill="#a7b6ba">Connectors · Zerobus</text></g>
      
      <g className="node"><rect className="box" x="448" y="208" width="250" height="132" rx="16" fill="url(#tileFill)" stroke="#ff8a73" strokeWidth="1.6" filter="url(#shd)"/>
        <rect x="448" y="208" width="250" height="5" fill="#ff8a73" clipPath="url(#cLH)"/>
        <path d="M468,258 L484,240 L500,258 M472,254v10h24v-10" fill="none" stroke="#ff8a73" strokeWidth="2" strokeLinejoin="round"/>
        <text x="512" y="252" fontSize="20" fontWeight="700" fill="#f9f7f4">Lakehouse</text>
        <rect x="612" y="238" width="136" height="18" rx="9" fill="none" stroke="#ff8a73" strokeOpacity=".6"/><text x="680" y="251" fontSize="13" fill="#ff8a73" textAnchor="middle">+ //RT · Public Preview</text>
        <text x="468" y="286" fontSize="15.5" fill="#ff8a73" fontWeight="600">GEOMETRY · GEOGRAPHY</text>
        <text x="468" y="304" fontSize="14.5" fill="#a7b6ba">ST_ and H3 functions</text>
        <text x="468" y="321" fontSize="14.5" fill="#a7b6ba">Spatial SQL at scale</text></g>
      
      <g className="node"><rect className="box" x="880" y="208" width="204" height="132" rx="16" fill="url(#tileFill)" stroke="#98c9b8" strokeWidth="1.6" filter="url(#shd)"/>
        <rect x="880" y="208" width="204" height="5" fill="#98c9b8" clipPath="url(#cLB)"/>
        <ellipse cx="912" cy="240" rx="12" ry="5" fill="none" stroke="#98c9b8" strokeWidth="2"/><path d="M900,240v18c0,7,24,7,24,0v-18M900,249c0,7,24,7,24,0" fill="none" stroke="#98c9b8" strokeWidth="2"/>
        <text x="936" y="252" fontSize="20" fontWeight="700" fill="#f9f7f4">Lakebase</text>
        <text x="898" y="286" fontSize="14.5" fill="#98c9b8" fontWeight="600">Managed Postgres + PostGIS</text>
        <text x="898" y="304" fontSize="14.5" fill="#a7b6ba">Low-latency spatial serving</text>
        <text x="898" y="321" fontSize="14.5" fill="#a7b6ba">Saved AOIs · PostGIS queries</text></g>
    </g>

    
    <g className="reveal r1">
      <path d="M168,470 C 260,446 340,494 440,470 S 620,446 720,470 S 900,494 1000,470 S 1060,456 1084,462 L1084,598 Q1084,606 1076,606 L176,606 Q168,606 168,598 Z" fill="url(#lakeFill)" stroke="#9fc3d6" strokeOpacity=".35"/>
      <path d="M168,480 C 260,456 340,504 440,480 S 620,456 720,480 S 900,504 1000,480 S 1060,466 1084,472" fill="none" stroke="#9fc3d6" strokeOpacity=".35" strokeWidth="1.2"/>
      <text x="626" y="508" fontSize="18.5" fontWeight="800" fill="#f9f7f4" textAnchor="middle" letterSpacing="2">DELTA LAKE  ·  ICEBERG</text>
      <text x="626" y="527" fontSize="15.5" fill="#9fc3d6" textAnchor="middle">Open-format tables for all spatial and business data, in one governed copy</text>
      <rect x="214" y="552" width="776" height="46" rx="12" fill="rgba(15,30,36,.35)" stroke="#9fc3d6" strokeOpacity=".55" strokeWidth="1.2" strokeDasharray="5 5"/>
      <rect x="230" y="542" width="214" height="20" rx="10" fill="#0f1e24" stroke="#9fc3d6" strokeOpacity=".75"/><image href={logos.geobrixMark} x="236" y="544" width="16" height="16" role="img" aria-label="GeoBrix mark"/><text x="345" y="556" fontSize="13.5" fontWeight="700" fill="#cfe0e6" textAnchor="middle">GeoBrix readers &amp; writers</text>
      <g fontFamily="ui-monospace,Menlo,monospace" fontSize="13.5" fill="#cfe0e6">
        <g transform="translate(232,568)"><rect width="78" height="22" rx="6" fill="#0f1e24" stroke="#2b4650"/><text x="39" y="15" textAnchor="middle">Shapefile</text></g>
        <g transform="translate(318,568)"><rect width="74" height="22" rx="6" fill="#0f1e24" stroke="#2b4650"/><text x="37" y="15" textAnchor="middle">GeoJSON</text></g>
        <g transform="translate(400,568)"><rect width="88" height="22" rx="6" fill="#0f1e24" stroke="#2b4650"/><text x="44" y="15" textAnchor="middle">GeoPackage</text></g>
        <g transform="translate(496,568)"><rect width="104" height="22" rx="6" fill="#0f1e24" stroke="#2b4650"/><text x="52" y="15" textAnchor="middle">GeoTIFF · COG</text></g>
        <g transform="translate(608,568)"><rect width="88" height="22" rx="6" fill="#0f1e24" stroke="#2b4650"/><text x="44" y="15" textAnchor="middle">GeoParquet</text></g>
        <g transform="translate(704,568)"><rect width="88" height="22" rx="6" fill="#0f1e24" stroke="#2b4650"/><text x="44" y="15" textAnchor="middle">LiDAR · LAZ</text></g>
        <g transform="translate(800,568)"><rect width="72" height="22" rx="6" fill="#0f1e24" stroke="#2b4650"/><text x="36" y="15" textAnchor="middle">PMTiles</text></g>
        <g transform="translate(880,568)"><rect width="92" height="22" rx="6" fill="#0f1e24" stroke="#2b4650"/><text x="46" y="15" textAnchor="middle">FileGDB</text></g>
      </g>
      
    </g>

    
    <g className="particles">
      <circle className={at(reveal, 1)} r="3.5" fill="#f3d98f"><animateMotion dur="2.4s" repeatCount="indefinite"><mpath href="#pSrc1"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="3.5" fill="#f3d98f"><animateMotion dur="2.8s" begin=".6s" repeatCount="indefinite"><mpath href="#pSrc2"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="3.5" fill="#f3d98f"><animateMotion dur="3.1s" begin="1.1s" repeatCount="indefinite"><mpath href="#pSrc3"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="3.5" fill="#f3d98f"><animateMotion dur="2.6s" begin=".3s" repeatCount="indefinite"><mpath href="#pSrc4"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="4.2" fill="#f3d98f"><animateMotion dur="1.8s" repeatCount="indefinite"><mpath href="#pIngest"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="4.2" fill="#f3d98f"><animateMotion dur="1.8s" begin=".9s" repeatCount="indefinite"><mpath href="#pIngest"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="4.2" fill="#ffb3a3"><animateMotion dur="1.5s" repeatCount="indefinite"><mpath href="#pAnaUp"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="4.2" fill="#ffb3a3"><animateMotion dur="1.5s" begin=".75s" repeatCount="indefinite"><mpath href="#pAnaUp"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="3.2" fill="#ffb3a3" opacity=".7"><animateMotion dur="2.2s" repeatCount="indefinite"><mpath href="#pAnaDn"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="4.2" fill="#c4e4d8"><animateMotion dur="1.3s" repeatCount="indefinite"><mpath href="#pTxUp"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="3.2" fill="#c4e4d8" opacity=".8"><animateMotion dur="1.3s" begin=".65s" repeatCount="indefinite"><mpath href="#pTxDn"/></animateMotion></circle>
      <circle className={at(reveal, 3)} r="3.4" fill="#ffb3a3"><animateMotion dur="1.6s" repeatCount="indefinite"><mpath href="#pRiseLH"/></animateMotion></circle>
      <circle className={at(reveal, 3)} r="3.4" fill="#c4e4d8"><animateMotion dur="1.6s" begin=".8s" repeatCount="indefinite"><mpath href="#pRiseLB"/></animateMotion></circle>
      <circle className={at(reveal, 3)} r="3" fill="#ffb3a3"><animateMotion dur="2.4s" begin="1.6s" repeatCount="indefinite"><mpath href="#pBusA"/></animateMotion></circle>
      <circle className={at(reveal, 3)} r="3" fill="#ffb3a3"><animateMotion dur="1.6s" begin="1.6s" repeatCount="indefinite"><mpath href="#pBusB"/></animateMotion></circle>
      <circle className={at(reveal, 3)} r="3" fill="#ffb3a3"><animateMotion dur="1.2s" begin="1.9s" repeatCount="indefinite"><mpath href="#pBusE"/></animateMotion></circle>
      <circle className={at(reveal, 3)} r="3" fill="#c4e4d8"><animateMotion dur="1.8s" begin="2.4s" repeatCount="indefinite"><mpath href="#pBusC"/></animateMotion></circle>
      <circle className={at(reveal, 3)} r="3" fill="#c4e4d8"><animateMotion dur="1.6s" begin="2.0s" repeatCount="indefinite"><mpath href="#pBusF"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="5.5" fill="#fff" filter="url(#glow)"><animateMotion dur="1.1s" repeatCount="indefinite"><mpath href="#pSync"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="4.5" fill="#ffd2c9"><animateMotion dur="1.1s" begin=".37s" repeatCount="indefinite"><mpath href="#pSync"/></animateMotion></circle>
      <circle className={at(reveal, 2)} r="4.5" fill="#ffd2c9"><animateMotion dur="1.1s" begin=".74s" repeatCount="indefinite"><mpath href="#pSync"/></animateMotion></circle>
    </g>
  
      </svg>
      <Legend items={LEGEND} />
    </>
  );
}
