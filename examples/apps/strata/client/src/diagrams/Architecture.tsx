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

// Drawn for the projector: a 1240 x 510 canvas whose smallest word is 14 units, so at 1280 wide it is about 13.5 px. Every word that
// names a product, a function or a concept is `data-keep` and fits; the detail that used to sit under each name is in the step's card.
const CHIPS: [string, number][] = [["Shapefile", 92], ["GeoJSON", 75], ["GeoPackage", 100], ["GeoTIFF · COG", 125], ["GeoParquet", 100], ["LiDAR · LAZ", 108], ["PMTiles", 75], ["FileGDB", 75]];

export function Architecture({ reveal }: DiagramProps) {
  let cx = 206;
  const chips = CHIPS.map(([label, w]) => {
    const x = cx;
    cx += w + 8;
    return { label, w, x };
  });
  return (
    <>
      <svg viewBox="0 0 1240 510" role="img" aria-labelledby="dg-arch-t dg-arch-d">
        <title id="dg-arch-t">{TITLE}</title>
        <desc id="dg-arch-d">{DESC}</desc>

        <defs>
          <radialGradient id="bgGlow1" cx="50%" cy="62%" r="60%"><stop offset="0" stopColor="#ff3621" stopOpacity=".16" /><stop offset=".55" stopColor="#ff3621" stopOpacity=".03" /><stop offset="1" stopColor="#ff3621" stopOpacity="0" /></radialGradient>
          <radialGradient id="bgGlow2" cx="85%" cy="15%" r="40%"><stop offset="0" stopColor="#98c9b8" stopOpacity=".12" /><stop offset="1" stopColor="#98c9b8" stopOpacity="0" /></radialGradient>
          <linearGradient id="lakeFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1d4a57" /><stop offset="1" stopColor="#0f2a33" /></linearGradient>
          <linearGradient id="tileFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841" /><stop offset="1" stopColor="#16282f" /></linearGradient>
          <linearGradient id="syncG" x1="0" y1="0" x2="1" y2="0"><stop offset="0" stopColor="#ff8a73" /><stop offset=".5" stopColor="#ff3621" /><stop offset="1" stopColor="#98c9b8" /></linearGradient>
          <filter id="glow" x="-400%" y="-400%" width="900%" height="900%"><feGaussianBlur stdDeviation="6" result="b" /><feMerge><feMergeNode in="b" /><feMergeNode in="SourceGraphic" /></feMerge></filter>
          <filter id="hoverGlow" x="-30%" y="-30%" width="160%" height="160%"><feDropShadow dx="0" dy="0" stdDeviation="7" floodColor="#ff3621" floodOpacity=".55" /></filter>
          <filter id="shd" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35" /></filter>
          <marker id="ah" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="#86999f" /></marker>
          <clipPath id="cLF"><rect x="190" y="152" width="250" height="140" rx="16" /></clipPath>
          <clipPath id="cLH"><rect x="470" y="152" width="270" height="140" rx="16" /></clipPath>
          <clipPath id="cLB"><rect x="920" y="152" width="250" height="140" rx="16" /></clipPath>
          <pattern id="grat" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55" /></pattern>
        </defs>

        <rect width="1240" height="510" fill="url(#grat)" opacity=".5" />
        <rect width="1240" height="510" fill="url(#bgGlow1)" /><rect width="1240" height="510" fill="url(#bgGlow2)" />

        {/* the interfaces and their bus: the last part to come in */}
        <g className={at(reveal, 3, "reveal r4")}>
          <text data-keep="1" x="14" y="38" fontSize="14" fill="#86999f" letterSpacing="1.2">SPATIAL</text>
          <text data-keep="1" x="14" y="56" fontSize="14" fill="#86999f" letterSpacing="1.2">INTERFACES</text>
          <g className="node"><rect className="box" x="190" y="18" width="260" height="54" rx="14" fill="url(#tileFill)" stroke="#c8b6e2" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shd)" />
            <circle cx="220" cy="43" r="11" fill="none" stroke="#c8b6e2" strokeWidth="1.6" /><path d="M209,43h22M220,32c-6,7-6,15,0,22M220,32c6,7,6,15,0,22" stroke="#c8b6e2" strokeWidth="1.2" fill="none" />
            <text data-keep="1" x="246" y="50" fontSize="18" fontWeight="700" fill="#f9f7f4">GIS &amp; Maps</text></g>
          <g className="node"><rect className="box" x="490" y="18" width="260" height="54" rx="14" fill="url(#tileFill)" stroke="#c8b6e2" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shd)" />
            <circle cx="520" cy="43" r="10" fill="none" stroke="#c8b6e2" strokeWidth="1.6" /><circle cx="520" cy="43" r="3.5" fill="#c8b6e2" /><path d="M520,28v-4M520,62v-4M505,43h-4M539,43h-4" stroke="#c8b6e2" strokeWidth="1.6" />
            <text data-keep="1" x="546" y="50" fontSize="18" fontWeight="700" fill="#f9f7f4">Genie · agents</text></g>
          <rect x="790" y="8" width="290" height="70" rx="20" fill="none" stroke="#a7b6ba" strokeOpacity=".6" strokeWidth="1.2" strokeDasharray="4 4" />
          <rect x="1000" y="0" width="86" height="16" rx="8" fill="#0f1e24" stroke="#a7b6ba" strokeOpacity=".6" />
          <text data-keep="1" x="1043" y="12.5" fontSize="14" fill="#a7b6ba" textAnchor="middle" letterSpacing="1">OPTIONAL</text>
          <g className="node"><rect className="box" x="800" y="18" width="270" height="54" rx="14" fill="url(#tileFill)" stroke="#c8b6e2" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shd)" />
            <path d="M816,34h20v20h-20z M840,34h8 M840,44h8 M840,54h8" stroke="#c8b6e2" strokeWidth="1.6" fill="none" />
            <text data-keep="1" x="860" y="50" fontSize="18" fontWeight="700" fill="#f9f7f4">Partner tools</text></g>
        </g>

        {/* the governed boundary */}
        <g className="reveal r1">
          <rect x="150" y="116" width="1080" height="390" rx="22" fill="rgba(249,247,244,.015)" stroke="#a7b6ba" strokeOpacity=".35" strokeWidth="1.3" strokeDasharray="7 7" />
          <rect x="170" y="104" width="300" height="24" rx="12" fill="#0f1e24" stroke="#a7b6ba" strokeOpacity=".45" />
          <text data-keep="1" x="320" y="121" fontSize="14.5" fill="#a7b6ba" textAnchor="middle" letterSpacing=".4">UNITY CATALOG · one governed copy</text>
        </g>

        {/* sources */}
        <g className="reveal r1">
          <text data-keep="1" x="12" y="156" fontSize="14" fill="#86999f" letterSpacing="1.2">ANY SOURCE</text>
          <g transform="translate(30,168)"><rect x="12" y="6" width="16" height="16" rx="3" fill="none" stroke="#e8c46a" strokeWidth="1.6" /><rect x="-6" y="10" width="14" height="8" fill="none" stroke="#e8c46a" strokeWidth="1.4" /><rect x="32" y="10" width="14" height="8" fill="none" stroke="#e8c46a" strokeWidth="1.4" /></g>
          <text data-keep="1" x="12" y="212" fontSize="14.5" fill="#a7b6ba">Satellite &amp; drone</text>
          <g transform="translate(42,240)"><circle r="4" fill="#e8c46a" /><path d="M-10,-8a14,14 0 0,0 0,16M10,-8a14,14 0 0,1 0,16M-16,-13a22,22 0 0,0 0,26M16,-13a22,22 0 0,1 0,26" fill="none" stroke="#e8c46a" strokeWidth="1.4" /></g>
          <text data-keep="1" x="12" y="272" fontSize="14.5" fill="#a7b6ba">IoT · GPS</text>
          <g transform="translate(42,296)"><ellipse cx="0" cy="0" rx="12" ry="4.5" fill="none" stroke="#e8c46a" strokeWidth="1.6" /><path d="M-12,0v18c0,6,24,6,24,0v-18M-12,9c0,6,24,6,24,0" fill="none" stroke="#e8c46a" strokeWidth="1.6" /></g>
          <text data-keep="1" x="12" y="336" fontSize="14.5" fill="#a7b6ba">Tables</text>
          <g transform="translate(30,350)"><path d="M0,0h18l8,8v22h-26z" fill="none" stroke="#e8c46a" strokeWidth="1.5" /><path d="M8,6h18l8,8v22" fill="none" stroke="#e8c46a" strokeWidth="1.2" opacity=".6" /></g>
          <text data-keep="1" x="12" y="396" fontSize="14.5" fill="#a7b6ba">Files</text>
        </g>

        <g fill="none" strokeLinecap="round">
          <path className={at(reveal, 1)} id="pSrc1" d="M78,190 C 130,190 136,214 192,216" stroke="#e8c46a" strokeOpacity=".5" strokeWidth="1.8" strokeDasharray="4 6" />
          <path className={at(reveal, 1)} id="pSrc2" d="M66,240 C 126,240 136,232 192,230" stroke="#e8c46a" strokeOpacity=".5" strokeWidth="1.8" strokeDasharray="4 6" />
          <path className={at(reveal, 1)} id="pSrc4" d="M62,304 C 126,304 138,244 192,244" stroke="#e8c46a" strokeOpacity=".5" strokeWidth="1.8" strokeDasharray="4 6" />
          <path className={at(reveal, 1)} id="pSrc3" d="M64,364 C 130,364 138,258 192,258" stroke="#e8c46a" strokeOpacity=".5" strokeWidth="1.8" strokeDasharray="4 6" />
          <path className={at(reveal, 1)} id="pIngest" d="M310,292 L310,376" stroke="#e8c46a" strokeOpacity=".7" strokeWidth="2.2" markerEnd="url(#ah)" />
          <path className={at(reveal, 1)} id="pAnaUp" d="M590,376 L590,292" stroke="#ff8a73" strokeOpacity=".7" strokeWidth="2.2" markerEnd="url(#ah)" />
          <path className={at(reveal, 1)} id="pAnaDn" d="M610,292 L610,376" stroke="#ff8a73" strokeOpacity=".35" strokeWidth="2.2" />
          <path className={at(reveal, 1)} id="pTxUp" d="M1035,376 L1035,292" stroke="#98c9b8" strokeOpacity=".7" strokeWidth="2.2" markerEnd="url(#ah)" />
          <path className={at(reveal, 1)} id="pTxDn" d="M1055,292 L1055,376" stroke="#98c9b8" strokeOpacity=".35" strokeWidth="2.2" />
          <path className={at(reveal, 3)} d="M220,92 L1070,92" stroke="#c8b6e2" strokeOpacity=".55" strokeWidth="2.2" />
          <path className={at(reveal, 3)} d="M320,72 L320,92 M620,72 L620,92 M935,72 L935,92" stroke="#c8b6e2" strokeOpacity=".55" strokeWidth="2.2" />
          <path className={at(reveal, 3)} id="pRiseLH" d="M620,152 L620,93" stroke="#ff8a73" strokeOpacity=".6" strokeWidth="2" strokeDasharray="3 6" />
          <path className={at(reveal, 3)} id="pRiseLB" d="M1000,152 L1000,93" stroke="#98c9b8" strokeOpacity=".6" strokeWidth="2" strokeDasharray="3 6" />
          <path id="pBusA" d="M620,92 C 540,91 400,93 320,92" stroke="none" />
          <path id="pBusC" d="M1000,92 C 880,91 740,93 620,92" stroke="none" />
          <path className={at(reveal, 2)} d="M740,226 C 790,214 870,238 920,226" stroke="#ff3621" strokeOpacity=".25" strokeWidth="16" filter="url(#glow)" />
          <path className={at(reveal, 2, "draw")} id="pSync" pathLength="1" d="M740,226 C 790,214 870,238 920,226" stroke="url(#syncG)" strokeWidth="5" />
        </g>
        <text data-keep="1" className={at(reveal, 2)} x="830" y="196" fontSize="17" fontWeight="700" fill="#ff8a73" textAnchor="middle">Synced tables</text>
        <text data-keep="1" className={at(reveal, 2)} x="830" y="262" fontSize="14" fill="#a7b6ba" textAnchor="middle">continuous · triggered</text>
        <text data-keep="1" className={at(reveal, 1)} x="324" y="340" fontSize="14.5" fill="#e8c46a">Ingest · spatial ETL</text>
        <text data-keep="1" className={at(reveal, 1)} x="626" y="340" fontSize="14.5" fill="#ff8a73">Real-time + batch analytics</text>
        <text data-keep="1" className={at(reveal, 1)} x="1068" y="340" fontSize="14.5" fill="#98c9b8">Transactions</text>

        {/* the three engines */}
        <g className={at(reveal, 1, "reveal r2")}>
          <text data-keep="1" x="190" y="146" fontSize="14" fill="#86999f" letterSpacing="1">SPATIAL ENGINES · separate storage &amp; compute</text>
          <g className="node"><rect className="box" x="190" y="152" width="250" height="140" rx="16" fill="url(#tileFill)" stroke="#e8c46a" strokeWidth="1.6" filter="url(#shd)" />
            <rect x="190" y="152" width="250" height="5" fill="#e8c46a" clipPath="url(#cLF)" />
            <path d="M208,196c8-8,16,8,24,0s16,8,24,0M208,208c8-8,16,8,24,0s16,8,24,0" fill="none" stroke="#e8c46a" strokeWidth="2" />
            <text data-keep="1" x="270" y="204" fontSize="21" fontWeight="700" fill="#f9f7f4">Lakeflow</text>
            <text data-keep="1" x="208" y="240" fontSize="15.5" fill="#e8c46a" fontWeight="600">Spatial ETL · streaming</text>
            <text data-keep="1" x="208" y="262" fontSize="14.5" fill="#a7b6ba">Declarative pipelines (SDP)</text>
            <text data-keep="1" x="208" y="282" fontSize="14.5" fill="#a7b6ba">Connectors · Zerobus</text></g>
          <g className="node"><rect className="box" x="470" y="152" width="270" height="140" rx="16" fill="url(#tileFill)" stroke="#ff8a73" strokeWidth="1.6" filter="url(#shd)" />
            <rect x="470" y="152" width="270" height="5" fill="#ff8a73" clipPath="url(#cLH)" />
            <path d="M488,198 L504,180 L520,198 M492,194v10h24v-10" fill="none" stroke="#ff8a73" strokeWidth="2" strokeLinejoin="round" />
            <text data-keep="1" x="534" y="200" fontSize="21" fontWeight="700" fill="#f9f7f4">Lakehouse</text>
            <rect x="486" y="210" width="196" height="20" rx="10" fill="none" stroke="#ff8a73" strokeOpacity=".6" /><text data-keep="1" x="584" y="225" fontSize="14" fill="#ff8a73" textAnchor="middle">+ //RT · Public Preview</text>
            <text data-keep="1" x="488" y="254" fontSize="15.5" fill="#ff8a73" fontWeight="600">GEOMETRY · GEOGRAPHY</text>
            <text data-keep="1" x="488" y="278" fontSize="14.5" fill="#a7b6ba">ST_ and H3 functions</text></g>
          <g className="node"><rect className="box" x="920" y="152" width="250" height="140" rx="16" fill="url(#tileFill)" stroke="#98c9b8" strokeWidth="1.6" filter="url(#shd)" />
            <rect x="920" y="152" width="250" height="5" fill="#98c9b8" clipPath="url(#cLB)" />
            <ellipse cx="948" cy="192" rx="12" ry="5" fill="none" stroke="#98c9b8" strokeWidth="2" /><path d="M936,192v18c0,7,24,7,24,0v-18M936,201c0,7,24,7,24,0" fill="none" stroke="#98c9b8" strokeWidth="2" />
            <text data-keep="1" x="974" y="204" fontSize="21" fontWeight="700" fill="#f9f7f4">Lakebase</text>
            <text data-keep="1" x="936" y="240" fontSize="14.5" fill="#98c9b8" fontWeight="600">Managed Postgres + PostGIS</text>
            <text data-keep="1" x="936" y="262" fontSize="14.5" fill="#a7b6ba">Low-latency spatial serving</text>
            <text data-keep="1" x="936" y="282" fontSize="14.5" fill="#a7b6ba">Saved AOIs · PostGIS queries</text></g>
        </g>

        {/* the lake */}
        <g className="reveal r1">
          <path d="M170,402 C 260,382 340,422 440,402 S 620,382 720,402 S 900,422 1000,402 S 1190,390 1210,396 L1210,494 Q1210,502 1202,502 L178,502 Q170,502 170,494 Z" fill="url(#lakeFill)" stroke="#9fc3d6" strokeOpacity=".35" />
          <text data-keep="1" x="690" y="424" fontSize="19" fontWeight="800" fill="#f9f7f4" textAnchor="middle" letterSpacing="2">DELTA LAKE  ·  ICEBERG</text>
          <text data-keep="1" x="690" y="444" fontSize="15" fill="#9fc3d6" textAnchor="middle">Open-format tables, one governed copy</text>
          <rect x="190" y="458" width="1000" height="40" rx="10" fill="rgba(15,30,36,.35)" stroke="#9fc3d6" strokeOpacity=".55" strokeWidth="1.2" strokeDasharray="5 5" />
          <g transform="translate(0,0)">
            <rect x="198" y="448" width="236" height="20" rx="10" fill="#0f1e24" stroke="#9fc3d6" strokeOpacity=".75" /><image href={logos.geobrixMark} x="204" y="450" width="16" height="16" role="img" aria-label="GeoBrix mark" /><text data-keep="1" x="330" y="462.5" fontSize="14" fontWeight="700" fill="#cfe0e6" textAnchor="middle">GeoBrix readers &amp; writers</text>
          </g>
          <g fontFamily="ui-monospace,Menlo,monospace" fontSize="14" fill="#cfe0e6">
            {chips.map((c) => (
              <g key={c.label} transform={`translate(${c.x + 4},473)`}><rect width={c.w} height="22" rx="6" fill="#0f1e24" stroke="#2b4650" /><text data-keep="1" x={c.w / 2} y="15.5" textAnchor="middle">{c.label}</text></g>
            ))}
          </g>
        </g>

        <g className="particles">
          <circle className={at(reveal, 1)} r="3.5" fill="#f3d98f"><animateMotion dur="2.4s" repeatCount="indefinite"><mpath href="#pSrc1" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="3.5" fill="#f3d98f"><animateMotion dur="3.1s" begin="1.1s" repeatCount="indefinite"><mpath href="#pSrc3" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="4.2" fill="#f3d98f"><animateMotion dur="1.8s" repeatCount="indefinite"><mpath href="#pIngest" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="4.2" fill="#ffb3a3"><animateMotion dur="1.5s" repeatCount="indefinite"><mpath href="#pAnaUp" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="3.2" fill="#ffb3a3" opacity=".7"><animateMotion dur="2.2s" repeatCount="indefinite"><mpath href="#pAnaDn" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="4.2" fill="#c4e4d8"><animateMotion dur="1.3s" repeatCount="indefinite"><mpath href="#pTxUp" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="3.2" fill="#c4e4d8" opacity=".8"><animateMotion dur="1.3s" begin=".65s" repeatCount="indefinite"><mpath href="#pTxDn" /></animateMotion></circle>
          <circle className={at(reveal, 3)} r="3.4" fill="#ffb3a3"><animateMotion dur="1.6s" repeatCount="indefinite"><mpath href="#pRiseLH" /></animateMotion></circle>
          <circle className={at(reveal, 3)} r="3.4" fill="#c4e4d8"><animateMotion dur="1.6s" begin=".8s" repeatCount="indefinite"><mpath href="#pRiseLB" /></animateMotion></circle>
          <circle className={at(reveal, 3)} r="3" fill="#ffb3a3"><animateMotion dur="2.4s" begin="1.6s" repeatCount="indefinite"><mpath href="#pBusA" /></animateMotion></circle>
          <circle className={at(reveal, 3)} r="3" fill="#c4e4d8"><animateMotion dur="1.8s" begin="2.4s" repeatCount="indefinite"><mpath href="#pBusC" /></animateMotion></circle>
          <circle className={at(reveal, 2)} r="5.5" fill="#fff" filter="url(#glow)"><animateMotion dur="1.1s" repeatCount="indefinite"><mpath href="#pSync" /></animateMotion></circle>
          <circle className={at(reveal, 2)} r="4.5" fill="#ffd2c9"><animateMotion dur="1.1s" begin=".37s" repeatCount="indefinite"><mpath href="#pSync" /></animateMotion></circle>
        </g>
      </svg>
      <Legend items={LEGEND} />
    </>
  );
}
