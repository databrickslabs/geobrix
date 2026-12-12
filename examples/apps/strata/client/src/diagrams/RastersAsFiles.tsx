import { type DiagramProps, at, Legend } from "./util";
import { logos } from "./logos";

const TITLE = "Rasters as governed FILE references";
const DESC = "Rasters as governed FILE references. A Delta table governed by Unity Catalog holds a tile column of type FILE. Each FILE value is a reference with uri, offset, size, content type and checksum, and GeoBrix adds a read window. Tiles stay virtual at about 100 bytes a row, or materialize with the window's bytes in the row. The files live in Unity Catalog volumes, as FILE MANAGED or FILE EXTERNAL, and pixels are read with windowed range reads only when needed.";

const LEGEND = [
        { cls: "sw-lava", text: "FILE type (Databricks, Beta)" },
        { cls: "sw-teal", text: "virtual tile" },
        { cls: "sw-coral", text: "materialized tile" },
        { cls: "sw-blue", text: "files in storage" },
];

export function RastersAsFiles({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 640" role="img" aria-labelledby="dg-rasters-t dg-rasters-d">
        <title id="dg-rasters-t">{TITLE}</title>
        <desc id="dg-rasters-d">{DESC}</desc>

    <defs>
      <radialGradient id="g4a" cx="50%" cy="55%" r="60%"><stop offset="0" stopColor="#ff3621" stopOpacity=".12"/><stop offset="1" stopColor="#ff3621" stopOpacity="0"/></radialGradient>
      <linearGradient id="tile4" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841"/><stop offset="1" stopColor="#16282f"/></linearGradient>
      <linearGradient id="fileCard" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stopColor="#3a2420"/><stop offset="1" stopColor="#1f2628"/></linearGradient>
      <linearGradient id="storeG" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#173843"/><stop offset="1" stopColor="#0f2a33"/></linearGradient>
      <linearGradient id="refG" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#ff8a73"/><stop offset="1" stopColor="#9fc3d6"/></linearGradient>
      <filter id="glow4" x="-400%" y="-400%" width="900%" height="900%"><feGaussianBlur stdDeviation="6" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>
      <filter id="shd4" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35"/></filter>
      <marker id="ah4" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#a7b6ba"/></marker>
      <pattern id="grat4" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55"/></pattern>
      <clipPath id="cTbl"><rect x="50" y="150" width="500" height="290" rx="16"/></clipPath>
    </defs>
    <rect width="1240" height="640" fill="url(#grat4)" opacity=".45"/>
    <rect width="1240" height="640" fill="url(#g4a)"/>

    
    <image className="dark-only" href={logos.geobrixReverse} x="50" y="3" width="58" height="28" role="img" aria-label="GeoBrix logo"/><image className="light-only" href={logos.geobrix} x="50" y="3" width="58" height="28" role="img" aria-label="GeoBrix logo"/><text x="114" y="23" fontSize="14" fill="#a7b6ba" letterSpacing="1.2">VIRTUAL-TILE LIFECYCLE</text>
    <g className="reveal r1" fontFamily="ui-monospace,Menlo,monospace">
      <g className="node"><rect className="box" x="50" y="34" width="268" height="84" rx="14" fill="url(#tile4)" stroke="#9fc3d6" strokeOpacity=".7" strokeWidth="1.4"/>
        <circle cx="74" cy="60" r="12" fill="#9fc3d6"/><text x="74" y="65" fontFamily="-apple-system,system-ui,sans-serif" fontSize="16.5" fontWeight="800" fill="#0f1e24" textAnchor="middle">1</text>
        <text x="94" y="65" fontFamily="-apple-system,system-ui,sans-serif" fontSize="16" fontWeight="700" fill="#f9f7f4">Source</text><rect x="186" y="50" width="122" height="20" rx="10" fill="#0f1e24" stroke="#9fc3d6" strokeOpacity=".75"/><text x="247" y="64" fontFamily="-apple-system,system-ui,sans-serif" fontSize="13" fontWeight="700" fill="#cfe0e6" textAnchor="middle">batch · Auto Loader</text>
        <text x="70" y="90" fontSize="13.5" fill="#cfe0e6">COG · GeoTIFF · …</text>
        <text x="70" y="107" fontFamily="-apple-system,system-ui,sans-serif" fontSize="13" fill="#a7b6ba">use as published, or optimize to COG</text></g>
      <g className="node" data-target="load"><rect className="box" x="340" y="34" width="268" height="84" rx="14" fill="url(#tile4)" stroke="#9fc3d6" strokeOpacity=".7" strokeWidth="1.4"/>
        <circle cx="364" cy="60" r="12" fill="#9fc3d6"/><text x="364" y="65" fontFamily="-apple-system,system-ui,sans-serif" fontSize="16.5" fontWeight="800" fill="#0f1e24" textAnchor="middle">2</text>
        <text x="384" y="65" fontFamily="-apple-system,system-ui,sans-serif" fontSize="16" fontWeight="700" fill="#f9f7f4">Distributed load</text>
        <text x="360" y="90" fontSize="13.5" fill="#cfe0e6">cog_gbx · gtiff_gbx · netcdf_gbx · <tspan fill="#9fc3d6" fontWeight="700">…</tspan></text><rect x="514" y="50" width="82" height="20" rx="10" fill="#9fc3d6"/><text x="555" y="64" fontFamily="-apple-system,system-ui,sans-serif" fontSize="13.5" fontWeight="800" fill="#0f1e24" textAnchor="middle">readers</text>
        <text x="360" y="107" fontFamily="-apple-system,system-ui,sans-serif" fontSize="13" fill="#a7b6ba">fan out across executors, one window per tile</text></g>
      <g className="node" data-target="operate"><rect className="box" x="630" y="34" width="268" height="84" rx="14" fill="url(#tile4)" stroke="#ff8a73" strokeOpacity=".7" strokeWidth="1.4"/>
        <circle cx="654" cy="60" r="12" fill="#ff8a73"/><text x="654" y="65" fontFamily="-apple-system,system-ui,sans-serif" fontSize="16.5" fontWeight="800" fill="#0f1e24" textAnchor="middle">3</text>
        <text x="674" y="65" fontFamily="-apple-system,system-ui,sans-serif" fontSize="16" fontWeight="700" fill="#f9f7f4">Operate</text><rect x="752" y="50" width="136" height="20" rx="10" fill="#ff8a73"/><text x="820" y="64" fontFamily="-apple-system,system-ui,sans-serif" fontSize="13.5" fontWeight="800" fill="#0f1e24" textAnchor="middle">raster functions</text>
        <text x="650" y="90" fontSize="13.5" fill="#ffd2c9">rst_clip · rst_transform · rst_merge</text>
        <text x="650" y="107" fontFamily="-apple-system,system-ui,sans-serif" fontSize="13" fill="#a7b6ba">works on virtual or materialized tiles</text></g>
      <g className="node"><rect className="box" x="920" y="34" width="270" height="84" rx="14" fill="url(#tile4)" stroke="#ff3621" strokeOpacity=".8" strokeWidth="1.4"/>
        <circle cx="944" cy="60" r="12" fill="#ff3621"/><text x="944" y="65" fontFamily="-apple-system,system-ui,sans-serif" fontSize="16.5" fontWeight="800" fill="#fff" textAnchor="middle">4</text>
        <text x="964" y="65" fontFamily="-apple-system,system-ui,sans-serif" fontSize="16" fontWeight="700" fill="#f9f7f4">Write</text>
        <text x="940" y="90" fontSize="13.5" fill="#ffd2c9">CTAS → Delta · writers → COG</text>
        <text x="940" y="107" fontFamily="-apple-system,system-ui,sans-serif" fontSize="13" fill="#a7b6ba">tile column as FILE MANAGED | EXTERNAL</text></g>
      <g fill="none" stroke="#a7b6ba" strokeWidth="1.6" markerEnd="url(#ah4)"><path d="M320,76 L338,76.5"/><path d="M610,76 L628,76.5"/><path d="M900,76 L918,76.5"/></g>
    </g>

    
    <g className="reveal r2" data-target="table">
      <rect x="50" y="150" width="500" height="290" rx="16" fill="url(#tile4)" stroke="#9fc3d6" strokeOpacity=".6" strokeWidth="1.4" filter="url(#shd4)"/>
      <text x="72" y="178" fontSize="16.5" fontWeight="700" fill="#f9f7f4">Delta table</text>
      <text x="166" y="178" fontSize="13.5" fill="#a7b6ba">· Unity Catalog governed</text>
      <text x="528" y="178" fontSize="13" fill="#86999f" textAnchor="end" fontFamily="ui-monospace,Menlo,monospace">strata.rasters</text>
      
      <rect x="50" y="194" width="500" height="28" fill="#0f1e24" clipPath="url(#cTbl)"/>
      <g fontFamily="ui-monospace,Menlo,monospace" fontSize="13.5" fill="#a7b6ba">
        <text x="72" y="212">layer</text><text x="152" y="212">crs · resolution</text><text x="336" y="212" fill="#ff8a73" fontWeight="700">tile  FILE</text>
      </g>
      
      <g fontFamily="ui-monospace,Menlo,monospace" fontSize="13.5" fill="#cfe0e6">
        <text x="72" y="246">naip_2022</text><text x="152" y="246">EPSG:26913 · 0.6 m</text>
        <text x="72" y="278">naip_2024</text><text x="152" y="278">EPSG:26913 · 0.6 m</text>
        <text x="72" y="310">dem</text><text x="152" y="310">EPSG:4269 · 10 m</text>
        <text x="72" y="342">slope</text><text x="152" y="342">EPSG:4269 · 10 m</text>
        <text x="72" y="374">nlcd_2025</text><text x="152" y="374">custom Albers · 30 m</text>
      </g>
      <g stroke="#2b4650" strokeWidth="1"><path d="M60,256 H540 M60,288 H540 M60,320 H540 M60,352 H540"/></g>
      
      <rect x="322" y="198" width="214" height="190" rx="10" fill="rgba(255,54,33,.07)" stroke="#ff3621" strokeWidth="1.6"/>
      <g fontFamily="ui-monospace,Menlo,monospace" fontSize="13" fill="#ffd2c9">
        <g transform="translate(336,236)"><rect width="12" height="14" rx="2" fill="none" stroke="#ff8a73" strokeWidth="1.3"/><text x="18" y="11">→ naip_2022.tif</text><text x="186" y="11" fill="#a7b6ba" textAnchor="end">≈100 B</text></g>
        <g transform="translate(336,268)"><rect x="-6" y="-6" width="200" height="26" rx="6" fill="rgba(255,54,33,.18)" stroke="#ff3621" strokeWidth="1.2"/><rect width="12" height="14" rx="2" fill="none" stroke="#ff8a73" strokeWidth="1.3"/><text x="18" y="11" fill="#fff">→ naip_2024.tif</text><text x="186" y="11" fill="#a7b6ba" textAnchor="end">≈100 B</text></g>
        <g transform="translate(336,300)"><rect width="12" height="14" rx="2" fill="none" stroke="#ff8a73" strokeWidth="1.3"/><text x="18" y="11">→ dem.tif</text><text x="186" y="11" fill="#a7b6ba" textAnchor="end">≈100 B</text></g>
        <g transform="translate(336,332)"><rect width="12" height="14" rx="2" fill="none" stroke="#ff8a73" strokeWidth="1.3"/><text x="18" y="11">→ slope.tif</text><text x="186" y="11" fill="#a7b6ba" textAnchor="end">≈100 B</text></g>
        <g transform="translate(336,364)"><rect width="12" height="14" rx="2" fill="none" stroke="#ff8a73" strokeWidth="1.3"/><text x="18" y="11">→ nlcd_2025.tif</text><text x="186" y="11" fill="#a7b6ba" textAnchor="end">≈100 B</text></g>
      </g>
      <g fontSize="13" fill="#f9f7f4"><rect x="70" y="406" width="178" height="22" rx="11" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6"/><text x="159" y="421" textAnchor="middle">grants · row filters · column masks</text><rect x="256" y="406" width="148" height="22" rx="11" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6"/><text x="330" y="421" textAnchor="middle">one permission model</text><text x="530" y="421" textAnchor="end" fill="#a7b6ba">pointers, not pixels</text></g>
    </g>

    
    <path className={at(reveal, 1)} id="pCell" d="M538,281 C 560,281 566,262 596,262" fill="none" stroke="#ff3621" strokeWidth="2.2" strokeOpacity=".85"/>

    
    <g className={at(reveal, 1, "reveal r3 node")} data-target="file">
      <rect className="box" x="598" y="150" width="270" height="290" rx="16" fill="url(#fileCard)" stroke="#ff3621" strokeWidth="2" filter="url(#shd4)"/>
      <rect x="598" y="150" width="270" height="290" rx="16" fill="none" stroke="#ff3621" strokeOpacity=".35" strokeWidth="7" filter="url(#glow4)"/>
      <text x="620" y="184" fontSize="24" fontWeight="800" fill="#ff3621" letterSpacing="1">FILE</text>
      <rect x="690" y="168" width="44" height="18" rx="9" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".8"/><text x="712" y="181" fontSize="13" fill="#ff8a73" textAnchor="middle" letterSpacing=".8">BETA</text>
      <text x="846" y="181" fontSize="13" fill="#a7b6ba" textAnchor="end">DBR 18 LTS and above</text>
      <text x="620" y="203" fontSize="13.5" fill="#d9c7c2">a lightweight, governed pointer to a file</text>
      <g fontFamily="ui-monospace,Menlo,monospace" fontSize="13.5">
        <g fill="#ff8a73"><text x="620" y="232">uri</text><text x="620" y="256">offset</text><text x="620" y="280">size</text><text x="620" y="304">content_type</text><text x="620" y="328">checksum</text></g>
        <g fill="#f9f7f4" textAnchor="end"><text x="848" y="232">/Volumes/…/naip_2024.tif</text><text x="848" y="256">NULL</text><text x="848" y="280">≈160 MB</text><text x="848" y="304">image/tiff</text><text x="848" y="328">ETAG:9f3c…</text></g>
      </g>
      <path d="M620,344 H848" stroke="#ff8a73" strokeOpacity=".35"/>
      <image className="dark-only" href={logos.geobrixReverse} x="616" y="345" width="54" height="26" role="img" aria-label="GeoBrix logo"/><image className="light-only" href={logos.geobrix} x="616" y="345" width="54" height="26" role="img" aria-label="GeoBrix logo"/><text x="674" y="364" fontSize="14" fill="#f9f7f4" fontWeight="600">adds a read window to the FILE</text>
      <g fontFamily="ui-monospace,Menlo,monospace" fontSize="13.5"><text x="620" y="388" fill="#f9f7f4">window</text><text x="848" y="388" fill="#f9f7f4" textAnchor="end">0,0,512,512</text></g>
      <text x="620" y="422" fontSize="14" fill="#f9f7f4" fontWeight="700">≈100 bytes per row</text>
      
    </g>

    
    <g fill="none" strokeWidth="2">
      <path className={at(reveal, 1)} id="pVirt" d="M870,240 C 885,240 888,220 904,220" stroke="#98c9b8" strokeOpacity=".8"/>
      <path className={at(reveal, 1)} id="pMat" d="M870,360 C 885,360 888,378 904,378" stroke="#ff8a73" strokeOpacity=".8"/>
    </g>

    
    <g className={at(reveal, 1, "reveal r4")}>
      <g className="node"><rect className="box" x="906" y="150" width="284" height="132" rx="14" fill="rgba(152,201,184,.06)" stroke="#98c9b8" strokeWidth="1.6" strokeDasharray="6 5"/>
        <rect x="924" y="164" width="96" height="20" rx="10" fill="#98c9b8"/><text x="972" y="178" fontSize="13.5" fontWeight="800" fill="#0f1e24" textAnchor="middle" letterSpacing=".6">VIRTUAL</text>
        <text x="1172" y="178" fontSize="13" fill="#a7b6ba" textAnchor="end">Python functions</text>
        <text x="924" y="208" fontSize="18.5" fontWeight="800" fill="#98c9b8">≈100 B / row</text>
        <text x="924" y="226" fontSize="13.5" fill="#cfe0e6">1,400–5,000× smaller than materialized</text>
        <text x="924" y="246" fontSize="13.5" fill="#a7b6ba">· pixels read lazily, one window at a time</text>
        <text x="924" y="262" fontSize="13.5" fill="#a7b6ba">· clip / transform / mosaic stay virtual</text></g>
      <g fontSize="13" fill="#f9f7f4">
        <rect x="934" y="288" width="104" height="20" rx="10" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6"/><text x="986" y="302" textAnchor="middle">materialize ↓</text>
        <rect x="1056" y="288" width="116" height="20" rx="10" fill="#0f1e24" stroke="#98c9b8" strokeOpacity=".6"/><text x="1114" y="302" textAnchor="middle">↑ virtualize_dir</text>
      </g>
      <g className="node"><rect className="box" x="906" y="314" width="284" height="126" rx="14" fill="rgba(255,138,115,.07)" stroke="#ff8a73" strokeWidth="1.6"/>
        <rect x="924" y="328" width="124" height="20" rx="10" fill="#ff8a73"/><text x="986" y="342" fontSize="13.5" fontWeight="800" fill="#0f1e24" textAnchor="middle" letterSpacing=".6">MATERIALIZED</text>
        <text x="1172" y="342" fontSize="13" fill="#a7b6ba" textAnchor="end">any function</text>
        <text x="924" y="372" fontSize="18.5" fontWeight="800" fill="#ff8a73">&lt;actual bytes&gt; / row</text>
        <text x="924" y="392" fontSize="13.5" fill="#a7b6ba">· decoded pixels, e.g. 148–527 KB at 512²</text>
        <text x="924" y="408" fontSize="13.5" fill="#a7b6ba">· needed by the JVM engine</text>
        <text x="924" y="424" fontSize="13.5" fill="#a7b6ba">· a write is a materialization boundary</text></g>
    </g>

    
    <g className="reveal r1">
      <rect x="50" y="490" width="1140" height="112" rx="16" fill="url(#storeG)" stroke="#9fc3d6" strokeOpacity=".45" strokeWidth="1.3"/>
      <path d="M620,502 V590" stroke="#9fc3d6" strokeOpacity=".3" strokeDasharray="4 5"/>
      <text x="72" y="516" fontSize="16" fontWeight="700" fill="#f9f7f4">FILE MANAGED</text><text x="176" y="516" fontSize="13.5" fill="#a7b6ba">· files ingested into managed storage</text>
      <text x="642" y="516" fontSize="16" fontWeight="700" fill="#f9f7f4">FILE EXTERNAL</text><text x="748" y="516" fontSize="13.5" fill="#a7b6ba">· references files already in volumes</text>
      <g fontFamily="ui-monospace,Menlo,monospace" fontSize="13" fill="#cfe0e6">
        <g transform="translate(300,536)"><path d="M0,0 h22 l8,8 v30 h-30 z" fill="#0f1e24" stroke="#9fc3d6" strokeWidth="1.3"/><text x="40" y="18">naip_2022.tif</text><text x="40" y="32" fill="#86999f">COG</text></g>
        <g transform="translate(440,536)"><path d="M0,0 h22 l8,8 v30 h-30 z" fill="#0f1e24" stroke="#ff8a73" strokeWidth="1.6"/><text x="40" y="18" fill="#fff">naip_2024.tif</text><text x="40" y="32" fill="#86999f">COG</text></g>
        <g transform="translate(700,536)"><path d="M0,0 h22 l8,8 v30 h-30 z" fill="#0f1e24" stroke="#9fc3d6" strokeWidth="1.3"/><text x="40" y="18">dem.tif</text><text x="40" y="32" fill="#86999f">GeoTIFF</text></g>
        <g transform="translate(860,536)"><path d="M0,0 h22 l8,8 v30 h-30 z" fill="#0f1e24" stroke="#9fc3d6" strokeWidth="1.3"/><text x="40" y="18">nlcd_2025.tif</text><text x="40" y="32" fill="#86999f">GeoTIFF</text></g>
        <g transform="translate(72,536)"><text y="18" fill="#a7b6ba" fontFamily="-apple-system,system-ui,sans-serif" fontSize="13.5">Unity Catalog</text><text y="33" fill="#a7b6ba" fontFamily="-apple-system,system-ui,sans-serif" fontSize="13.5">Volumes</text></g>
      </g>
      <text x="1170" y="590" fontSize="13" fill="#86999f" textAnchor="end">governed by Unity Catalog, at the file</text>
    </g>

    
    <g fill="none" strokeLinecap="round">
      <path d="M455,288 V440" stroke="#ff3621" strokeOpacity=".0" strokeWidth="0"/>
      <path id="pRefB" d="M455,442 C 456,470 454,500 455,534" stroke="url(#refG)" strokeWidth="2.2" strokeDasharray="4 5"/>
      <path className={at(reveal, 1)} id="pRead" d="M462,534 C 463,500 461,470 462,442" stroke="none"/>
    </g>
    <g className={at(reveal, 1, "reveal r3")}>
      <g fontSize="13.5">
        <rect x="478" y="450" width="236" height="26" rx="13" fill="rgba(255,54,33,.14)" stroke="#ff3621" strokeWidth="1.4"/>
        <text x="494" y="467" fill="#ffd2c9"><tspan fontWeight="800" fill="#ff8a73">range / stream</tspan>  selective bytes</text>
        <rect x="724" y="450" width="222" height="26" rx="13" fill="#0f1e24" stroke="#9fc3d6" strokeOpacity=".6"/>
        <text x="740" y="467" fill="#cfe0e6"><tspan fontWeight="800" fill="#9fc3d6">FUSE</tspan>  path-based, lazy access</text>
      </g>
    </g>

    
    <g className="particles">
      <circle className={at(reveal, 1)} r="4" fill="#ffd2c9" filter="url(#glow4)"><animateMotion dur="1.6s" repeatCount="indefinite"><mpath href="#pRead"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="3.2" fill="#ffd2c9"><animateMotion dur="1.6s" begin=".8s" repeatCount="indefinite"><mpath href="#pRead"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="3.6" fill="#fff"><animateMotion dur="1.4s" repeatCount="indefinite"><mpath href="#pCell"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="3.4" fill="#c4e4d8"><animateMotion dur="1.2s" repeatCount="indefinite"><mpath href="#pVirt"/></animateMotion></circle>
      <circle className={at(reveal, 1)} r="3.4" fill="#ffd2c9"><animateMotion dur="1.2s" begin=".6s" repeatCount="indefinite"><mpath href="#pMat"/></animateMotion></circle>
    </g>

    <text x="620" y="628" fontSize="16.5" fill="#a7b6ba" textAnchor="middle">Govern the file, carry the reference, read the window  ·  <tspan fill="#ff8a73" fontWeight="600">rasters as first-class lakehouse data</tspan></text>
  
      </svg>
      <Legend items={LEGEND} end="Figures: GeoBrix virtual-tiles docs and the Databricks FILE type docs" />
    </>
  );
}
