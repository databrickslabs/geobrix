import { type DiagramProps, Legend } from "./util";

const TITLE = "What would it take for your data";
const DESC = "What would it take for your data? Three cards. Your formats: shapefiles, GeoJSON, GeoPackage, FileGDB, GeoTIFF and others land in one governed place. Your asset classes: wells, imagery and gauges each become typed columns, side by side. Your first question: which wells sit on slopes over 10 percent, answered from governed spatial tables with ST and H3 functions.";

const LEGEND = [
        { cls: "sw-blue", text: "your formats" },
        { cls: "sw-teal", text: "your asset classes" },
        { cls: "sw-lilac", text: "your first question" },
];

/** One reveal: all three cards show at once. */
export function WhatWouldItTake(_props: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 560" role="img" aria-labelledby="dg-next-t dg-next-d">
        <title id="dg-next-t">{TITLE}</title>
        <desc id="dg-next-d">{DESC}</desc>

    <defs>
      <radialGradient id="g15a" cx="15%" cy="80%" r="45%"><stop offset="0" stopColor="#98c9b8" stopOpacity=".12"/><stop offset="1" stopColor="#98c9b8" stopOpacity="0"/></radialGradient>
      <radialGradient id="g15b" cx="85%" cy="20%" r="50%"><stop offset="0" stopColor="#ff3621" stopOpacity=".13"/><stop offset=".6" stopColor="#ff3621" stopOpacity=".03"/><stop offset="1" stopColor="#ff3621" stopOpacity="0"/></radialGradient>
      <linearGradient id="card15" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841"/><stop offset="1" stopColor="#16282f"/></linearGradient>
      <filter id="dglow15" x="-400%" y="-400%" width="900%" height="900%"><feGaussianBlur stdDeviation="4" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>
      <filter id="shd15" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35"/></filter>
      <pattern id="grat15" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55"/></pattern>
      <clipPath id="cc150"><rect x="20" y="20" width="374" height="500" rx="14"/></clipPath><clipPath id="cc151"><rect x="433" y="20" width="374" height="500" rx="14"/></clipPath><clipPath id="cc152"><rect x="846" y="20" width="374" height="500" rx="14"/></clipPath>
    </defs>

    
    <rect width="1240" height="560" fill="url(#grat15)" opacity=".45"/>
    <rect width="1240" height="560" fill="url(#g15a)"/><rect width="1240" height="560" fill="url(#g15b)"/>

    
    <g className="reveal r1">
      <rect x="20" y="20" width="374" height="500" rx="14" fill="url(#card15)" stroke="#9fc3d6" strokeOpacity=".55" strokeWidth="1.3" filter="url(#shd15)"/><rect x="20" y="20" width="374" height="4" fill="#9fc3d6" clipPath="url(#cc150)"/>
      <text data-keep="1" x="40" y="74" fontSize="34" fontWeight="800" fill="#9fc3d6">01</text>
      <text data-keep="1" x="374" y="52" fontSize="13" letterSpacing="1.3" fill="#86999f" textAnchor="end">FIRST</text>
      <text data-keep="1" x="40" y="112" fontSize="22" fontWeight="700" fill="#f9f7f4">Your formats</text>
      <text data-keep="1" x="40" y="144" fontSize="17.5" fill="#cfd8dc"><tspan>Which </tspan><tspan fontWeight="700" fill="#ff8a73">formats</tspan><tspan> do you hold today?</tspan></text><text x="40" y="164" fontSize="17.5" fill="#cfd8dc"><tspan>Each is read as it is published.</tspan></text>
      <rect x="36" y="236" width="342" height="268" rx="12" fill="rgba(15,30,36,.35)" stroke="#2b4650"/><text data-keep="1" x="207" y="262" fontSize="13" letterSpacing=".5" fill="#9fc3d6" textAnchor="middle">WHAT YOU HOLD TODAY</text><g className="mono" fontSize="14" fill="#cfe0e6" textAnchor="middle"><g transform="translate(50,280)"><rect width="148" height="26" rx="8" fill="#0f1e24" stroke="#2b4650"/><text data-keep="1" x="74" y="17">Shapefile</text></g><g transform="translate(216,280)"><rect width="148" height="26" rx="8" fill="#0f1e24" stroke="#2b4650"/><text data-keep="1" x="74" y="17">GeoJSON</text></g><g transform="translate(50,314)"><rect width="148" height="26" rx="8" fill="#0f1e24" stroke="#2b4650"/><text data-keep="1" x="74" y="17">GeoPackage</text></g><g transform="translate(216,314)"><rect width="148" height="26" rx="8" fill="#0f1e24" stroke="#2b4650"/><text data-keep="1" x="74" y="17">FileGDB</text></g><g transform="translate(50,348)"><rect width="148" height="26" rx="8" fill="#0f1e24" stroke="#2b4650"/><text data-keep="1" x="74" y="17">GeoTIFF · COG</text></g><g transform="translate(216,348)"><rect width="148" height="26" rx="8" fill="#0f1e24" stroke="#2b4650"/><text data-keep="1" x="74" y="17">NetCDF</text></g><g transform="translate(50,382)"><rect width="148" height="26" rx="8" fill="#0f1e24" stroke="#2b4650"/><text data-keep="1" x="74" y="17">LiDAR · LAZ</text></g><g transform="translate(216,382)"><rect width="148" height="26" rx="8" fill="#0f1e24" stroke="#2b4650"/><text data-keep="1" x="74" y="17">PMTiles</text></g></g><path d="M117,384 V424 M297,384 V424" stroke="#9fc3d6" strokeOpacity=".45" strokeDasharray="3 3"/>
    <g className="reveal r3">
      <rect x="50" y="420" width="314" height="88" rx="10" fill="#9fc3d6" fillOpacity=".1" stroke="#9fc3d6" strokeOpacity=".8"/>
      <text data-keep="1" x="66" y="446" fontSize="13.5" letterSpacing="1.4" fontWeight="700" fill="#9fc3d6">UNIFIED FOUNDATION</text>
      <text data-keep="1" x="66" y="470" fontSize="16.5" fontWeight="700" fill="#f9f7f4">Lakehouse · one governed copy</text>
      <text data-keep="1" x="66" y="494" fontSize="14" fill="#a7b6ba">Unity Catalog</text>
    </g>
    </g>

    
    <g className="reveal r2">
      <rect x="433" y="20" width="374" height="500" rx="14" fill="url(#card15)" stroke="#98c9b8" strokeOpacity=".55" strokeWidth="1.3" filter="url(#shd15)"/><rect x="433" y="20" width="374" height="4" fill="#98c9b8" clipPath="url(#cc151)"/>
      <text data-keep="1" x="453" y="74" fontSize="34" fontWeight="800" fill="#98c9b8">02</text>
      <text data-keep="1" x="787" y="52" fontSize="13" letterSpacing="1.3" fill="#86999f" textAnchor="end">SECOND</text>
      <text data-keep="1" x="453" y="112" fontSize="22" fontWeight="700" fill="#f9f7f4">Your asset classes</text>
      <text data-keep="1" x="453" y="144" fontSize="17.5" fill="#cfd8dc"><tspan>Wells, imagery, gauges: each </tspan><tspan fontWeight="700" fill="#ff8a73">asset class</tspan></text><text x="453" y="164" fontSize="17.5" fill="#cfd8dc"><tspan>becomes typed columns next to the rest.</tspan></text>
      <rect x="449" y="236" width="342" height="268" rx="12" fill="rgba(15,30,36,.35)" stroke="#2b4650"/><text data-keep="1" x="463" y="262" fontSize="13" letterSpacing="1.3" fill="#86999f">TODAY</text><text data-keep="1" x="777" y="262" fontSize="13" letterSpacing="1.3" fill="#98c9b8" textAnchor="end">ONE PLACE</text><rect x="463" y="282" width="96" height="44" rx="8" fill="#0f1e24" stroke="#a7b6ba" strokeOpacity=".6" strokeDasharray="4 3"/><text data-keep="1" x="511" y="309" fontSize="14.5" fill="#a7b6ba" textAnchor="middle">Wells</text><path id="pSilo150" d="M561,304 C589,304 585,340 611,340" fill="none" stroke="#98c9b8" strokeOpacity=".5" strokeWidth="1.3"/><rect x="463" y="344" width="96" height="44" rx="8" fill="#0f1e24" stroke="#a7b6ba" strokeOpacity=".6" strokeDasharray="4 3"/><text data-keep="1" x="511" y="371" fontSize="14.5" fill="#a7b6ba" textAnchor="middle">Imagery</text><path id="pSilo151" d="M561,366 C589,366 585,368 611,368" fill="none" stroke="#98c9b8" strokeOpacity=".5" strokeWidth="1.3"/><rect x="463" y="406" width="96" height="44" rx="8" fill="#0f1e24" stroke="#a7b6ba" strokeOpacity=".6" strokeDasharray="4 3"/><text data-keep="1" x="511" y="433" fontSize="14.5" fill="#a7b6ba" textAnchor="middle">Gauges</text><path id="pSilo152" d="M561,428 C589,428 585,396 611,396" fill="none" stroke="#98c9b8" strokeOpacity=".5" strokeWidth="1.3"/><g className="reveal r3"><rect x="615" y="282" width="162" height="168" rx="8" fill="#1f3841" stroke="#98c9b8" strokeOpacity=".7"/><g className="mono"><text data-keep="1" x="639.0" y="302" fontSize="13" fontWeight="700" fill="#a7b6ba" textAnchor="middle">asset</text></g><rect x="624" y="317" width="28" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="624" y="338" width="25" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="624" y="359" width="22" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="624" y="380" width="28" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="624" y="401" width="25" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="624" y="422" width="22" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><g className="mono"><text x="677.0" y="302" fontSize="13" fontWeight="700" fill="#a7b6ba" textAnchor="middle">type</text></g><rect x="664" y="317" width="24" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="664" y="338" width="21" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="664" y="359" width="18" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="664" y="380" width="24" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="664" y="401" width="21" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="664" y="422" width="18" height="4" rx="2" fill="#a7b6ba" fillOpacity=".35"/><rect x="695" y="286" width="44" height="160" rx="5" fill="#98c9b8" fillOpacity=".1"/><g className="mono"><text data-keep="1" x="717.0" y="302" fontSize="13" fontWeight="700" fill="#98c9b8" textAnchor="middle">geom</text></g><polygon points="707,323 713,315 725,316 728,324 717,327" fill="#98c9b8" fillOpacity=".25" stroke="#98c9b8" strokeWidth="1"/><polygon points="708,345 717,336 727,344" fill="#98c9b8" fillOpacity=".25" stroke="#98c9b8" strokeWidth="1"/><polygon points="707,365 713,357 725,358 728,366 717,369" fill="#98c9b8" fillOpacity=".25" stroke="#98c9b8" strokeWidth="1"/><polygon points="708,387 717,378 727,386" fill="#98c9b8" fillOpacity=".25" stroke="#98c9b8" strokeWidth="1"/><polygon points="707,407 713,399 725,400 728,408 717,411" fill="#98c9b8" fillOpacity=".25" stroke="#98c9b8" strokeWidth="1"/><polygon points="708,429 717,420 727,428" fill="#98c9b8" fillOpacity=".25" stroke="#98c9b8" strokeWidth="1"/><rect x="739" y="286" width="34" height="160" rx="5" fill="#98c9b8" fillOpacity=".1"/><g className="mono"><text data-keep="1" x="756.0" y="302" fontSize="13" fontWeight="700" fill="#98c9b8" textAnchor="middle">h3</text></g><polygon points="750.0,320.0 753.0,315.0 759.0,315.0 762.0,320.0 759.0,325.0 753.0,325.0" fill="#98c9b8" fillOpacity=".55"/><polygon points="750.0,341.0 753.0,336.0 759.0,336.0 762.0,341.0 759.0,346.0 753.0,346.0" fill="#98c9b8" fillOpacity=".55"/><polygon points="750.0,362.0 753.0,357.0 759.0,357.0 762.0,362.0 759.0,367.0 753.0,367.0" fill="#98c9b8" fillOpacity=".55"/><polygon points="750.0,383.0 753.0,378.0 759.0,378.0 762.0,383.0 759.0,388.0 753.0,388.0" fill="#98c9b8" fillOpacity=".55"/><polygon points="750.0,404.0 753.0,399.0 759.0,399.0 762.0,404.0 759.0,409.0 753.0,409.0" fill="#98c9b8" fillOpacity=".55"/><polygon points="750.0,425.0 753.0,420.0 759.0,420.0 762.0,425.0 759.0,430.0 753.0,430.0" fill="#98c9b8" fillOpacity=".55"/><line x1="619" y1="309" x2="773" y2="309" stroke="#2b4650"/></g><g className="reveal r3">
      <text data-keep="1" x="696.0" y="472" fontSize="14.5" fontWeight="700" fill="#f9f7f4" textAnchor="middle">GEOMETRY · GEOGRAPHY · H3</text>
      <text x="696.0" y="489" fontSize="14" fill="#a7b6ba" textAnchor="middle">typed columns, side by side</text>
    </g>
    </g>

    
    <g className="reveal r3">
      <rect x="846" y="20" width="374" height="500" rx="14" fill="url(#card15)" stroke="#c8b6e2" strokeOpacity=".55" strokeWidth="1.3" filter="url(#shd15)"/><rect x="846" y="20" width="374" height="4" fill="#c8b6e2" clipPath="url(#cc152)"/>
      <text data-keep="1" x="866" y="74" fontSize="34" fontWeight="800" fill="#c8b6e2">03</text>
      <text data-keep="1" x="1200" y="52" fontSize="13" letterSpacing="1.3" fill="#86999f" textAnchor="end">THIRD</text>
      <text data-keep="1" x="866" y="112" fontSize="22" fontWeight="700" fill="#f9f7f4">Your first question</text>
      <text x="866" y="144" fontSize="17.5" fill="#cfd8dc"><tspan>Which </tspan><tspan fontWeight="700" fill="#ff8a73">question</tspan><tspan> do you want answered first,</tspan></text><text data-keep="1" x="866" y="164" fontSize="17.5" fill="#cfd8dc"><tspan>across every asset class?</tspan></text>
      <rect x="862" y="236" width="342" height="268" rx="12" fill="rgba(15,30,36,.35)" stroke="#2b4650"/><g className="reveal r2">
      <circle cx="896" cy="278" r="16" fill="#1f3841" stroke="#c8b6e2" strokeOpacity=".8"/>
      <path d="M896,267 L899,275 L907,278 L899,281 L896,289 L893,281 L885,278 L893,275 Z" fill="#c8b6e2"/>
      <rect x="922" y="258" width="266" height="40" rx="12" fill="#0f1e24" stroke="#c8b6e2" strokeOpacity=".6"/>
      <text x="936" y="283" fontSize="16" fill="#f9f7f4">“Which wells sit on slopes over 10%?”</text>
    </g><g className="reveal r3"><rect x="876" y="312" width="314" height="152" rx="10" fill="#16282f" stroke="#2b4650"/><path d="M876,352 H1190 M876,402 H1190 M876,442 H1190 M946,312 V464 M1036,312 V464 M1126,312 V464" stroke="#2b4650" strokeWidth=".8"/><path d="M946,332 C996,320 1066,342 1091,374 C1116,408 1081,440 1036,438 C988,436 968,410 958,382 C950,360 932,342 946,332 Z" fill="#ff8a73" fillOpacity=".16" stroke="#ff8a73" strokeWidth="1.4" strokeDasharray="4 3"/><circle className="pulse" cx="996" cy="364" r="9" fill="#c8b6e2" fillOpacity=".25"/><circle cx="996" cy="364" r="4" fill="#c8b6e2"/><circle className="pulse p2" cx="1046" cy="400" r="9" fill="#c8b6e2" fillOpacity=".25"/><circle cx="1046" cy="400" r="4" fill="#c8b6e2"/><circle className="pulse p3" cx="1016" cy="416" r="9" fill="#c8b6e2" fillOpacity=".25"/><circle cx="1016" cy="416" r="4" fill="#c8b6e2"/><circle cx="910" cy="422" r="3.2" fill="#a7b6ba" fillOpacity=".6"/><circle cx="1144" cy="352" r="3.2" fill="#a7b6ba" fillOpacity=".6"/><circle cx="1158" cy="432" r="3.2" fill="#a7b6ba" fillOpacity=".6"/><circle cx="916" cy="334" r="3.2" fill="#a7b6ba" fillOpacity=".6"/><circle cx="996" cy="448" r="3.2" fill="#a7b6ba" fillOpacity=".6"/><text data-keep="1" x="1180" y="454" fontSize="13" fill="#86999f" textAnchor="end">AOI polygon · well points</text></g><path id="pAsk15" d="M896,294 V352 C896,364 966,368 994,364" fill="none" stroke="#c8b6e2" strokeOpacity=".55" strokeWidth="1.3" strokeDasharray="3 3"/><g className="reveal r4">
      <text x="1033" y="486" fontSize="14" fill="#a7b6ba" textAnchor="middle">grounded in governed spatial tables: <tspan fill="#c8b6e2" fontWeight="700">ST_ · H3</tspan></text>
    </g>
    </g>

    <g className="reveal r4"><circle cx="413.5" cy="270" r="12" fill="#0f1e24" stroke="#2b4650"/><path d="M410.5,264 L416.5,270 L410.5,276" fill="none" stroke="#ff8a73" strokeWidth="1.8" strokeLinecap="round"/><circle cx="826.5" cy="270" r="12" fill="#0f1e24" stroke="#2b4650"/><path d="M823.5,264 L829.5,270 L823.5,276" fill="none" stroke="#ff8a73" strokeWidth="1.8" strokeLinecap="round"/></g>
    <g className="particles"><circle r="2.4" fill="#c4e4d8"><animateMotion dur="2.4s" begin="0.0s" repeatCount="indefinite"><mpath href="#pSilo150"/></animateMotion></circle><circle r="2.4" fill="#c4e4d8"><animateMotion dur="2.4s" begin="0.8s" repeatCount="indefinite"><mpath href="#pSilo151"/></animateMotion></circle><circle r="2.4" fill="#c4e4d8"><animateMotion dur="2.4s" begin="1.6s" repeatCount="indefinite"><mpath href="#pSilo152"/></animateMotion></circle><circle r="2.8" fill="#fff" filter="url(#dglow15)"><animateMotion dur="2.4s" repeatCount="indefinite"><mpath href="#pAsk15"/></animateMotion></circle></g>
  
      </svg>
      <Legend items={LEGEND} />
    </>
  );
}
