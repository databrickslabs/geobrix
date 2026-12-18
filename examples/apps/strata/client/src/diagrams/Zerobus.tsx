import { type DiagramProps, at, Legend } from "./util";

const TITLE = "From a sensor into Delta, and onto the map";
const DESC =
  "A gauge sends readings to Zerobus Ingest, which writes them straight into a Unity Catalog Delta table with no message bus to run. The payload lands in a VARIANT column. A streaming pipeline builds a GEOMETRY from it downstream and keeps the latest reading per gauge, which lights the gauges on the map.";

const LEGEND = [
  { cls: "sw-gold", text: "readings" },
  { cls: "sw-coral", text: "Databricks" },
  { cls: "sw-teal", text: "on the map" },
];

const DOTS: [number, number, string][] = [
  [1010, 262, ""],
  [1062, 306, "p2"],
  [1118, 252, "p3"],
  [1148, 330, ""],
  [1034, 352, "p2"],
];

export function Zerobus({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 520" role="img" aria-labelledby="dg-zerobus-t dg-zerobus-d">
        <title id="dg-zerobus-t">{TITLE}</title>
        <desc id="dg-zerobus-d">{DESC}</desc>
        <defs>
          <radialGradient id="gZb" cx="50%" cy="50%" r="55%">
            <stop offset="0" stopColor="#ff3621" stopOpacity=".1" />
            <stop offset="1" stopColor="#ff3621" stopOpacity="0" />
          </radialGradient>
          <linearGradient id="tileZb" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0" stopColor="#1f3841" />
            <stop offset="1" stopColor="#16282f" />
          </linearGradient>
          <linearGradient id="flowZb" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0" stopColor="#e8c46a" />
            <stop offset=".55" stopColor="#ff8a73" />
            <stop offset="1" stopColor="#ff3621" />
          </linearGradient>
          <linearGradient id="mapZb" x1="0" y1="0" x2="1" y2="1">
            <stop offset="0" stopColor="#173039" />
            <stop offset="1" stopColor="#12252c" />
          </linearGradient>
          <filter id="shdZb" x="-10%" y="-10%" width="120%" height="140%">
            <feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35" />
          </filter>
          <filter id="glowZb" x="-400%" y="-400%" width="900%" height="900%">
            <feGaussianBlur stdDeviation="6" result="b" />
            <feMerge>
              <feMergeNode in="b" />
              <feMergeNode in="SourceGraphic" />
            </feMerge>
          </filter>
          <pattern id="gratZb" width="62" height="62" patternUnits="userSpaceOnUse">
            <path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55" />
          </pattern>
          <pattern id="gridZb" width="22" height="22" patternUnits="userSpaceOnUse">
            <path d="M22 0H0V22" fill="none" stroke="#2b4650" strokeWidth=".7" />
          </pattern>
        </defs>
        <rect width="1240" height="520" fill="url(#gratZb)" opacity=".45" />
        <rect width="1240" height="520" fill="url(#gZb)" />

        {/* stage 0: sensor and Zerobus */}
        <g className="reveal r1">
          <text data-keep="1" x="40" y="52" fontSize="14" fill="#86999f" letterSpacing="1.6">IN THE FIELD</text>
          <g className="node">
            <rect className="box" x="40" y="72" width="230" height="200" rx="14" fill="url(#tileZb)" stroke="#e8c46a" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shdZb)" />
            <g transform="translate(76,128)">
              <circle r="4" fill="#e8c46a" />
              <path d="M-10,-8a14,14 0 0,0 0,16M10,-8a14,14 0 0,1 0,16M-16,-13a22,22 0 0,0 0,26M16,-13a22,22 0 0,1 0,26" fill="none" stroke="#e8c46a" strokeWidth="1.5" />
            </g>
            <text data-keep="1" x="116" y="124" fontSize="16" fontWeight="700" fill="#f9f7f4">Gauge</text>
            <text data-keep="1" x="116" y="142" fontSize="14" fill="#a7b6ba">sends readings</text>
            <rect x="58" y="164" width="194" height="94" rx="8" fill="#0f1e24" stroke="#2b4650" />
            <g className="mono" fontSize="13" fill="#f3d98f">
              <text data-keep="1" x="68" y="184">{'{ "gauge_id": "…",'}</text>
              <text x="68" y="203">{'  "ts": "…",'}</text>
              <text x="68" y="222">{'  "value": 3.2,'}</text>
              <text data-keep="1" x="68" y="241">{'  "unit": "ft" }'}</text>
            </g>
          </g>
          <path id="pZbA" className="draw" pathLength="1" d="M274,156 C 292,148 318,164 336,156" fill="none" stroke="url(#flowZb)" strokeWidth="5" strokeLinecap="round" />
          <g className="node">
            <rect className="box" x="340" y="72" width="250" height="170" rx="16" fill="url(#tileZb)" stroke="#ff8a73" strokeWidth="1.7" filter="url(#shdZb)" />
            <text data-keep="1" x="360" y="108" fontSize="18.5" fontWeight="800" fill="#f9f7f4">Zerobus Ingest</text>
            <text data-keep="1" x="360" y="128" fontSize="14" fill="#ff8a73">writes straight into Delta tables</text>
            <text data-keep="1" x="360" y="150" fontSize="14" fill="#a7b6ba">no message bus to run</text>
            <g fontSize="13.5" fill="#f9f7f4">
              <rect x="360" y="172" width="64" height="22" rx="11" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6" />
              <text data-keep="1" x="392" y="187" textAnchor="middle">SDK</text>
              <rect x="432" y="172" width="64" height="22" rx="11" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6" />
              <text data-keep="1" x="464" y="187" textAnchor="middle">REST</text>
              <rect x="360" y="202" width="200" height="22" rx="11" fill="#0f1e24" stroke="#ff8a73" strokeOpacity=".6" />
              <text data-keep="1" x="460" y="217" textAnchor="middle">service-principal OAuth</text>
            </g>
          </g>
        </g>

        {/* stage 1: the Delta table */}
        <g className={at(reveal, 1)}>
          <path id="pZbB" className="draw" pathLength="1" d="M594,156 C 608,148 634,164 650,156" fill="none" stroke="url(#flowZb)" strokeWidth="5" strokeLinecap="round" />
        </g>
        <g className={at(reveal, 1, "reveal r1")}>
          <g className="node">
            <rect className="box" x="654" y="72" width="270" height="278" rx="16" fill="url(#tileZb)" stroke="#9fc3d6" strokeOpacity=".6" strokeWidth="1.4" filter="url(#shdZb)" />
            <text data-keep="1" x="674" y="102" fontSize="16.5" fontWeight="700" fill="#f9f7f4">Delta table</text>
            <text data-keep="1" x="790" y="102" fontSize="14" fill="#a7b6ba">· Unity Catalog</text>
            <rect x="654" y="118" width="270" height="26" fill="#0f1e24" />
            <g className="mono" fontSize="13.5" fill="#a7b6ba">
              <text data-keep="1" x="674" y="136">ts</text>
              <text data-keep="1" x="760" y="136" fill="#ff8a73" fontWeight="700">payload  VARIANT</text>
            </g>
            <g className="mono" fontSize="13" fill="#cfe0e6">
              <text data-keep="1" x="674" y="176">10:00</text>
              <text data-keep="1" x="674" y="216">10:15</text>
              <text data-keep="1" x="674" y="256">10:30</text>
            </g>
            <rect x="750" y="150" width="162" height="124" rx="10" fill="rgba(255,54,33,.07)" stroke="#ff3621" strokeWidth="1.6" />
            <g className="mono" fontSize="13" fill="#ffd2c9">
              <text data-keep="1" x="762" y="170">{'{"gauge_id":"…",'}</text>
              <text x="762" y="189">{' "value": 3.2 }'}</text>
              <text data-keep="1" x="762" y="216" fill="#a7b6ba">{"{…}"}</text>
              <text data-keep="1" x="762" y="256" fill="#a7b6ba">{"{…}"}</text>
            </g>
            <path d="M664,196 H914 M664,236 H914" stroke="#2b4650" strokeWidth="1" />
            <rect x="662" y="280" width="254" height="58" rx="8" fill="#0f1e24" stroke="#2b4650" />
            <g className="mono" fontSize="14" fill="#f3d98f">
              <text data-keep="1" x="670" y="302">SELECT payload:value::double</text>
              <text data-keep="1" x="670" y="326">FROM telemetry_raw</text>
            </g>
          </g>
          <text data-keep="1" x="789" y="374" fontSize="14" fill="#a7b6ba" textAnchor="middle">semi-structured, queried in place</text>
        </g>

        {/* stage 2: streaming silver and the map */}
        <g className={at(reveal, 2)}>
          <path id="pZbC" className="draw" pathLength="1" d="M928,156 C 942,148 958,164 972,156" fill="none" stroke="url(#flowZb)" strokeWidth="5" strokeLinecap="round" />
        </g>
        <g className={at(reveal, 2, "reveal r1")}>
          <g className="node">
            <rect className="box" x="976" y="72" width="248" height="84" rx="14" fill="url(#tileZb)" stroke="#ff8a73" strokeWidth="1.6" filter="url(#shdZb)" />
            <text data-keep="1" x="994" y="102" fontSize="15.5" fontWeight="700" fill="#f9f7f4">Streaming silver</text>
            <text x="994" y="122" fontSize="13.5" fill="#ff8a73">builds GEOMETRY downstream</text>
            <text data-keep="1" x="994" y="140" fontSize="13.5" fill="#a7b6ba">latest reading per gauge</text>
          </g>
          <path d="M1093,156 V176" stroke="#a7b6ba" strokeWidth="1.6" fill="none" />
          <g className="node">
            <rect className="box" x="976" y="180" width="234" height="206" rx="14" fill="url(#tileZb)" stroke="#98c9b8" strokeOpacity=".7" strokeWidth="1.4" filter="url(#shdZb)" />
            <rect x="988" y="192" width="210" height="182" rx="8" fill="url(#mapZb)" />
            <rect x="988" y="192" width="210" height="182" rx="8" fill="url(#gridZb)" opacity=".8" />
            <path d="M990,330 C 1030,300 1060,340 1100,304 S 1170,270 1196,286" fill="none" stroke="#9fc3d6" strokeOpacity=".5" strokeWidth="1.5" />
            {DOTS.map(([x, y, p]) => (
              <g key={`${x}${y}`} transform={`translate(${x},${y})`}>
                <circle className={`pulse ${p}`} r="11" fill="#98c9b8" opacity=".35" />
                <circle r="4.5" fill="#98c9b8" />
              </g>
            ))}
          </g>
          <text data-keep="1" x="1093" y="410" fontSize="14" fill="#a7b6ba" textAnchor="middle">each reading lights its gauge</text>
        </g>

        <g className="particles">
          <circle r="4.5" fill="#f3d98f"><animateMotion dur="1.2s" repeatCount="indefinite"><mpath href="#pZbA" /></animateMotion></circle>
          <circle className={at(reveal, 1)} r="4.5" fill="#ffd2c9"><animateMotion dur="1.2s" repeatCount="indefinite"><mpath href="#pZbB" /></animateMotion></circle>
          <circle className={at(reveal, 2)} r="4.5" fill="#ffd2c9"><animateMotion dur="1.2s" repeatCount="indefinite"><mpath href="#pZbC" /></animateMotion></circle>
        </g>

        <text x="620" y="490" fontSize="16.5" fill="#a7b6ba" textAnchor="middle">
          Push it · keep the payload as it arrived · <tspan fill="#ff8a73" fontWeight="600">no new system to add</tspan>
        </text>
      </svg>
      <Legend items={LEGEND} />
    </>
  );
}
