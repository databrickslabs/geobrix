import { type DiagramProps, at, Legend } from "./util";

const TITLE = "How the levels of detail were made";
const DESC =
  "One polygon with a very high vertex count is found by triage. GeoBrix subdivides it into pieces with a bounded vertex count. Native ST_SIMPLIFY then makes a coarser copy for each of four bands of zoom levels, and the highest band keeps the original. The pieces become a vector tile pyramid, written to a tile table keyed by tile id and to a single PMTiles archive.";

type Pt = [number, number];

/** A jagged, closed outline with n vertices around the origin. Fixed, so every render matches. */
function outline(n: number): Pt[] {
  const pts: Pt[] = [];
  for (let i = 0; i < n; i++) {
    const a = (2 * Math.PI * i) / n;
    const jitter = (((i * 7919) % 13) / 13 - 0.5) * 12;
    const r = 100 + 14 * Math.sin(3 * a + 1) + 9 * Math.sin(5 * a) + jitter;
    pts.push([r * Math.cos(a), r * Math.sin(a)]);
  }
  return pts;
}

const every = (pts: Pt[], k: number): Pt[] => pts.filter((_, i) => i % k === 0);
const poly = (pts: Pt[]): string => pts.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(" ");

const FULL = outline(120);
const BANDS: { zoom: string; pts: Pt[]; note: string }[] = [
  { zoom: "z ≤ 7", pts: every(FULL, 24), note: "coarsest" },
  { zoom: "z 8–10", pts: every(FULL, 12), note: "coarse" },
  { zoom: "z 11–13", pts: every(FULL, 5), note: "fine" },
  { zoom: "z 14+", pts: FULL, note: "the original" },
];
const CELLS = [0, 1, 2].flatMap((i) => [0, 1, 2].map((j) => ({ i, j })));
const TINTS = ["#98c9b8", "#e8c46a", "#9fc3d6"];

const LEGEND = [
  { cls: "sw-lilac", text: "the polygon" },
  { cls: "sw-teal", text: "GeoBrix" },
  { cls: "sw-coral", text: "Databricks" },
];

export function Lod({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 520" role="img" aria-labelledby="dg-lod-t dg-lod-d">
        <title id="dg-lod-t">{TITLE}</title>
        <desc id="dg-lod-d">{DESC}</desc>
        <defs>
          <radialGradient id="gLod" cx="50%" cy="50%" r="55%">
            <stop offset="0" stopColor="#ff3621" stopOpacity=".1" />
            <stop offset="1" stopColor="#ff3621" stopOpacity="0" />
          </radialGradient>
          <linearGradient id="tileLod" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0" stopColor="#1f3841" />
            <stop offset="1" stopColor="#16282f" />
          </linearGradient>
          <linearGradient id="flowLod" x1="0" y1="0" x2="1" y2="0">
            <stop offset="0" stopColor="#c8b6e2" />
            <stop offset=".55" stopColor="#ff8a73" />
            <stop offset="1" stopColor="#ff3621" />
          </linearGradient>
          <filter id="shdLod" x="-10%" y="-10%" width="120%" height="140%">
            <feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35" />
          </filter>
          <filter id="glowLod" x="-400%" y="-400%" width="900%" height="900%">
            <feGaussianBlur stdDeviation="6" result="b" />
            <feMerge>
              <feMergeNode in="b" />
              <feMergeNode in="SourceGraphic" />
            </feMerge>
          </filter>
          <clipPath id="clipLodShape">
            <polygon points={poly(FULL)} />
          </clipPath>
          <pattern id="gratLod" width="62" height="62" patternUnits="userSpaceOnUse">
            <path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55" />
          </pattern>
        </defs>
        <rect width="1240" height="520" fill="url(#gratLod)" opacity=".45" />
        <rect width="1240" height="520" fill="url(#gLod)" />

        {/* stage 0: the polygon and its triage */}
        <g className="reveal r1">
          <text data-keep="1" x="40" y="52" fontSize="14" fill="#86999f" letterSpacing="1.6">1 · TRIAGE</text>
          <g transform="translate(180,236)">
            <polygon points={poly(FULL)} fill="rgba(200,182,226,.10)" stroke="#c8b6e2" strokeWidth="1.4" strokeLinejoin="round" />
            <g fill="#c8b6e2" opacity=".85">
              {FULL.map(([x, y], i) => (
                <circle key={i} cx={x} cy={y} r="1.7" />
              ))}
            </g>
          </g>
          <text data-keep="1" x="180" y="378" fontSize="16.5" fontWeight="700" fill="#f9f7f4" textAnchor="middle">One polygon, every vertex</text>
          <text data-keep="1" x="180" y="396" fontSize="13.5" fill="#a7b6ba" textAnchor="middle">the registry counts vertices per asset</text>
          <rect x="70" y="414" width="220" height="24" rx="12" fill="#0f1e24" stroke="#c8b6e2" strokeOpacity=".7" />
          <text data-keep="1" x="180" y="430" fontSize="13.5" fill="#cfe0e6" textAnchor="middle">over the threshold → subdivide</text>
        </g>

        {/* stage 1: subdivide */}
        <g className={at(reveal, 1)}>
          <path id="pLodA" className="draw" pathLength="1" d="M310,236 C 336,224 364,248 392,236" fill="none" stroke="url(#flowLod)" strokeWidth="5" strokeLinecap="round" />
        </g>
        <g className={at(reveal, 1, "reveal r1")}>
          <text data-keep="1" x="420" y="52" fontSize="14" fill="#86999f" letterSpacing="1.6">2 · SUBDIVIDE</text>
          <g transform="translate(540,236) scale(.9)">
            <g clipPath="url(#clipLodShape)">
              {CELLS.map(({ i, j }) => (
                <rect key={`${i}${j}`} x={-120 + i * 80} y={-120 + j * 80} width="80" height="80" fill={TINTS[(i + j) % 3]} fillOpacity=".32" stroke="#2b4650" strokeWidth="2" />
              ))}
            </g>
            <polygon points={poly(FULL)} fill="none" stroke="#98c9b8" strokeWidth="1.2" strokeLinejoin="round" />
          </g>
          <g className="node">
            <rect className="box" x="430" y="352" width="220" height="64" rx="12" fill="url(#tileLod)" stroke="#98c9b8" strokeWidth="1.5" filter="url(#shdLod)" />
            <g className="mono">
              <text data-keep="1" x="446" y="376" fontSize="15.5" fontWeight="700" fill="#f9f7f4">gbx_st_subdivide</text>
            </g>
            <text x="446" y="395" fontSize="13.5" fill="#a7b6ba">pieces with a bounded vertex count</text>
            <text data-keep="1" x="446" y="408" fontSize="13" fill="#86999f">where the product stops</text>
          </g>
        </g>

        {/* stage 2: levels of detail, then the pyramid */}
        <g className={at(reveal, 2)}>
          <path id="pLodB" className="draw" pathLength="1" d="M662,236 C 686,224 708,248 732,236" fill="none" stroke="url(#flowLod)" strokeWidth="5" strokeLinecap="round" />
        </g>
        <g className={at(reveal, 2, "reveal r1")}>
          <text data-keep="1" x="760" y="52" fontSize="14" fill="#86999f" letterSpacing="1.6">3 · ONE COPY PER BAND OF ZOOMS</text>
          {BANDS.map((b, i) => (
            <g key={b.zoom} transform={`translate(${790 + i * 115},140)`}>
              <polygon points={poly(b.pts)} transform="scale(.36)" fill="rgba(200,182,226,.10)" stroke="#c8b6e2" strokeWidth="2.8" strokeLinejoin="round" />
              {b.pts.length <= 30 && (
                <g fill="#c8b6e2" transform="scale(.36)">
                  {b.pts.map(([x, y], k) => (
                    <circle key={k} cx={x} cy={y} r="4" />
                  ))}
                </g>
              )}
              <text data-keep="1" y="62" fontSize="15.5" fontWeight="700" fill="#f9f7f4" textAnchor="middle">{b.zoom}</text>
              <text y="78" fontSize="13" fill="#a7b6ba" textAnchor="middle">{b.note}</text>
            </g>
          ))}
          <g className="mono">
            <text data-keep="1" x="960" y="256" fontSize="14" fill="#ff8a73" textAnchor="middle">st_simplify, with a tolerance per band</text>
          </g>

          <path d="M960,268 V292" stroke="#a7b6ba" strokeWidth="1.6" fill="none" />
          <g className="node">
            <rect className="box" x="760" y="296" width="400" height="56" rx="12" fill="url(#tileLod)" stroke="#98c9b8" strokeWidth="1.5" filter="url(#shdLod)" />
            <g className="mono">
              <text data-keep="1" x="776" y="320" fontSize="15.5" fontWeight="700" fill="#f9f7f4">gbx_st_asmvt_pyramid</text>
            </g>
            <text x="776" y="339" fontSize="13.5" fill="#a7b6ba">vector tiles for every zoom, from the right copy</text>
          </g>
          <path d="M860,352 V374 M1060,352 V374" stroke="#a7b6ba" strokeWidth="1.6" fill="none" />
          <g className="node">
            <rect className="box" x="760" y="378" width="196" height="64" rx="12" fill="url(#tileLod)" stroke="#98c9b8" strokeWidth="1.5" filter="url(#shdLod)" />
            <g className="mono">
              <text data-keep="1" x="776" y="402" fontSize="14.5" fontWeight="700" fill="#f9f7f4">gbx_tiles_write</text>
            </g>
            <text data-keep="1" x="776" y="420" fontSize="13.5" fill="#a7b6ba">a tile table, keyed by tile_id</text>
            <text x="776" y="434" fontSize="13" fill="#86999f">served by any engine</text>
          </g>
          <g className="node">
            <rect className="box" x="964" y="378" width="196" height="64" rx="12" fill="url(#tileLod)" stroke="#98c9b8" strokeWidth="1.5" filter="url(#shdLod)" />
            <g className="mono">
              <text data-keep="1" x="980" y="402" fontSize="14.5" fontWeight="700" fill="#f9f7f4">gbx_tiles_to_pmtiles</text>
            </g>
            <text data-keep="1" x="980" y="420" fontSize="13.5" fill="#a7b6ba">one archive on a Volume</text>
            <text x="980" y="434" fontSize="13" fill="#86999f">range reads, no server</text>
          </g>
        </g>

        <g className="particles">
          <circle className={at(reveal, 1)} r="4.5" fill="#fff" filter="url(#glowLod)">
            <animateMotion dur="1.2s" repeatCount="indefinite"><mpath href="#pLodA" /></animateMotion>
          </circle>
          <circle className={at(reveal, 2)} r="4.5" fill="#fff" filter="url(#glowLod)">
            <animateMotion dur="1.2s" repeatCount="indefinite"><mpath href="#pLodB" /></animateMotion>
          </circle>
        </g>

        <text x="620" y="490" fontSize="16.5" fill="#a7b6ba" textAnchor="middle">
          Few vertices where you are zoomed out · <tspan fill="#ff8a73" fontWeight="600">full detail where you are close</tspan>
        </text>
      </svg>
      <Legend items={LEGEND} />
    </>
  );
}
