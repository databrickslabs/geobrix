import { type DiagramProps, at, Legend } from "./util";

const TITLE = "How the levels of detail were made";
const DESC =
  "Triage checks the largest geometry of every line and polygon layer against 50,000 vertices. Only one geometry is over it, the BLM surface of New Mexico, 229,791 vertices of the federal land layer. The other layers stay whole: the next largest are 42,387 vertices, the watersheds at 27,940, and seven more layers at 1,848 or fewer. GeoBrix subdivides the one polygon into 1,028 parts of at most 256 vertices. Native ST_SIMPLIFY then makes a coarser copy for each of four bands of zoom levels, and the highest band keeps the original. The pieces become a vector tile pyramid, written to a tile table keyed by tile id and to a single PMTiles archive.";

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

/** The largest geometry of each layer left whole, against the 50,000 line (Strata's registry: vertices_max per asset). */
const LEFT_WHOLE: { name: string; value: string; n: number }[] = [
  { name: "Federal land, NM · the other 64", value: "42,387", n: 42387 },
  { name: "Watershed boundaries", value: "27,940", n: 27940 },
  { name: "7 other layers, each", value: "≤ 1,848", n: 1848 },
];
/** Drawing units per vertex: the 50,000 line sits 360 units right of the bars' start. */
const BAR = 360 / 50000;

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

        {/* stage 0: the polygon, and the triage of every layer */}
        <g className="reveal r1">
          <text data-keep="1" x="40" y="52" fontSize="14" fill="#86999f" letterSpacing="1.6">1 · TRIAGE</text>
          <g transform="translate(180,150) scale(.6)">
            <polygon points={poly(FULL)} fill="rgba(200,182,226,.10)" stroke="#c8b6e2" strokeWidth="2.2" strokeLinejoin="round" />
            <g fill="#c8b6e2" opacity=".85">
              {FULL.map(([x, y], i) => (
                <circle key={i} cx={x} cy={y} r="2.8" />
              ))}
            </g>
          </g>
          <text data-keep="1" x="180" y="244" fontSize="16.5" fontWeight="700" fill="#f9f7f4" textAnchor="middle">One polygon, every vertex</text>
          <text data-keep="1" x="180" y="264" fontSize="13.5" fill="#a7b6ba" textAnchor="middle">the registry counts vertices per asset</text>
          <rect x="70" y="276" width="220" height="24" rx="12" fill="#0f1e24" stroke="#c8b6e2" strokeOpacity=".7" />
          <text data-keep="1" x="180" y="292" fontSize="13.5" fill="#cfe0e6" textAnchor="middle">over the threshold → subdivide</text>

          <g className="node" data-target="per-dataset">
            <rect x="30" y="326" width="700" height="122" rx="14" fill="url(#tileLod)" stroke="#c8b6e2" strokeOpacity=".6" strokeWidth="1.4" filter="url(#shdLod)" />
            <text data-keep="1" x="56" y="352" fontSize="14" fill="#86999f" letterSpacing="1.6">LEFT WHOLE · LARGEST GEOMETRY OF EACH LAYER</text>
            <text data-keep="1" x="716" y="352" fontSize="14" fill="#ff8a73" textAnchor="end">50,000 line</text>
            {LEFT_WHOLE.map((r, i) => (
              <g key={r.name}>
                <text data-keep="1" x="56" y={380 + i * 24} fontSize="14" fill="#cfe0e6">{r.name}</text>
                <text data-keep="1" x="320" y={380 + i * 24} fontSize="14" fontWeight="700" fill="#f9f7f4" textAnchor="end">{r.value}</text>
                <rect x="334" y={369 + i * 24} width={Math.max(3, r.n * BAR)} height="12" rx="3" fill="#98c9b8" fillOpacity=".55" stroke="#98c9b8" strokeWidth="1" />
              </g>
            ))}
            <path d={`M${334 + 50000 * BAR},360 V436`} stroke="#ff8a73" strokeWidth="1.8" strokeDasharray="5 4" fill="none" />
          </g>
        </g>

        {/* stage 1: subdivide */}
        <g className={at(reveal, 1)}>
          <path id="pLodA" className="draw" pathLength="1" d="M310,150 C 336,138 364,162 392,150" fill="none" stroke="url(#flowLod)" strokeWidth="5" strokeLinecap="round" />
        </g>
        <g className={at(reveal, 1, "reveal r1")}>
          <text data-keep="1" x="420" y="52" fontSize="14" fill="#86999f" letterSpacing="1.6">2 · SUBDIVIDE</text>
          <g transform="translate(540,150) scale(.54)">
            <g clipPath="url(#clipLodShape)">
              {CELLS.map(({ i, j }) => (
                <rect key={`${i}${j}`} x={-120 + i * 80} y={-120 + j * 80} width="80" height="80" fill={TINTS[(i + j) % 3]} fillOpacity=".32" stroke="#2b4650" strokeWidth="2" />
              ))}
            </g>
            <polygon points={poly(FULL)} fill="none" stroke="#98c9b8" strokeWidth="1.2" strokeLinejoin="round" />
          </g>
          <g className="node" data-target="subdivide-gain">
            <rect className="box" x="430" y="232" width="220" height="74" rx="12" fill="url(#tileLod)" stroke="#98c9b8" strokeWidth="1.5" filter="url(#shdLod)" />
            <g className="mono">
              <text data-keep="1" x="446" y="256" fontSize="15.5" fontWeight="700" fill="#f9f7f4">gbx_st_subdivide</text>
            </g>
            <text x="446" y="277" fontSize="13.5" fill="#a7b6ba">parts with a vertex cap</text>
            <text data-keep="1" x="446" y="296" fontSize="13" fill="#86999f">where the product stops</text>
          </g>
          <g className="node" data-target="why-numbers">
            <rect className="box" x="30" y="456" width="700" height="52" rx="14" fill="url(#tileLod)" stroke="#98c9b8" strokeWidth="1.5" filter="url(#shdLod)" />
            <text data-keep="1" x="56" y="478" fontSize="14.5" fontWeight="700" fill="#f9f7f4">Subdivided · Federal land, New Mexico (PAD-US)</text>
            <text data-keep="1" x="56" y="498" fontSize="14" fill="#cfe0e6">1 of 65 geometries · 229,791 vertices → 1,028 parts ≤ 256</text>
          </g>
        </g>

        {/* stage 2: levels of detail, then the pyramid */}
        <g className={at(reveal, 2)}>
          <path id="pLodB" className="draw" pathLength="1" d="M662,150 C 686,138 708,162 732,150" fill="none" stroke="url(#flowLod)" strokeWidth="5" strokeLinecap="round" />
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
              <text y="82" fontSize="13" fill="#a7b6ba" textAnchor="middle">{b.note}</text>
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
            <rect className="box" x="760" y="378" width="196" height="76" rx="12" fill="url(#tileLod)" stroke="#98c9b8" strokeWidth="1.5" filter="url(#shdLod)" />
            <g className="mono">
              <text data-keep="1" x="776" y="401" fontSize="14.5" fontWeight="700" fill="#f9f7f4">gbx_tiles_write</text>
            </g>
            <text data-keep="1" x="776" y="421" fontSize="13.5" fill="#a7b6ba">a tile table, keyed by tile_id</text>
            <text x="776" y="441" fontSize="13" fill="#86999f">served by any engine</text>
          </g>
          <g className="node">
            <rect className="box" x="964" y="378" width="196" height="76" rx="12" fill="url(#tileLod)" stroke="#98c9b8" strokeWidth="1.5" filter="url(#shdLod)" />
            <g className="mono">
              <text data-keep="1" x="980" y="401" fontSize="14.5" fontWeight="700" fill="#f9f7f4">gbx_tiles_to_pmtiles</text>
            </g>
            <text data-keep="1" x="980" y="421" fontSize="13.5" fill="#a7b6ba">one archive on a Volume</text>
            <text x="980" y="441" fontSize="13" fill="#86999f">range reads, no server</text>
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

        <text x="960" y="486" fontSize="16.5" fill="#a7b6ba" textAnchor="middle">Few vertices where you are zoomed out</text>
        <text x="960" y="508" fontSize="16.5" fontWeight="600" fill="#ff8a73" textAnchor="middle">full detail where you are close</text>
      </svg>
      <Legend items={LEGEND} />
    </>
  );
}
