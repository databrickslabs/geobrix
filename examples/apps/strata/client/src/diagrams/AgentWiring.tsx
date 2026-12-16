import { type DiagramProps, at, Legend } from "./util";
import { logos } from "./logos";
import breadthJson from "../generated/breadth.json";

/**
 * The numbers the drawing states, counted from the sources when the app is built (scripts/extract_sources.mjs `breadthOf`): the GeoBrix
 * functions that install as Unity Catalog functions, how many of them are raster, and the functions of Strata's Genie space. A test ties
 * what is drawn to the manifest and the space, so none of them is typed here.
 */
export const BREADTH = breadthJson as { uc_functions: number; uc_raster: number; strata_functions: number; gbx_attached: number };
/** The column comments the Genie space reads over the typed tables (the figure the agent step's card states). */
export const COMMENTS = 121;

const TITLE = "Wire in any agent";
const DESC = `Wire in any agent. Built in Strata, running in this demo: the Agent panel of the app asks the Genie Agent through the Genie Agents conversation API, shows the answer with its SQL, and draws the places of the answer as a layer on the map. The Genie Agent reads Unity Catalog: typed tables, ${COMMENTS} column comments and ${BREADTH.strata_functions} Strata functions attached to it, which call ${BREADTH.gbx_attached} GeoBrix raster functions, all under the grants of the app's service principal. The Strata function aoi_raster_stats runs GeoBrix raster functions in Unity Catalog, on a SQL warehouse. ${BREADTH.uc_functions} GeoBrix functions install as Unity Catalog functions, ${BREADTH.uc_raster} of them raster, and your own Unity Catalog functions register beside them. Available on Databricks, not wired in this demo, framed by Unity Gateway with its Unity Catalog permissions, guardrails and routing: managed MCP servers (Genie One and Databricks SQL; the managed SQL server was checked and answers), your own agent orchestrating several agents, a custom MCP server on Databricks Apps that exposes Strata routes as map tools, external MCP servers, and Unity Gateway models with routing and guardrails.`;

const LEGEND = [
  { cls: "sw-lilac", text: "running in this demo" },
  { cls: "sw-dotted", text: "available on Databricks, not wired here" },
];

const LILAC = "#c8b6e2";
const TEAL = "#98c9b8";
const GOLD = "#e8c46a";
const CORAL = "#ff8a73";
const BLUE = "#9fc3d6";

/** A ring with a tick: the node is built in Strata. */
function Tick({ x, y, color }: { x: number; y: number; color: string }) {
  return (
    <g fill="none" stroke={color} strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round">
      <circle cx={x} cy={y} r="10" fill="#0f1e24" />
      <path d={`M${x - 4.5},${y + 0.5} l3.2,3.2 l6,-6.4`} />
    </g>
  );
}

interface Dotted {
  target: string;
  x: number;
  y: number;
  w: number;
  title: string;
  lines: string[];
  /** A small badge at the foot of the card (the managed SQL server was checked). */
  badge?: string;
}

const H = 112;
const DOTTED: Dotted[] = [
  { target: "mcp-managed", x: 486, y: 108, w: 346, title: "Managed MCP servers", lines: ["Genie One · Databricks SQL", "the same tables, any MCP client"], badge: "checked available" },
  { target: "mcp-custom", x: 848, y: 108, w: 356, title: "Custom MCP server", lines: ["on Databricks Apps", "Strata routes as map tools"] },
  { target: "agent-orchestrator", x: 486, y: 234, w: 346, title: "Your own agent", lines: ["orchestrates several agents", "Genie plus a lease-contract assistant"] },
  { target: "mcp-external", x: 848, y: 234, w: 356, title: "External MCP servers", lines: ["a ticketing or chat tool", "to hand a result off"] },
  { target: "gateway-models", x: 486, y: 360, w: 718, title: "Unity Gateway models", lines: ["routing and guardrails on the model behind the agent"] },
];

export function AgentWiring({ reveal }: DiagramProps) {
  return (
    <>
      <svg viewBox="0 0 1240 550" role="img" aria-labelledby="dg-agentw-t dg-agentw-d">
        <title id="dg-agentw-t">{TITLE}</title>
        <desc id="dg-agentw-d">{DESC}</desc>
        <defs>
          <radialGradient id="gAw" cx="30%" cy="45%" r="55%">
            <stop offset="0" stopColor="#c8b6e2" stopOpacity=".1" />
            <stop offset="1" stopColor="#c8b6e2" stopOpacity="0" />
          </radialGradient>
          <linearGradient id="tileAw" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0" stopColor="#1f3841" />
            <stop offset="1" stopColor="#16282f" />
          </linearGradient>
          <filter id="shdAw" x="-10%" y="-10%" width="120%" height="140%">
            <feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35" />
          </filter>
          <marker id="ahAw" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto">
            <path d="M0,0 L10,5 L0,10 z" fill="#a7b6ba" />
          </marker>
          <pattern id="gratAw" width="62" height="62" patternUnits="userSpaceOnUse">
            <path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55" />
          </pattern>
        </defs>
        <rect width="1240" height="550" fill="url(#gratAw)" opacity=".45" />
        <rect width="1240" height="550" fill="url(#gAw)" />

        {/* stage 0: built in Strata, top to bottom */}
        <g className="reveal r1">
          <text data-keep="1" x="20" y="30" fontSize="14" fill="#86999f" letterSpacing="1.4">BUILT IN STRATA</text>

          <g className="node">
            <rect className="box" x="20" y="44" width="420" height="58" rx="12" fill="url(#tileAw)" stroke={CORAL} strokeWidth="1.5" filter="url(#shdAw)" />
            <Tick x={42} y={65} color={CORAL} />
            <text data-keep="1" x="62" y="71" fontSize="17" fontWeight="700" fill="#f9f7f4">Agent panel</text>
            <text x="36" y="91" fontSize="14" fill="#a7b6ba">the app: ask, read the answer, its SQL and its map</text>
          </g>
          <path d="M230,104 V112" stroke="#a7b6ba" strokeOpacity=".8" strokeWidth="1.6" markerEnd="url(#ahAw)" fill="none" />

          <g className="node" data-target="genie-agent">
            <rect className="box" x="20" y="114" width="420" height="58" rx="12" fill="url(#tileAw)" stroke={LILAC} strokeWidth="1.5" filter="url(#shdAw)" />
            <Tick x={42} y={135} color={LILAC} />
            <text data-keep="1" x="62" y="141" fontSize="17" fontWeight="700" fill="#f9f7f4">Genie Agent</text>
            <text x="36" y="161" fontSize="14" fill="#a7b6ba">Genie Agents conversation API</text>
          </g>
          <path d="M230,174 V182" stroke="#a7b6ba" strokeOpacity=".8" strokeWidth="1.6" markerEnd="url(#ahAw)" fill="none" />

          <g className="node">
            <rect className="box" x="20" y="186" width="420" height="116" rx="12" fill="url(#tileAw)" stroke={BLUE} strokeWidth="1.5" filter="url(#shdAw)" />
            <Tick x={42} y={208} color={BLUE} />
            <text data-keep="1" x="62" y="214" fontSize="17" fontWeight="700" fill="#f9f7f4">Unity Catalog</text>
            <text data-keep="1" x="36" y="238" fontSize="14.5" fill="#cfe0e6">{`typed tables · ${COMMENTS} column comments`}</text>
            <text data-keep="1" x="36" y="258" fontSize="14.5" fill="#cfe0e6">{`${BREADTH.strata_functions} Strata functions attached, calling ${BREADTH.gbx_attached} GeoBrix`}</text>
            <rect x="36" y="268" width="262" height="26" rx="13" fill="#0f1e24" stroke={BLUE} strokeOpacity=".7" />
            <text data-keep="1" x="167" y="286" fontSize="14" fill="#f9f7f4" textAnchor="middle">grants to the app's service principal</text>
          </g>
          <path d="M230,304 V312" stroke="#a7b6ba" strokeOpacity=".8" strokeWidth="1.6" markerEnd="url(#ahAw)" fill="none" />

          <g className="node" data-target="gbx-raster">
            <rect className="box" x="20" y="314" width="420" height="100" rx="12" fill="url(#tileAw)" stroke={TEAL} strokeWidth="1.5" filter="url(#shdAw)" />
            <Tick x={42} y={336} color={TEAL} />
            <image href={logos.geobrixMark} x="58" y="324" width="24" height="24" role="img" aria-label="GeoBrix mark" />
            <text data-keep="1" x="90" y="342" fontSize="17" fontWeight="700" fill="#f9f7f4">GeoBrix raster functions</text>
            <g className="mono">
              <text data-keep="1" x="36" y="366" fontSize="13.5" fill="#cfe0e6">aoi_raster_stats runs gbx_rst_fromfile,</text>
              <text data-keep="1" x="36" y="384" fontSize="13.5" fill="#cfe0e6">gbx_rst_histogram, gbx_rst_stats_partial,</text>
              <text data-keep="1" x="36" y="402" fontSize="13.5" fill="#cfe0e6">gbx_rst_pixelwidth, gbx_rst_pixelheight</text>
            </g>
          </g>
          <path d="M230,416 V424" stroke="#a7b6ba" strokeOpacity=".8" strokeWidth="1.6" markerEnd="url(#ahAw)" fill="none" />

          <g className="node">
            <rect className="box" x="20" y="426" width="420" height="58" rx="12" fill="url(#tileAw)" stroke={GOLD} strokeWidth="1.5" filter="url(#shdAw)" />
            <Tick x={42} y={447} color={GOLD} />
            <text data-keep="1" x="62" y="453" fontSize="17" fontWeight="700" fill="#f9f7f4">SQL warehouse</text>
            <text x="36" y="473" fontSize="14" fill="#a7b6ba">runs the SQL the Agent writes</text>
          </g>
        </g>

        {/* stage 1: the breadth of GeoBrix as Unity Catalog functions */}
        <g className={at(reveal, 1, "reveal r2")}>
          <rect x="20" y="498" width="1200" height="40" rx="12" fill="rgba(152,201,184,.08)" stroke={TEAL} strokeOpacity=".7" strokeWidth="1.3" />
          <image href={logos.geobrixMark} x="34" y="505" width="26" height="26" role="img" aria-label="GeoBrix mark" />
          <text data-keep="1" x="72" y="523" fontSize="16.5" fill="#f9f7f4" fontWeight="600">
            <tspan fill={TEAL} fontWeight="800">{BREADTH.uc_functions}</tspan>
            <tspan>{" GeoBrix functions install as UC functions, "}</tspan>
            <tspan fill={TEAL} fontWeight="800">{BREADTH.uc_raster}</tspan>
            <tspan>{" of them raster, and your own UC functions register beside them"}</tspan>
          </text>
        </g>

        {/* stage 2: what Databricks offers around it, not wired here */}
        <g className={at(reveal, 2, "reveal r3")}>
          <text data-keep="1" x="470" y="30" fontSize="14" fill="#86999f" letterSpacing="1.4">ON DATABRICKS · NOT WIRED HERE</text>
          <path d="M470,143 H446" stroke={LILAC} strokeOpacity=".8" strokeWidth="2" strokeDasharray="2 6" strokeLinecap="round" markerEnd="url(#ahAw)" fill="none" />
          <path d="M470,244 H446" stroke={LILAC} strokeOpacity=".8" strokeWidth="2" strokeDasharray="2 6" strokeLinecap="round" markerEnd="url(#ahAw)" fill="none" />
          <rect x="470" y="44" width="750" height="440" rx="18" fill="rgba(200,182,226,.10)" stroke={LILAC} strokeOpacity=".7" strokeWidth="1.5" strokeDasharray="2 7" strokeLinecap="round" />
          <text data-keep="1" x="490" y="72" fontSize="17" fontWeight="700" fill="#f9f7f4">UNITY GATEWAY</text>
          <text data-keep="1" x="1204" y="72" fontSize="14" fill="#d9c7c2" textAnchor="end">UC permissions · guardrails · routing</text>
          <text data-keep="1" x="490" y="92" fontSize="14" fill="#a7b6ba">models · agents · MCP servers · tools · skills</text>
          {DOTTED.map((d) => (
            <g key={d.target} className="node" data-target={d.target}>
              <rect className="box" x={d.x} y={d.y} width={d.w} height={H} rx="12" fill="url(#tileAw)" stroke={LILAC} strokeOpacity=".85" strokeWidth="1.6" strokeDasharray="2 6" strokeLinecap="round" filter="url(#shdAw)" />
              <text data-keep="1" x={d.x + 18} y={d.y + 28} fontSize="17" fontWeight="700" fill="#f9f7f4">{d.title}</text>
              {d.lines.map((l, i) => (
                <text key={l} data-keep={i === 0 ? "1" : undefined} x={d.x + 18} y={d.y + 50 + i * 19} fontSize="14" fill={i === 0 ? "#cfe0e6" : "#a7b6ba"}>
                  {l}
                </text>
              ))}
              {d.badge && (
                <g>
                  <rect x={d.x + 18} y={d.y + 82} width="150" height="22" rx="11" fill="#0f1e24" stroke={TEAL} strokeOpacity=".8" />
                  <text data-keep="1" x={d.x + 93} y={d.y + 97.5} fontSize="14" fill={TEAL} textAnchor="middle">
                    {d.badge}
                  </text>
                </g>
              )}
            </g>
          ))}
        </g>
      </svg>
      <Legend items={LEGEND} />
    </>
  );
}
