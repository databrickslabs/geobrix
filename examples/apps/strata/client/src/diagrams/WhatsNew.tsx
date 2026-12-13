import { type DiagramProps, at } from "./util";
import { AVAILABLE, PREVIEW, type NewItem } from "./whatsNewItems";

const TITLE = "What is new for spatial data on Databricks";
const DESC = "Two columns. Available now: the GEOMETRY type, ST and H3 functions, Parquet read and write of the native types, Delta and Iceberg v3 columns, Zerobus Ingest, and Lakebase with PostGIS. In preview: the GEOGRAPHY type, Lakehouse//RT and the FILE type.";

// Drawn for the projector on a 1240 x 510 canvas, words of 14 units and more. Each card links to the page that says it.
function Card({ item, x, y, w, h, tone }: { item: NewItem; x: number; y: number; w: number; h: number; tone: string }) {
  const badge = Math.max(70, item.status.length * 8.6 + 22);
  return (
    <a href={item.source} target="_blank" rel="noopener noreferrer">
      <g className="node">
        <rect className="box" x={x} y={y} width={w} height={h} rx="14" fill="url(#tileNew)" stroke={tone} strokeOpacity=".75" strokeWidth="1.5" filter="url(#shdNew)" />
        <text data-keep="1" x={x + 18} y={y + 28} fontSize="18" fontWeight="700" fill="#f9f7f4">{item.name}</text>
        <rect x={x + w - badge - 14} y={y + 11} width={badge} height="24" rx="12" fill="none" stroke={tone} strokeOpacity=".8" />
        <text data-keep="1" x={x + w - badge / 2 - 14} y={y + 28} fontSize="14" fill={tone} textAnchor="middle">{item.status}</text>
        <text data-keep="1" x={x + 18} y={y + h - 14} fontSize="14.5" fill="#a7b6ba">{item.what}</text>
      </g>
    </a>
  );
}

export function WhatsNew({ reveal }: DiagramProps) {
  return (
    <svg viewBox="0 0 1240 510" role="group" aria-labelledby="dg-new-t dg-new-d">
      <title id="dg-new-t">{TITLE}</title>
      <desc id="dg-new-d">{DESC}</desc>
      <defs>
        <linearGradient id="tileNew" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841" /><stop offset="1" stopColor="#16282f" /></linearGradient>
        <filter id="shdNew" x="-10%" y="-10%" width="120%" height="140%"><feDropShadow dx="0" dy="6" stdDeviation="8" floodColor="#000" floodOpacity=".35" /></filter>
        <pattern id="gratNew" width="62" height="62" patternUnits="userSpaceOnUse"><path d="M62 0H0V62" fill="none" stroke="#2b4650" strokeWidth=".6" opacity=".55" /></pattern>
      </defs>
      <rect width="1240" height="510" fill="url(#gratNew)" opacity=".45" />
      <g className="reveal r1">
        <text data-keep="1" x="24" y="34" fontSize="15" fill="#86999f" letterSpacing="1.6">AVAILABLE NOW</text>
        {AVAILABLE.map((it, i) => (
          <Card key={it.name} item={it} x={20} y={48 + i * 76} w={590} h={68} tone="#98c9b8" />
        ))}
      </g>
      <g className={at(reveal, 1, "reveal r2")}>
        <text data-keep="1" x="650" y="34" fontSize="15" fill="#86999f" letterSpacing="1.6">IN PREVIEW</text>
        {PREVIEW.map((it, i) => (
          <Card key={it.name} item={it} x={640} y={48 + i * 76} w={580} h={68} tone="#ff8a73" />
        ))}
      </g>
    </svg>
  );
}
