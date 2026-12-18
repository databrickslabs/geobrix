import type { DiagramProps } from "../diagrams/util";
import { at } from "../diagrams/util";
import { roadmapItems } from "./roadmap";

const TITLE = "What is next, by quarter";
const DESC = "Columns by quarter, each with its items. The items come from an optional private content file; without it this drawing is not in the talk.";

/** The columns by quarter. It holds no items of its own: they come from the private file the server serves. */
export function WhatsNext({ reveal }: DiagramProps) {
  const items = roadmapItems();
  const quarters = [...new Set(items.map((i) => i.quarter))];
  const w = Math.min(380, Math.floor(1200 / Math.max(1, quarters.length)) - 12);
  return (
    <svg viewBox="0 0 1240 510" role="img" aria-labelledby="dg-next-q-t dg-next-q-d">
      <title id="dg-next-q-t">{TITLE}</title>
      <desc id="dg-next-q-d">{DESC}</desc>
      <defs>
        <linearGradient id="tileNext" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stopColor="#1f3841" /><stop offset="1" stopColor="#16282f" /></linearGradient>
      </defs>
      {quarters.map((q, c) => {
        const mine = items.filter((i) => i.quarter === q);
        const x = 20 + c * (w + 12);
        return (
          <g key={q} className={at(reveal, 0, "reveal r1")}>
            <text data-keep="1" x={x + 4} y="34" fontSize="15" fill="#86999f" letterSpacing="1.6">{q}</text>
            {mine.slice(0, 5).map((it, i) => (
              <g key={it.title} className="node">
                <rect className="box" x={x} y={48 + i * 84} width={w} height="76" rx="14" fill="url(#tileNext)" stroke="#c8b6e2" strokeOpacity=".7" strokeWidth="1.4" />
                <text data-keep="1" x={x + 16} y={48 + i * 84 + 30} fontSize="17" fontWeight="700" fill="#f9f7f4">{it.title}</text>
                {it.note && <text x={x + 16} y={48 + i * 84 + 58} fontSize="14" fill="#a7b6ba">{it.note}</text>}
              </g>
            ))}
          </g>
        );
      })}
    </svg>
  );
}
