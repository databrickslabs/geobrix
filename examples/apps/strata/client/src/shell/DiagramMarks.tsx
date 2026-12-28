import { useCallback, useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { fitText, floorFor } from "../diagrams/fitText";
import { HoodMark, useHood } from "./hood";

interface Placed {
  id: string;
  left: number;
  top: number;
}

const MARK = 24;
/**
 * The least height a node may have and still get its marker. The marker sits on the node's top right corner and reaches 12 px down, so a node a little
 * shorter than the marker still shows its whole face; a row of a drawing a laptop scales down (the function lines of the serving schema are 22 px high at
 * 1280 wide) must not lose the marker that is its way in by keyboard.
 */
const MARK_MIN_HEIGHT = 18;

/**
 * The body of an architecture step: the diagram, and over it a marker on the top right corner of each node that has a drawer entry. A node is any element
 * of the drawing with `data-target="<id>"`. Clicking the node opens its entry too; the marker is the way by keyboard. A node not
 * revealed yet has no marker, and the markers follow the drawing as it scales.
 */
export function DiagramMarks({ reveal, built = false, children }: { reveal: number; built?: boolean; children: ReactNode }) {
  const hood = useHood();
  const ref = useRef<HTMLDivElement>(null);
  const [placed, setPlaced] = useState<Placed[]>([]);

  // The text of the drawing is at least the floor, whatever scale the stage shows it at (see fitText).
  const fit = useCallback(() => {
    const svg = ref.current?.querySelector<SVGSVGElement>(":scope > svg");
    if (!svg) return;
    const { cut } = fitText(svg, floorFor(window.innerWidth));
    svg.dataset.cut = String(cut);
  }, []);

  const measure = useCallback(() => {
    const body = ref.current;
    if (!body) return;
    fit();
    const box = body.getBoundingClientRect();
    const next: Placed[] = [];
    for (const el of body.querySelectorAll<Element>("[data-target]")) {
      const id = el.getAttribute("data-target") ?? "";
      if (!hood.has(id)) {
        el.removeAttribute("data-hood");
        continue;
      }
      if (el.closest(".gone")) continue;
      const r = el.getBoundingClientRect();
      if (r.width < MARK || r.height < MARK_MIN_HEIGHT) continue;
      el.setAttribute("data-hood", "1");
      next.push({ id, left: Math.round(r.right - box.left - MARK / 2 - 2), top: Math.round(r.top - box.top - MARK / 2) });
    }
    setPlaced((prev) => (prev.length === next.length && prev.every((p, i) => p.id === next[i].id && p.left === next[i].left && p.top === next[i].top) ? prev : next));
  }, [hood, fit]);

  useLayoutEffect(() => {
    measure();
  }, [measure, reveal, built]);

  useEffect(() => {
    const body = ref.current;
    if (!body) return;
    const ro = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(() => measure());
    ro?.observe(body);
    // A node that has just appeared is still sliding in for a moment: place its marker again when it has settled.
    const t = window.setTimeout(measure, 1800);
    return () => {
      ro?.disconnect();
      window.clearTimeout(t);
    };
  }, [measure, reveal, built]);

  return (
    <div
      ref={ref}
      className="dg-body"
      data-reveal={reveal}
      onClick={(e) => {
        const id = (e.target as Element).closest?.("[data-target]")?.getAttribute("data-target");
        if (id && hood.has(id)) hood.open(id);
      }}
    >
      {children}
      <div className="hood-layer">
        {placed.map((p) => (
          <HoodMark key={p.id} id={p.id} className="is-diagram" style={{ left: p.left, top: p.top }} />
        ))}
      </div>
    </div>
  );
}
