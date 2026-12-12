// The smallest text a diagram may show: 13 px rendered at 1280 wide, 16 px at 1920 (a projector reads the room, not the page).
// The drawings are laid out in a 1240-wide box and shown at whatever scale the stage allows, so a 10 unit label can come out at 8 px.
// This lifts every label to the floor, and where the larger words no longer fit beside each other it cuts the least important of the
// two (the smaller, then the later one in the drawing) until none touches another. What is cut is detail; every node keeps its name.

export const FLOOR_AT_1280 = 13;
export const FLOOR_AT_1920 = 16;

/** The floor for a stage this wide, in rendered px: 13 at 1280 and under, 16 at 1920 and over, in between on a line. */
export function floorFor(width: number): number {
  const t = Math.min(1, Math.max(0, (width - 1280) / 640));
  return Math.round((FLOOR_AT_1280 + t * (FLOOR_AT_1920 - FLOOR_AT_1280)) * 10) / 10;
}

interface Item {
  el: SVGTextElement;
  /** How much the word matters: a bold label (a name) over a plain one (a detail), then the larger drawn size. */
  size: number;
  order: number;
  r: DOMRect;
}

const overlaps = (a: DOMRect, b: DOMRect, pad = 1): boolean => a.left < b.right + pad && b.left < a.right + pad && a.top < b.bottom + pad && b.top < a.bottom + pad;

/** The texts of the drawing that show: not in a stage that has not come yet (`.gone`), not cut, and with a box. */
function visibleTexts(svg: SVGSVGElement): SVGTextElement[] {
  return [...svg.querySelectorAll<SVGTextElement>("text")].filter((t) => !t.closest(".gone, defs, clipPath") && t.getAttribute("data-cut") !== "1");
}

/** Puts a drawing back as drawn, and lifts its text to `floor` px; returns how many texts were cut to make room. */
export function fitText(svg: SVGSVGElement, floor: number): { cut: number; lifted: number } {
  for (const t of svg.querySelectorAll<SVGElement>("[data-cut]")) {
    t.removeAttribute("data-cut");
    t.style.display = "";
  }
  for (const t of svg.querySelectorAll<SVGTextElement>("text")) if (t.dataset.fs0) t.style.fontSize = "";
  // (No layout, no fit: a test renderer has no screen.)
  const ctm = typeof svg.getScreenCTM === "function" ? svg.getScreenCTM() : null;
  if (!ctm || ctm.a <= 0) return { cut: 0, lifted: 0 };
  const scale = ctm.a;
  let lifted = 0;
  const texts = [...svg.querySelectorAll<SVGTextElement>("text")];
  for (const t of texts) {
    if (t.dataset.fs0) continue;
    const cs = getComputedStyle(t);
    t.dataset.fs0 = String(parseFloat(cs.fontSize) || 10);
    t.dataset.rank = String((Number(cs.fontWeight) >= 600 ? 100 : 0) + (parseFloat(cs.fontSize) || 10) + (t.hasAttribute("data-keep") ? 1000 : 0));
  }
  for (const t of texts) {
    if (t.closest(".gone")) continue;
    const want = floor / scale;
    if (Number(t.dataset.fs0) < want) {
      t.style.fontSize = `${want}px`;
      lifted++;
    }
  }
  let cut = 0;
  const cutBoxes: DOMRect[] = [];
  const hide = (el: SVGElement, r?: DOMRect) => {
    if (r) cutBoxes.push(r);
    el.setAttribute("data-cut", "1");
    el.style.display = "none";
  };
  // The cards and pills of the drawing: a word that no longer fits the one it sits in is cut, not left hanging out of it.
  const holders = [...svg.querySelectorAll<SVGRectElement>("rect")]
    .filter((r) => !r.closest(".gone, defs, clipPath, pattern, mask"))
    .map((el) => ({ el, r: el.getBoundingClientRect() }))
    .filter((o) => o.r.width > 20 * scale && o.r.height > 10 * scale && o.r.width < 420 * scale && o.r.height < 260 * scale);
  const holderOf = (r: DOMRect) => {
    const cx = r.left + 3;
    const cy = r.top + r.height / 2;
    return holders.filter((h) => h.el.style.display !== "none" && cx >= h.r.left && cx <= h.r.right && cy >= h.r.top && cy <= h.r.bottom).sort((a, b) => a.r.width * a.r.height - b.r.width * b.r.height)[0];
  };
  for (let guard = 0; guard < 400; guard++) {
    const items: Item[] = visibleTexts(svg).map((el, order) => ({ el, order, size: Number(el.dataset.rank), r: el.getBoundingClientRect() })).filter((i) => i.r.width > 0);
    let victim: Item | null = null;
    outer: for (let i = 0; i < items.length; i++) {
      for (let j = i + 1; j < items.length; j++) {
        if (!overlaps(items[i].r, items[j].r)) continue;
        // The smaller drawn text goes; at the same size, the later one.
        const [a, b] = items[i].size < items[j].size || (items[i].size === items[j].size && items[i].order > items[j].order) ? [items[i], items[j]] : [items[j], items[i]];
        void b;
        victim = a;
        break outer;
      }
    }
    if (!victim) {
      for (const i of items) {
        const h = holderOf(i.r);
        if (h && (i.r.right > h.r.right + 1.5 || i.r.bottom > h.r.bottom + 1.5)) {
          victim = i;
          break;
        }
      }
    }
    if (!victim) break;
    hide(victim.el, victim.r);
    cut++;
  }
  // A pill whose only words were cut goes with them.
  const left = visibleTexts(svg).map((t) => t.getBoundingClientRect());
  for (const h of holders) {
    const inside = (r: DOMRect) => r.left + r.width / 2 >= h.r.left && r.left + r.width / 2 <= h.r.right && r.top + r.height / 2 >= h.r.top && r.top + r.height / 2 <= h.r.bottom;
    if (cutBoxes.some(inside) && !left.some(inside)) hide(h.el);
  }
  return { cut, lifted };
}
