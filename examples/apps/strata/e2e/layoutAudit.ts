// A layout audit of what is on screen, read off the page: the boxes and the text of a step (or of the drawer), and whether any of it
// is on top of, touching, cut off by or sticking out of something it should not be. It is a measurement of the rendered page, so it
// needs no knowledge of a step: the same audit runs on every step, with the drawer closed and open (layout.spec.ts).
//
// What is measured
//   items     a "box" is an element that is drawn (a border, a fill, a shadow) or replaced (img, svg, canvas); a "text" is the tight
//             rectangle of the words an element owns. Anything inside an SVG drawing, a map canvas or a code block is one item (the
//             drawings have their own check, diagramText.spec.ts; code scrolls by design).
//   overlap   two items, neither inside the other, whose rectangles (cut to what their scrolling or clipping ancestors show) cross by
//             more than 2 px each way. A card on a card, words on words, words on a card they are not in.
//   touching  two siblings stacked with no gap (under 2 px) while they share more than 8 px of width: a block that sits flush on the
//             next one reads as spilling into it (the hood's function list on its facts).
//   overflow  an element that scrolls where it is not meant to (a scrollbar nobody asked for), or one that cuts its content off
//             (overflow hidden or clip with more content than room): words cut, a card cut.
//   spill     an item that reaches past the box it sits in (nearest drawn ancestor), or past the window.
//
// Anything intentional is in ALLOWED, each with its reason; the list is data, so a reader sees what the audit lets through.
import type { Page } from "@playwright/test";

export type Kind = "overlap" | "touching" | "overflow" | "spill" | "cut";

export interface Allow {
  kind: Kind | "*";
  /** A selector the first (or only) element matches or sits in. */
  a: string;
  /** For a pair: a selector the second element matches or sits in; absent, any. */
  b?: string;
  /** The element itself only, not what is inside it (a scrim over the stage, not the words on it). */
  own?: boolean;
  /** Why this one is on purpose. */
  why: string;
}

export interface Finding {
  kind: Kind;
  a: string;
  b?: string;
  detail: string;
}

export interface AuditOptions {
  /** A selector of the part of the page to audit: the app (drawer closed) or the drawer (open). */
  scope: string;
  allow: Allow[];
}

/** Measures one state of the page. Runs in the page; everything it needs is in its arguments. */
export async function audit(page: Page, o: AuditOptions): Promise<Finding[]> {
  return page.evaluate(({ scope, allow }) => {
    interface Item {
      el: Element;
      type: "box" | "text";
      r: { l: number; t: number; r: number; b: number };
      /** The part of the rectangle that shows (cut by clipping ancestors). */
      v: { l: number; t: number; r: number; b: number };
    }
    const root = document.querySelector(scope);
    if (!root) return [{ kind: "overflow", a: scope, detail: "nothing to audit: the scope is not on the page" }] as { kind: Kind; a: string; b?: string; detail: string }[];
    const out: { kind: Kind; a: string; b?: string; detail: string }[] = [];
    // Whole subtrees that are one thing to this audit.
    const OPAQUE = "svg, canvas, pre, .maplibregl-map, .maplibregl-canvas-container, .deckgl-overlay, .hood-layer, .hood-mark, script, style, noscript, .visually-hidden, [data-qa-skip]";
    const inOpaque = (el: Element) => !!el.parentElement?.closest(OPAQUE);
    const name = (el: Element): string => {
      const id = el.id ? `#${el.id}` : "";
      const cls = typeof el.className === "string" && el.className.trim() ? "." + el.className.trim().split(/\s+/).slice(0, 3).join(".") : "";
      const text = (el.textContent ?? "").trim().replace(/\s+/g, " ").slice(0, 28);
      return `${el.tagName.toLowerCase()}${id}${cls}${text && el.children.length < 3 ? ` "${text}"` : ""}`;
    };
    const matches = (el: Element, sel: string, own?: boolean) => (own ? el.matches(sel) : !!el.closest(sel));
    const allowed = (kind: string, a: Element, b?: Element) =>
      allow.some((x) => (x.kind === "*" || x.kind === kind) && ((matches(a, x.a, x.own) && (!x.b || (b && matches(b, x.b))) ) || (b && matches(b, x.a, x.own) && (!x.b || matches(a, x.b)))));
    const px = (n: number) => Math.round(n * 10) / 10;

    const shows = (el: Element) => {
      const e = el as HTMLElement;
      return e.checkVisibility ? e.checkVisibility({ checkOpacity: true, checkVisibilityCSS: true }) : true;
    };
    const clipOf = (el: Element, self = false) => {
      // What the clipping ancestors of an element let show (and, for its own words, the element itself: a line cut with an ellipsis).
      let c = { l: -Infinity, t: -Infinity, r: Infinity, b: Infinity };
      for (let p: Element | null = self ? el : el.parentElement; p; p = p.parentElement) {
        const cs = getComputedStyle(p);
        if (cs.overflowX !== "visible" || cs.overflowY !== "visible") {
          const r = p.getBoundingClientRect();
          c = { l: Math.max(c.l, cs.overflowX !== "visible" ? r.left : -Infinity), t: Math.max(c.t, cs.overflowY !== "visible" ? r.top : -Infinity), r: Math.min(c.r, cs.overflowX !== "visible" ? r.right : Infinity), b: Math.min(c.b, cs.overflowY !== "visible" ? r.bottom : Infinity) };
        }
      }
      return c;
    };
    const drawn = (cs: CSSStyleDeclaration) => {
      const bg = /rgba?\(([^)]*)\)/.exec(cs.backgroundColor);
      const alpha = bg ? (bg[1].split(",").length > 3 ? parseFloat(bg[1].split(",")[3]) : 1) : 0;
      const side = (w: string, c: string) => parseFloat(w) > 0 && c !== "transparent" && !/rgba\([^)]*,\s*0\)/.test(c);
      const border = side(cs.borderTopWidth, cs.borderTopColor) || side(cs.borderRightWidth, cs.borderRightColor) || side(cs.borderBottomWidth, cs.borderBottomColor) || side(cs.borderLeftWidth, cs.borderLeftColor);
      return alpha > 0.04 || border || (cs.boxShadow !== "none" && cs.backgroundImage !== "none") || (cs.backgroundImage !== "none" && cs.backgroundImage.includes("gradient") && cs.position !== "static");
    };

    // ---- the items
    const items: Item[] = [];
    const walk = (el: Element) => {
      if (el !== root && (inOpaque(el) || !shows(el))) return;
      const cs = getComputedStyle(el);
      const rect = el.getBoundingClientRect();
      const opaque = el.matches(OPAQUE);
      const clip = clipOf(el);
      const add = (type: "box" | "text", r: DOMRect | { left: number; top: number; right: number; bottom: number }) => {
        const own = type === "text" ? clipOf(el, true) : clip;
        let rr = { l: r.left, t: r.top, r: r.right, b: r.bottom };
        // Words of a line that ends in an ellipsis are drawn only as far as the element goes.
        if (type === "text" && cs.textOverflow === "ellipsis") rr = { l: rr.l, t: rr.t, r: Math.min(rr.r, own.r), b: rr.b };
        const v = { l: Math.max(rr.l, own.l), t: Math.max(rr.t, own.t), r: Math.min(rr.r, own.r), b: Math.min(rr.b, own.b) };
        items.push({ el, type, r: rr, v });
      };
      if (rect.width > 0 && rect.height > 0 && el !== root && (opaque ? el.matches("svg, canvas, .maplibregl-map") : /^(IMG|VIDEO|INPUT|SELECT|TEXTAREA)$/.test(el.tagName) || drawn(cs))) {
        // The map and the drawings are one box each, not the cards on them.
        if (!el.matches(".maplibregl-canvas-container, .deckgl-overlay, .hood-layer, .hood-mark, pre")) add("box", rect);
      }
      if (el.matches("pre")) return;
      if (opaque && !el.matches("svg, canvas, .maplibregl-map")) return;
      if (el.matches("svg, canvas, .maplibregl-map")) return;
      // Its own words.
      const own = [...el.childNodes].filter((n) => n.nodeType === 3 && (n.textContent ?? "").trim());
      if (own.length) {
        const range = document.createRange();
        let l = Infinity;
        let t = Infinity;
        let r = -Infinity;
        let b = -Infinity;
        for (const n of own) {
          range.selectNodeContents(n);
          for (const q of range.getClientRects()) {
            if (q.width < 1 || q.height < 1) continue;
            l = Math.min(l, q.left);
            t = Math.min(t, q.top);
            r = Math.max(r, q.right);
            b = Math.max(b, q.bottom);
          }
        }
        if (r > l && b > t) add("text", { left: l, top: t, right: r, bottom: b });
      }
      for (const c of el.children) walk(c);
    };
    walk(root);
    const live = items.filter((i) => i.v.r - i.v.l > 1 && i.v.b - i.v.t > 1);

    // ---- overlap
    const TOL = 2;
    for (let i = 0; i < live.length; i++) {
      for (let j = i + 1; j < live.length; j++) {
        const a = live[i];
        const b = live[j];
        if (a.el === b.el || a.el.contains(b.el) || b.el.contains(a.el)) continue;
        const ix = Math.min(a.v.r, b.v.r) - Math.max(a.v.l, b.v.l);
        const iy = Math.min(a.v.b, b.v.b) - Math.max(a.v.t, b.v.t);
        if (ix > TOL && iy > TOL && !allowed("overlap", a.el, b.el)) out.push({ kind: "overlap", a: `${a.type} ${name(a.el)}`, b: `${b.type} ${name(b.el)}`, detail: `cross by ${px(ix)} x ${px(iy)} px` });
      }
    }

    // ---- touching: siblings stacked in a column with no gap between their boxes
    // What a block draws, not its layout box: a margin that runs out of a block is room the block does not own.
    const ink = (el: Element) => {
      const mine = live.filter((i) => el.contains(i.el));
      if (!mine.length) return null;
      return { top: Math.min(...mine.map((i) => i.v.t)), bottom: Math.max(...mine.map((i) => i.v.b)), left: Math.min(...mine.map((i) => i.v.l)), right: Math.max(...mine.map((i) => i.v.r)) };
    };
    const seen = new Set<Element>();
    for (const p of [root, ...root.querySelectorAll("*")]) {
      if (inOpaque(p) || p.matches(OPAQUE) || !shows(p) || seen.has(p)) continue;
      seen.add(p);
      const pcs = getComputedStyle(p);
      // Rows and wrapped lines have their own gaps: only a column (block flow, or a column flex) stacks.
      const column = pcs.display === "block" || pcs.display === "flow-root" || ((pcs.display === "flex" || pcs.display === "inline-flex") && pcs.flexDirection.startsWith("column"));
      if (!column) continue;
      const kids = [...p.children]
        .filter((c) => {
          const cs = getComputedStyle(c);
          return !c.matches(OPAQUE) && shows(c) && cs.position !== "absolute" && cs.position !== "fixed" && cs.display !== "inline";
        })
        .flatMap((c) => {
          const r = ink(c);
          return r && r.bottom - r.top > 8 ? [{ c, r }] : [];
        })
        .sort((x, y) => x.r.top - y.r.top);
      for (let i = 0; i + 1 < kids.length; i++) {
        const a = kids[i];
        const b = kids[i + 1];
        const gap = b.r.top - a.r.bottom;
        if (gap < -TOL || gap >= 2) continue;
        if (Math.min(a.r.right, b.r.right) - Math.max(a.r.left, b.r.left) <= 8) continue;
        // Lines of words one under the next are one text, and a rule between two rows is the room between them.
        const boxed = (el: Element) => live.some((i) => i.type === "box" && el.contains(i.el));
        if (!boxed(a.c) && !boxed(b.c)) continue;
        // The rule may be on the row inside the item (a list item holding a ruled row).
        const rule = (x: Element, side: "Top" | "Bottom") => [x, side === "Top" ? x.firstElementChild : x.lastElementChild].some((y) => !!y && parseFloat(getComputedStyle(y)[`border${side}Width` as "borderTopWidth"]) > 0);
        if (rule(a.c, "Bottom") || rule(b.c, "Top")) continue;
        if (!allowed("touching", a.c, b.c)) out.push({ kind: "touching", a: name(a.c), b: name(b.c), detail: `gap ${px(gap)} px between stacked blocks` });
      }
    }

    // ---- overflow: scrolling where it is not meant to, and content cut off
    const all = [root, ...root.querySelectorAll("*")].filter((e) => !inOpaque(e) && !e.matches(OPAQUE) && shows(e));
    for (const el of all) {
      const e = el as HTMLElement;
      const cs = getComputedStyle(e);
      const clips = cs.overflowX !== "visible" || cs.overflowY !== "visible";
      if (!clips) continue;
      const tall = e.scrollHeight > e.clientHeight + 1 && cs.overflowY !== "visible";
      const wide = e.scrollWidth > e.clientWidth + 1 && cs.overflowX !== "visible";
      if (!tall && !wide) continue;
      // A line cut with an ellipsis is a truncation the page says it makes.
      if (cs.textOverflow === "ellipsis" && !tall) continue;
      if (allowed("overflow", e)) continue;
      const scrolls = /auto|scroll/.test(cs.overflowY + cs.overflowX);
      out.push({ kind: "overflow", a: name(e), detail: `${scrolls ? "scrolls" : "cuts off"}: content ${e.scrollWidth}x${e.scrollHeight} in ${e.clientWidth}x${e.clientHeight}` });
    }

    // ---- spill: an item past the box it sits in, or past the window
    const W = window.innerWidth;
    const H = window.innerHeight;
    for (const i of live) {
      if (i.el === root) continue;
      let host: Element | null = null;
      for (let p = i.el.parentElement; p && p !== root.parentElement; p = p.parentElement) {
        const cs = getComputedStyle(p);
        if (drawn(cs) || cs.overflowX !== "visible" || cs.overflowY !== "visible") {
          host = p;
          break;
        }
      }
      const pos = getComputedStyle(i.el).position;
      if (host && pos !== "absolute" && pos !== "fixed") {
        const h = host.getBoundingClientRect();
        const hs = getComputedStyle(host);
        const xs = /auto|scroll/.test(hs.overflowX);
        const ys = /auto|scroll/.test(hs.overflowY);
        const past = Math.max(xs ? 0 : h.left - i.r.l, xs ? 0 : i.r.r - h.right, ys ? 0 : h.top - i.r.t, ys ? 0 : i.r.b - h.bottom);
        if (past > TOL && !allowed("spill", i.el, host)) out.push({ kind: "spill", a: `${i.type} ${name(i.el)}`, b: name(host), detail: `reaches ${px(past)} px past the box it sits in` });
      }
      const off = Math.max(-i.v.l, i.v.r - W, -i.v.t, i.v.b - H);
      if (off > TOL && !allowed("spill", i.el)) out.push({ kind: "spill", a: `${i.type} ${name(i.el)}`, detail: `${px(off)} px outside the window (${W}x${H})` });
    }

    // ---- cut: words the drawing left out
    for (const t of root.querySelectorAll<SVGTextElement>('svg text[data-cut="1"]')) {
      if (t.closest(".gone, defs") || !shows(t.ownerSVGElement ?? t)) continue;
      out.push({ kind: "cut", a: `"${(t.textContent ?? "").trim().slice(0, 60)}"`, detail: "a word of the drawing left out by its fit" });
    }
    return out;
  }, o);
}
