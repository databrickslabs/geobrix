import { useEffect, useRef, useState } from "react";
import { ProductImage } from "./ProductImage";
import { Size } from "../scale/ScaleViews";
import { HoodIcon } from "./HoodIcon";
import { componentsOf, entriesFor } from "./hood";
import { SIDES, type HoodCard } from "./hoodCard";
import { useLiveNotes } from "./liveNotes";
import { sourceKey, type SourceEntry } from "./sources";
import type { Explainer, Step } from "./types";

interface Props {
  open: boolean;
  onClose: () => void;
  step: Step;
  explainer?: Explainer;
  sources: Record<string, SourceEntry>;
  /** The component to open at (a drawer entry's `target`); null opens at the step as a whole. */
  target?: string | null;
}

const REPO = "https://github.com/databrickslabs/geobrix/blob/main/";

/** A repo path as it reads in the drawer: its last three parts. */
export function shortPath(file: string): string {
  const parts = file.split("/");
  return parts.length > 3 ? `…/${parts.slice(-3).join("/")}` : file;
}

/** What a code tab says: the file, or where two entries share a file, the function or block in it (`def monster_parts` is `monster_parts`). */
export function tabOf(d: { file: string; start: string }, all: { file: string; start: string }[]): string {
  const name = d.file.split("/").pop() ?? d.file;
  if (all.filter((o) => o.file === d.file).length < 2) return name;
  const word = /^(?:def|class|function|const)\s+(\w+)/.exec(d.start.trim())?.[1] ?? d.start.replace(/^strata:snippet\s+/, "").replace(/[^\w -]/g, "").trim().slice(0, 24);
  return word || name;
}

function SideBadge({ side }: { side: HoodCard["side"] }) {
  return (
    <span className="side-badge" data-side={side} title={side === "databricks" ? "On the Databricks side of the line" : "On the GeoBrix side of the line"}>
      <i aria-hidden="true" />
      {SIDES[side]}
    </span>
  );
}

function ExternalIcon() {
  return (
    <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true" focusable="false">
      <path d="M9 2h5v5 M14 2L7.5 8.5 M12 9.5V13a1 1 0 0 1-1 1H3a1 1 0 0 1-1-1V5a1 1 0 0 1 1-1h3.5" fill="none" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

/**
 * "Under the hood": a side sheet over the stage. One card at a time, the same shape for every component: which side of the line
 * it is on, a headline, one sentence, a few measured facts, then the code the app runs, with its source file and a docs page.
 */
export function Drawer({ open, onClose, step, explainer, sources, target = null }: Props) {
  const ref = useRef<HTMLDialogElement>(null);
  const [shown, setShown] = useState<string | null>(target);
  const heading = useRef<HTMLHeadingElement>(null);

  // Opening at a component shows its entry and puts the focus on it; opening at the step leaves the focus where the dialog puts it.
  const focusEntry = useRef(false);
  useEffect(() => {
    if (!open) return;
    setShown(target);
    focusEntry.current = target !== null;
  }, [open, target]);

  useEffect(() => {
    const d = ref.current;
    if (!d) return;
    if (open && !d.open) d.showModal();
    if (!open && d.open) d.close();
    // A marker pressed just after the drawer was closed (its close event still on the way) opens it again at once.
  }, [open, target]);

  const components = componentsOf(step);
  // A target the step has no entry for is the step as a whole.
  const view = shown !== null && components.some((c) => c.id === shown) ? shown : null;
  const current = components.find((c) => c.id === view);
  const card: HoodCard | null = current ? current.card : explainer?.hood ? (explainer.hood as HoodCard) : null;
  const entries = entriesFor(step, view).map((d) => ({ d, src: sources[sourceKey(d)] }));
  const notes = useLiveNotes(step.id);
  const live = view === null ? notes : [];
  const rendered = entries.some((e) => e.src?.rendered);
  // The code of the card: what the app made while it ran (Genie's SQL), then the entries' files. One shows at a time, so it has the room.
  const blocks = [
    ...live.map((n) => ({ key: `live:${n.title}`, tab: "Genie SQL", title: n.title, file: "", lang: n.lang, code: n.code, html: undefined as string | undefined, ok: true })),
    ...entries.map(({ d, src }) => ({ key: sourceKey(d), tab: tabOf(d, entries.map((e) => e.d)), title: d.file, file: d.file, lang: d.lang, code: src?.code ?? "", html: src?.html, ok: !!src && !src.missing })),
  ];
  const [codeAt, setCodeAt] = useState(0);
  useEffect(() => setCodeAt(0), [view, open]);
  const shownBlock = blocks[Math.min(codeAt, Math.max(0, blocks.length - 1))];

  useEffect(() => {
    if (open && focusEntry.current && current) {
      heading.current?.focus();
      focusEntry.current = false;
    }
  }, [open, current]);

  // On an explain step the sheet covers the right of the stage: the drawing pans so the component the sheet is about stays in view to the
  // left of it. It is never scaled: the text of a drawing is at its floor, and a smaller drawing would put it under. A component wider than
  // the room starts at the left margin.
  useEffect(() => {
    const body = document.querySelector<HTMLElement>(".stage-arch .dg-body");
    if (!body) return;
    // Put the drawing back, at once (`now`) or sliding.
    const reset = (now = false) => {
      body.style.transition = now ? "none" : "";
      body.style.transform = "";
      body.style.transformOrigin = "";
      body.removeAttribute("data-panned");
    };
    reset();
    if (!open || !view) return;
    const dlg = ref.current;
    const el = body.querySelector<Element>(`[data-target="${view}"]`);
    if (!dlg || !el) return;
    const fit = () => {
      // Measured as the drawing is, not part way through a move: no transition while it is put back and read.
      reset(true);
      const r = el.getBoundingClientRect();
      const MARGIN = 16;
      const room = dlg.getBoundingClientRect().left - MARGIN * 2.5;
      if (r.width === 0 || (r.right <= room && r.left >= MARGIN)) {
        body.style.transition = "";
        return;
      }
      const dx = r.right > room ? Math.max(MARGIN - r.left, room - r.right) : MARGIN - r.left;
      body.style.transform = `translate(${Math.round(dx)}px, 0)`;
      body.setAttribute("data-panned", "moved");
      void body.offsetWidth;
      body.style.transition = "";
    };
    // The sheet slides in: its edge is where it ends only when it has arrived.
    const t = window.setTimeout(fit, 230);
    const t2 = window.setTimeout(fit, 700);
    fit();
    return () => {
      window.clearTimeout(t);
      window.clearTimeout(t2);
      reset();
    };
  }, [open, view]);

  const title = card?.headline ?? step.title;
  return (
    <dialog
      ref={ref}
      className="hood-sheet"
      data-side={card?.side}
      aria-labelledby="drawer-title"
      // Escape asks to cancel first: the app knows the drawer is closing at once, not when the close event comes.
      onCancel={onClose}
      onClose={() => {
        // A close event that arrives after the drawer was opened again is the one before it: not this one's.
        if (!ref.current?.open) onClose();
      }}
      onClick={(e) => {
        if (e.target === ref.current) onClose();
      }}
    >
      <div className="sheet">
        <div className="sheet-top">
          {card ? <SideBadge side={card.side} /> : <span />}
          <span className="sheet-step">{step.title}</span>
          <button type="button" className="hl-close" aria-label="Close" onClick={onClose}>
            &times;
          </button>
        </div>
        {components.length > 0 && (
          <nav className="hood-list" aria-label="Components of this step">
            <ul>
              <li>
                <button type="button" className="hood-item" aria-current={view === null ? "true" : undefined} onClick={() => setShown(null)}>
                  This step
                </button>
              </li>
              {components.map((c) => (
                <li key={c.id}>
                  <button type="button" className="hood-item" data-target-of={c.id} aria-current={view === c.id ? "true" : undefined} title={c.label} onClick={() => setShown(c.id)}>
                    {c.tab}
                  </button>
                </li>
              ))}
            </ul>
          </nav>
        )}
        <div className={`sheet-card${blocks.length === 0 ? " no-code" : ""}`}>
          <div className="sheet-head">
            {card?.icon && (
              <span className="sheet-icon">
                <HoodIcon name={card.icon} size={30} />
              </span>
            )}
            <h2 id="drawer-title" ref={heading} tabIndex={-1} className="hood-entry-title">
              {title}
            </h2>
          </div>
          {card?.sentence && <p className="sheet-sentence">{card.sentence}</p>}
          {card && card.facts.length > 0 && (
            <ul className="sheet-facts" aria-label="Facts">
              {card.facts.map((f) => (
                <li key={`${f.v} ${f.l}`} className="fact">
                  <b>{f.v}</b>
                  <span>{f.l}</span>
                  {f.size && (
                    <i className="fact-size">
                      <Size k={f.size} />
                    </i>
                  )}
                </li>
              ))}
            </ul>
          )}
          {step.drawer?.find((d) => d.target === view && d.image)?.image && <ProductImage image={step.drawer!.find((d) => d.target === view && d.image)!.image!} />}
          {blocks.length > 0 && (
            <div className="sheet-code">
              {blocks.length > 1 && (
                <div className="code-switch" role="group" aria-label="Code of this component">
                  {blocks.map((b, i) => (
                    <button key={b.key} type="button" className="code-tab" aria-pressed={i === codeAt} title={b.title} onClick={() => setCodeAt(i)}>
                      {b.tab}
                    </button>
                  ))}
                </div>
              )}
              <figure className="code-block" key={shownBlock.key}>
                <figcaption>
                  {shownBlock.file ? (
                    <a href={REPO + shownBlock.file} target="_blank" rel="noreferrer" title={shownBlock.file}>
                      Source <code>{shortPath(shownBlock.file)}</code>
                      <ExternalIcon />
                    </a>
                  ) : (
                    shownBlock.title
                  )}
                </figcaption>
                {shownBlock.ok ? (
                  <pre className="code" data-lang={shownBlock.lang} tabIndex={0} role="region" aria-label={shownBlock.file ? `Code from ${shownBlock.file}` : shownBlock.title}>
                    {shownBlock.html ? <code className="hljs" dangerouslySetInnerHTML={{ __html: shownBlock.html }} /> : <code className="hljs">{shownBlock.code}</code>}
                  </pre>
                ) : (
                  <p className="sheet-missing">The source is not available in this build.</p>
                )}
              </figure>
            </div>
          )}
          {view === null && entries.length === 0 && live.length === 0 && components.length > 0 && <p className="sheet-hint">The code is by component: pick one above, or click the marker on it.</p>}
          {rendered && (
            <p className="hood-note">Shown as deployed. The names are the bundle's defaults: the schema <code>strata</code> and the GeoBrix functions in <code>strata_gbx</code>; a deployment sets them with the bundle variables <code>catalog</code> and <code>schema</code>.</p>
          )}
          {card?.docs && (
            <p className="sheet-links">
              <a href={card.docs} target="_blank" rel="noreferrer">
                Docs<ExternalIcon />
              </a>
            </p>
          )}
        </div>
      </div>
    </dialog>
  );
}
