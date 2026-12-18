import { useEffect, useRef, useState } from "react";
import { ProductImage } from "./ProductImage";
import { Size } from "../scale/ScaleViews";
import { HoodIcon } from "./HoodIcon";
import { chipsFor, componentsOf, entriesFor, functionNamesFor } from "./hood";
import { FLOW_ROWS, SIDES, type HoodCard } from "./hoodCard";
import { TILE_SOURCES_IN_WORDS } from "./Footer";
import { GENIE_NOTES, useLiveNotes } from "./liveNotes";
import { sourceKey, type FnChip, type SourceEntry } from "./sources";
import type { Explainer, Step } from "./types";

interface Props {
  open: boolean;
  onClose: () => void;
  step: Step;
  explainer?: Explainer;
  sources: Record<string, SourceEntry>;
  /** The functions the drawer can name, with their side and docs page (generated with the sources). */
  chips?: Record<string, FnChip>;
  /** The component to open at (a drawer entry's `target`); null opens at the step as a whole. */
  target?: string | null;
}

const REPO = "https://github.com/databrickslabs/geobrix/blob/main/";

/** A repo path as it reads in the drawer: its last three parts. */
export function shortPath(file: string): string {
  const parts = file.split("/");
  return parts.length > 3 ? `…/${parts.slice(-3).join("/")}` : file;
}

/** What a code tab says: the file, or where two entries share a file, the function or block in it (`def complex_parts` is `complex_parts`). */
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
export function Drawer({ open, onClose, step, explainer, sources, chips = {}, target = null }: Props) {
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
  const allFns = chipsFor(functionNamesFor(step, view, sources), chips);
  // The overview names every function of the step; past a row or two it folds the rest behind a count, which opens them (the tabs name their own).
  const [allShown, setAllShown] = useState(false);
  useEffect(() => setAllShown(false), [view, open]);
  // A tab names the functions of its own code, and folds past a row (fewer where the sheet is short: the code needs its room).
  const short = typeof window !== "undefined" && !!window.matchMedia?.("(max-height: 800px)").matches;
  const FOLD = view === null ? 8 : short ? 3 : 4;
  // On a short sheet (1280 x 720) the overview of a step that has code cannot hold the story and the code at once: a button swaps one for the other.
  const [codeFirst, setCodeFirst] = useState(false);
  useEffect(() => setCodeFirst(false), [view, open]);
  const folded = allFns.length > FOLD + 1 && !allShown;
  const fns = folded ? allFns.slice(0, FOLD) : allFns;
  const own = useLiveNotes(step.id);
  // The Genie Agent's SQL is in the drawer of any step where its dock is (the map in view), whichever step the question was asked on.
  const genie = useLiveNotes(GENIE_NOTES);
  const notes = step.kind === "map" || (step.kind === "panel" && !!step.over_map) ? [...own, ...genie] : own;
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
  const swap = short && view === null && !!card?.flow && blocks.length > 0;
  const story = !swap || !codeFirst;
  const showCode = !swap || codeFirst;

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
                <button type="button" className="hood-item hood-overview" aria-current={view === null ? "true" : undefined} title="The whole step, end to end" onClick={() => setShown(null)}>
                  <svg viewBox="0 0 16 16" width="12" height="12" aria-hidden="true" focusable="false">
                    <path d="M2 3.5h12 M2 8h12 M2 12.5h8" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" />
                  </svg>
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
        <div className={`sheet-card${blocks.length === 0 ? " no-code" : ""}`} data-overview={view === null && card?.flow ? "1" : undefined}>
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
          {story && view === null && card?.why && (
            <p className="sheet-why">
              <b>Why it matters</b> {card.why}
            </p>
          )}
          {story && view === null && card?.flow && (
            <dl className="sheet-flow" aria-label="The step end to end">
              {FLOW_ROWS.map(({ key, label }) => (
                <div key={key}>
                  <dt>{label}</dt>
                  <dd>{card.flow![key].replaceAll("{tile sources}", TILE_SOURCES_IN_WORDS)}</dd>
                </div>
              ))}
            </dl>
          )}
          {story && fns.length > 0 && (
            <div className="sheet-fns" role="group" aria-label="Functions">
              <span className="fns-label">Functions</span>
              {fns.map((f) => (
                <a key={f.name} className="fn-chip" data-side={f.side} data-fn={f.name} href={f.href} target="_blank" rel="noreferrer" title={`${f.side === "geobrix" ? "GeoBrix" : "Databricks"} · docs`}>
                  {f.name}
                </a>
              ))}
            </div>
          )}
          {story && card && card.facts.length > 0 && (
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
          {swap && (
            <button type="button" className="sheet-swap" onClick={() => setCodeFirst((c) => !c)}>
              {codeFirst ? "Show the story of the step" : "Show the code"}
            </button>
          )}
          {blocks.length > 0 && showCode && (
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
          {view === null && entries.length === 0 && live.length === 0 && components.length > 0 && (
            <p className="sheet-hint">
              The code is in the tabs:{" "}
              {components.map((c) => (
                <button key={c.id} type="button" className="hint-link" aria-label={`Open the ${c.tab} tab`} onClick={() => setShown(c.id)}>
                  {c.tab}
                </button>
              ))}
            </p>
          )}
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
