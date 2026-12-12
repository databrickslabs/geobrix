import { useEffect, useRef, useState } from "react";
import { componentsOf, entriesFor, markerLabel } from "./hood";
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
  const entries = entriesFor(step, view).map((d) => ({ d, src: sources[sourceKey(d)] }));
  const current = components.find((c) => c.id === view);
  useEffect(() => {
    if (open && focusEntry.current && current) {
      heading.current?.focus();
      focusEntry.current = false;
    }
  }, [open, current]);
  const claims = explainer?.claims ?? [];
  const notes = useLiveNotes(step.id);

  return (
    <dialog
      ref={ref}
      className="hl-panel"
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
      <div className="hl-body">
        <button type="button" className="hl-close" aria-label="Close" onClick={onClose}>
          &times;
        </button>
        <p className="kicker">Under the hood</p>
        <h2 id="drawer-title">{step.title}</h2>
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
                  <button type="button" className="hood-item" data-target-of={c.id} aria-current={view === c.id ? "true" : undefined} aria-label={markerLabel(c.label)} onClick={() => setShown(c.id)}>
                    {c.label}
                  </button>
                </li>
              ))}
            </ul>
          </nav>
        )}
        <div className="hl-sections">
          {current && (
            <h3 ref={heading} tabIndex={-1} className="hood-entry-title">
              {current.label}
            </h3>
          )}
          {view === null && entries.length === 0 && claims.length === 0 && notes.length === 0 && components.length === 0 && (
            <section>
              <p>Nothing to show for this step yet.</p>
            </section>
          )}
          {view === null && entries.length === 0 && components.length > 0 && (
            <section>
              <p>The code is by component: pick one above, or click the marker on it.</p>
            </section>
          )}
          {view === null && notes.map((n) => (
            <section key={n.title}>
              <h3>{n.title}</h3>
              <pre className="code" data-lang={n.lang} tabIndex={0} role="region" aria-label={n.title}>
                <code>{n.code}</code>
              </pre>
            </section>
          ))}
          {entries.map(({ d, src }, i) => (
            <section key={sourceKey(d)}>
              <h3>
                <code>{d.file}</code>
              </h3>
              {src?.rendered && entries.findIndex((e) => e.src?.rendered) === i && (
                <p className="hood-note">Shown as deployed. The names are the bundle's defaults: the schema <code>strata</code> and the GeoBrix functions in <code>strata_gbx</code>; a deployment sets them with the bundle variables <code>catalog</code> and <code>schema</code>.</p>
              )}
              {src && !src.missing ? (
                <pre className="code" data-lang={d.lang} tabIndex={0} role="region" aria-label={`Code from ${d.file}`}>
                  <code>{src.code}</code>
                </pre>
              ) : (
                <p>The source is not available in this build.</p>
              )}
            </section>
          ))}
          {view === null && claims.length > 0 && (
            <section>
              <h3>Sources</h3>
              <ul>
                {claims.map((c) => (
                  <li key={c.source}>
                    {c.text}{" "}
                    <a href={c.source} target="_blank" rel="noreferrer">
                      docs
                    </a>
                    {c.reviewed ? <span className="reviewed"> · reviewed {c.reviewed}</span> : null}
                  </li>
                ))}
              </ul>
            </section>
          )}
        </div>
      </div>
    </dialog>
  );
}
