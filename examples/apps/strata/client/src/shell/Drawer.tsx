import { useEffect, useRef } from "react";
import { useLiveNotes } from "./liveNotes";
import { sourceKey, type SourceEntry } from "./sources";
import type { Explainer, Step } from "./types";

interface Props {
  open: boolean;
  onClose: () => void;
  step: Step;
  explainer?: Explainer;
  sources: Record<string, SourceEntry>;
}

export function Drawer({ open, onClose, step, explainer, sources }: Props) {
  const ref = useRef<HTMLDialogElement>(null);

  useEffect(() => {
    const d = ref.current;
    if (!d) return;
    if (open && !d.open) d.showModal();
    if (!open && d.open) d.close();
  }, [open]);

  const entries = (step.drawer ?? []).map((d) => ({ d, src: sources[sourceKey(d)] }));
  const claims = explainer?.claims ?? [];
  const notes = useLiveNotes(step.id);

  return (
    <dialog
      ref={ref}
      className="hl-panel"
      aria-labelledby="drawer-title"
      onClose={onClose}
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
        <div className="hl-sections">
          {entries.length === 0 && claims.length === 0 && notes.length === 0 && (
            <section>
              <p>Nothing to show for this step yet.</p>
            </section>
          )}
          {notes.map((n) => (
            <section key={n.title}>
              <h3>{n.title}</h3>
              <pre className="code" data-lang={n.lang}>
                <code>{n.code}</code>
              </pre>
            </section>
          ))}
          {entries.map(({ d, src }) => (
            <section key={sourceKey(d)}>
              <h3>
                <code>{d.file}</code>
              </h3>
              {src && !src.missing ? (
                <pre className="code" data-lang={d.lang}>
                  <code>{src.code}</code>
                </pre>
              ) : (
                <p>The source is not available in this build.</p>
              )}
            </section>
          ))}
          {claims.length > 0 && (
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
