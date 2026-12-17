import { useEffect, useRef } from "react";
import type { PanelGroup } from "./addable";

/** The words over the panel's list. */
export const PANEL_LEAD = "The legend's switches are this step's own layers. Check any other layer to put it on the map; the next step opens with its own.";

const FOCUSABLE = 'input:not(:disabled), button:not(:disabled)';

/**
 * The panel of the legend's + Layers: every layer the map can draw, by subject, each a switch. A step's own layers are checked and their switch is the legend's; the others
 * are unchecked and are added on a check. A popover with the focus in it: Tab stays inside, Escape closes it and gives the focus back to the button.
 */
export function LayersPanel({ groups, checking, onChoose, onClose }: { groups: PanelGroup[]; /** The list of what has data is still being read. */ checking?: boolean; onChoose: (id: string) => void; onClose: () => void }) {
  const box = useRef<HTMLDivElement>(null);
  useEffect(() => {
    // The focus goes to the first switch (the close button when none): the keyboard is in the panel from the click that opened it.
    (box.current?.querySelector<HTMLElement>(FOCUSABLE) ?? box.current)?.focus();
  }, []);
  const onKey = (e: React.KeyboardEvent<HTMLDivElement>) => {
    if (e.key === "Escape") {
      e.preventDefault();
      e.stopPropagation();
      onClose();
      return;
    }
    if (e.key !== "Tab") return;
    const items = [...(box.current?.querySelectorAll<HTMLElement>(FOCUSABLE) ?? [])];
    if (items.length === 0) return;
    const first = items[0];
    const last = items[items.length - 1];
    if (e.shiftKey && document.activeElement === first) {
      e.preventDefault();
      last.focus();
    } else if (!e.shiftKey && document.activeElement === last) {
      e.preventDefault();
      first.focus();
    }
  };
  return (
    <div ref={box} className="lg-panel" role="dialog" aria-label="Add layers to the map" aria-describedby="lg-panel-lead" tabIndex={-1} onKeyDown={onKey} data-panel="layers">
      <header className="lg-panel-head">
        <h2 className="lg-panel-title">Layers</h2>
        <button type="button" className="lg-close lg-panel-close" aria-label="Close the layers panel" onClick={onClose}>
          &times;
        </button>
      </header>
      <p id="lg-panel-lead" className="lg-panel-lead">
        {PANEL_LEAD}
      </p>
      {checking && (
        <p className="lg-panel-lead" role="status">
          Checking what is available…
        </p>
      )}
      <div className="lg-panel-body">
        {groups.map((g) => (
          <fieldset key={g.title} className="lg-panel-group" data-group={g.title}>
            <legend>{g.title}</legend>
            <ul>
              {g.rows.map((r) => (
                <li key={r.id} className="lg-panel-row" data-own={r.own ? "1" : undefined} data-added={r.added ? "1" : undefined}>
                  <label>
                    <input type="checkbox" role="switch" data-layer={r.id} checked={r.checked} disabled={!!r.disabled} aria-describedby={r.note || r.disabled ? `lg-note-${r.id}` : undefined} onChange={() => onChoose(r.id)} />
                    <span className="lg-switch" aria-hidden="true" data-on={r.checked ? "1" : "0"}>
                      <i />
                    </span>
                    <span className="lg-panel-label">{r.label}</span>
                  </label>
                  {(r.note || r.disabled) && (
                    <span id={`lg-note-${r.id}`} className="lg-panel-note">
                      {r.disabled ?? r.note}
                    </span>
                  )}
                </li>
              ))}
            </ul>
          </fieldset>
        ))}
      </div>
    </div>
  );
}
