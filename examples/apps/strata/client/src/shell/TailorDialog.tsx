import { useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { cutLink, hidesAll, NO_CUT, normalizeCut, onlyTopic, setStep, setTopic, stepIds, topicState, totalsLine, type Cut, type Preset } from "./cut";
import { toasts } from "./toast";
import { useModalKeys } from "./trapKeys";
import { labelOf, type Act } from "./types";

export interface TailorProps {
  /** Every topic of the talk, in its running order: the hidden ones are listed too. */
  acts: Act[];
  cut: Cut;
  onCut: (cut: Cut) => void;
  presets: Preset[];
  onPresets: (presets: Preset[]) => void;
  /** Writes the link to the clipboard; a seam for tests. */
  copy?: (text: string) => Promise<void>;
  /** The page's address the link is made from; a seam for tests. */
  href?: () => string;
}

const LAST_ON = "At least one stays shown: this is the last one on";
const STATE_WORDS = { on: "On", off: "Off", mixed: "Some" } as const;
const sameName = (a: string, b: string) => a.trim().toLowerCase() === b.trim().toLowerCase();

/**
 * "Tailor the talk": show and hide whole topics and single steps for an audience or a time slot. Presentation only: what a step does never changes.
 * Changes apply at once. A topic's control is a tri-state checkbox (on, off, some of its steps); a step's is a switch. The last step on cannot be
 * switched off (aria-disabled, so its tooltip still shows why). A modal dialog on the page body, like the Clear cache confirm: Tab stays in it, Escape
 * closes it, and no key reaches the page, where the arrows step the talk.
 */
export function TailorDialog({ acts, cut, onCut, presets, onPresets, copy = (t) => navigator.clipboard.writeText(t), href = () => window.location.href, onClose }: TailorProps & { onClose: () => void }) {
  const box = useRef<HTMLDivElement>(null);
  const nameField = useRef<HTMLInputElement>(null);
  const replaceBtn = useRef<HTMLButtonElement>(null);
  const saveBtn = useRef<HTMLButtonElement>(null);
  const wasNaming = useRef(false);
  /** After a preset is deleted, where the focus goes: the preset now at its place, or "Save as preset…" when none is left. */
  const afterDelete = useRef<number | null>(null);
  const titleId = useId();
  const [naming, setNaming] = useState(false);
  const [name, setName] = useState("");
  const [replacing, setReplacing] = useState<string | null>(null);

  useEffect(() => {
    box.current?.querySelector<HTMLElement>(".tailor-switch")?.focus();
  }, []);
  useEffect(() => {
    if (naming && !replacing) nameField.current?.focus();
  }, [naming, replacing]);

  // The focus never drops to the page: a control that goes (Save, Replace, a deleted preset's X) hands it on to the next one.
  useEffect(() => {
    if (replacing) replaceBtn.current?.focus();
  }, [replacing]);
  useEffect(() => {
    if (!naming && wasNaming.current) saveBtn.current?.focus();
    wasNaming.current = naming;
  }, [naming]);
  useEffect(() => {
    const at = afterDelete.current;
    if (at === null) return;
    afterDelete.current = null;
    const rows = box.current?.querySelectorAll<HTMLElement>(".tailor-preset > .btn") ?? [];
    (rows[Math.min(at, rows.length - 1)] ?? saveBtn.current ?? box.current)?.focus();
  }, [presets]);

  const change = (next: Cut, blocked: boolean) => {
    if (!blocked) onCut(next);
  };
  const keep = (n: string) => {
    // The hidden ids in the running order, so a preset reads the same however its steps were switched.
    // A name in use keeps its own spelling: the prompt named it, so that is the name kept.
    const p: Preset = { name: presets.find((q) => sameName(q.name, n))?.name ?? n, hidden: stepIds(acts).filter((id) => cut.hidden.has(id)) };
    onPresets(presets.some((q) => sameName(q.name, n)) ? presets.map((q) => (sameName(q.name, n) ? p : q)) : [...presets, p]);
    setNaming(false);
    setName("");
    setReplacing(null);
  };
  const save = () => {
    const n = name.trim();
    if (!n) return;
    const taken = presets.find((q) => sameName(q.name, n));
    if (taken) setReplacing(taken.name);
    else keep(n);
  };
  // A preset that would hide every step (its steps were all removed or the script changed) shows the whole talk, and says so.
  const apply = (p: Preset) => {
    const next = normalizeCut(acts, p.hidden);
    if (next.hidden.size === 0 && p.hidden.length > 0 && hidesAll(acts, { hidden: new Set(p.hidden) })) toasts.show({ text: "This preset hid every step, so the whole talk is shown." });
    onCut(next);
  };
  const copyLink = async () => {
    const link = cutLink(acts, cut, href());
    try {
      await copy(link);
      toasts.show({ text: "Link copied: opening it shows this cut." });
    } catch (_e) {
      toasts.show({ text: `The link could not be copied. Copy it from here: ${link}`, failed: true });
    }
  };

  const keys = useModalKeys(box, onClose);

  return createPortal(
    <div className="cache-backdrop" onMouseDown={onClose}>
      <div ref={box} className="tailor-dialog card" role="dialog" aria-modal="true" aria-labelledby={titleId} onMouseDown={(e) => e.stopPropagation()} tabIndex={-1} onKeyDown={keys.onKeyDown}>
        <div className="tailor-head">
          <h2 id={titleId} className="cache-title">
            Tailor the talk
          </h2>
          <p className="tailor-totals" data-tip={"Time\nThe critical path and the full run of what is shown, of the whole talk's"}>
            {totalsLine(acts, cut)}
          </p>
          <button type="button" className="hl-close" aria-label="Close" onClick={onClose}>
            &times;
          </button>
        </div>
        <div className="tailor-body">
          {acts.map((a) => {
            const st = topicState(a, cut);
            const topicNext = setTopic(a, cut, st !== "on");
            const topicBlocked = st === "on" && hidesAll(acts, topicNext);
            return (
              <div key={a.id} className="tailor-topic" role="group" aria-label={a.title} data-topic={a.id}>
                <div className="tailor-topic-row">
                  <button
                    type="button"
                    role="checkbox"
                    className="tailor-switch is-topic"
                    aria-checked={st === "on" ? "true" : st === "off" ? "false" : "mixed"}
                    aria-disabled={topicBlocked || undefined}
                    data-tip={`${a.title}\n${topicBlocked ? LAST_ON : st === "on" ? "Hide all of it" : "Show all of it"}`}
                    onClick={() => change(topicNext, topicBlocked)}
                  >
                    <span>{a.title}</span>
                    <span className="cache-switch-state" aria-hidden="true">
                      {STATE_WORDS[st]}
                    </span>
                  </button>
                  <button type="button" className="btn tailor-only" aria-label={`Only ${a.title}`} data-tip={`Only ${a.title}\nShow this topic alone`} onClick={() => onCut(onlyTopic(acts, a.id))}>
                    Only
                  </button>
                </div>
                <ul className="tailor-steps">
                  {a.steps.map((s) => {
                    const on = !cut.hidden.has(s.id);
                    const next = setStep(cut, s.id, !on);
                    const blocked = on && hidesAll(acts, next);
                    return (
                      <li key={s.id}>
                        <button
                          type="button"
                          role="switch"
                          className="tailor-switch"
                          aria-checked={on}
                          aria-disabled={blocked || undefined}
                          data-step={s.id}
                          data-tip={`${labelOf(s)}\n${blocked ? LAST_ON : s.title}`}
                          onClick={() => change(next, blocked)}
                        >
                          <span>{labelOf(s)}</span>
                          <span className="cache-switch-state" aria-hidden="true">
                            {on ? "On" : "Off"}
                          </span>
                        </button>
                      </li>
                    );
                  })}
                </ul>
              </div>
            );
          })}
        </div>
        <div className="tailor-foot">
          <button type="button" className="btn" disabled={cut.hidden.size === 0} onClick={() => {
              // The button goes off once nothing is hidden: the focus goes to the dialog first.
              box.current?.focus();
              onCut(NO_CUT);
            }}
          >
            Show all
          </button>
          {!naming && (
            <button ref={saveBtn} type="button" className="btn" onClick={() => setNaming(true)}>
              Save as preset&hellip;
            </button>
          )}
          {naming && !replacing && (
            <span className="tailor-ask">
              <label className="field tailor-name">
                <span className="field-label">Preset name</span>
                <input ref={nameField} value={name} spellCheck={false} onChange={(e) => setName(e.target.value)} onKeyDown={(e) => {
                    // save() moves the focus to the next button: Enter must not also activate it.
                    if (e.key === "Enter") {
                      e.preventDefault();
                      save();
                    }
                  }} />
              </label>
              <button type="button" className="btn btn-primary" disabled={!name.trim()} onClick={save}>
                Save
              </button>
              <button
                type="button"
                className="btn"
                onClick={() => {
                  setNaming(false);
                  setName("");
                }}
              >
                Cancel
              </button>
            </span>
          )}
          {naming && replacing && (
            <span className="tailor-ask" role="group" aria-label="Replace the preset">
              <span>Replace the preset “{replacing}”?</span>
              <button ref={replaceBtn} type="button" className="btn btn-primary" onClick={() => keep(name.trim())}>
                Replace
              </button>
              <button type="button" className="btn" onClick={() => setReplacing(null)}>
                Cancel
              </button>
            </span>
          )}
          {presets.length > 0 && (
            <ul className="tailor-presets" aria-label="Presets">
              {presets.map((p) => (
                <li key={p.name} className="tailor-preset">
                  <button type="button" className="btn" data-tip={`${p.name}\n${p.hidden.length} hidden`} onClick={() => apply(p)}>
                    {p.name}
                  </button>
                  <button type="button" className="hl-close" aria-label={`Delete preset ${p.name}`} onClick={() => {
                      afterDelete.current = presets.indexOf(p);
                      onPresets(presets.filter((q) => q !== p));
                    }}>
                    &times;
                  </button>
                </li>
              ))}
            </ul>
          )}
          <button type="button" className="btn tailor-copy" onClick={() => void copyLink()}>
            Copy link
          </button>
        </div>
      </div>
    </div>,
    document.body,
  );
}
