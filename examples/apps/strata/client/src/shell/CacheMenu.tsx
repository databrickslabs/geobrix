import { useCallback, useEffect, useId, useRef, useState, useSyncExternalStore } from "react";
import { createPortal } from "react-dom";
import { clearAppCache, outcomeFailed, outcomeText, type ClearOutcome } from "../cache/clear";
import { TailorDialog, type TailorProps } from "./TailorDialog";
import { TOAST_MS, toasts, type Toast } from "./toast";

interface Props {
  /** Runs the clear; a seam for tests. */
  clear?: () => Promise<ClearOutcome>;
  /** How long the toast stays, in ms. */
  toastMs?: number;
  /** "Build diagrams step by step": on, a diagram builds a stage at a time as the presenter steps; off (the default), it opens fully built. */
  stepByStep?: boolean;
  onStepByStep?: (on: boolean) => void;
  /** The cut of the talk, for "Tailor the talk…"; without it the menu has no such item. */
  tailor?: TailorProps;
}

/**
 * The small "more" menu in the header, beside the theme toggle (the footer has no room for it at 1280 px, and its one-row test pins that). It has a presenter setting, the switch "Build diagrams step by step", and one action, "Clear cache": a confirm, then the server's caches, the browser's cached tiles and the page's own
 * caches are emptied (cache/clear.ts), and a toast says what was cleared. It also has "Tailor the talk…", the dialog that shows and hides topics and steps (TailorDialog.tsx). It is a disclosure (a button that shows a panel), so the keyboard needs nothing but
 * Tab, Enter and Escape. The dialog and the toast are drawn on the page body: the header is its own stacking layer (z-index 10), and a dialog inside it would sit under the stage.
 */
export function CacheMenu({ clear = clearAppCache, toastMs = TOAST_MS, stepByStep = false, onStepByStep = () => undefined, tailor }: Props) {
  const [open, setOpen] = useState(false);
  const [confirming, setConfirming] = useState(false);
  const [busy, setBusy] = useState(false);
  const [tailoring, setTailoring] = useState(false);
  const hidden = tailor?.cut.hidden.size ?? 0;
  const toast = useSyncExternalStore(toasts.subscribe, toasts.get);
  const trigger = useRef<HTMLButtonElement>(null);
  const root = useRef<HTMLSpanElement>(null);
  const cancel = useRef<HTMLButtonElement>(null);
  const dialog = useRef<HTMLDivElement>(null);
  const panelId = useId();
  const titleId = useId();
  const descId = useId();

  // A click outside the panel closes it.
  useEffect(() => {
    if (!open) return;
    const away = (e: MouseEvent) => {
      if (!root.current?.contains(e.target as Node)) setOpen(false);
    };
    document.addEventListener("mousedown", away);
    return () => document.removeEventListener("mousedown", away);
  }, [open]);

  // The safe choice has the focus when the confirm opens, and the menu's button has it again when it closes.
  useEffect(() => {
    if (confirming) cancel.current?.focus();
  }, [confirming]);
  const close = useCallback(() => {
    setConfirming(false);
    trigger.current?.focus();
  }, []);

  const show = (t: Toast) => toasts.show(t, toastMs);

  const run = async () => {
    setBusy(true);
    try {
      const outcome = await clear();
      show({ text: `${outcomeFailed(outcome) ? "Cache partly cleared. " : "Cache cleared. "}${outcomeText(outcome)}`, failed: outcomeFailed(outcome) });
    } catch (e) {
      show({ text: `Cache not cleared: ${e instanceof Error ? e.message : String(e)}`, failed: true });
    } finally {
      setBusy(false);
      close();
    }
  };

  // Tab stays inside the dialog; Escape cancels. No key goes on to the page: the arrows are the presenter's steps.
  const onDialogKey = (e: React.KeyboardEvent) => {
    e.stopPropagation();
    if (e.key === "Escape") {
      e.preventDefault();
      if (!busy) close();
      return;
    }
    if (e.key !== "Tab") return;
    const items = [...(dialog.current?.querySelectorAll<HTMLElement>("button:not(:disabled)") ?? [])];
    if (items.length === 0) return;
    const at = items.indexOf(document.activeElement as HTMLElement);
    const next = e.shiftKey ? (at <= 0 ? items.length - 1 : at - 1) : at === items.length - 1 ? 0 : at + 1;
    e.preventDefault();
    items[next].focus();
  };

  return (
    <span className="cache-menu" ref={root}>
      <button
        ref={trigger}
        type="button"
        className="cache-more"
        aria-label={hidden ? `More actions, ${hidden} hidden` : "More actions"}
        aria-expanded={open}
        aria-controls={panelId}
        data-tip={"More\nTailor the talk, how diagrams build, Clear cache"}
        onClick={() => setOpen((o) => !o)}
        onKeyDown={(e) => {
          if (e.key === "Escape" && open) {
            e.stopPropagation();
            setOpen(false);
          }
        }}
      >
        <span aria-hidden="true">&#8943;</span>
        {hidden > 0 && (
          <span className="cut-badge" aria-hidden="true">
            {hidden} hidden
          </span>
        )}
      </button>
      {open && (
        <div id={panelId} className="cache-panel" role="group" aria-label="More actions" onKeyDown={(e) => e.key === "Escape" && (e.stopPropagation(), setOpen(false), trigger.current?.focus())}>
          <button
            type="button"
            className="cache-switch"
            role="switch"
            aria-checked={stepByStep}
            data-tip={`Build diagrams step by step ${stepByStep ? "on" : "off"}\nOn: each arrow press builds a diagram one stage further, with a dot for each stage.\nOff: a diagram opens fully built and the arrow goes on to the next step.`}
            onClick={() => onStepByStep(!stepByStep)}
          >
            <span>Build diagrams step by step</span>
            <span className="cache-switch-state" aria-hidden="true">
              {stepByStep ? "On" : "Off"}
            </span>
          </button>
          <button
            type="button"
            className="cache-item"
            onClick={() => {
              setOpen(false);
              setConfirming(true);
            }}
          >
            Clear cache&hellip;
          </button>
          {tailor && (
            <button
              type="button"
              className="cache-item"
              onClick={() => {
                setOpen(false);
                setTailoring(true);
              }}
            >
              Tailor the talk&hellip;
            </button>
          )}
        </div>
      )}
      {confirming &&
        createPortal(
          <div className="cache-backdrop" onMouseDown={() => !busy && close()}>
            <div
              ref={dialog}
              className="cache-dialog card"
              role="alertdialog"
              aria-modal="true"
              aria-labelledby={titleId}
              aria-describedby={descId}
              onMouseDown={(e) => e.stopPropagation()}
              onKeyDown={onDialogKey}
            >
              <h2 id={titleId} className="cache-title">
                Clear the app cache?
              </h2>
              <p id={descId} className="cache-text">
                This empties what the app server keeps (tiles, archive ranges, query results) and what this browser keeps of the map. The map reloads its tiles. The theme and the
                presenter settings stay.
              </p>
              <div className="btn-row">
                <button ref={cancel} type="button" className="btn" disabled={busy} onClick={close}>
                  Cancel
                </button>
                <button type="button" className="btn btn-primary" disabled={busy} onClick={() => void run()}>
                  {busy ? "Clearing…" : "Clear cache"}
                </button>
              </div>
            </div>
          </div>,
          document.body,
        )}
      {tailoring && tailor && (
        <TailorDialog
          {...tailor}
          onClose={() => {
            setTailoring(false);
            trigger.current?.focus();
          }}
        />
      )}
      {createPortal(
        <div className="cache-toast-host" role="status" aria-live="polite">
          {toast && (
            <div className="cache-toast" data-kind={toast.failed ? "failed" : "ok"}>
              <span className="cache-toast-text">{toast.text}</span>
              {toast.action && (
                <button
                  type="button"
                  className="btn cache-toast-action"
                  onClick={() => {
                    const run = toast.action!.run;
                    toasts.clear();
                    run();
                  }}
                >
                  {toast.action.label}
                </button>
              )}
              <button type="button" className="hl-close" aria-label="Dismiss" onClick={() => toasts.clear()}>
                &times;
              </button>
            </div>
          )}
        </div>,
        document.body,
      )}
    </span>
  );
}
