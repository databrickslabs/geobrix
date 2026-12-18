import { useCallback, useEffect, useRef, useState, useSyncExternalStore } from "react";
import { rehearseApi, type RehearseApi, type RehearsalStatus } from "../api";
import type { RecordingState } from "../recording";
import { formatDuration } from "../../../server/timing";
import { clock } from "./clock";
import { paceWords } from "./pace";

interface Props {
  open: boolean;
  onClose: () => void;
  recording: RecordingState;
  onLive: () => void;
  onRecorded: () => void;
  onChoose: (name: string) => void;
  showTimer: boolean;
  onTimer: () => void;
  /** Skim: the arrow keys skip the steps the act script marks as quick ones. */
  skim: boolean;
  onSkim: () => void;
  /** The talk's time in seconds: the critical path (every step that is not skim), the full run, and the critical path still to come from the step in view. */
  pace?: { critical: number; full: number; left: number };
  api?: RehearseApi;
}

/** The name a rehearsal starts under: the date and minute, so each run is its own recording. */
export function rehearsalName(d: Date = new Date()): string {
  const p = (n: number) => String(n).padStart(2, "0");
  return `rehearsal-${d.getFullYear()}${p(d.getMonth() + 1)}${p(d.getDate())}-${p(d.getHours())}${p(d.getMinutes())}`;
}

export function megabytes(bytes: number): string {
  return `${(bytes / 1024 / 1024).toFixed(bytes < 1024 * 1024 * 10 ? 1 : 0)} MB`;
}

/** What the rehearsal line says. */
export function rehearsalLine(s: RehearsalStatus | null): string {
  if (!s) return "Asking the app server...";
  if (!s.enabled) return s.reason ?? "No place for recordings is set up.";
  if (!s.recording) return "Not recording.";
  const base = `Recording ${s.recording}: ${s.captured} responses, ${megabytes(s.bytes)} of ${megabytes(s.maxBytes)}.`;
  // A write that failed is an error, not a response left out: the rehearsal is not being kept.
  if (s.error) return `${base} ${s.failed} could not be written: ${s.error}`;
  if (s.full) return `${base} The recording is full: nothing more is kept.`;
  return s.skipped > 0 ? `${base} ${s.skipped} not kept.` : base;
}

/**
 * The presenter's menu, hidden until `?presenter=1` or Shift+P: start and stop a rehearsal, choose the recording that
 * answers in recorded mode, switch live and recorded, and show or hide the timer.
 */
export function PresenterMenu({ open, onClose, recording, onLive, onRecorded, onChoose, showTimer, onTimer, skim, onSkim, pace, api = rehearseApi }: Props) {
  const [names, setNames] = useState<string[]>([]);
  const [status, setStatus] = useState<RehearsalStatus | null>(null);
  // Whether this app can rehearse at all (STRATA_REHEARSAL=1): without it the controls are not drawn.
  const [canRehearse, setCanRehearse] = useState(false);
  const [name, setName] = useState(() => rehearsalName());
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const ref = useRef<HTMLElement>(null);
  const used = useSyncExternalStore(clock.subscribe, clock.get);

  const refresh = useCallback(async (signal?: AbortSignal) => {
    try {
      const r = await api.recordings(signal);
      setNames(r.names);
      setCanRehearse(r.rehearsal);
      if (r.rehearsal) setStatus(await api.status(signal));
    } catch (e) {
      if (!signal?.aborted) setError(e instanceof Error ? e.message : String(e));
    }
  }, [api]);

  // While it is open, the status is read every 2 s so the count of captured responses moves.
  useEffect(() => {
    if (!open) return;
    const ac = new AbortController();
    setName(rehearsalName());
    void refresh(ac.signal);
    const t = window.setInterval(() => void refresh(ac.signal), 2000);
    ref.current?.querySelector<HTMLElement>("button, select, input")?.focus();
    return () => {
      ac.abort();
      window.clearInterval(t);
    };
  }, [open, refresh]);

  if (!open) return null;

  const act = async (fn: () => Promise<unknown>) => {
    setBusy(true);
    setError(null);
    try {
      await fn();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
      void refresh();
    }
  };
  const recordingNow = !!status?.recording;

  return (
    <aside
      ref={ref}
      className="presenter card"
      role="dialog"
      aria-modal="false"
      aria-labelledby="presenter-title"
      onKeyDown={(e) => {
        if (e.key === "Escape") onClose();
      }}
    >
      <div className="presenter-head">
        <h2 id="presenter-title" className="presenter-title">
          Presenter menu
        </h2>
        <button type="button" className="hl-close" aria-label="Close the presenter menu" onClick={onClose}>
          &times;
        </button>
      </div>

      <section aria-label="Live or recorded" className="presenter-row">
        <button type="button" className="chip" role="switch" data-tip={"Live or recorded\nRecorded plays answers back; R toggles"} aria-checked={recording.mode === "recorded"} onClick={recording.mode === "recorded" ? onLive : onRecorded}>
          {recording.mode === "recorded" ? "Recorded" : "Live"}
        </button>
        <label className="foot-label presenter-field" data-tip={"Recording\nThe rehearsal that answers in recorded mode"}>
          Recording{" "}
          <select value={recording.name ?? ""} onChange={(e) => onChoose(e.target.value)} disabled={names.length === 0}>
            {recording.name === null && <option value="">{names.length ? "(built-in results)" : "(none yet)"}</option>}
            {recording.name !== null && !names.includes(recording.name) && <option value={recording.name}>{recording.name}</option>}
            {names.map((n) => (
              <option key={n} value={n}>
                {n}
              </option>
            ))}
          </select>
        </label>
      </section>

      {canRehearse && (
      <section aria-label="Rehearsal" className="presenter-col">
        <label className="field" data-tip={"Rehearsal name\nThe recording is kept under it"}>
          <span className="field-label">Rehearsal name</span>
          <input value={name} onChange={(e) => setName(e.target.value)} disabled={recordingNow} spellCheck={false} />
        </label>
        <div className="btn-row">
          <button type="button" className="btn btn-primary" data-tip={"Start rehearsal\nKeeps every answer and each step's time"} disabled={busy || recordingNow || status?.enabled === false} onClick={() => act(() => api.start(name))}>
            Start rehearsal
          </button>
          <button type="button" className="btn" data-tip={"Stop\nEnds the rehearsal and keeps it"} disabled={busy || !recordingNow} onClick={() => act(() => api.stop())}>
            Stop
          </button>
          {recordingNow && (
            <button type="button" className="btn" disabled={busy} title="Start again under the same name, replacing it" onClick={() => act(async () => { await api.stop(); await api.start(status?.recording ?? name, true); })}>
              Restart
            </button>
          )}
        </div>
        <p className={status?.error ? "engine-error" : "engine-note"} role={status?.error ? "alert" : "status"}>
          {rehearsalLine(status)}
        </p>
        {error && <p className="engine-error">{error}</p>}
      </section>
      )}

      {pace && (
        <section aria-label="Time" className="presenter-col presenter-pace">
          <p className="engine-note">
            Critical path <b>{formatDuration(pace.critical)}</b> · full run <b>{formatDuration(pace.full)}</b>
          </p>
          {showTimer && (
            <p className="engine-note" role="status">
              Used <b>{formatDuration(used)}</b> · critical path left <b>{formatDuration(pace.left)}</b>
              <span data-pace> · {paceWords(used, pace.critical, pace.left)}</span>
            </p>
          )}
        </section>
      )}

      <section aria-label="Timer" className="presenter-row">
        <label className="foot-label presenter-field" data-tip={"Timer\nCounts against the critical path"}>
          <input type="checkbox" checked={showTimer} onChange={onTimer} /> Show the timer (T)
        </label>
        <label className="foot-label presenter-field" title="The arrow keys, PageUp and PageDown skip the steps marked as quick ones. A dot click still goes to them.">
          <input type="checkbox" checked={skim} onChange={onSkim} /> Skim
        </label>
      </section>
    </aside>
  );
}
