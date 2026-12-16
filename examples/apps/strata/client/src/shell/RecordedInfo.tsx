import { useEffect, useId, useRef, useState, useSyncExternalStore } from "react";
import { fetchRecordingInfo, recording as sessionRecording, type RecordingInfo, type RecordingStore } from "../recording";

/** The date and time of a recording, in the viewer's own zone and language. */
export function whenRecorded(iso: string | null): string {
  const d = iso === null ? null : new Date(iso);
  if (!d || Number.isNaN(d.getTime())) return "date unknown";
  return d.toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
}

const plural = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;

/** What a recording holds, as a line: "14 steps, 70 calls". A recording whose steps were not timed says only its calls. */
export function holdsWords(i: Pick<RecordingInfo, "steps" | "calls">): string {
  return i.steps > 0 ? `${plural(i.steps, "step", "steps")}, ${plural(i.calls, "call", "calls")}` : plural(i.calls, "call", "calls");
}

/** What always stays live, whatever the mode says. */
export const ALWAYS_LIVE = "Map tiles from the Volume always load live; an engine tile the recording lacks comes from the Volume, marked.";

function Details({ name, onLive, store, load }: { name: string | null; onLive: () => void; store: RecordingStore; load: (name: string) => Promise<RecordingInfo | null> }) {
  const counts = useSyncExternalStore(store.subscribeCounts, store.counts);
  // undefined while it is read, null when the server had nothing to say.
  const [info, setInfo] = useState<RecordingInfo | null | undefined>(undefined);
  useEffect(() => {
    if (!name) return;
    let alive = true;
    setInfo(undefined);
    load(name).then(
      (i) => alive && setInfo(i),
      () => alive && setInfo(null),
    );
    return () => {
      alive = false;
    };
  }, [name, load]);
  return (
    <>
      {name ? (
        <>
          <p className="rec-pop-name">{name}</p>
          {info === undefined && <p className="rec-pop-line">Reading the recording&hellip;</p>}
          {info === null && <p className="rec-pop-line">The recording&rsquo;s details could not be read.</p>}
          {info && (
            <>
              <p className="rec-pop-line" data-field="when">Recorded: {whenRecorded(info.startedAt)}</p>
              <p className="rec-pop-line" data-field="holds">Holds {holdsWords(info)}</p>
            </>
          )}
        </>
      ) : (
        <p className="rec-pop-line">Answers come from the results built into the app.</p>
      )}
      <p className="rec-pop-head">This session so far</p>
      <dl className="rec-pop-counts">
        <div data-count="played">
          <dt>Played from the recording</dt>
          <dd>{counts.played}</dd>
        </div>
        <div data-count="live">
          <dt>Went live: the recording lacked them</dt>
          <dd>{counts.live}</dd>
        </div>
        <div data-count="refused">
          <dt>Refused as not sent</dt>
          <dd>{counts.refused}</dd>
        </div>
      </dl>
      <p className="rec-pop-line rec-pop-always">{ALWAYS_LIVE}</p>
      <button type="button" className="btn rec-pop-live" onClick={onLive}>
        Go live
      </button>
    </>
  );
}

/**
 * The footer's "recorded" label, as a button: what the recording is and what this session has had from it, in a popover that
 * is closed until it is asked for. Escape or a click outside closes it, and the focus goes back to the label.
 */
export function RecordedInfo({ name, onLive, store = sessionRecording, load = fetchRecordingInfo }: { name: string | null; onLive: () => void; store?: RecordingStore; load?: (name: string) => Promise<RecordingInfo | null> }) {
  const [open, setOpen] = useState(false);
  const box = useRef<HTMLSpanElement>(null);
  const trigger = useRef<HTMLButtonElement>(null);
  const id = useId();
  useEffect(() => {
    if (!open) return;
    const away = (e: MouseEvent) => {
      if (!box.current?.contains(e.target as Node)) setOpen(false);
    };
    const key = (e: KeyboardEvent) => {
      if (e.key !== "Escape") return;
      setOpen(false);
      trigger.current?.focus();
    };
    document.addEventListener("mousedown", away);
    document.addEventListener("keydown", key);
    return () => {
      document.removeEventListener("mousedown", away);
      document.removeEventListener("keydown", key);
    };
  }, [open]);
  return (
    <span className="rec-wrap" ref={box}>
      <button ref={trigger} type="button" className="badge-recorded" aria-haspopup="dialog" aria-expanded={open} aria-controls={open ? id : undefined} data-tip="Recorded mode: click for details" onClick={() => setOpen((o) => !o)}>
        recorded{name ? ` · ${name}` : ""}
      </button>
      {open && (
        <div id={id} className="rec-pop" role="dialog" aria-label="Recorded mode">
          <Details name={name} store={store} load={load} onLive={onLive} />
        </div>
      )}
    </span>
  );
}
