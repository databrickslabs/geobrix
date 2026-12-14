import { useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import type { EngineConnect } from "../../../server/routes/engineConnect";
import { ENGINE_NAMES } from "../map/engineState";
import type { TileSource } from "./Footer";
import { TILE_SOURCES } from "./Footer";

type State = { status: "loading" } | { status: "error"; message: string } | { status: "ready"; engines: EngineConnect[] };

export async function fetchEngineConnect(fetchFn: typeof fetch = (...a) => fetch(...a), signal?: AbortSignal): Promise<EngineConnect[]> {
  const res = await fetchFn("/api/engines/connect", { signal });
  if (!res.ok) throw new Error(`the app answered ${res.status}`);
  return ((await res.json()) as { engines: EngineConnect[] }).engines;
}

function Rows({ rows }: { rows: { label: string; value: string }[] }) {
  return (
    <dl className="ec-rows">
      {rows.map((r) => (
        <div key={r.label} className="ec-row">
          <dt>{r.label}</dt>
          <dd>{r.value}</dd>
        </div>
      ))}
    </dl>
  );
}

function List({ items }: { items: string[] }) {
  return (
    <ul className="ec-list">
      {items.map((i) => (
        <li key={i}>{i}</li>
      ))}
    </ul>
  );
}

/** What it takes to connect to each engine, from the app's own configuration (/api/engines/connect). Opens on the engine the map is reading. */
export function EngineCard({ source, onClose, load = fetchEngineConnect }: { source: TileSource; onClose: () => void; load?: typeof fetchEngineConnect }) {
  const [state, setState] = useState<State>({ status: "loading" });
  const [which, setWhich] = useState<TileSource>(source);
  const close = useRef<HTMLButtonElement>(null);
  const titleId = useId();

  useEffect(() => {
    const ac = new AbortController();
    load(undefined, ac.signal)
      .then((engines) => setState({ status: "ready", engines }))
      .catch((e: unknown) => {
        if (!ac.signal.aborted) setState({ status: "error", message: e instanceof Error ? e.message : String(e) });
      });
    return () => ac.abort();
  }, [load]);
  useEffect(() => close.current?.focus(), []);

  const e = state.status === "ready" ? state.engines.find((x) => x.id === which) : undefined;
  return createPortal(
    <div className="cache-backdrop ec-backdrop" onMouseDown={(ev) => ev.target === ev.currentTarget && onClose()}>
      <div
        className="card ec-card"
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        data-engine-card={which}
        onKeyDown={(ev) => {
          // No key goes on to the page: the arrows are the presenter's steps.
          ev.stopPropagation();
          if (ev.key === "Escape") onClose();
        }}
      >
        <div className="ec-head">
          <h2 id={titleId} className="ec-title">
            How the map connects: {ENGINE_NAMES[which].label}
          </h2>
          <button ref={close} type="button" className="btn ec-close" onClick={onClose}>
            Close
          </button>
        </div>
        <div className="ec-tabs" role="group" aria-label="Engine">
          {TILE_SOURCES.map((t) => (
            <button key={t.id} type="button" className="chip" aria-pressed={which === t.id} onClick={() => setWhich(t.id)}>
              {t.label}
            </button>
          ))}
        </div>
        {state.status === "loading" && <p className="ec-note">Reading the app's configuration...</p>}
        {state.status === "error" && <p className="ec-note" role="alert">Connection details need the app server: {state.message}. In recorded mode, switch to live (R).</p>}
        {e && (
          <div className="ec-body">
            <p className="ec-summary">{e.summary}</p>
            <h3>Connects to</h3>
            <Rows rows={e.endpoint} />
            <h3>Identity</h3>
            <List items={e.identity} />
            <h3>Grants</h3>
            <List items={e.grants} />
            <h3>Protocol</h3>
            <List items={e.protocol} />
            <h3>Query</h3>
            <pre className="ec-code">{e.query}</pre>
            <h3>Snippet</h3>
            <pre className="ec-code" data-lang={e.snippet.lang}>{e.snippet.code}</pre>
            <h3>State now</h3>
            <ul className="ec-list ec-live">
              {e.live.map((f) => (
                <li key={f.label} data-ok={f.ok === undefined ? undefined : f.ok ? "1" : "0"}>
                  <b>{f.label}</b>: {f.value}
                </li>
              ))}
            </ul>
            {e.limits && <p className="ec-limits">{e.limits}</p>}
          </div>
        )}
      </div>
    </div>,
    document.body,
  );
}
