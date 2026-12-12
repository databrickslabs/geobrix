import { useEffect, useRef, useState } from "react";
import { actTotals, fmtBytes, fmtCost, fmtCount, fmtDuration, overall, pipelineCompute } from "./model";
import { useScale, useSize } from "./context";

/** The words that say how big the thing under a number was ("1 of 314,514 tiles"), from the scale tables. */
export function Size({ k, className = "size" }: { k: string; className?: string }) {
  const text = useSize(k);
  return (
    <span className={className} data-size={k}>
      {text}
    </span>
  );
}

const CLASS_LABELS: Record<string, string> = { vector: "Vector", raster: "Raster", tiles: "Tiles", telemetry: "Telemetry", serving: "Serving" };
export const classLabel = (c: string): string => CLASS_LABELS[c] ?? c;

/** "Data in play" for the act in view: its total size, rows and files, and a small breakdown per asset class on a click. */
export function DataChip({ act }: { act: string }) {
  const m = useScale();
  const t = actTotals(m, act);
  const [open, setOpen] = useState(false);
  const box = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (!open) return;
    const away = (e: MouseEvent) => {
      if (!box.current?.contains(e.target as Node)) setOpen(false);
    };
    const key = (e: KeyboardEvent) => {
      if (e.key === "Escape") setOpen(false);
    };
    document.addEventListener("mousedown", away);
    document.addEventListener("keydown", key);
    return () => {
      document.removeEventListener("mousedown", away);
      document.removeEventListener("keydown", key);
    };
  }, [open]);
  const measured = t.classes.length > 0;
  return (
    <div className="data-chip-wrap" ref={box}>
      <button type="button" className="data-chip" aria-expanded={open} aria-controls="data-in-play" data-measured={measured ? "1" : "0"} data-tip={"Data in play\nWhat this act reads, from the scale tables"} onClick={() => setOpen((o) => !o)}>
        <span className="data-chip-label">Data in play</span>
        {measured ? (
          <>
            <b>{fmtBytes(t.bytes)}</b>
            <span>{fmtCount(t.rows)} rows</span>
            <span>{fmtCount(t.files)} files</span>
          </>
        ) : (
          <span>size not measured</span>
        )}
      </button>
      {open && (
        <div className="data-pop" id="data-in-play" role="region" aria-label="Data in play, by asset class">
          <table className="data-table">
            <thead>
              <tr>
                <th scope="col">Asset class</th>
                <th scope="col" className="num">Size</th>
                <th scope="col" className="num">Rows</th>
                <th scope="col" className="num">Files</th>
              </tr>
            </thead>
            <tbody>
              {t.classes.map((c) => (
                <tr key={c.assetClass}>
                  <th scope="row">{classLabel(c.assetClass)}</th>
                  <td className="num">{fmtBytes(c.bytes)}</td>
                  <td className="num">{c.rows ? fmtCount(c.rows) : "–"}</td>
                  <td className="num">{c.files ? fmtCount(c.files) : "–"}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {!measured && <p className="panel-note">The scale tables have no rows for this act yet.</p>}
        </div>
      )}
    </div>
  );
}

/** The scale of the whole demo: size and rows per asset class, the pipeline's compute, and the biggest run of each step. */
export function ScaleBody({ compact = false, wide = false }: { compact?: boolean; wide?: boolean }) {
  const m = useScale();
  const classes = overall(m);
  const pc = pipelineCompute(m);
  const total = classes.reduce((a, c) => a + c.bytes, 0);
  return (
    <div className={`scale-body${compact ? " is-compact" : ""}${wide ? " is-wide" : ""}`} data-state={m.ready ? "ready" : "loading"}>
      <table className="data-table scale-classes">
        <caption className="visually-hidden">Data per asset class</caption>
        <thead>
          <tr>
            <th scope="col">Asset class</th>
            <th scope="col" className="num">Size</th>
            <th scope="col" className="num">Rows</th>
            <th scope="col" className="num">Files</th>
          </tr>
        </thead>
        <tbody>
          {classes.map((c) => (
            <tr key={c.assetClass}>
              <th scope="row">{classLabel(c.assetClass)}</th>
              <td className="num">{fmtBytes(c.bytes)}</td>
              <td className="num">{c.rows ? fmtCount(c.rows) : "–"}</td>
              <td className="num">{c.files ? fmtCount(c.files) : "–"}</td>
            </tr>
          ))}
          <tr className="scale-total">
            <th scope="row">All</th>
            <td className="num">{fmtBytes(total)}</td>
            <td className="num">{fmtCount(classes.reduce((a, c) => a + c.rows, 0))}</td>
            <td className="num">{fmtCount(classes.reduce((a, c) => a + c.files, 0))}</td>
          </tr>
        </tbody>
      </table>
      <p className="scale-compute">
        Pipeline compute <b>{fmtDuration(pc.seconds)}</b>, cost <b data-cost={pc.costUsd === null ? "not-measured" : "measured"}>{fmtCost(pc.costUsd)}</b>
        {pc.costUsd === null && pc.reason ? <span className="scale-why"> ({pc.reason})</span> : null}
      </p>
      {!compact && (
        <table className="data-table scale-runs">
          <caption className="kicker-sm">The biggest single run of each step</caption>
          <thead>
            <tr>
              <th scope="col">Step</th>
              <th scope="col" className="num">Input</th>
              <th scope="col" className="num">Rows</th>
              <th scope="col" className="num">Time</th>
              <th scope="col" className="num">Cost</th>
            </tr>
          </thead>
          <tbody>
            {m.runs.map((r) => (
              <tr key={r.step}>
                <th scope="row">{r.step.replace(/_/g, " ")}</th>
                <td className="num">{fmtBytes(r.inputBytes)}</td>
                <td className="num">{r.rows ? fmtCount(r.rows) : "–"}</td>
                <td className="num">{fmtDuration(r.seconds)}</td>
                <td className="num" data-cost={r.costUsd === null ? "not-measured" : "measured"}>{fmtCost(r.costUsd)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {!m.ready && <p className="panel-note">Reading the scale tables…</p>}
    </div>
  );
}

/** On the basin map: the scale of everything it shows. */
export function ScaleCard() {
  return (
    <aside className="card scale-card" aria-label="The scale of the data">
      <p className="kicker-sm">Scale of the data</p>
      <ScaleBody compact />
    </aside>
  );
}

/** The architecture act's step on scale: the same, with the biggest run of each step. */
export function ScalePanel() {
  return (
    <div className="card scale-panel">
      <ScaleBody wide />
    </div>
  );
}
