import { useEffect, useRef, useState } from "react";
import { billedTotal, holdingsFor, longestRuns, measuredOn, scaleScope, fmtBytes, fmtCost, fmtDuration, fmtTotals, countOf, pipelineCompute, runCost, totalsFor } from "./model";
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
  const t = totalsFor(m, scaleScope(act));
  const f = fmtTotals(t);
  const whole = act === "basin";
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
  const on = measuredOn(m);
  const held = holdingsFor(m, scaleScope(act));
  return (
    <div className="data-chip-wrap" ref={box}>
      <button type="button" className="data-chip" aria-expanded={open} aria-controls="data-in-play" data-measured={measured ? "1" : "0"} data-tip={`Data in play\nWhat this act reads, from the scale tables${held ? `\n${held.line}${held.copies ? `\n${held.copies}` : ""}` : ""}${on ? `\nProcessed in the scale run, ${on}` : ""}`} onClick={() => setOpen((o) => !o)}>
        <span className="data-chip-label">{whole ? "Data in play · whole demo" : "Data in play"}</span>
        {measured ? (
          <>
            <b data-total="size">{f.size}</b>
            <span data-total="rows">{f.rows}</span>
            <span data-total="files">{f.files}</span>
          </>
        ) : (
          <span>size not measured</span>
        )}
      </button>
      {open && (
        <div className="data-pop" id="data-in-play" role="region" aria-label="Data in play, by asset class">
          <ClassTable classes={t.classes} />
          {t.bytesUnknown > 0 && <p className="panel-note">{t.bytesUnknown} objects are views whose size is not exposed: their rows are counted, their bytes are not.</p>}
          {!measured && <p className="panel-note">The scale tables have no rows for this act yet.</p>}
        </div>
      )}
    </div>
  );
}

function ClassTable({ classes }: { classes: ReturnType<typeof totalsFor>["classes"] }) {
  return (
    <table className="data-table">
      <thead>
        <tr>
          <th scope="col">Asset class</th>
          <th scope="col" className="num">Size</th>
          <th scope="col" className="num">Count</th>
          <th scope="col" className="num">Files</th>
        </tr>
      </thead>
      <tbody>
        {classes.map((c) => (
          <tr key={c.assetClass} data-class={c.assetClass}>
            <th scope="row">{classLabel(c.assetClass)}</th>
            <td className="num">{fmtBytes(c.bytes)}</td>
            <td className="num">{countOf(c.assetClass, c)}</td>
            <td className="num">{c.files ? fmtTotals({ bytes: 0, rows: 0, files: c.files }).files : "–"}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/** The scale of an act's data: size and counts per asset class (the act's total is the chip's), the pipeline's compute, and the biggest run of each step. */
export function ScaleBody({ act = "all", compact = false, wide = false }: { act?: string; compact?: boolean; wide?: boolean }) {
  const m = useScale();
  const t = totalsFor(m, act);
  const f = fmtTotals(t);
  const pc = pipelineCompute(m);
  const billed = billedTotal(m);
  return (
    <div className={`scale-body${compact ? " is-compact" : ""}${wide ? " is-wide" : ""}`} data-state={m.ready ? "ready" : "loading"}>
      <table className="data-table scale-classes">
        <caption className="visually-hidden">Data per asset class</caption>
        <thead>
          <tr>
            <th scope="col">Asset class</th>
            <th scope="col" className="num">Size</th>
            <th scope="col" className="num">Count</th>
            <th scope="col" className="num">Files</th>
          </tr>
        </thead>
        <tbody>
          {t.classes.map((c) => (
            <tr key={c.assetClass} data-class={c.assetClass}>
              <th scope="row">{classLabel(c.assetClass)}</th>
              <td className="num">{fmtBytes(c.bytes)}</td>
              <td className="num">{countOf(c.assetClass, c)}</td>
              <td className="num">{c.files ? fmtTotals({ bytes: 0, rows: 0, files: c.files }).files : "–"}</td>
            </tr>
          ))}
          <tr className="scale-total" data-total-row="1">
            <th scope="row">All</th>
            <td className="num" data-total="size">{f.size}</td>
            <td className="num" data-total="rows">{f.rows}</td>
            <td className="num" data-total="files">{f.files}</td>
          </tr>
        </tbody>
      </table>
      {t.bytesUnknown > 0 && <p className="panel-note scale-unknown">{t.bytesUnknown} objects are views whose size is not exposed: their rows are counted, their bytes are not.</p>}
      <p className="scale-compute">
        Pipeline compute <b>{fmtDuration(pc.seconds)}</b>
        {billed !== null && (
          <>
            {" "}
            · billed so far <b data-billed="1">{fmtCost(billed)}</b>
          </>
        )}
      </p>
      {!compact && (
        <table className="data-table scale-runs">
          <caption className="kicker-sm">The longest single runs, one for each step</caption>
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
            {longestRuns(m).shown.map((r) => (
              <tr key={r.family} data-step={r.family}>
                <th scope="row">
                  {r.family.replace(/_/g, " ")}
                  {r.parts > 1 && <span className="scale-whole">{` · ${r.parts} parts`}</span>}
                </th>
                <td className="num">{fmtBytes(r.inputBytes)}</td>
                <td className="num">{r.rows ? fmtTotals({ bytes: 0, rows: r.rows, files: 0 }).rows : "–"}</td>
                <td className="num">{fmtDuration(r.seconds)}</td>
                <td className="num" data-cost={runCost(r) ? "measured" : "none"}>
                  {runCost(r) ? (
                    <>
                      {runCost(r)!.text}
                      {runCost(r)!.whole && <span className="scale-whole"> run</span>}
                    </>
                  ) : (
                    "–"
                  )}
                </td>
              </tr>
            ))}
          </tbody>
          {longestRuns(m).more > 0 && (
            <tfoot>
              <tr data-more>
                <th scope="row" colSpan={5}>{`and ${longestRuns(m).more} more steps, each shorter`}</th>
              </tr>
            </tfoot>
          )}
        </table>
      )}
      {!m.ready && <p className="panel-note">Reading the scale tables…</p>}
    </div>
  );
}

/** On the basin map: the scale of what the basin shows. */
export function ScaleCard() {
  return (
    <aside className="card scale-card" aria-label="The scale of the data">
      <p className="kicker-sm">Scale of the data</p>
      <ScaleBody act={scaleScope("basin")} compact />
    </aside>
  );
}

/** The architecture act's step on scale: the same, for everything, with the biggest run of each step. */
export function ScalePanel() {
  return (
    <div className="card scale-panel">
      <ScaleBody act="all" wide />
    </div>
  );
}
