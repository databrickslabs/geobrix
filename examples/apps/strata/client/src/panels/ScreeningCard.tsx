import { useState, useSyncExternalStore } from "react";
import { api as defaultApi, type Api, type ScreeningRead } from "../api";
import { useStrata } from "../context";
import { flyRequests } from "../map/flyRequests";
import type { Row } from "../queries/client";
import { recorded } from "../queries/recorded";
import { useQuery } from "../queries/useQuery";
import { recording } from "../recording";
import { fmtBytes, fmtCount } from "../scale/model";
import { Size } from "../scale/ScaleViews";
import { HoodMark } from "../shell/hood";
import type { ClassCounts } from "../map/screeningClasses";
import { ClassPips } from "./ClassPips";
import { formatMs } from "./results";

const num = (v: unknown): number | null => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? null : Number(v));

/** What the screening did, in the words of the headline: the areas, the input it read, and the seconds, all from `scale_screening_run`. Null until the row is there. */
export function screeningHeadline(run: Row | undefined): string | null {
  const areas = num(run?.areas);
  const bytes = num(run?.input_bytes);
  const rows = num(run?.input_rows);
  const seconds = num(run?.seconds);
  if (areas === null || bytes === null || rows === null || seconds === null) return null;
  return `Screened ${areas.toLocaleString("en-US")} lease-sized areas over ${fmtBytes(bytes)} (${fmtCount(rows)} rows) in ${seconds.toLocaleString("en-US", { maximumFractionDigits: 1 })} s on DBSQL`;
}

export const ENGINES: { id: ScreeningRead["engine"]; label: string }[] = [
  { id: "dbsql", label: "SQL warehouse" },
  { id: "rt", label: "Lakehouse//RT" },
  { id: "lakebase", label: "Lakebase" },
];

type Reads = Partial<Record<ScreeningRead["engine"], { ms: number | null; note?: string } | { error: string }>>;

/** What each engine reads: the Delta table, or its synced copy. */
const READS_FROM: Record<ScreeningRead["engine"], string> = { dbsql: "the Delta table", rt: "the Delta table", lakebase: "its synced copy" };

/** The measured times recorded mode plays: the recorded result of `screening_reads` (made by scripts/measure_screening.py), bundled with the client. */
export function recordedReads(rows: Row[] | undefined): { reads: Reads; note: string | null } {
  const reads: Reads = {};
  for (const r of rows ?? []) {
    const id = ENGINES.find((e) => e.id === r.engine)?.id;
    if (id) reads[id] = { ms: num(r.ms) };
  }
  return { reads, note: rows?.[0]?.note == null ? null : String(rows[0].note) };
}

/** The basin screening over the map: what it did, the ten best cells of the first area (a click flies to one), and the best cell read three ways. */
export function ScreeningCard({ api = defaultApi }: { api?: Api }) {
  const { queries, guard } = useStrata();
  const run = useQuery(queries, "scale_screening_run", undefined, guard);
  const top = useQuery(queries, "scale_screening_top", undefined, guard);
  const headline = screeningHeadline(run.rows[0]);
  const best = top.rows[0];
  const [live, setLive] = useState<Reads>({});
  const [busy, setBusy] = useState(false);
  const [selected, setSelected] = useState<string | null>(null);
  // In recorded mode nothing is sent: the times are the ones measured on the dev workspace, bundled with the client. Live, the button reads the cell.
  const mode = useSyncExternalStore(recording.subscribe, recording.get).mode;
  const isRecorded = mode === "recorded";
  const played = recordedReads(recorded.screening_reads);
  const reads = isRecorded ? played.reads : live;
  const note = isRecorded ? played.note : (Object.values(live).flatMap((v) => (v && !("error" in v) && v.note ? [v.note] : []))[0] ?? null);

  async function readAll() {
    if (!best || busy) return;
    setBusy(true);
    setLive({});
    // One after another, so no engine is timed while another is working.
    for (const e of ENGINES) {
      try {
        const r = await api.screening.read(e.id, String(best.cell_id));
        setLive((p) => ({ ...p, [e.id]: { ms: r.ms, note: r.note } }));
      } catch (err) {
        setLive((p) => ({ ...p, [e.id]: { error: err instanceof Error ? err.message : String(err) } }));
      }
    }
    setBusy(false);
  }

  function fly(r: Row) {
    const [w, s, e, n] = [r.west, r.south, r.east, r.north].map(Number);
    // The cell is framed with its neighbours: two and a half cells of room on every side.
    if ([w, s, e, n].every(Number.isFinite)) flyRequests.request([w - 2.5 * (e - w), s - 2.5 * (n - s), e + 2.5 * (e - w), n + 2.5 * (n - s)], String(r.cell_id));
    setSelected(String(r.cell_id));
  }

  return (
    <aside className="card screening-card" aria-label="Basin screening" data-state={run.status} data-mode={mode}>
      <p className="kicker-sm">Basin screening</p>
      <h2 className="screening-headline" data-headline>
        {headline ?? "Screening not measured"}
      </h2>
      <div className="hood-host screening-top-wrap">
        <HoodMark id="scale_screened" />
        <p className="screening-head" aria-hidden="true">
          <span className="rank">#</span>
          <span className="where">Best cells</span>
          <span className="hits">Classes</span>
          <span className="wells">Active wells</span>
        </p>
        <ol className="screening-top" aria-label="The ten best cells of Loving and Ward, by classes of asset present, then active wells, then pipeline km">
          {top.rows.map((r) => (
            <li key={String(r.cell_id)}>
              <button type="button" className={`screening-row${selected === String(r.cell_id) ? " is-selected" : ""}`} data-cell={String(r.cell_id)} onClick={() => fly(r)} title="Fly to this cell">
                <span className="rank">{String(r.rank)}</span>
                <span className="where">{`${r.county}, ${r.state}`}</span>
                <span className="hits">{`${r.classes_hit} of 8`} <ClassPips row={r as ClassCounts} /></span>
                <span className="wells">{num(r.wells_active)?.toLocaleString("en-US") ?? "–"}</span>
              </button>
            </li>
          ))}
        </ol>
      </div>
      <div className="screening-reads hood-host" data-reads>
        <HoodMark id="reads" />
        {isRecorded ? (
          <p className="screening-reads-title">The best cell, read three ways</p>
        ) : (
          <button type="button" className="btn" disabled={!best || busy} onClick={() => void readAll()}>
            {busy ? "Reading…" : "Read the top cell three ways"}
          </button>
        )}
        <ul aria-live="polite">
          {ENGINES.map((e) => {
            const v = reads[e.id];
            return (
              <li key={e.id} data-engine={e.id}>
                <span className="engine-name">
                  {e.label}
                  <small>
                    {READS_FROM[e.id]} · <Size k="screenedRow" />
                  </small>
                </span>
                <b data-ms>{v === undefined ? "–" : "error" in v ? "failed" : v.ms === null ? "live only" : formatMs(v.ms)}</b>
              </li>
            );
          })}
        </ul>
        {note && (
          <p className="panel-note" data-note>
            {note}
          </p>
        )}
        {Object.values(reads).some((v) => v && "error" in v) && <p className="panel-note">{Object.values(reads).flatMap((v) => (v && "error" in v ? [v.error] : []))[0]}</p>}
      </div>
    </aside>
  );
}
