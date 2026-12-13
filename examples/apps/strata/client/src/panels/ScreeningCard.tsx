import { useState } from "react";
import { api as defaultApi, type Api, type ScreeningRead } from "../api";
import { useStrata } from "../context";
import { flyRequests } from "../map/flyRequests";
import type { Row } from "../queries/client";
import { useQuery } from "../queries/useQuery";
import { fmtBytes, fmtCount } from "../scale/model";
import { Size } from "../scale/ScaleViews";
import { HoodMark } from "../shell/hood";
import { useRecordedGuard } from "./recordedGuard";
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

/** The basin screening over the map: what it did, the ten best cells of the first area (a click flies to one), and the best cell read three ways. */
export function ScreeningCard({ api = defaultApi }: { api?: Api }) {
  const { queries, guard } = useStrata();
  const run = useQuery(queries, "scale_screening_run", undefined, guard);
  const top = useQuery(queries, "scale_screening_top", undefined, guard);
  const headline = screeningHeadline(run.rows[0]);
  const best = top.rows[0];
  const [reads, setReads] = useState<Reads>({});
  const [busy, setBusy] = useState(false);
  const [selected, setSelected] = useState<string | null>(null);
  const guardRecorded = useRecordedGuard();

  async function readAll() {
    if (!best || busy) return;
    setBusy(true);
    setReads({});
    // One after another, so no engine is timed while another is working.
    for (const e of ENGINES) {
      try {
        const r = await api.screening.read(e.id, String(best.cell_id));
        setReads((p) => ({ ...p, [e.id]: { ms: r.ms, note: r.note } }));
      } catch (err) {
        setReads((p) => ({ ...p, [e.id]: { error: err instanceof Error ? err.message : String(err) } }));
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
    <aside className="card screening-card" aria-label="Basin screening" data-state={run.status}>
      <p className="kicker-sm">Basin screening</p>
      <h2 className="screening-headline" data-headline>
        {headline ?? "Screening not measured"}
      </h2>
      <div className="hood-host screening-top-wrap">
        <HoodMark id="scale_screened" />
      <ol className="screening-top" aria-label="The ten best cells of Loving and Ward">
        {top.rows.map((r) => (
          <li key={String(r.cell_id)}>
            <button type="button" className={`screening-row${selected === String(r.cell_id) ? " is-selected" : ""}`} data-cell={String(r.cell_id)} onClick={() => fly(r)} aria-label={`Fly to cell ${r.rank}, ${r.county}, ${r.state}`}>
              <span className="rank">{String(r.rank)}</span>
              <span className="where">{`${r.county}, ${r.state}`}</span>
              <span className="hits">{`${r.classes_hit} of 8`}</span>
              <span className="wells">{`${num(r.wells)?.toLocaleString("en-US") ?? "–"} wells`}</span>
            </button>
          </li>
        ))}
      </ol>
      </div>
      <div className="screening-reads hood-host" data-reads>
        <HoodMark id="reads" />
        <button type="button" className="btn" disabled={!best || busy || guardRecorded.disabled} title={guardRecorded.title} onClick={() => void readAll()}>
          {busy ? "Reading…" : "Read the top cell three ways"}
        </button>
        <ul aria-live="polite">
          {ENGINES.map((e) => {
            const v = reads[e.id];
            return (
              <li key={e.id} data-engine={e.id}>
                <span>{e.label}</span>
                <b data-ms>{v === undefined ? "–" : "error" in v ? "failed" : v.ms === null ? "live only" : formatMs(v.ms)}</b>
              </li>
            );
          })}
        </ul>
        <p className="monster-latency">
          one cell of <Size k="screened" />
        </p>
        {Object.values(reads).flatMap((v) => (v && !("error" in v) && v.note ? [v.note] : []))[0] && (
          <p className="panel-note" data-note>
            {Object.values(reads).flatMap((v) => (v && !("error" in v) && v.note ? [v.note] : []))[0]}
          </p>
        )}
        {Object.values(reads).some((v) => v && "error" in v) && <p className="panel-note">{Object.values(reads).flatMap((v) => (v && "error" in v ? [v.error] : []))[0]}</p>}
      </div>
      {run.source === "recorded" && <span className="chip chip-recorded">recorded</span>}
    </aside>
  );
}
