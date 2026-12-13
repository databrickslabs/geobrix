import { useStrata } from "../context";
import { useQuery } from "../queries/useQuery";
import { Size } from "../scale/ScaleViews";
import type { Row } from "../queries/client";

/** One number of the card: its figure and what it counts. */
function Figure({ k, value, label }: { k: string; value: string; label: string }) {
  return (
    <div className="change-fig" data-figure={k}>
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}

const count = (v: unknown): string => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? "–" : Number(v).toLocaleString("en-US"));
const acres = (v: unknown): string => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? "–" : Number(v).toLocaleString("en-US", { maximumFractionDigits: 1 }));

/** The lease's row of `change_summary`: the card is Lease A's (the hero lease), where the change is found. */
export const rowOf = (rows: Row[], lease: string): Row | undefined => rows.find((r) => String(r.aoi_name) === lease);

/** The three numbers of what changed between the two flights over Lease A, and the size of what they were found in. */
export function ChangeCard() {
  const { queries, guard } = useStrata();
  const q = useQuery(queries, "change_summary", undefined, guard);
  const row = rowOf(q.rows, "hero");
  return (
    <aside className="card change-card" aria-label="New ground on Lease A" data-state={q.status}>
      <p className="kicker-sm">Lease A{row ? ` · ${String(row.since_year)} to ${String(row.to_year)}` : ""}</p>
      <h2 className="monster-title">New ground</h2>
      <dl className="change-figs">
        <Figure k="acres" value={acres(row?.disturbed_acres_new)} label="acres of new disturbance" />
        <Figure k="pads" value={count(row?.new_pads)} label="new pads (1 to 5 acres)" />
        <Figure k="nowell" value={count(row?.pads_without_well_100m)} label="with no well within 100 m" />
      </dl>
      <p className="monster-latency">
        <Size k="change" />
      </p>
      {row?.note != null && String(row.note) !== "" && <p className="panel-note">{String(row.note)}</p>}
      {q.status === "error" && <p className="panel-note">The change summary could not be read: {q.error}</p>}
      {q.source === "recorded" && <span className="chip chip-recorded">recorded</span>}
    </aside>
  );
}
