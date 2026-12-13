import { useStrata } from "../context";
import { useQuery } from "../queries/useQuery";
import type { Row } from "../queries/client";
import { fmtBytes, fmtDuration } from "../scale/model";

/** The input in gigabytes to a tenth, as the headline says it ("101.6 GB"): the scale tables round a hundred gigabytes to a whole one. */
const gigabytes = (b: number): string => (b >= 1e9 ? `${(b / 1e9).toFixed(1)} GB` : fmtBytes(b));
import { HoodMark } from "../shell/hood";

const num = (v: unknown): number | null => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? null : Number(v));
const whole = (v: number): string => Math.round(v).toLocaleString("en-US");

/**
 * The headline of the change over Loving and Ward, from the one row of `scale_change_summary`: the acres, the new pads, the pads with no well record within 100 m,
 * and the imagery it was found in. Every number is the table's, and so are the two flights. Null until the row is there.
 */
export function changeHeadline(r: Row | undefined): string | null {
  const acres = num(r?.disturbed_acres_new);
  const pads = num(r?.new_pads);
  const nowell = num(r?.pads_without_well_100m);
  const bytes = num(r?.input_bytes);
  const since = num(r?.since_year);
  const to = num(r?.to_year);
  if (acres === null || pads === null || nowell === null || bytes === null || since === null || to === null) return null;
  return `${whole(acres)} acres newly disturbed since ${since} · ${whole(pads)} new pads · ${whole(nowell)} with no well record within 100 m · from ${gigabytes(bytes)} of NAIP (${since} + ${to})`;
}

/** What the run took: the minutes the parts ran side by side, and the minutes of compute they added up to. Null where the row has neither. */
export function changeTook(r: Row | undefined): string | null {
  const wall = num(r?.wall_minutes);
  const machine = num(r?.machine_minutes);
  if (wall === null || machine === null) return null;
  return `computed in ${fmtDuration(wall * 60)} of wall-clock time, ${fmtDuration(machine * 60)} of compute`;
}

/** The change over the two counties of AOI-S, in one headline, with the time it took and the size of what it read. */
export function ScaleChangeCard() {
  const { queries, guard } = useStrata();
  const q = useQuery(queries, "scale_change_summary", undefined, guard);
  const row = q.rows[0];
  const headline = changeHeadline(row);
  const took = changeTook(row);
  return (
    <aside className="card scale-change-card hood-host" aria-label="The change over Loving and Ward" data-state={q.status}>
      <HoodMark id="scale_change" />
      <p className="kicker-sm">{row ? `${String(row.label)} · ${String(row.since_year)} to ${String(row.to_year)}` : "Loving and Ward"}</p>
      <h2 className="scale-change-headline" data-headline>
        {headline ?? "Change not measured"}
      </h2>
      {took && (
        <p className="monster-latency" data-took>
          {took}
        </p>
      )}
      {row && num(row.polygons) !== null && (
        <p className="monster-latency" data-polygons>
          {whole(Number(row.polygons))} polygons, each a place the newer flight shows bare ground the older one does not
        </p>
      )}
      {q.status === "error" && <p className="panel-note">The summary could not be read: {q.error}</p>}
    </aside>
  );
}
