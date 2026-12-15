import { useSyncExternalStore } from "react";
import { aoiChoice, currentDrawn, drawnAoi } from "../aoi";
import { useStrata } from "../context";
import type { Row } from "../queries/client";
import { useQuery } from "../queries/useQuery";
import { HoodMark } from "../shell/hood";
import { AoiSwitch } from "./AoiSwitch";
import { fmtNum } from "./format";

/** The statistics the step is about, in the order they are shown: slope is a percent grade, the threshold is 10%. */
export const METRICS: { metric: string; label: string }[] = [
  { metric: "slope_gt_10pct_acres", label: "Acres over 10% slope" },
  { metric: "disturbed_acres", label: "Disturbed acres" },
  { metric: "mean_slope_pct", label: "Mean slope" },
];

const UNITS: Record<string, string> = { acre: "acres", acres: "acres", pct: "%", "%": "%" };

export function show(value: number, unit: string): string {
  const u = UNITS[unit] ?? unit;
  return u === "%" ? `${fmtNum(value, 1)}%` : `${fmtNum(value, 1)} ${u}`;
}

/** The known metrics first, in their order; any other the function returns follows. */
export function ordered(rows: Row[]): Row[] {
  const rank = (m: unknown) => {
    const i = METRICS.findIndex((x) => x.metric === m);
    return i < 0 ? METRICS.length : i;
  };
  return [...rows].sort((a, b) => rank(a.metric) - rank(b.metric));
}

/**
 * The rows of the chosen AOI. The query already asks for one AOI; a result that carries the name of another (a recording
 * made for both) is cut to the chosen one, so a stale answer never shows the other lease's numbers.
 */
export function forAoi(rows: Row[], name: string): Row[] {
  return rows.filter((r) => r.aoi_name === undefined || r.aoi_name === name);
}

/** Slope and disturbance over the chosen preset AOI, shown beside the imagery, hillshade and slope layers. Read from a table: instant. */
export function AoiStats() {
  const { queries, guard } = useStrata();
  const name = useSyncExternalStore(aoiChoice.subscribe, aoiChoice.get);
  const drawn = currentDrawn(useSyncExternalStore(drawnAoi.subscribe, drawnAoi.get));
  const q = useQuery(queries, "aoi_stats_preset", { aoi_name: name }, guard);
  if (drawn) {
    // The precomputed table has the two leases only. A drawn area is read live, by the screening report in Engines.
    return (
      <div className="aoi-stats" data-state="ready" data-aoi="drawn">
        <AoiSwitch />
        <p className="panel-note">The saved raster numbers cover the two leases. A drawn area is read live: run the screening report in Engines.</p>
      </div>
    );
  }
  return (
    <div className="aoi-stats" data-state={q.status} data-aoi={name}>
      <AoiSwitch />
      <ul className="stat-grid">
        {ordered(forAoi(q.rows, name)).map((r) => (
          <li key={String(r.metric)} className="card stat hood-host">
            <span className="stat-label">{METRICS.find((m) => m.metric === r.metric)?.label ?? String(r.metric).replace(/_/g, " ")}</span>
            <span className="stat-value">{show(Number(r.value), String(r.unit))}</span>
            <HoodMark id={String(r.metric)} />
          </li>
        ))}
      </ul>
      <p className="panel-note" role="status">
        {q.status === "loading" && "Reading the raster statistics…"}
        {q.status === "error" && `The statistics could not be read: ${q.error}`}
        {q.status === "ready" && q.source === "recorded" && <span className="chip chip-recorded">recorded</span>}
      </p>
    </div>
  );
}
