import { useStrata } from "../context";
import { useQuery } from "../queries/useQuery";
import { HoodMark } from "../shell/hood";
import { Size } from "../scale/ScaleViews";

const n = (v: unknown, digits = 0): string => (v === null || v === undefined || v === "" || !Number.isFinite(Number(v)) ? "–" : Number(v).toLocaleString("en-US", { maximumFractionDigits: digits }));

/** The proposed pad's viewshed over the map: how much ground can see the pad, from what height and how far, and what that was found in. */
export function ViewshedCard() {
  const { queries, guard } = useStrata();
  const q = useQuery(queries, "viewshed_summary", undefined, guard);
  const row = q.rows[0];
  return (
    <aside className="card viewshed-card hood-host" aria-label="What can see the pad" data-state={q.status}>
      <HoodMark id="visible_acres" />
      <p className="kicker-sm">Lease B · proposed pad</p>
      <h2 className="complex-title">Seen from the pad</h2>
      <p className="complex-big" data-figure="visible_acres">
        {n(row?.visible_acres)} <span>acres can see a {n(row?.observer_height_m, 1)} m structure on the pad</span>
      </p>
      <dl className="viewshed-facts">
        <div>
          <dt>Area</dt>
          <dd data-figure="visible_km2">{n(row?.visible_km2, 1)} km²</dd>
        </div>
        <div>
          <dt>Looked at from</dt>
          <dd>{n(row?.target_height_m, 1)} m up</dd>
        </div>
        <div>
          <dt>Within</dt>
          <dd>{n(row?.radius_km)} km</dd>
        </div>
      </dl>
      <p className="complex-latency">
        <Size k="viewshed" />
      </p>
      {q.status === "error" && <p className="panel-note">The viewshed could not be read: {q.error}</p>}
    </aside>
  );
}
