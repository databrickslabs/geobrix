import { useStrata } from "../context";
import { HERO_AOI_WKT } from "../map/loader";
import { useQuery } from "../queries/useQuery";
import { fmtNum } from "./format";

const LABELS: Record<string, string> = {
  area_ha: "AOI area",
  elevation_mean_m: "Mean elevation",
  elevation_min_m: "Lowest point",
  elevation_max_m: "Highest point",
  slope_mean_deg: "Mean slope",
  slope_p95_deg: "Slope, 95th percentile",
  naip_pixels: "Imagery pixels",
};

const UNITS: Record<string, string> = { ha: "ha", m: "m", deg: "°", px: "px" };

function show(metric: string, value: number, unit: string): string {
  if (unit === "px") return `${fmtNum(value / 1e6, 1)} M px`;
  const digits = unit === "ha" ? 0 : 1;
  return `${fmtNum(value, digits)} ${UNITS[unit] ?? unit}`;
}

/** Raster statistics over the hero AOI, over the imagery and hillshade. */
export function AoiStats() {
  const { queries, guard } = useStrata();
  const q = useQuery(queries, "aoi_stats", { aoi_wkt: HERO_AOI_WKT }, guard);
  return (
    <div className="aoi-stats" data-state={q.status}>
      <ul className="stat-grid">
        {q.rows.map((r) => (
          <li key={String(r.metric)} className="card stat">
            <span className="stat-label">{LABELS[String(r.metric)] ?? String(r.metric).replace(/_/g, " ")}</span>
            <span className="stat-value">{show(String(r.metric), Number(r.value), String(r.unit))}</span>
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
