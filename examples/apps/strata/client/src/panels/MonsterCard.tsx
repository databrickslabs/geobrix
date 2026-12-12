import { useSyncExternalStore } from "react";
import { useStrata } from "../context";
import { liveCamera } from "../map/liveCamera";
import { telemetry } from "../map/telemetry";
import { TILE_SOURCES } from "../shell/Footer";
import { useQuery } from "../queries/useQuery";
import { Size } from "../scale/ScaleViews";
import { BAND_LABELS, bandOf, fmtInt, fmtMs } from "./format";

/** The vertex count of the largest band as a share of the original, on a log scale so 57 shows next to 229,791. */
export function barWidth(vertices: number, max: number): number {
  if (!(vertices > 0) || !(max > 1)) return 0;
  return Math.max(2, Math.round((Math.log10(vertices + 1) / Math.log10(max + 1)) * 100));
}

/** The largest polygon over the map: its registry row, its vertices per band, and the tile latency the map saw. */
export function MonsterCard() {
  const { queries, guard, tileSource } = useStrata();
  const q = useQuery(queries, "monster", undefined, guard);
  useSyncExternalStore(telemetry.subscribe, telemetry.getVersion);
  // The band the map is drawing from now: it follows the live zoom, not the step's starting view.
  const camera = useSyncExternalStore(liveCamera.subscribe, liveCamera.get);
  const live = camera ? bandOf(camera.zoom) : null;
  const head = q.rows[0];
  const bands = [...q.rows].sort((a, b) => Number(a.band) - Number(b.band));
  const max = Math.max(1, ...bands.map((b) => Number(b.vertices)));
  const first = bands.length ? Number(bands[0].vertices) : 0;
  const p50 = telemetry.p50(tileSource);
  return (
    <aside className="card monster-card" aria-label="The largest polygon" data-state={q.status}>
      <p className="kicker-sm">Registry row</p>
      <h2 className="monster-title">{head ? String(head.layer).replace("_", " ") : "Largest polygon"}</h2>
      {head && (
        <p className="monster-meta">
          <span className="chip">{String(head.format)}</span> <span className="chip">{String(head.source_crs)}</span>
        </p>
      )}
      <p className="monster-big">
        {head ? fmtInt(head.vertices_max) : "–"} <span>vertices in the source</span>
      </p>
      <table className="data-table bands">
        <caption className="visually-hidden">Vertices per level of detail{camera ? `. The map is at zoom ${camera.zoom.toFixed(1)}.` : ""}</caption>
        <tbody>
          {bands.map((b) => {
            const v = Number(b.vertices);
            return (
              <tr key={String(b.band)} className={Number(b.band) === live ? "is-live" : undefined} aria-current={Number(b.band) === live ? "true" : undefined}>
                <th scope="row">{BAND_LABELS[Number(b.band)] ?? `band ${b.band}`}</th>
                <td className="bar-cell">
                  <span className="bar" style={{ width: `${barWidth(v, max)}%` }} />
                </td>
                <td className="num">{fmtInt(v)}</td>
                <td className="num faint">{first > 0 && v > first ? `${fmtInt(v / first)}×` : ""}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <p className="monster-latency" aria-live="polite">
        Tile p50{" "}
        {TILE_SOURCES.map((s) => (
          <span key={s.id} className={`lat${s.id === tileSource ? " is-active" : ""}`} data-source={s.id}>
            {s.label.split(" ")[0]} <b>{fmtMs(telemetry.p50(s.id))}</b>
          </span>
        ))}
        <Size k="tile" />
        <span className="visually-hidden">Selected source median {fmtMs(p50)}</span>
      </p>
      {q.status === "error" && <p className="panel-note">The registry row could not be read: {q.error}</p>}
      {q.source === "recorded" && <span className="chip chip-recorded">recorded</span>}
    </aside>
  );
}
