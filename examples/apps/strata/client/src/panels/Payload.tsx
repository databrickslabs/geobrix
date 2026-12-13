import { useStrata } from "../context";
import { useNow } from "../map/useGauges";
import { usePolledQuery } from "../queries/usePolledQuery";
import { fmtNum } from "./format";
import { agoText, payloadText } from "./payloadFormat";

const PATHS = ["payload:value::double", "payload:site_name::string"];

/** The newest rows of telemetry_raw: the VARIANT as it landed, and two paths read out of it with the colon operator. */
export function Payload() {
  const { queries, guard } = useStrata();
  const q = usePolledQuery(queries, "payload_sample", undefined, guard, 2000);
  const now = useNow();
  return (
    <div className="card payload" data-state={q.status}>
      <div className="table-wrap" role="region" aria-label="The newest readings in telemetry_raw" tabIndex={0}>
        <table className="data-table payload-table">
          <caption className="visually-hidden">The newest readings in telemetry_raw</caption>
          <thead>
            <tr>
              <th scope="col">Gauge</th>
              <th scope="col">Landed</th>
              <th scope="col">payload (VARIANT)</th>
              {PATHS.map((p) => (
                <th key={p} scope="col">
                  <code>{p}</code>
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {q.rows.map((r, i) => (
              <tr key={`${String(r.gauge_id)}-${String(r.ingested_at)}-${i}`}>
                <th scope="row">{String(r.gauge_id)}</th>
                <td>{agoText(r.ingested_at, now)}</td>
                <td className="payload-json" title={payloadText(r.payload)}>
                  <code>{payloadText(r.payload)}</code>
                </td>
                <td className="num">{fmtNum(r.value, 2)}</td>
                <td>{r.site == null ? "–" : String(r.site)}</td>
              </tr>
            ))}
            {q.rows.length === 0 && q.status !== "loading" && (
              <tr>
                <td colSpan={5} className="faint">
                  Nothing has landed yet. Start the replay on the map step before this one.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
      <p className="panel-note" role="status">
        {q.status === "loading" && "Reading telemetry_raw…"}
        {q.status === "error" && `The last read failed: ${q.error}`}
        {q.status === "ready" && (
          <>
            Newest {q.rows.length} rows, read every 2 s{q.source === "recorded" && <span className="chip chip-recorded">recorded</span>}
          </>
        )}
      </p>
    </div>
  );
}
