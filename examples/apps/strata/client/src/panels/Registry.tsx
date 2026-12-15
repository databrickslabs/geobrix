import { useStrata } from "../context";
import { useQuery } from "../queries/useQuery";
import { fmtInt } from "./format";

const COMPLEX_VERTICES = 50_000;

/** The `assets` table: every vector source, the Lakehouse table it was generated into, its source format, CRS and vertex statistics. */
export function Registry() {
  const { queries, guard } = useStrata();
  const q = useQuery(queries, "registry", undefined, guard);
  return (
    <div className="card registry" data-state={q.status}>
      <div className="table-wrap" role="region" aria-label="Tables generated from each source" tabIndex={0}>
        <table className="data-table">
          <caption className="visually-hidden">Tables generated from each source</caption>
          <thead>
            <tr>
              <th scope="col">Table</th>
              <th scope="col">Source Format</th>
              <th scope="col">Source CRS</th>
              <th scope="col" className="num">Rows</th>
              <th scope="col" className="num">Vertices p50</th>
              <th scope="col" className="num">p95</th>
              <th scope="col" className="num">Max</th>
              <th scope="col" className="num">Parts</th>
              <th scope="col" className="num">Invalid</th>
              <th scope="col">Fixes</th>
            </tr>
          </thead>
          <tbody>
            {q.rows.map((r) => {
              const complex = Number(r.vertices_max) >= COMPLEX_VERTICES;
              return (
                <tr key={String(r.asset_id)} className={complex ? "is-complex" : undefined}>
                  <th scope="row">
                    <code className="table-name" title={`generated from ${String(r.layer)}`}>{String(r.table_name ?? r.layer)}</code>
                  </th>
                  <td>{String(r.format)}</td>
                  <td><code>{String(r.source_crs)}</code></td>
                  <td className="num">{fmtInt(r.rows)}</td>
                  <td className="num">{fmtInt(r.vertices_p50)}</td>
                  <td className="num">{fmtInt(r.vertices_p95)}</td>
                  <td className="num">
                    {fmtInt(r.vertices_max)} {complex && <span className="badge badge-complex" title="50,000 or more vertices in one polygon">complex</span>}
                  </td>
                  <td className="num">{fmtInt(r.parts_max)}</td>
                  <td className="num">{fmtInt(r.invalid_rows)}</td>
                  <td className="fixes">{r.fixes ? <code title={String(r.fixes)}>{String(r.fixes)}</code> : "–"}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <p className="panel-note" role="status">
        {q.status === "loading" && "Reading the registry…"}
        {q.status === "error" && `The registry could not be read: ${q.error}`}
        {q.status === "ready" && (
          <>
            {q.rows.length} sources{q.source === "recorded" && <span className="chip chip-recorded">recorded</span>}
          </>
        )}
      </p>
    </div>
  );
}
