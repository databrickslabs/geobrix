import { useStrata } from "../context";
import { useQuery } from "../queries/useQuery";
import { cardForLayer } from "../shell/sourceCards";
import { fmtInt } from "./format";
import { COMPLEX_VERTICES, groupByTable } from "./registryGroups";

type Row = Record<string, unknown>;

/** The tooltip of a source's name: what the dataset is called plainly, and who publishes it. A layer no card names has none. */
function tipOfLayer(layer: string): string | undefined {
  const c = cardForLayer(layer)?.card;
  return c ? `${c.name}\n${c.publisher}` : undefined;
}

/** The arrow reads "generated from" to a screen reader and `←` to the eye. */
function From({ children, layer }: { children: string; layer?: string }) {
  return (
    <span className="from" data-layer={layer} data-tip={layer ? tipOfLayer(layer) : undefined}>
      <span aria-hidden="true">← </span>
      <span className="visually-hidden">generated from </span>
      {children}
    </span>
  );
}

/** The cells of one source: its format, CRS, size and repairs. */
function SourceCells({ r }: { r: Row }) {
  const complex = Number(r.vertices_max) >= COMPLEX_VERTICES;
  return (
    <>
      <td>{String(r.format)}</td>
      <td><code>{String(r.source_crs)}</code></td>
      <td className="num">{fmtInt(r.rows)}</td>
      <td className="num">{fmtInt(r.vertices_p50)}</td>
      <td className="num">{fmtInt(r.vertices_p95)}</td>
      <td className="num">
        {fmtInt(r.vertices_max)} {complex && <span className="badge badge-complex" title="50,000 or more vertices in one polygon">complex</span>}
      </td>
      <td className="num">{fmtInt(r.invalid_rows)}</td>
      <td className="fixes">{r.fixes ? <code title={String(r.fixes)}>{String(r.fixes)}</code> : "–"}</td>
    </>
  );
}

/**
 * The `assets` table, one level up: each Lakehouse table is a heading, and the sources it was generated from sit under it with their source
 * format, CRS and vertex statistics. A table of one source is one row. Several sources share a table (both states' wells are `wells`).
 */
export function Registry() {
  const { queries, guard } = useStrata();
  const q = useQuery(queries, "registry", undefined, guard);
  const groups = groupByTable(q.rows);
  return (
    <div className="card registry" data-state={q.status}>
      <div className="table-wrap" role="region" aria-label="Lakehouse tables and the sources each was generated from" tabIndex={0}>
        <table className="data-table">
          <caption className="visually-hidden">Each Lakehouse table, with the sources it was generated from, in their as-provided formats</caption>
          <thead>
            <tr>
              <th scope="col">Lakehouse table ← source</th>
              <th scope="col">Source Format</th>
              <th scope="col">Source CRS</th>
              <th scope="col" className="num">Rows</th>
              <th scope="col" className="num">Vertices p50</th>
              <th scope="col" className="num">p95</th>
              <th scope="col" className="num">Max</th>
              <th scope="col" className="num">Invalid</th>
              <th scope="col">Fixes</th>
            </tr>
          </thead>
          {groups.map((g) => {
            if (g.sources.length === 1) {
              const r = g.sources[0];
              const complex = Number(r.vertices_max) >= COMPLEX_VERTICES;
              const layer = String(r.layer);
              return (
                <tbody key={g.table} className="table-group is-single">
                  <tr className={complex ? "is-complex" : undefined}>
                    <th scope="row">
                      <code className="table-name">{g.table}</code>
                      {layer !== g.table && <From layer={layer}>{layer}</From>}
                    </th>
                    <SourceCells r={r} />
                  </tr>
                </tbody>
              );
            }
            return (
              <tbody key={g.table} className="table-group">
                <tr className="group-head">
                  <th scope="rowgroup">
                    <code className="table-name">{g.table}</code>
                    <From>{`${g.sources.length} sources`}</From>
                  </th>
                  <td>{g.formats.join(" · ")}</td>
                  <td />
                  <td className="num">{fmtInt(g.rows)}</td>
                  <td />
                  <td />
                  <td className="num">{fmtInt(g.verticesMax)}</td>
                  <td />
                  <td />
                </tr>
                {g.sources.map((r) => {
                  const complex = Number(r.vertices_max) >= COMPLEX_VERTICES;
                  return (
                    <tr key={String(r.asset_id)} className={complex ? "is-complex" : undefined}>
                      <th scope="row" className="source"><code data-layer={String(r.layer)} data-tip={tipOfLayer(String(r.layer))}>{String(r.layer)}</code></th>
                      <SourceCells r={r} />
                    </tr>
                  );
                })}
              </tbody>
            );
          })}
        </table>
      </div>
      <p className="panel-note" role="status">
        {q.status === "loading" && "Reading the registry…"}
        {q.status === "error" && `The registry could not be read: ${q.error}`}
        {q.status === "ready" && (
          <>
            {groups.length} Lakehouse tables, each generated from its sources in their as-provided formats ({q.rows.length} sources)
            {q.source === "recorded" && <span className="chip chip-recorded">recorded</span>}
          </>
        )}
      </p>
    </div>
  );
}
