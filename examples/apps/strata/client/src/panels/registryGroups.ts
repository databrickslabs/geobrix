type Row = Record<string, unknown>;

/** A Lakehouse table and the sources it was generated from, with the table's totals. */
export interface TableGroup {
  table: string;
  sources: Row[];
  /** The sum of the sources' rows: the rows of the table. */
  rows: number;
  /** The biggest polygon of any source. */
  verticesMax: number;
  /** The rows the sources held that were not valid geometry, over every source. */
  invalid: number;
  /** The source formats in the order the sources come, each once. */
  formats: string[];
}

/** A source with this many vertices in one polygon is the complex one. */
export const COMPLEX_VERTICES = 50_000;

/**
 * The registry's rows grouped by the Lakehouse table they were generated into. Tables and the sources under each keep the order the query gives;
 * the sources of one table need not be next to each other. A row with no `table_name` (an answer recorded before the column existed) stands alone
 * under its layer.
 */
export function groupByTable(rows: Row[]): TableGroup[] {
  const groups: TableGroup[] = [];
  for (const r of rows) {
    const table = String(r.table_name ?? r.layer);
    let g = groups.find((x) => x.table === table);
    if (!g) groups.push((g = { table, sources: [], rows: 0, verticesMax: 0, invalid: 0, formats: [] }));
    g.sources.push(r);
    g.rows += Number(r.rows) || 0;
    g.verticesMax = Math.max(g.verticesMax, Number(r.vertices_max) || 0);
    g.invalid += Number(r.invalid_rows) || 0;
    const format = String(r.format);
    if (!g.formats.includes(format)) g.formats.push(format);
  }
  return groups;
}
