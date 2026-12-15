// The fixture server answers a query from a JSON file, as Arrow. A warehouse sends a TIMESTAMP column as Arrow Timestamp(MICROSECOND), not as text,
// and the client reads the two differently; a fixture answered with text would pass every test the real wire fails. So a column of the fixtures that
// is a TIMESTAMP on the warehouse (named in `TIMESTAMP_COLUMNS`) goes out as Timestamp(MICROSECOND), whichever text form the file holds it in.
import { Table, TimestampMicrosecond, tableFromJSON, tableToIPC, vectorFromArray, type Vector } from "apache-arrow";

type Row = Record<string, unknown>;

/** The TIMESTAMP columns the queries of config/queries return (`measured_at` of the scale tables, `refreshed_at` of the registry). */
export const TIMESTAMP_COLUMNS: ReadonlySet<string> = new Set(["measured_at", "refreshed_at"]);

/** Rows as an Arrow IPC stream with the TIMESTAMP columns typed as the warehouse types them. */
export function wireArrow(rows: Row[]): Uint8Array {
  const table = tableFromJSON(rows);
  const cols: Record<string, Vector> = {};
  for (const f of table.schema.fields) {
    const values = rows.map((r) => r[f.name]);
    const times = TIMESTAMP_COLUMNS.has(f.name) ? values.map((v) => (v == null ? null : typeof v === "string" ? Date.parse(v) : NaN)) : null;
    cols[f.name] = times && times.every((t) => t === null || Number.isFinite(t)) ? vectorFromArray(times, new TimestampMicrosecond()) : table.getChild(f.name)!;
  }
  return tableToIPC(new Table(cols), "stream");
}
