// The stream of the Genie plugin folded into an answer: every statement's result is kept, with the column types and what the manifest says of its size.
import { describe, expect, test } from "vitest";
import { summarize, type GenieEvent } from "../queries/genie";
import { rowsNote } from "../panels/Agent";

const result = (statementId: string, columns: { name: string; type_name?: string }[], rows: string[][], manifest: { total_row_count?: number; truncated?: boolean } = {}): GenieEvent => ({
  type: "query_result",
  statementId,
  data: { manifest: { schema: { columns }, ...manifest }, result: { data_array: rows } },
});
const done: GenieEvent = { type: "message_result", message: { status: "COMPLETED", content: "", attachments: [{ query: { query: "SELECT 1" } }, { text: { content: "ok" } }] } };

describe("summarize", () => {
  test("keeps the types, the count and the cut of a result, and every statement in the order sent", () => {
    const a = summarize([
      done,
      result("s1", [{ name: "id", type_name: "STRING" }, { name: "geom", type_name: "GEOMETRY" }], [["a", "SRID=4326;POINT(1 2)"]], { total_row_count: 5000, truncated: true }),
      result("s2", [{ name: "metric" }], [["m"]]),
    ]);
    expect(a.results).toHaveLength(2);
    expect(a.results![0]).toEqual({ statementId: "s1", columns: [{ name: "id", type_name: "STRING" }, { name: "geom", type_name: "GEOMETRY" }], rows: [["a", "SRID=4326;POINT(1 2)"]], totalRows: 5000, truncated: true });
    expect(a.results![1].columns).toEqual([{ name: "metric", type_name: undefined }]);
    // the table the panel shows is still the first statement, by name
    expect(a.columns).toEqual(["id", "geom"]);
    expect(a.rows).toEqual([["a", "SRID=4326;POINT(1 2)"]]);
    expect([a.totalRows, a.truncated]).toEqual([5000, true]);
  });

  test("an answer with no statement has no results and no table; a statement with no rows has an empty table", () => {
    expect(summarize([done]).results).toEqual([]);
    expect(summarize([done, { type: "query_result", data: { manifest: { schema: { columns: [{ name: "a" }] } } } }]).rows).toEqual([]);
  });

  test("the count line says when the rows are not all of them", () => {
    expect(rowsNote({ rows: [["a"]] })).toBe("1 row");
    expect(rowsNote({ rows: [["a"], ["b"]] })).toBe("2 rows");
    expect(rowsNote({ rows: [["a"], ["b"]], totalRows: 9000, truncated: true })).toBe("First 2 rows of 9000");
  });
});
