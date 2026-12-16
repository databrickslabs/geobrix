// The stream of the Genie plugin folded into an answer: every statement's result is kept, with the column types and what the manifest says of its size.
import { describe, expect, test } from "vitest";
import { errorCodeOf, failureNote, summarize, type GenieEvent } from "../queries/genie";
import { rowsNote } from "../agent/questions";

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

describe("an answer without a query, and one that failed", () => {
  const start: GenieEvent = { type: "message_start", conversationId: "c", messageId: "m", spaceId: "s" };
  const message = (m: Record<string, unknown>): GenieEvent => ({ type: "message_result", message: { status: "COMPLETED", content: "", ...m } as never });

  test("suggested questions alone: they are kept, with no sql, table or error", () => {
    const a = summarize([start, message({ attachments: [{ suggestedQuestions: ["Which pads are new?", "How many wells?"] }] })]);
    expect(a.suggestedQuestions).toEqual(["Which pads are new?", "How many wells?"]);
    expect([a.sql, a.error, a.errorCode, a.columns, a.rows, a.results]).toEqual([undefined, undefined, undefined, [], [], []]);
    expect(a.status).toBe("COMPLETED");
  });

  test("the API's { questions } form is read as a list, and an empty list is none", () => {
    expect(summarize([start, message({ attachments: [{ suggestedQuestions: { questions: ["a?"] } }] })]).suggestedQuestions).toEqual(["a?"]);
    expect(summarize([start, message({ attachments: [{ suggestedQuestions: [] }] })]).suggestedQuestions).toBeUndefined();
  });

  test("no attachments and no words: nothing but the status", () => {
    const a = summarize([start, message({ attachments: [] })]);
    expect([a.text, a.suggestedQuestions, a.sql, a.error]).toEqual([undefined, undefined, undefined, undefined]);
  });

  test("a FAILED message is an error with the code Genie named, or else the status", () => {
    expect(summarize([start, message({ status: "FAILED", error: "INTERNAL_ERROR" })]).errorCode).toBe("INTERNAL_ERROR");
    expect(summarize([start, message({ status: "FAILED", error: "UNEXPECTED_REPLY_PROCESS_EXCEPTION: boom at x.Y(Z.scala:1)" })]).errorCode).toBe("UNEXPECTED_REPLY_PROCESS_EXCEPTION");
    const bare = summarize([start, message({ status: "FAILED" })]);
    expect([bare.error, bare.errorCode]).toEqual(["FAILED", "FAILED"]);
    expect(summarize([start, message({ status: "FAILED", error: "the warehouse was not reachable" })]).errorCode).toBe("FAILED");
  });

  test("an error event of the stream gets a code too, and a completed message has none", () => {
    expect(summarize([start, { type: "error", error: "Genie request failed" }]).errorCode).toBe("ERROR");
    expect(summarize([start, message({ attachments: [{ query: { query: "SELECT 1" } }] })]).errorCode).toBeUndefined();
  });

  test("the code is never the error's words, and the line names it", () => {
    expect(errorCodeOf("failed at https://adb-1.azuredatabricks.net/api", undefined)).toBe("ERROR");
    expect(errorCodeOf(undefined, "CANCELLED")).toBe("CANCELLED");
    expect(failureNote({ errorCode: "INTERNAL_ERROR" })).toBe("Genie could not answer (INTERNAL_ERROR). Ask again, or try another question.");
  });
});
