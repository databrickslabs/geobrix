// What the app's query client does with the Arrow types a Databricks warehouse sends back. The buffers here are real Arrow IPC streams,
// not rows a test wrote by hand: a test that hand-writes the rows it expects (a string for a TIMESTAMP) passes while the wire says otherwise.
import { DateDay, DateMillisecond, Float64, Int64, Table, TimestampMicrosecond, TimestampMillisecond, TimestampNanosecond, TimestampSecond, Utf8, makeData, tableToIPC, vectorFromArray, Vector } from "apache-arrow";
import { describe, expect, test } from "vitest";
import { analyticsClient, arrowRows } from "../queries/client";
import { buildScale, measuredOn } from "../scale/model";

/** 15 Dec 2026, 08:30:15.250 UTC. */
const MS = Date.UTC(2026, 11, 15, 8, 30, 15, 250);
const ISO = "2026-12-15T08:30:15.250Z";

/** A Timestamp column as the warehouse writes it: the raw tick count of the unit as a 64-bit integer (`perMs` ticks in a millisecond; a second tick is 1/1000). */
function ticks(type: TimestampSecond | TimestampMillisecond | TimestampMicrosecond | TimestampNanosecond, perMs: bigint, values: (number | null)[]) {
  const data = BigInt64Array.from(values.map((v) => (v === null ? 0n : type instanceof TimestampSecond ? BigInt(v / 1000) : BigInt(v) * perMs)));
  const bits = new Uint8Array(Math.ceil(values.length / 8));
  values.forEach((v, i) => v !== null && (bits[i >> 3] |= 1 << (i & 7)));
  return new Vector([makeData({ type, length: values.length, nullCount: values.filter((v) => v === null).length, nullBitmap: bits, data })]);
}

const ipc = (cols: Record<string, Vector>) => tableToIPC(new Table(cols), "stream");

describe("an Arrow timestamp reaches the app as ISO-8601 text in UTC", () => {
  test.each([
    ["second", new TimestampSecond(), 1n],
    ["millisecond", new TimestampMillisecond(), 1n],
    ["microsecond (a Databricks TIMESTAMP)", new TimestampMicrosecond(), 1000n],
    ["nanosecond", new TimestampNanosecond(), 1000000n],
  ] as const)("%s", (_name, type, perMs) => {
    // the second unit has no fraction: its tick is a whole second
    const at = type instanceof TimestampSecond ? Math.floor(MS / 1000) * 1000 : MS;
    const rows = arrowRows(ipc({ t: ticks(type, perMs, [at, null]) }));
    expect(rows).toEqual([{ t: new Date(at).toISOString() }, { t: null }]);
  });

  test("the raw tick count of a microsecond column is about 1.797e15 and the cell is not that number", () => {
    const v = ticks(new TimestampMicrosecond(), 1000n, [MS]);
    expect(v.data[0].values[0]).toBe(BigInt(MS) * 1000n);
    const [row] = arrowRows(ipc({ t: v }));
    expect(typeof row.t).toBe("string");
  });

  test("a microsecond cell with a fraction of a millisecond (as dev's real data has) still reads as its millisecond", () => {
    const v = new Vector([makeData({ type: new TimestampMicrosecond(), length: 1, data: BigInt64Array.from([BigInt(MS) * 1000n + 237n]) })]);
    expect(arrowRows(ipc({ t: v }))).toEqual([{ t: ISO }]);
  });

  test("a Date column is text as well, and every other type is as it was", () => {
    const rows = arrowRows(
      ipc({
        d: vectorFromArray([MS], new DateMillisecond()),
        day: vectorFromArray([Date.UTC(2026, 11, 15)], new DateDay()),
        n: vectorFromArray([5n], new Int64()),
        f: vectorFromArray([1.5], new Float64()),
        s: vectorFromArray(["x"], new Utf8()),
      }),
    );
    expect(rows).toEqual([{ d: ISO, day: "2026-12-15T00:00:00.000Z", n: 5, f: 1.5, s: "x" }]);
  });

  test("the client decodes a reply of the analytics route the same way", async () => {
    const body = ipc({ measured_at: ticks(new TimestampMicrosecond(), 1000n, [MS]), n: vectorFromArray([2n], new Int64()) });
    const fake = (async () => new Response(body as BodyInit, { status: 200 })) as unknown as typeof fetch;
    const r = await analyticsClient(fake).run("scale_summary", {});
    expect(r.rows).toEqual([{ measured_at: ISO, n: 2 }]);
  });
});

describe("the Data in play hover, from an Arrow reply", () => {
  const reply = (stamp: number | null) =>
    arrowRows(
      ipc({
        act: vectorFromArray(["all"], new Utf8()),
        asset_class: vectorFromArray(["all"], new Utf8()),
        bytes: vectorFromArray([5n], new Int64()),
        rows: vectorFromArray([1n], new Int64()),
        files: vectorFromArray([1n], new Int64()),
        measured_at: ticks(new TimestampMicrosecond(), 1000n, [stamp]),
      }),
    );

  test("says when the scale run processed the data", async () => {
    const { renderToStaticMarkup } = await import("react-dom/server");
    const { createElement } = await import("react");
    const { DataChip } = await import("../scale/ScaleViews");
    const { ScaleCtx } = await import("../scale/context");
    const html = (stamp: number | null) =>
      renderToStaticMarkup(createElement(ScaleCtx.Provider, { value: buildScale([], reply(stamp), []) }, createElement(DataChip, { act: "architecture" })));
    expect(html(Date.UTC(2026, 11, 15, 8, 30))).toContain("Processed in the scale run, 15 Dec 2026");
    expect(html(null)).not.toContain("Processed in the scale run");
  });

  test("a model that is given epoch milliseconds, or a Date, says the same day", () => {
    const m = (v: unknown) => buildScale([], [{ act: "all", asset_class: "all", bytes: 1, rows: 1, files: 1, measured_at: v }], []);
    expect(measuredOn(m(MS))).toBe("15 Dec 2026");
    expect(measuredOn(m(new Date(MS)))).toBe("15 Dec 2026");
    expect(measuredOn(m(ISO))).toBe("15 Dec 2026");
    expect(measuredOn(m(Number.NaN))).toBeNull();
    expect(measuredOn(m(""))).toBeNull();
  });
});
