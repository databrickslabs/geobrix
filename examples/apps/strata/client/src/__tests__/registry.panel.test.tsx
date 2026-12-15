// @vitest-environment jsdom
import { readFileSync } from "node:fs";
import path from "node:path";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test } from "vitest";
import { StrataCtx } from "../context";
import { EMPTY_FRAME } from "../map/liveGauges";
import { Registry } from "../panels/Registry";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const rows = JSON.parse(readFileSync(path.resolve(__dirname, "../../../fixtures/queries/registry.json"), "utf8")) as Record<string, unknown>[];

let root: Root;
let container: HTMLElement;
beforeEach(() => {
  container = document.createElement("div");
  document.body.appendChild(container);
  root = createRoot(container);
});
afterEach(() => {
  act(() => root.unmount());
  container.remove();
});

async function mount() {
  await act(async () => {
    root.render(
      <StrataCtx.Provider
        value={{ queries: { run: async () => ({ rows, source: "live" as const }) }, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } }}
      >
        <Registry />
      </StrataCtx.Provider>,
    );
    await new Promise((r) => setTimeout(r, 0));
  });
}

test("the registry is two levels: a group for each Lakehouse table, its sources under it, in a table with row headers", async () => {
  await mount();
  const heads = [...container.querySelectorAll("thead th")].map((th) => th.textContent);
  expect(heads.slice(0, 3)).toEqual(["Lakehouse table ← source", "Source Format", "Source CRS"]);
  expect(heads).toEqual(expect.arrayContaining(["Rows", "Vertices p50", "p95", "Max", "Invalid", "Fixes"]));
  expect(container.querySelector("[role=region]")?.getAttribute("aria-label")).toBe("Lakehouse tables and the sources each was generated from");
  const groups = [...container.querySelectorAll("tbody.table-group")];
  expect(groups).toHaveLength(6);
  // every row starts with a row header (or a row-group header)
  for (const tr of container.querySelectorAll("tbody tr")) {
    const first = tr.firstElementChild!;
    expect(first.tagName).toBe("TH");
    expect(["row", "rowgroup"]).toContain(first.getAttribute("scope"));
  }
  expect(container.querySelectorAll("tbody tr:not(.group-head)")).toHaveLength(rows.length);
});

test("a table with several sources has a group header with its totals and the sources indented under it", async () => {
  await mount();
  const land = [...container.querySelectorAll("tbody.table-group")].find((g) => g.querySelector("th code.table-name")?.textContent === "silver_public_land")!;
  const head = land.querySelector("tr.group-head")!;
  expect(head.querySelector("th")?.getAttribute("scope")).toBe("rowgroup");
  expect(head.querySelector("th")?.textContent).toContain("5 sources");
  expect(head.textContent).toContain("5,836");
  expect(head.textContent).toContain("1,848");
  expect(head.textContent).toContain("GeoJSON · Shapefile");
  const sources = [...land.querySelectorAll("tr:not(.group-head) th.source")].map((th) => th.textContent);
  expect(sources.sort()).toEqual(["nm_trust", "padus_tx", "tx_psf", "tx_psf_minerals", "ul_sections"]);
  const wells = [...container.querySelectorAll("tbody.table-group")].find((g) => g.querySelector("th code.table-name")?.textContent === "wells")!;
  expect([...wells.querySelectorAll("tr:not(.group-head) th.source")].map((th) => th.textContent).sort()).toEqual(["wells_nm", "wells_tx"]);
  expect(wells.querySelector("tr.group-head")?.textContent).toContain("213,057");
});

test("a table of one source is one row that names the source, and the complex polygon keeps its emphasis", async () => {
  await mount();
  const single = [...container.querySelectorAll("tbody.is-single tr")].map((tr) => ({
    table: tr.querySelector("th code.table-name")?.textContent,
    layer: tr.querySelector("th .from")?.textContent?.replace(/[←\s]+/, "").replace("generated from ", "").trim(),
    format: tr.querySelector("td")?.textContent,
  }));
  expect(single).toContainEqual({ table: "silver_federal_land", layer: "federal_land", format: "FileGDB" });
  expect(single).toContainEqual({ table: "silver_roads", layer: "roads", format: "GeoParquet" });
  expect(single).toHaveLength(4);
  const complex = container.querySelectorAll("tr.is-complex");
  expect(complex).toHaveLength(1);
  expect(complex[0].textContent).toContain("229,791");
  expect(complex[0].querySelector(".badge-complex")?.textContent).toBe("complex");
});

test("the note says each table was generated from its sources in their as-provided formats, with the counts", async () => {
  await mount();
  const note = container.querySelector(".panel-note")!.textContent!;
  expect(note).toContain("6 Lakehouse tables");
  expect(note).toContain("as-provided formats");
  expect(note).toContain("11 sources");
});
