// @vitest-environment jsdom
// The products of a lease: each a link to a download named by the lease and the kind only, with the size the table holds.
import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import { afterEach, beforeEach, expect, test } from "vitest";
import { StrataCtx } from "../context";
import { EMPTY_FRAME } from "../map/liveGauges";
import { ProductsCard, productHref, productLine } from "../panels/ProductsCard";
import type { QueryClient, Row } from "../queries/client";
import { fmtBytes } from "../scale/model";

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const here = dirname(fileURLToPath(import.meta.url));
const rows = JSON.parse(readFileSync(resolve(here, "../../../fixtures/queries/aoi_products.json"), "utf8")) as Row[];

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
const flush = () => act(async () => void (await new Promise((r) => setTimeout(r, 0))));

test("the fixture has no path and no call text: a client never learns where a file is", () => {
  for (const r of rows) expect(Object.keys(r).sort()).toEqual(["aoi_name", "bytes", "crs", "height", "kind", "note", "pixel_size_m", "vintage", "width"]);
});

test("a link names a lease and a kind, and nothing else, whatever they hold", () => {
  expect(productHref({ aoi_name: "hero", kind: "dem" })).toBe("/api/products/hero/dem");
  expect(productHref({ aoi_name: "../x", kind: "a b" })).toBe("/api/products/..%2Fx/a%20b");
});

test("a product's line says its pixel, its CRS and its flight, and leaves out what the table does not hold", () => {
  expect(productLine({ pixel_size_m: 0.6, crs: "EPSG:26913", vintage: 2024 })).toBe("0.6 m pixel · EPSG:26913 · 2024 flight");
  expect(productLine({ pixel_size_m: 10, crs: "EPSG:26913", vintage: null })).toBe("10 m pixel · EPSG:26913");
});

test("the card lists every product with a download link and the size the table holds", async () => {
  const queries: QueryClient = { run: async () => ({ rows, source: "recorded" }) };
  act(() => root.render(<StrataCtx.Provider value={{ queries, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } }}><ProductsCard /></StrataCtx.Provider>));
  await flush();
  await flush();
  const items = [...container.querySelectorAll<HTMLElement>("[data-product]")];
  expect(items.map((i) => i.dataset.product)).toEqual(rows.map((r) => `${r.aoi_name}/${r.kind}`));
  for (const r of rows) {
    const a = container.querySelector<HTMLAnchorElement>(`[data-product="${r.aoi_name}/${r.kind}"] a`)!;
    expect(a.getAttribute("href")).toBe(`/api/products/${r.aoi_name}/${r.kind}`);
    expect(a.getAttribute("download")).toBe(`${r.aoi_name}_${r.kind}.tif`);
    expect(a.textContent).toBe(fmtBytes(Number(r.bytes)));
  }
  expect(container.innerHTML).not.toContain("/Volumes");
});
