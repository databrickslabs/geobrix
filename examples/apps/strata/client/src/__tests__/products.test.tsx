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
import { EXPECTED, headProbe, ProductsCard, productHref, productLine, type Probe } from "../panels/ProductsCard";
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

const queries: QueryClient = { run: async () => ({ rows, source: "recorded" }) };
const mount = (probe: Probe) =>
  act(() =>
    root.render(
      <StrataCtx.Provider value={{ queries, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } }}>
        <ProductsCard probe={probe} />
      </StrataCtx.Provider>,
    ),
  );

test("once the server says a download would work, the card lists every product with a link and the size the table holds", async () => {
  const asked: string[] = [];
  mount(async (href) => (asked.push(href), true));
  await flush();
  await flush();
  const items = [...container.querySelectorAll<HTMLElement>("[data-product]")];
  expect(items.map((i) => i.dataset.product)).toEqual(rows.map((r) => `${r.aoi_name}/${r.kind}`));
  expect(asked.sort()).toEqual(rows.map((r) => `/api/products/${r.aoi_name}/${r.kind}`).sort());
  for (const r of rows) {
    const a = container.querySelector<HTMLAnchorElement>(`[data-product="${r.aoi_name}/${r.kind}"] a`)!;
    expect(a.getAttribute("href")).toBe(`/api/products/${r.aoi_name}/${r.kind}`);
    expect(a.getAttribute("download")).toBe(`${r.aoi_name}_${r.kind}.tif`);
    expect(a.textContent).toBe(fmtBytes(Number(r.bytes)));
  }
  expect(container.querySelector("[data-offline]")).toBeNull();
  expect(container.innerHTML).not.toContain("/Volumes");
});

test("with no connection there is no link, the sentence says why, and the size and the file stay listed", async () => {
  mount(async () => false);
  await flush();
  await flush();
  expect(container.querySelectorAll("a")).toHaveLength(0);
  expect(container.querySelector("[data-offline]")?.textContent).toBe("Downloads need a live connection");
  for (const r of rows) {
    const li = container.querySelector(`[data-product="${r.aoi_name}/${r.kind}"]`)!;
    expect(li.textContent).toContain(fmtBytes(Number(r.bytes)));
    expect(li.textContent).toContain(`products/${r.aoi_name}/${r.kind}.tif`);
    expect(li.getAttribute("data-reach")).toBe("offline");
  }
  expect(container.innerHTML).not.toContain("/Volumes");
});

test("while the answer is awaited a size is shown and no link is yet, and one product that fails is the only one without a link", async () => {
  let release: (v: boolean) => void = () => undefined;
  mount(() => new Promise<boolean>((r) => (release = r)));
  await flush();
  expect(container.querySelectorAll("a")).toHaveLength(0);
  expect(container.querySelector("[data-offline]")).toBeNull();
  act(() => release(true));
  await flush();
  expect(container.querySelectorAll("a").length).toBeGreaterThan(0);
  act(() => root.unmount());
  root = createRoot(container);
  mount(async (href) => !href.endsWith("hero/naip"));
  await flush();
  await flush();
  expect(container.querySelectorAll("a")).toHaveLength(rows.length - 1);
  expect(container.querySelector("[data-offline]")).not.toBeNull();
});

test("the probe is a HEAD of the link, and a refusal or no answer is a no", async () => {
  const seen: { url: string; method?: string }[] = [];
  const real = globalThis.fetch;
  globalThis.fetch = (async (url: string, init?: RequestInit) => {
    seen.push({ url, method: init?.method });
    if (url.endsWith("/a")) return new Response(null, { status: 200 });
    if (url.endsWith("/b")) return new Response(null, { status: 502 });
    throw new TypeError("offline");
  }) as typeof fetch;
  try {
    expect(await headProbe("/a")).toBe(true);
    expect(await headProbe("/b")).toBe(false);
    expect(await headProbe("/c")).toBe(false);
    expect(seen.every((s) => s.method === "HEAD")).toBe(true);
  } finally {
    globalThis.fetch = real;
  }
});

test("a lease product the table has no row for is listed as building, with no link and no request", async () => {
  const asked: string[] = [];
  // The table without the photo of Lease B: that file is still being made.
  const without = rows.filter((r) => !(r.aoi_name === "escarpment" && r.kind === "naip"));
  const partial: QueryClient = { run: async () => ({ rows: without, source: "recorded" }) };
  await act(() =>
    root.render(
      <StrataCtx.Provider value={{ queries: partial, guard: { requestId: 1 }, tileSource: "volume", gauges: { frame: EMPTY_FRAME, error: null, source: null } }}>
        <ProductsCard probe={async (href) => (asked.push(href), true)} />
      </StrataCtx.Provider>,
    ),
  );
  await flush();
  await flush();
  for (const [a, k] of EXPECTED) {
    const key = `${a}/${k}`;
    const building = container.querySelector(`[data-building="${key}"]`);
    expect(!!building, key).toBe(key === "escarpment/naip");
    if (building) {
      expect(building.querySelector("a")).toBeNull();
      expect(building.textContent).toContain("building");
      expect(asked).not.toContain(`/api/products/${a}/${k}`);
    }
  }
  expect(container.querySelectorAll("[data-product]")).toHaveLength(without.length);
});
