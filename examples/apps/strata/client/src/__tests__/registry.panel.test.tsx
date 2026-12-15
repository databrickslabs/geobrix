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

test("the registry's first two columns are the Lakehouse table and the source format, and each row names its table", async () => {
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
  const heads = [...container.querySelectorAll("thead th")].map((th) => th.textContent);
  expect(heads.slice(0, 2)).toEqual(["Table", "Source Format"]);
  expect(heads).not.toContain("Asset");
  expect(container.querySelector("[role=region]")?.getAttribute("aria-label")).toBe("Tables generated from each source");
  const first = [...container.querySelectorAll("tbody tr")].map((tr) => ({
    table: tr.querySelector("th code")?.textContent,
    format: tr.querySelector("td")?.textContent,
  }));
  expect(first).toContainEqual({ table: "silver_federal_land", format: "FileGDB" });
  expect(first).toContainEqual({ table: "wells", format: "Shapefile" });
});
