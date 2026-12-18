// @vitest-environment jsdom
// The pipeline graph is read from the pipeline's own source: the datasets in content/pipeline_graph.json are what the transformations declare, the GeoBrix
// calls it names are in the source, and the screenshot of the product is a labelled placeholder until the user's file is there.
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, test } from "vitest";
import { datasets, expectationCount, PipelineGraph } from "../diagrams/PipelineGraph";
import { ProductImage } from "../shell/ProductImage";

const HERE = dirname(fileURLToPath(import.meta.url));
const APP = resolve(HERE, "../../..");
const LAKEFLOW = resolve(APP, "../../notebooks/strata/lakeflow");
const SRC = join(LAKEFLOW, "transformations");
const sources = readdirSync(SRC).filter((f) => f.endsWith(".py"));
const text = (f: string) => readFileSync(join(SRC, f), "utf8");

/** The dataset names the pipeline declares, by the rule scripts/pipeline_graph.py uses: a constant `name=` on a dataset decorator, `Bronze("...")` of the
 * Auto Loader specs, and the raster listings. */
function declared(): string[] {
  const out = new Set<string>();
  for (const f of sources.filter((x) => !x.startsWith("_"))) {
    const src = text(f);
    for (const d of src.matchAll(/@dp\.(?:table|materialized_view|view)\(([\s\S]*?)\n\s*(?:\)|def )/g)) {
      const n = /\bname="(\w+)"/.exec(d[1]);
      if (n) out.add(n[1]);
    }
    for (const m of src.matchAll(/@dp\.(?:table|materialized_view|view)\(name="(\w+)"/g)) out.add(m[1]);
  }
  for (const m of text("_bronze.py").matchAll(/^\s*Bronze\("(\w+)"/gm)) out.add(m[1]);
  const r = /^RASTERS = \[(.*?)\]$/ms.exec(text("_scale.py"));
  for (const m of (r?.[1] ?? "").matchAll(/\("(\w+)",/g)) out.add(m[1]);
  return [...out].sort();
}

describe("the datasets", () => {
  test("are what the transformations declare: the file names every one, and the source has no other", () => {
    expect(datasets.map((d) => d.name).sort()).toEqual(declared());
    expect(datasets.length).toBeGreaterThan(30);
  });

  test("each is in the stage its name says, and the expectations counted are the ones written on the silver tables", () => {
    for (const d of datasets) {
      const want = d.name.startsWith("bronze_") ? "bronze" : d.name.startsWith("silver_") || d.name === "wells" ? "silver" : d.name.startsWith("telemetry") || d.name === "gauges_latest" ? "telemetry" : "gold";
      expect(d.stage, d.name).toBe(want);
    }
    const written = [...text("silver_scale.py").matchAll(/@_expect\(\{([\s\S]*?)\}\)\n/g)].reduce((n, m) => n + [...m[1].matchAll(/"[^"]+":\s*(?:"|f")/g)].length, 0);
    expect(expectationCount("silver")).toBeGreaterThanOrEqual(written - 2);
    expect(expectationCount("silver")).toBeGreaterThan(8);
  });

  test("every GeoBrix call the drawing names is in the pipeline's source", () => {
    const all = [...sources.map((f) => text(f)), ...readdirSync(join(LAKEFLOW, "tiles")).filter((f) => f.endsWith(".py")).map((f) => readFileSync(join(LAKEFLOW, "tiles", f), "utf8"))].join("\n");
    for (const call of ["gbx_st_subdivide", "gbx_file_write", "gbx_rst_xyzpyramid", "gbx_st_asmvt_pyramid", "gbx_tiles_to_pmtiles", "_gbx"]) expect(all, call).toContain(call);
  });
});

describe("the drawing", () => {
  const dom = (reveal: number) => {
    const el = document.createElement("div");
    el.innerHTML = renderToStaticMarkup(<PipelineGraph reveal={reveal} reveals={3} />);
    return el;
  };

  test("says the counts of the file: bronze, silver, the expectations, and the dataset total", () => {
    const text0 = dom(2).textContent ?? "";
    const bronze = datasets.filter((d) => d.stage === "bronze");
    expect(text0).toContain(`${bronze.length} tables · ${bronze.filter((d) => d.kind.includes("declare_ingest")).length} by declare_ingest`);
    expect(text0).toContain(`${datasets.filter((d) => d.stage === "silver").length} tables · ${expectationCount("silver")} expectations`);
    expect(text0).toContain(`${datasets.length} datasets read from the pipeline source`);
  });

  test("bronze reads in the order the code does: Auto Loader finds the files, then a GeoBrix reader makes the rows; no FILE row is claimed", () => {
    const t = dom(2).textContent ?? "";
    expect(t.indexOf("Auto Loader")).toBeGreaterThan(-1);
    expect(t.indexOf("Auto Loader")).toBeLessThan(t.indexOf("GeoBrix reader"));
    expect(t).toContain("one row per feature");
    expect(t).not.toMatch(/FILE\s+row|read by the GeoBrix/);
    // the rows come from the readers `declare_ingest` is given, and the Auto Loader half is `cloudFiles` in changes.py
    const ingest = datasets.filter((d) => d.kind.includes("declare_ingest"));
    expect(ingest.length).toBe([...text("_bronze.py").matchAll(/^\s*Bronze\("(\w+)"/gm)].length);
    expect(text("bronze.py")).toMatch(/declare_ingest\(/);
    const changes = readFileSync(resolve(APP, "../../../python/geobrix/src/databricks/labs/gbx/ds/changes.py"), "utf8");
    expect(changes).toContain('format("cloudFiles")');
  });

  test("builds in three parts: files to silver, then gold, tiles and serving, then the telemetry path", () => {
    const hidden = (r: number) => [...dom(r).querySelectorAll("svg > g.gone")].length;
    expect(hidden(0)).toBeGreaterThan(hidden(1));
    expect(hidden(2)).toBe(0);
    for (const id of ["stage-bronze", "stage-ingest", "stage-silver", "stage-gold", "stage-lod", "stage-tiles", "stage-telemetry", "pipeline-ui"]) expect(dom(2).querySelector(`[data-target="${id}"]`), id).toBeTruthy();
  });

  test("the telemetry path is Zerobus, the raw table, the checked table and the latest reading, from the file's own datasets", () => {
    const t = dom(2).textContent ?? "";
    for (const w of ["Zerobus", "telemetry_raw", "telemetry", "telemetry_rejects", "gauges_latest"]) expect(t).toContain(w);
    expect(datasets.filter((d) => d.stage === "telemetry").map((d) => d.name)).toEqual(["gauges_latest", "telemetry", "telemetry_rejects"]);
  });
});

describe("the screenshot of the product", () => {
  const image = { src: "lakeflow-graph.png", alt: "The Strata pipeline graph in the Lakeflow editor", label: "Lakeflow pipeline graph — product UI screenshot" };
  const html = (present: boolean) => {
    const el = document.createElement("div");
    el.innerHTML = renderToStaticMarkup(<ProductImage image={image} present={present} />);
    return el;
  };

  test("with no file there is a labelled placeholder, no request and no broken image", () => {
    const el = html(false);
    expect(el.querySelector("img")).toBeNull();
    expect(el.querySelector("figure")?.getAttribute("data-state")).toBe("placeholder");
    expect(el.querySelector("[role=img]")?.textContent).toBe("Lakeflow pipeline graph — product UI screenshot");
    expect(el.querySelector("figcaption")?.textContent).toBe("Lakeflow pipeline graph — product UI screenshot");
  });

  test("with the file there is the picture, 1600 by 900, with its alt and the same label", () => {
    const el = html(true);
    const img = el.querySelector("img")!;
    expect(img.getAttribute("src")).toBe("/img/lakeflow-graph.png");
    expect(img.getAttribute("alt")).toBe(image.alt);
    expect([img.getAttribute("width"), img.getAttribute("height")]).toEqual(["1600", "900"]);
    expect(el.querySelector("figure")?.getAttribute("data-state")).toBe("image");
    expect(el.querySelector("figcaption")?.textContent).toBe(image.label);
  });

  const file = resolve(APP, "client/public/img/lakeflow-graph.png");
  test.runIf(existsSync(file))("the file the user adds is 1600 x 900 and its PNG carries no text chunks (nothing of the workspace in its metadata)", () => {
    const b = readFileSync(file);
    expect([...b.subarray(0, 8)]).toEqual([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    expect([b.readUInt32BE(16), b.readUInt32BE(20)]).toEqual([1600, 900]);
    const chunks: string[] = [];
    for (let at = 8; at < b.length; ) {
      const len = b.readUInt32BE(at);
      chunks.push(b.subarray(at + 4, at + 8).toString("latin1"));
      at += 12 + len;
    }
    expect(chunks.filter((c) => ["tEXt", "iTXt", "zTXt", "eXIf"].includes(c))).toEqual([]);
    expect(statSync(file).size).toBeLessThan(3_000_000);
  });

  test("a build lists the PNG files that are in client/public/img, so a missing file never makes a request", async () => {
    const { PRODUCT_IMAGES } = await import("../shell/ProductImage");
    const on = existsSync(resolve(APP, "client/public/img")) ? readdirSync(resolve(APP, "client/public/img")).filter((f) => f.endsWith(".png")) : [];
    expect([...PRODUCT_IMAGES].sort()).toEqual(on.sort());
  });
});
