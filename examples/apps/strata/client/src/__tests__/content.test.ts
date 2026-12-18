import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, test } from "vitest";
import { parse } from "yaml";
import { AOIS } from "../aoi";
import { boldParts } from "../agent/GenieConversation";
import { leaseQuestion } from "../agent/questions";
import { ASSETS } from "../diagrams/registryRows";
import { diagrams } from "../registry";
import { validateActs, validateExplainers } from "../shell/content";
import { extractSnippet } from "../../../scripts/extract_sources.mjs";
import type { ActsFile, Explainers } from "../shell/types";

const HERE = dirname(fileURLToPath(import.meta.url));
const APP = resolve(HERE, "../../..");
const SRC = resolve(HERE, "..");
const acts = (parse(readFileSync(resolve(APP, "content/acts.yaml"), "utf8")) as ActsFile).acts;
const explainers = parse(readFileSync(resolve(APP, "content/explainers.yaml"), "utf8")) as Explainers;

const claims = Object.entries(explainers).flatMap(([key, e]) => (e.claims ?? []).map((c) => ({ key, ...c })));

function walk(dir: string, keep: (f: string) => boolean): string[] {
  return readdirSync(dir).flatMap((n) => {
    const p = join(dir, n);
    return statSync(p).isDirectory() ? walk(p, keep) : keep(p) ? [p] : [];
  });
}

describe("explainer claims", () => {
  test("every claim has a public source and a recent review date", () => {
    expect(claims.length).toBeGreaterThan(10);
    for (const c of claims) {
      expect(c.source, c.key).toMatch(/^https:\/\/(docs\.databricks\.com|www\.databricks\.com|databrickslabs\.github\.io)\//);
      expect(typeof c.reviewed, c.key).toBe("string");
      expect(new Date(c.reviewed as string) >= new Date("2026-12-11"), c.key).toBe(true);
    }
    expect(validateExplainers(explainers)).toEqual([]);
  });

  test("a missing review date is rejected", () => {
    const bad = { k: { headline: "h", lead: "l", claims: [{ text: "t", source: "https://docs.databricks.com/x", reviewed: null }] } };
    expect(validateExplainers(bad).join("\n")).toMatch(/YYYY-MM-DD/);
  });

  test("every step explainer has copy, and sentences stay short", () => {
    for (const a of acts) for (const s of a.steps) if (s.explainer) expect(explainers[s.explainer], s.id).toBeDefined();
    const prose = Object.entries(explainers).flatMap(([key, e]) => [
      [key, e.lead] as const,
      ...Object.values(e.why ?? {}).map((w) => [key, w] as const),
      ...(e.followup ? [[key, e.followup.prompt] as const, [key, e.followup.note] as const] : []),
      ...(e.claims ?? []).map((c) => [key, c.text] as const),
    ]);
    for (const [key, text] of prose) {
      for (const sentence of text.split(/(?<=[.!?])\s+/)) {
        expect(sentence.trim().split(/\s+/).length, `${key}: ${sentence}`).toBeLessThanOrEqual(25);
      }
    }
  });

  test("Lakehouse//RT copy says it is in Public Preview", () => {
    const rt = Object.entries(explainers).filter(([, e]) => `${e.lead} ${(e.claims ?? []).map((c) => c.text).join(" ")}`.includes("Lakehouse//RT") || /real-time engine/i.test(e.lead));
    expect(rt.map(([k]) => k).sort()).toEqual(["architecture-new", "eng-app", "eng-compare", "eng-one-copy", "eng-serving", "eng-tiles"]);
    // The engine panel's line for RT says it too.
    expect(explainers["eng-compare"].why?.rt).toMatch(/Lakehouse\/\/RT, in Public Preview/);
    for (const [key, e] of rt) {
      expect(e.lead, key).toMatch(/Public Preview/);
      expect((e.claims ?? []).some((c) => c.source.endsWith("/real-time") || c.source.endsWith("/real-time-applications") ), key).toBe(true);
    }
  });

  test("nothing in the copy, the diagrams or the panels calls Lakehouse//RT Beta: it is in Public Preview", () => {
    const files = [
      resolve(APP, "content/acts.yaml"),
      resolve(APP, "content/explainers.yaml"),
      ...walk(resolve(SRC, "diagrams"), (f) => f.endsWith(".tsx")),
      ...walk(resolve(SRC, "panels"), (f) => f.endsWith(".tsx")),
      ...walk(resolve(SRC, "agent"), (f) => f.endsWith(".tsx") || f.endsWith(".ts")),
      ...walk(resolve(SRC, "shell"), (f) => f.endsWith(".tsx") || f.endsWith(".ts")),
    ];
    const hits: string[] = [];
    for (const f of files) {
      readFileSync(f, "utf8").split("\n").forEach((line, i) => {
        // RT and Beta on one line, in either order, or the real-time engine and Beta.
        if (/(\/\/RT|\bRT\b|real-time)[^\n]{0,80}\bBeta\b|\bBeta\b[^\n]{0,80}(\/\/RT|\bRT\b|real-time)/i.test(line)) hits.push(`${f.split("/strata/")[1]}:${i + 1}: ${line.trim().slice(0, 100)}`);
      });
    }
    expect(hits).toEqual([]);
  });

  test("the FILE type copy says it is in Beta", () => {
    expect(explainers["ras-file"].lead).toMatch(/FILE is in Beta/);
  });
});

describe("the engine lines and the agent question", () => {
  test("there is one line for each engine, and the claims of the step source what they say", () => {
    expect(Object.keys(explainers["eng-compare"].why ?? {}).sort()).toEqual(["dbsql", "lakebase", "rt"]);
    const sources = (explainers["eng-compare"].claims ?? []).map((c) => c.source).join(" ");
    expect(sources).toMatch(/sql-ref-st-geospatial-functions/);
    expect(sources).toMatch(/oltp\/projects/);
    expect(sources).toMatch(/real-time/);
  });

  test("the agent starts with the gauge question where there are readings, then the scale tier's chip, and falls back to a question of the static tables", () => {
    const ag = explainers["agent-genie"];
    expect(ag.start).toEqual(["q1", "q12", "q3"]);
    const [gauge, scale, fallback] = (ag.start as string[]).map((id) => ag.questions!.find((q) => q.id === id)!);
    expect(gauge.text).toBe("Draw a 2 km circle around the falling stream gauge with the lowest latest reading, and tell me how steep, how high and how disturbed the ground around it is.");
    expect(gauge.needs).toBe("gauges");
    expect(scale.text).toBe("Across Loving and Ward counties, which lease-sized cells hit the most asset classes?");
    expect(scale.tier).toBe("scale");
    expect(fallback.text).toBe("Where has new ground been cleared since 2012 with no well on it yet? Rank the patches by distance to the nearest pipeline.");
    expect(fallback.needs).toBeUndefined();
    expect(fallback.tier).toBeUndefined();
    expect(validateExplainers({ "agent-genie": ag })).toEqual([]);
  });

  test("a start list needs a static last question, and only the scale tier may come before it", () => {
    const qs = [
      { id: "s", label: "S", text: "ts", shows: "s", typical: "1 s" },
      { id: "t", label: "T", text: "tt", shows: "s", typical: "1 s", tier: "scale" as const },
      { id: "g", label: "G", text: "tg", shows: "s", typical: "1 s", needs: "gauges" as const },
      { id: "f", label: "F", text: "tf", shows: "s", typical: "1 s", follows: "s" },
    ];
    const check = (start: string | string[]) => validateExplainers({ x: { headline: "h", lead: "l", hood: { headline: "h", sentence: "s", side: "geobrix", facts: [{ v: "1", l: "a" }, { v: "2", l: "b" }] }, questions: qs, start } as never }).join("\n");
    expect(check(["t", "s"])).toBe("");
    expect(check("s")).toBe("");
    expect(check(["t"])).toMatch(/start is t, which needs scale/);
    expect(check("t")).toMatch(/the panel starts with a question of the static tables/);
    // A gauge question or a scale question may come before the fallback; the last must be there wherever the app runs.
    expect(check(["g", "s"])).toBe("");
    expect(check(["g", "t", "s"])).toBe("");
    expect(check(["g"])).toMatch(/start is g, which needs gauges: the panel starts with a question of the static tables/);
    expect(check(["f", "s"])).toMatch(/start is f, which needs an earlier question/);
    expect(check(["t", "nope"])).toMatch(/start names "nope"/);
    expect(check([])).toMatch(/start names no question/);
  });

  test("the lease question is the follow-up: the new pads of the change act, which have an answer on both leases", () => {
    const f = explainers["agent-genie"].followup!;
    expect(f.prompt).toBe("New pads on {lease} since 2012 with no well within 100 m, and how far is each from the nearest pipeline?");
    // {lease} becomes the name of the lease on the switch, so the question reads as the story says it.
    expect(leaseQuestion(f.prompt, AOIS.hero.label)).toBe("New pads on Lease A: basin floor since 2012 with no well within 100 m, and how far is each from the nearest pipeline?");
    expect(leaseQuestion(f.prompt, AOIS.escarpment.label)).toBe("New pads on Lease B: Pecos breaks since 2012 with no well within 100 m, and how far is each from the nearest pipeline?");
    // It reads the change tables, not the trend of the gauges, so the note says what the nine pads are and does not promise an empty table.
    expect(f.note).toBe("The pads are the new ground of the change detection that has a pad's shape and no well within 100 m, nine on each lease. The pipeline distances are measured on an equal-area projection.");
    expect(f.note).not.toMatch(/empty|falling/);
    expect([explainers["agent-genie"].start].flat()).not.toContain(f.prompt);
  });

  test("Genie's markdown bold is drawn bold, and no raw asterisks are left on screen", () => {
    const html = renderToStaticMarkup(createElement("p", null, ...boldParts("Wells on **steep** slopes: **3** of them, **unclosed")));
    expect(html).toBe("<p>Wells on <strong>steep</strong> slopes: <strong>3</strong> of them, unclosed</p>");
    expect(html).not.toContain("*");
  });

  test("an empty line or prompt is a problem", () => {
    expect(validateExplainers({ k: { headline: "h", lead: "l", why: { rt: " " } } }).join()).toMatch(/why rt/);
    const qs = [
      { id: "a", label: "A", text: "ta", shows: "s", typical: "1 s" },
      { id: "b", label: "B", text: "tb", shows: "s", typical: "1 s", needs: "gauges" as const },
    ];
    const hood = { headline: "h", sentence: "s", side: "databricks" as const, facts: [] };
    const k = (over: object) => validateExplainers({ k: { headline: "h", lead: "l", hood, questions: qs, ...over } }).join();
    expect(k({ start: "a" })).not.toMatch(/start/);
    expect(k({ start: "zz" })).toMatch(/start names "zz"/);
    expect(k({ start: "b" })).toMatch(/start is b, which needs gauges/);
    expect(validateExplainers({ k: { headline: "h", lead: "l", hood, questions: [{ ...qs[0], needs: "wells" }] } } as never).join()).toMatch(/needs is gauges/);
    expect(validateExplainers({ k: { headline: "h", lead: "l", followup: { label: "a", prompt: "b", note: " " } } }).join()).toMatch(/follow-up note/);
    expect(validateExplainers({ k: { headline: "h", lead: "l", followup: { label: "a", prompt: "Wells in this AOI.", note: "n" } } }).join()).toMatch(/needs \{lease\}/);
  });
});

describe("no internal or named content leaks", () => {
  const files = [
    ...walk(resolve(APP, "content"), () => true),
    ...walk(resolve(SRC, "diagrams"), (f) => /\.(tsx?|md|svg)$/.test(f)),
    resolve(SRC, "styles/diagrams.css"),
  ];
  const all = files.map((f) => readFileSync(f, "utf8")).join("\n");
  const BAD: [string, RegExp][] = [
    ["go link", /(^|[\s"'(])go\/[a-z]/i],
    ["app host", /databricksapps\.com/],
    ["workspace host", /fevm-|cloud\.databricks\.com|adb-\d+/],
    ["email", /[\w.+-]+@(databricks|[\w-]+)\.com/],
    ["slides or docs link", /docs\.google\.com|drive\.google\.com|slides\.google/],
    ["internal tracker", /atlassian|jira|confluence|glean|sage-context|buildpad/i],
    ["hub path", /isaac_work|\/Users\//],
    ["partner or competitor product", /\b(ArcGIS|CARTO|FME|Felt|QGIS|Esri|Sedona|Snowflake)\b/],
    ["roadmap", /roadmap|what'?s new|coming next/i],
  ];
  test.each(BAD)("no %s", (_name, re) => {
    expect(all).not.toMatch(re);
  });
  test("the scan covers the diagrams and the content", () => {
    expect(files.some((f) => f.endsWith("explainers.yaml"))).toBe(true);
    expect(files.some((f) => f.endsWith("Architecture.tsx"))).toBe(true);
    expect(files.length).toBeGreaterThan(12);
  });
});

describe("diagrams", () => {
  const archSteps = acts.flatMap((a) => a.steps).filter((s) => s.kind === "architecture");
  const render = (name: string, reveal: number, reveals: number) =>
    renderToStaticMarkup(createElement(diagrams[name], { reveal, reveals }));
  const gone = (html: string) => (html.match(/\bgone\b/g) ?? []).length;

  test("every architecture step names a diagram that exists", () => {
    expect(archSteps.length).toBeGreaterThanOrEqual(8);
    for (const s of archSteps) expect(diagrams[s.diagram!], s.id).toBeDefined();
  });

  test.each(Object.keys(diagrams))("%s has a role, a title and a description", (name) => {
    const html = render(name, 0, 1);
    const svg = html.match(/<svg[^>]*>/)![0];
    // A diagram with links is a group: an img hides its children from assistive tech, and a link inside it is then nested interactive.
    expect(svg).toMatch(html.includes("<a ") ? /role="group"/ : /role="img"/);
    const ids = [...svg.matchAll(/aria-labelledby="([^"]+)"/g)].flatMap((m) => m[1].split(" "));
    expect(ids).toHaveLength(2);
    for (const id of ids) expect(html).toContain(`id="${id}"`);
    expect(html).toMatch(/<title id="[^"]+">[^<]{8,}<\/title>/);
    expect(html).toMatch(/<desc id="[^"]+">[^<]{40,}<\/desc>/);
  });

  test.each(Object.keys(diagrams))("%s: a logo link has one accessible name and its images are decorative", (name) => {
    for (const reveals of [1, 2, 3, 4]) {
      for (let reveal = 0; reveal < reveals; reveal++) {
        const html = render(name, reveal, reveals);
        for (const a of html.matchAll(/<a [^>]*>(.*?)<\/a>/g)) {
          // A logo link has no words of its own, so it is named; a link with words in it is named by them.
          if (!/<image /.test(a[1])) continue;
          expect(a[0], `${name} link`).toMatch(/aria-label="[^"]+"/);
          for (const img of a[1].matchAll(/<image [^>]*>/g)) expect(img[0], `${name} image in a link`).toMatch(/aria-hidden="true"/);
        }
      }
    }
  });

  test.each(archSteps.map((s) => [s.id, s.diagram!, s.reveals ?? 1] as const))("%s reveals one stage per step", (_id, name, reveals) => {
    const counts = Array.from({ length: reveals }, (_, r) => gone(render(name, r, reveals)));
    expect(counts[reveals - 1], "the last reveal shows everything").toBe(0);
    for (let r = 0; r < reveals - 1; r++) expect(counts[r], `reveal ${r} hides more than reveal ${r + 1}`).toBeGreaterThan(counts[r + 1]);
  });

  test("motion is staged with the shared classes and has a reduced-motion rule", () => {
    const css = readFileSync(resolve(SRC, "styles/hub.css"), "utf8") + readFileSync(resolve(SRC, "styles/diagrams.css"), "utf8");
    expect(css).toMatch(/prefers-reduced-motion: reduce[\s\S]*\.dg \.reveal/);
    expect(css).toMatch(/\.dg \.gone \{ display: none; \}/);
    for (const name of ["formats-to-registry", "lod-pyramid", "zerobus-to-delta"]) {
      const html = render(name, 9, 9);
      expect(html).toMatch(/class="[^"]*\breveal\b/);
      expect(html).toMatch(/class="[^"]*\bdraw\b/);
    }
    expect(render("zerobus-to-delta", 9, 9)).toMatch(/class="[^"]*\bpulse\b/);
  });

  test("light-theme remaps cover the colours the new diagrams use", () => {
    const css = readFileSync(resolve(SRC, "styles/diagrams.css"), "utf8");
    for (const name of Object.keys(diagrams)) {
      const html = render(name, 9, 9);
      const used = new Set([...html.matchAll(/(?:fill|stroke)="(#[0-9a-fA-F]{3,6})"/g)].map((m) => m[1].toLowerCase()));
      const neutral = new Set(["#000"]);
      for (const hex of used) {
        if (neutral.has(hex)) continue;
        const mapped = css.toLowerCase().includes(`"${hex}"`);
        // Colours that read on both stages need no rule.
        const both = new Set(["#ff3621", "#ff8a73", "#98c9b8", "#9fc3d6", "#e8c46a", "#c8b6e2"]);
        expect(mapped || both.has(hex), `${name} ${hex}`).toBe(true);
      }
    }
  });
});

describe("logos", () => {
  const dir = resolve(SRC, "diagrams/logos");
  const notes = readFileSync(resolve(SRC, "diagrams/LOGOS.md"), "utf8");
  test("only the allowed projects, each recorded with its source and brand guidance", () => {
    const files = readdirSync(dir);
    for (const f of files) {
      expect(f, f).toMatch(/^(apache-iceberg|delta-lake|delta-lake-light|geobrix|geobrix-mark|geobrix-reverse)\.(svg|png)$/);
      expect(notes, f).toContain(f);
    }
    expect(notes).toMatch(/https:\/\/www\.apache\.org\/foundation\/marks\//);
    expect(notes).toMatch(/https:\/\/www\.linuxfoundation\.org\/legal\/trademark-usage/);
    expect(existsSync(resolve(SRC, "assets/screens"))).toBe(false);
  });
});

describe("the diagrams match Strata's own sources and claims", () => {
  const read = (f: string) => readFileSync(resolve(SRC, "diagrams", f), "utf8");

  test("every diagram is used by a step, and OpenTypes opens the registration act after the registry", () => {
    const used = new Set(acts.flatMap((a) => a.steps).map((s) => s.diagram).filter(Boolean));
    // (The roadmap drawing is for the private step, which is not in the committed script.)
    expect([...Object.keys(diagrams)].filter((d) => !used.has(d))).toEqual(["whats-next"]);
    const reg = acts.find((a) => a.id === "registration")!.steps.map((s) => s.id);
    expect(reg.indexOf("reg-types")).toBe(reg.indexOf("reg-registry") + 1);
    const step = acts.flatMap((a) => a.steps).find((s) => s.id === "reg-types")!;
    expect(step).toMatchObject({ kind: "architecture", diagram: "open-spatial-types", reveals: 4 });
  });

  test("the registry step says each source, in its as-provided format, was generated into a governed Lakehouse table", () => {
    const e = explainers["reg-registry"];
    expect(e.lead).toMatch(/as-provided format.*generated into a governed Lakehouse table/);
    expect((e.hood as { flow?: Record<string, string> }).flow?.runs).toMatch(/generate a Lakehouse table/);
    expect(JSON.stringify(e)).not.toMatch(/each asset|per asset|vector assets/);
  });

  test("the registry diagram shows the real formats and CRS codes, every one read with a GeoBrix reader", () => {
    const src = read("Registry.tsx");
    // The codes come from the registry (registryRows.test.tsx ties them to it): none is typed in the drawing.
    expect(src).not.toMatch(/EPSG:\d|ESRI:\d/);
    expect(src).not.toMatch(/GeoPackage|gpkg|>its own CRS</i);
    // Spark reads the Overture GeoParquet as BINARY, so the roads are a GeoBrix reader tile like the rest.
    expect(ASSETS.find((r) => r.layer === "roads")!.format).toBe("GeoParquet");
    expect(src).not.toMatch(/native: true|needs no reader|reads it natively|read natively/);
    expect(src).toMatch(/file_gdb_gbx · shapefile_gbx · geojson_gbx/);
    expect(src).toContain("gbx_geoparquet_read");
    // Auto Loader finds most of the files, not the GeoParquet roads (bronze_roads.py reads them directly), so neither the alt text nor the slide says all.
    expect(src).toContain("picks most of them up with Auto Loader (the GeoParquet roads are read directly)");
    expect(src).toContain(">picks up most new files as they arrive<");
    expect(src).not.toMatch(/picks them up with Auto Loader|>picks up new files as they arrive</);
    expect(explainers["reg-formats"].lead).not.toMatch(/natively/);
    expect(explainers["reg-formats"].lead).toMatch(/GeoBrix adds the readers for FileGDB, Shapefile, GeoJSON and GeoParquet 1\.x/);
  });

  test("the Parquet GEOMETRY type is a separate, sourced line that is not about the roads", () => {
    const c = explainers["reg-formats"].claims!.find((x) => /Parquet read and write/.test(x.text))!;
    expect(c.source).toBe("https://docs.databricks.com/aws/en/release-notes/runtime/18");
    expect(`${explainers["reg-formats"].lead} ${c.text}`).not.toMatch(/roads|Overture/i);
  });

  test("a rejected row is quarantined in a table of its own; no copy says the table always exists", () => {
    const all = JSON.stringify(explainers) + read("Registry.tsx");
    expect(all).toMatch(/rows a reader rejects are quarantined in their own table/);
    expect(all).not.toMatch(/bad records are kept in their own table|cannot be read aside/);
  });

  test("the hero polygon's size is in the copy as rounded figures; the card shows the registry's own", () => {
    const e = explainers["reg-complex"];
    expect(e.headline).toMatch(/about 230,000 vertices/);
    expect(e.lead).toMatch(/about 230,000 vertices in more than 4,300 parts/);
    // The stage copy rounds; the exact figures are the registry's, and the drawer card (hood) quotes them.
    expect(JSON.stringify({ headline: e.headline, lead: e.lead })).not.toMatch(/huge|229,791|4,338|2,624/);
  });

  test("the raster diagram shows Strata's rasters", () => {
    const src = read("RastersAsFiles.tsx");
    for (const t of ["naip_2022", "naip_2024", "EPSG:26913", "EPSG:4269", "nlcd_2025", "custom Albers"]) expect(src).toContain(t);
    expect(src).not.toMatch(/scene_|sst\.nc|A-0412/);
  });

  test("Lod shows four bands of zoom levels", () => {
    const src = read("Lod.tsx");
    for (const z of ["z ≤ 7", "z 8–10", "z 11–13", "z 14+"]) expect(src).toContain(z);
  });

  test("no Zerobus GA claim, and the pipeline behaviour is sourced to the GeoBrix docs", () => {
    expect(JSON.stringify(explainers["tel-zerobus"])).not.toMatch(/generally available/i);
    const texts = explainers["reg-formats"].claims!.filter((c) => c.source.startsWith("https://databrickslabs.github.io/geobrix/")).map((c) => c.text).join(" ");
    expect(texts).toMatch(/source path and hash/);
    expect(texts).toMatch(/bad-records table/);
  });

  test("OpenTypes does not put Lakebase under the GEOMETRY line", () => {
    expect(read("OpenTypes.tsx")).not.toMatch(/Lakebase/);
  });

  test("the Parquet logo is not shipped", () => {
    expect(readdirSync(resolve(SRC, "diagrams/logos")).join(" ")).not.toMatch(/parquet/);
  });

  test("diagram statements that need a source have one", () => {
    const all = JSON.stringify(explainers);
    expect(all).toMatch(/Iceberg v3 tables/);
    expect(all).toMatch(/Snapshot, Triggered or Continuous/);
    expect(all).toMatch(/Delta Lake or Apache Iceberg formats/);
  });
});

describe("the under-the-hood targets of the act script", () => {
  const steps = acts.flatMap((a) => a.steps);
  const targeted = steps.filter((s) => (s.drawer ?? []).some((d) => d.target));

  test("the raster steps are wired: the pipeline nodes, the three layers and the AOI statistics", () => {
    const targetsOf = (id: string) => [...new Set((steps.find((s) => s.id === id)?.drawer ?? []).flatMap((d) => (d.target ? [d.target] : [])))];
    expect(targetsOf("ras-file")).toEqual(["load", "operate", "table", "file"]);
    expect(targetsOf("ras-tiles")).toEqual(["imagery", "slope", "slope_gt_10pct_acres", "disturbed_acres", "mean_slope_pct"]);
    expect(targetsOf("eng-compare")).toEqual(["dbsql", "rt", "lakebase"]);
  });

  test("a diagram's target is a node the diagram draws, so an entry cannot name a node that is not there", () => {
    for (const s of targeted.filter((x) => x.kind === "architecture")) {
      const html = renderToStaticMarkup(createElement(diagrams[s.diagram!], { reveal: (s.reveals ?? 1) - 1, reveals: s.reveals ?? 1 }));
      for (const d of s.drawer ?? []) if (d.target) expect(html, `${s.id}: ${d.target}`).toContain(`data-target="${d.target}"`);
    }
  });

  // The figures of a card drawn over a map step (its list of best cells, its three reads): each has its own marker.
  const CARD_FIGURES: Record<string, string[]> = { "eng-screening": ["scale_screened", "reads"], "ras-viewshed": ["visible_acres"], "ras-scale-change": ["scale_change"] };

  test("a map step's target is a layer the step shows, or a figure of the card over the map", () => {
    for (const s of targeted.filter((x) => x.kind === "map")) {
      for (const d of s.drawer ?? []) if (d.target && !(CARD_FIGURES[s.id] ?? []).includes(d.target)) expect([...(s.layers ?? []), ...(s.switch?.options ?? []).flatMap((o) => o.layer.split(","))], `${s.id}: ${d.target}`).toContain(d.target);
    }
  });

  test("every entry of a raster target names the code that makes it: the lakeflow bundle's, in the repo", () => {
    for (const s of targeted.filter((x) => x.id.startsWith("ras-"))) for (const d of s.drawer ?? []) if (d.target) expect(d.file, s.id).toMatch(/^examples\/notebooks\/strata\/lakeflow\//);
  });
});

describe("a card on the GeoBrix side shows its GeoBrix call", () => {
  const repo = resolve(APP, "../../..");
  const code = (entries: { file: string; start: string; end?: string; inclusive?: boolean }[]) =>
    entries.map((d) => extractSnippet(readFileSync(resolve(repo, d.file), "utf8"), d.start, d.end, d.file, d.inclusive)).join("\n");
  // The GeoBrix surfaces: a gbx_ SQL function or reader name, or the vectorx / rasterx Python modules (`vx.`, `rx.`).
  const GEOBRIX = /\bgbx_|_gbx\b|\b(vx|rx)\.\w+/;

  const cards: { where: string; entries: { file: string; start: string; end?: string; inclusive?: boolean }[] }[] = [];
  for (const s of acts.flatMap((a) => a.steps)) {
    const hood = s.explainer ? explainers[s.explainer]?.hood : undefined;
    // The step's card stands for the whole step: the code of its own entries, and of its tabs, which hold the pieces.
    if (hood?.side === "geobrix") cards.push({ where: `${s.id}: the step's card`, entries: s.drawer ?? [] });
    for (const target of new Set((s.drawer ?? []).flatMap((d) => (d.target ? [d.target] : [])))) {
      const own = (s.drawer ?? []).filter((d) => d.target === target);
      if (own[0].side === "geobrix") cards.push({ where: `${s.id}: ${target}`, entries: own });
    }
  }

  test("there are GeoBrix cards to check", () => {
    expect(cards.length).toBeGreaterThan(10);
  });

  test.each(cards.map((c) => [c.where, c] as const))("%s has code, and the code is a GeoBrix call", (_where, c) => {
    expect(c.entries.length).toBeGreaterThan(0);
    expect(code(c.entries)).toMatch(GEOBRIX);
  });

  test("the registration card of the largest polygon shows the subdivide and the chip calls", () => {
    const step = acts.flatMap((a) => a.steps).find((s) => s.id === "reg-complex")!;
    const text = code((step.drawer ?? []).filter((d) => d.target === undefined));
    expect(text).toContain("gbx_st_subdivide");
    expect(text).toContain("h3_tessellateaswkb");
  });

  test("the build fails on a GeoBrix card with no code", () => {
    const step = { id: "x", title: "X", kind: "map", seconds: 10, view: { center: [0, 0], zoom: 5 }, explainer: "e" };
    const ex = { e: { headline: "h", lead: "l", hood: { headline: "h", sentence: "s", side: "geobrix", facts: [] } } };
    const run = (drawer: unknown[] | undefined) => validateActs({ acts: [{ id: "a", title: "A", steps: [{ ...step, drawer }] }] }, { explainers: ex as never, fileExists: () => true }).join("\n");
    expect(run(undefined)).toMatch(/GeoBrix side, so it shows the GeoBrix call/);
    expect(run([{ file: "f.py", start: "def f", lang: "python" }])).not.toMatch(/GeoBrix call/);
  });
});

describe("each raster step points at the lease its subject is on", () => {
  const rasterSteps = acts.flatMap((a) => a.steps).filter((s) => s.id.startsWith("ras-") && s.kind !== "architecture");
  // The ground is steep on Lease B (the Pecos breaks); Lease A (the hero) is the flat basin floor, with the wells, the operators and the change.
  const STEEP = /\b(steep|climbs?|escarpment|slopes?|terrain|viewshed|hillshade|grade)\b/i;

  test("every raster step names its lease, and the terrain, slope and viewshed beats are on Lease B", () => {
    // Each raster step and the lease its subject is on: the terrain, slope and viewshed are Lease B, the change since 2012 is Lease A.
    const LEASE: Record<string, string | undefined> = { "ras-tiles": "escarpment", "ras-terrain": "escarpment", "ras-change": "hero", "ras-bands": "hero", "ras-micro": "hero", "ras-methane": undefined, "ras-scale-change": undefined, "ras-viewshed": "escarpment" };
    expect(rasterSteps.map((s) => s.id)).toEqual(Object.keys(LEASE));
    for (const s of rasterSteps) expect(s.lease, s.id).toBe(LEASE[s.id]);
  });

  test("the copy of a raster step says Lease B where it speaks of steep ground, and never gives that to Lease A", () => {
    for (const s of rasterSteps) {
      const e = explainers[s.explainer!];
      const text = [e.headline, e.lead, e.hood!.headline, e.hood!.sentence, ...(s.drawer ?? []).flatMap((d) => [d.headline ?? "", d.sentence ?? ""])].join(" . ");
      // A step on the steep lease says so; the change step is on Lease A, and its copy speaks of neither the grade nor the lease.
      if (s.lease === "escarpment") expect(text, s.id).toMatch(/Lease B/);
      else expect(text, s.id).not.toMatch(STEEP);
      // A sentence that names Lease A and steep ground together would put the slope on the flat lease.
      for (const sentence of text.split(/(?<=[.!?;])\s+/)) {
        if (/Lease A/.test(sentence) && STEEP.test(sentence)) expect(sentence, `${s.id}: Lease A is the flat lease`).toMatch(/\b(flat|floor)\b/i);
      }
      expect(text, s.id).not.toMatch(/Lease A[^.;]*(climbs?|steep|escarpment)/i);
    }
  });
});

describe("a fact tile reads on its own, without the sentence next to it", () => {
  const cards = [
    ...Object.entries(explainers).map(([k, e]) => ({ where: k, facts: e.hood!.facts })),
    ...acts.flatMap((a) => a.steps).flatMap((s) => (s.drawer ?? []).filter((d) => d.facts).map((d) => ({ where: `${s.id}/${d.target}`, facts: d.facts! }))),
  ];
  // Labels that only mean something beside the sentence (what was measured, of what): each needs the noun it counts.
  const NEEDS_THE_SENTENCE = /^(in region|drawn area|preset report|report|pieces|source parts|average|coral from|classes counted|per tile|parts)$/i;

  test("no label is one that needs the sentence", () => {
    expect(cards.length).toBeGreaterThan(30);
    for (const c of cards) for (const f of c.facts) expect(f.l, `${c.where}: ${f.v} ${f.l}`).not.toMatch(NEEDS_THE_SENTENCE);
  });
});

describe("the terrain step says what it does to the ground", () => {
  const terrain = acts.flatMap((a) => a.steps).find((s) => s.id === "ras-terrain")!;

  test("the height exaggeration it states is the one the map applies", async () => {
    const { TERRAIN_EXAGGERATION } = await import("../map/layers");
    const said = `${TERRAIN_EXAGGERATION} times taller`;
    const e = explainers["ras-terrain"];
    expect([e.lead, e.hood!.sentence], "the explainer").toEqual([expect.stringContaining(said), expect.stringContaining(said)]);
    expect((terrain.drawer ?? []).find((d) => d.target === "terrain")!.sentence).toContain(said);
    for (const facts of [e.hood!.facts, (terrain.drawer ?? []).find((d) => d.target === "terrain")!.facts!]) expect(facts.map((f) => f.v)).toContain(`${TERRAIN_EXAGGERATION}x`);
  });

  test("it opens low, at 70 degrees or more (the ceiling is 75), so the breaks read as relief", () => {
    expect(terrain.view!.pitch).toBeGreaterThanOrEqual(70);
    expect(terrain.view!.pitch).toBeLessThanOrEqual(75);
  });
});
