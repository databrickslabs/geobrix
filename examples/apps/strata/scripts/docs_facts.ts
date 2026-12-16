// The facts file of the Strata docs pages (docs/src/components/strata/strata-facts.json): every number, label, function and media path
// the pages show, read from what the app itself reads, so the docs never type one. `pnpm docs:facts` writes it, and the capture
// (capture_docs_media.mjs) writes it last. client/src/__tests__/docsFacts.test.ts fails when the file and its sources disagree.
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { parse } from "yaml";
import { countOf, fmtBytes, fmtCount } from "../client/src/scale/model";
import { classLabel } from "../client/src/scale/ScaleViews";
import { sumSteps, totalSeconds } from "../server/timing";
import { TILE_SOURCES } from "../server/tiles/types";
import { breadthOf, chipOf, extractAll, loadFunctionIndex, sourceKey, type FnIndex, type SourceEntry } from "./extract_sources.mjs";
import { APP_DIR, CLIP, CLIPS, DIAGRAMS, FACTS_FILE, HERO, IMG_URL, MEDIA_URL, REPO_ROOT, SHOT } from "./docs_media.mjs";
import { slug } from "./slug.mjs";

interface Drawer { file: string; start: string; end?: string; inclusive?: boolean; lang: string; functions?: string[] }
interface StepY { id: string; kind: string; title: string; label: string; seconds?: number; skim?: boolean; functions?: string[]; drawer?: Drawer[] }
interface ActY { id: string; title: string; steps: StepY[] }
interface Timing { source: string; tileset: string; zoom: number; tiles: number; p50_ms: number; p95_ms: number; measured_at?: string }
type Row = Record<string, unknown>;

export interface Inputs {
  acts: ActY[];
  timings: { measured_at: string; timings: Timing[] };
  summary: Row[];
  stats: Row[];
  fnIndex: FnIndex;
  breadth: ReturnType<typeof breadthOf>;
  sources: Record<string, SourceEntry>;
}

/** How the docs name each tile source; a test fails when the server gains a source this does not name. */
export const DOCS_NAME: Record<string, string> = { volume: "Volume (PMTiles)", dbsql: "SQL warehouse", rt: "Lakehouse//RT", lakebase: "Lakebase" };
const PREVIEW: Record<string, string> = { rt: "Public Preview" };
const SITE = "https://databrickslabs.github.io/geobrix";

const int = (v: number) => v.toLocaleString("en-US");
const minutes = (s: number) => `${Math.round(s / 60)} min`;
const day = (iso: string) => new Date(iso).toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });

export function readInputs(appDir: string = APP_DIR, repoRoot: string = REPO_ROOT): Inputs {
  const acts = (parse(readFileSync(path.join(appDir, "content/acts.yaml"), "utf8")) as { acts: ActY[] }).acts;
  const fx = (name: string) => JSON.parse(readFileSync(path.join(appDir, "fixtures/queries", `${name}.json`), "utf8"));
  const fnIndex = loadFunctionIndex({ repoRoot, appDir });
  return { acts, timings: fx("tile_timings"), summary: fx("scale_summary"), stats: fx("scale_stats"), fnIndex, breadth: breadthOf({ repoRoot }), sources: extractAll(acts, { root: repoRoot, fnIndex }) };
}

export function buildDocsFacts(i: Inputs) {
  const topics = i.acts.map((a) => {
    const names = new Set<string>();
    for (const s of a.steps) {
      for (const f of s.functions ?? []) names.add(f);
      for (const d of s.drawer ?? []) for (const f of [...(i.sources[sourceKey(d)]?.functions ?? []), ...(d.functions ?? [])]) names.add(f);
    }
    const calls = new Map<string, { name: string; side: "geobrix"; to: string } | { name: string; side: "databricks"; href: string }>();
    for (const n of names) {
      const c = chipOf(n, i.fnIndex);
      if (c && !calls.has(c.name)) calls.set(c.name, c.side === "geobrix" ? { name: c.name, side: "geobrix", to: c.href.replace(SITE, "") } : { name: c.name, side: "databricks", href: c.href });
    }
    const t = sumSteps(a.steps);
    return {
      slug: a.id,
      title: a.title,
      minutes: { critical: minutes(t.critical), full: minutes(t.full) },
      steps: a.steps.map((s) => ({ id: s.id, label: s.label, slug: slug(s.label), title: s.title, kind: s.kind, image: `${IMG_URL}/${a.id}/${slug(s.label)}.webp`, alt: `The Strata app, ${a.title} · ${s.label}: ${s.title}`, ...SHOT })),
      calls: [...calls.values()].sort((x, y) => (x.side === y.side ? x.name.localeCompare(y.name) : x.side === "geobrix" ? -1 : 1)),
    };
  });

  const all = i.summary.find((r) => r.act === "all" && r.asset_class === "all");
  if (!all) throw new Error("scale_summary has no row for act all, asset class all");
  const totals = { size: fmtBytes(Number(all.bytes)), rows: `${fmtCount(Number(all.rows))} rows`, files: `${fmtCount(Number(all.files))} files`, measured: day(String(all.measured_at)) };
  const dataInPlay = i.summary
    .filter((r) => r.act === "all" && r.asset_class !== "all")
    .sort((x, y) => Number(y.bytes) - Number(x.bytes))
    .map((r) => ({
      assetClass: String(r.asset_class),
      label: classLabel(String(r.asset_class)),
      size: fmtBytes(Number(r.bytes)),
      count: countOf(String(r.asset_class), { rows: Number(r.rows), pixels: Number(r.pixels), tiles: Number(r.tiles) }),
      files: `${fmtCount(Number(r.files))} files`,
    }));
  const raw = i.stats.find((r) => r.object === "telemetry_raw");
  if (!raw) throw new Error("scale_stats has no telemetry_raw row");
  const total = totalSeconds(i.acts);

  const measured = TILE_SOURCES.flatMap((src) => i.timings.timings.filter((t) => t.source === src && t.tileset === "vector_basin"));
  const engines = measured.map((e) => ({ source: e.source, name: DOCS_NAME[e.source], ...(PREVIEW[e.source] ? { preview: PREVIEW[e.source] } : {}), p50: `${int(e.p50_ms)} ms`, p95: `${int(e.p95_ms)} ms`, tiles: e.tiles, zoom: e.zoom, tileset: e.tileset }));
  const stamps = measured.map((e) => Date.parse(e.measured_at ?? i.timings.measured_at));

  const steps = new Map(topics.flatMap((t) => t.steps.map((s) => [s.id, { ...s, topic: t.slug }] as const)));
  const at = (id: string) => {
    const s = steps.get(id);
    if (!s) throw new Error(`scripts/docs_media.mjs names step ${id}, which content/acts.yaml does not have`);
    return s;
  };
  const hero = at(HERO.step);
  return {
    topics,
    totals,
    dataInPlay,
    telemetry: { rows: fmtCount(Number(raw.rows)), table: "telemetry_raw" },
    talk: { topics: i.acts.length, steps: i.acts.reduce((k, a) => k + a.steps.length, 0), critical: minutes(total.critical), full: minutes(total.full) },
    breadth: { ucFunctions: i.breadth.uc_functions, ucRaster: i.breadth.uc_raster, genieFunctions: i.breadth.strata_functions, genieGeobrix: i.breadth.gbx_attached },
    engines,
    enginesMeasured: stamps.length ? day(new Date(Math.max(...stamps)).toISOString()) : "",
    clips: CLIPS.map((c) => {
      const s = at(c.step);
      return { id: c.id, topic: s.topic, label: s.label, src: `${MEDIA_URL}/${c.id}.webm`, poster: c.poster ? `${IMG_URL}/posters/${c.id}.webp` : s.image, alt: c.alt, width: CLIP.width, height: CLIP.height };
    }),
    diagrams: DIAGRAMS.map((d) => {
      at(d.step); // a diagram of a step the talk lacks fails here
      return { name: d.name, light: `${IMG_URL}/diagrams/${d.name}-light.svg`, dark: `${IMG_URL}/diagrams/${d.name}-dark.svg`, alt: d.alt };
    }),
    hero: { image: `${IMG_URL}/hero.webp`, alt: `The Strata app at its opening view: ${hero.title}`, ...SHOT },
  };
}

export type DocsFacts = ReturnType<typeof buildDocsFacts>;

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const text = JSON.stringify(buildDocsFacts(readInputs()), null, 2) + "\n";
  if (process.argv.includes("--write")) {
    writeFileSync(FACTS_FILE, text);
    console.log(`docs_facts: wrote ${path.relative(REPO_ROOT, FACTS_FILE)}`);
  } else process.stdout.write(text);
}
