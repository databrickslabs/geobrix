// What the Strata docs pages show of the app, and where the media live. capture_docs_media.mjs reads it to know what to capture, and
// docs_facts.ts to write the same paths into the docs' facts file, so the two never disagree.
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { tableFromIPC } from "apache-arrow";

export const APP_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
export const REPO_ROOT = path.resolve(APP_DIR, "../../..");
/** Under docs/static, so they are served at /img/strata and /media/strata. */
export const IMG_DIR = path.join(REPO_ROOT, "docs/static/img/strata");
export const MEDIA_DIR = path.join(REPO_ROOT, "docs/static/media/strata");
export const FACTS_FILE = path.join(REPO_ROOT, "docs/src/components/strata/strata-facts.json");
export const IMG_URL = "/img/strata";
export const MEDIA_URL = "/media/strata";
/** A screenshot is the stage at 1920 x 1080; a clip is recorded at that layout and written at 1280 x 720. */
export const SHOT = { width: 1920, height: 1080 };
export const CLIP = { width: 1280, height: 720, fps: 25, minSeconds: 5, maxSeconds: 10 };
/** Bytes, in decimal units: a clip, a picture (WebP or SVG), and everything together. */
export const BUDGET = { clip: 1_500_000, image: 250_000, total: 20_000_000 };

/** The clips: the step each shows (by its id in content/acts.yaml), and what it shows, for its aria-label. A clip's poster is its step's screenshot, unless it has `poster`: a picture of its own, in img/strata/posters. */
export const CLIPS = [
  { id: "basin-to-pad", step: "reg-zoom", alt: "The map zooms down to one pad, and the geometry stays sharp at every level" },
  { id: "complex-polygon", step: "reg-complex", alt: "Two parcels of public land are clicked on the map of New Mexico: Cibola National Forest is outlined with its card, then the dissolved BLM surface polygon, the largest, is outlined across the whole state" },
  { id: "3d-terrain", step: "ras-terrain", alt: "Lease B's steep ground in 3D: the map tilts to its steepest, then moves in slowly over the slopes near the wells, with the aerial photo draped over the elevation" },
  { id: "change", step: "ras-change", alt: "A swipe handle moves across Lease A between two aerial flights and uncovers the new ground" },
  { id: "methane", step: "ras-methane", alt: "The map moves to methane plumes seen from space, with the wells and pads near each one" },
  { id: "replay", step: "tel-replay", alt: "Recorded gauge readings arrive and light each gauge on the map as its row lands" },
  { id: "engine-compare", step: "eng-compare", alt: "One area answered by a SQL warehouse, Lakehouse//RT (Public Preview) and Lakebase, side by side: the warehouse's report is in, then the lookups finish and the PostGIS count lands" },
  { id: "overview-build", step: "architecture-overview", alt: "The architecture builds up in stages: the engines first, then the synced tables between Lakehouse and Lakebase, then the maps, agents and tools that read the same governed tables" },
  // Its poster is the map with the answer on it, taken as the moment ends: the step's own screenshot is another question's answer. It tells three beats: the base map with the question in the box and the dock at the right edge, Ask pressed (the Agent turns on the gauges, the slope and the new ground), and the answer.
  { id: "agent-answer", step: "agent-genie", poster: true, alt: "The Genie step opens on the basin's relief, the two leases, the wells and the pipelines, with the dock open at the right edge. Ask is pressed on a question about a gauge: the Agent turns on the gauges, the slope and the new ground, then the answer arrives in the dock and its 2 km circle is drawn on the map" },
  { id: "screening", step: "eng-screening", alt: "The screened basin, with the map served by the Volume. Lakehouse//RT (Public Preview) is chosen in the footer as the map's serving engine and one of the best ten is picked: the map flies to its cell. Lakebase is chosen next and another of the ten, some 50 km away, is picked: the map flies there, served by Lakebase" },
];
/** The step whose screenshot, poster and clip play a measured engine recording that is never committed. */
export const ENGINE_STEP = "eng-compare";
/** The one picture of the Genie Agent minimized on a map step. The other step pictures hide the dock, so they need no new capture. */
export const PILL_SHOT = { step: "ras-change", file: "extras/genie-agent-pill.webp", alt: "The Strata app on the Raster topic's Change step, with the Genie Agent minimized at the bottom of the map" };

/**
 * What one capture takes. Without an engine recording the engine comparison is not taken, and its committed screenshot and clip stay
 * where they are, so a maintainer without the private recording can capture everything else. `kept` names what stays.
 */
export function selectCapture({ steps, clips, withEngine }) {
  if (withEngine) return { steps, clips, kept: { steps: [], clips: [] } };
  return {
    steps: steps.filter((s) => s.id !== ENGINE_STEP),
    clips: clips.filter((c) => c.step !== ENGINE_STEP),
    kept: { steps: steps.filter((s) => s.id === ENGINE_STEP).map((s) => s.id), clips: clips.filter((c) => c.step === ENGINE_STEP).map((c) => c.id) },
  };
}

/** The diagrams exported as SVG from the app's own components. */
export const DIAGRAMS = [
  {
    name: "overview",
    step: "architecture-overview",
    alt: "The architecture: sources of any kind land in one governed Unity Catalog copy, and Lakeflow, Lakehouse and Lakebase serve maps, Genie agents and partner tools",
  },
  {
    name: "pipeline",
    step: "architecture-pipeline",
    alt: "The pipeline: files on a Volume become bronze, silver, registry and gold tables, then tiles, then serving tables, with telemetry streaming in through Zerobus",
  },
  {
    name: "agent-wiring",
    step: "agent-wiring",
    alt: "The Agent: the app asks a Genie space over typed Unity Catalog tables and GeoBrix raster functions, while managed and custom MCP servers and other agents can reach the same tables",
  },
];
/** The hero: the opening view, without the header and footer. */
export const HERO = { step: "architecture-scenario" };

/** The folders operatorNames reads by default: the query fixtures and the committed e2e recording the capture plays. */
export const OPERATOR_DIRS = [path.join(APP_DIR, "fixtures/queries"), path.join(APP_DIR, "e2e/fixtures/recording/e2e")];

/** What must never reach a picture: a workspace host or id, an email, a path on a machine. Well operators are added by operatorNames. */
export const FORBIDDEN = [
  /cloud\.databricks\.com/i,
  /azuredatabricks\.net/i,
  /gcp\.databricks\.com/i,
  /\badb-\d{6,}/i,
  /\be2-demo/i,
  /[\w.+-]+@[\w-]+\.[a-z]{2,}/i,
  /\/Users\//,
  /\/Workspace\//,
  /localhost:\d+/i,
  /\b\d{15,16}\b/,
];

/** What of FORBIDDEN, and which operator, a text holds: empty when it is clean. */
export function forbiddenIn(text, operators) {
  const hits = FORBIDDEN.filter((r) => r.test(text)).map((r) => r.source);
  const upper = text.toUpperCase();
  for (const o of operators) if (upper.includes(o.toUpperCase())) hits.push(o);
  return hits;
}

/** The fields of a protobuf message between two offsets: the field number, and either its varint `value` or the `start` and `end` of the bytes it holds. */
function* pbFields(buf, start = 0, end = buf.length) {
  let o = start;
  const varint = () => {
    let v = 0;
    for (let shift = 0; o < end; shift += 7) {
      const b = buf[o++];
      v += (b & 127) * 2 ** shift;
      if (!(b & 128)) break;
    }
    return v;
  };
  while (o < end) {
    const tag = varint();
    const wire = tag % 8;
    const num = Math.floor(tag / 8);
    if (wire === 0) yield { num, value: varint() };
    else if (wire === 2) {
      const len = varint();
      yield { num, start: o, end: o + len };
      o += len;
    } else if (wire === 1) o += 8;
    else if (wire === 5) o += 4;
    else return;
  }
}

/** Packed varints between two offsets. */
function pbVarints(buf, start, end) {
  const out = [];
  for (let o = start; o < end; ) {
    let v = 0;
    for (let shift = 0; o < end; shift += 7) {
      const b = buf[o++];
      v += (b & 127) * 2 ** shift;
      if (!(b & 128)) break;
    }
    out.push(v);
  }
  return out;
}

/** The string attributes a vector tile holds under a key with "operator" in its name. */
function tileOperators(buf, add) {
  for (const layer of pbFields(buf)) {
    if (layer.num !== 3 || layer.start === undefined) continue;
    const keys = [];
    const values = [];
    const features = [];
    for (const f of pbFields(buf, layer.start, layer.end)) {
      if (f.start === undefined) continue;
      if (f.num === 2) features.push(f);
      else if (f.num === 3) keys.push(buf.toString("utf8", f.start, f.end));
      else if (f.num === 4) {
        const str = [...pbFields(buf, f.start, f.end)].find((v) => v.num === 1 && v.start !== undefined);
        values.push(str ? buf.toString("utf8", str.start, str.end) : undefined);
      }
    }
    const wanted = new Set(keys.flatMap((k, i) => (/operator/i.test(k) ? [i] : [])));
    if (!wanted.size) continue;
    for (const f of features) {
      const tags = [...pbFields(buf, f.start, f.end)].find((x) => x.num === 2 && x.start !== undefined);
      if (!tags) continue;
      // Packed varints: key index, value index, key index, value index, ...
      const ids = pbVarints(buf, tags.start, tags.end);
      for (let t = 0; t + 1 < ids.length; t += 2) if (wanted.has(ids[t])) add(values[ids[t + 1]]);
    }
  }
}

/**
 * Every well operator named in folders of fixtures or of recordings: a key or column with "operator" in its name, a value of six
 * characters or more. A recording keeps each answer as base64 in its entry: JSON and event streams are walked, an Arrow stream by
 * column and a vector tile by attribute; pictures hold none.
 */
export function operatorNames(dirs = OPERATOR_DIRS) {
  const names = new Set();
  const add = (x) => {
    if (typeof x === "string" && x.trim().length >= 6 && x.trim() !== "not on file") names.add(x.trim());
  };
  const walk = (v) => {
    if (Array.isArray(v)) v.forEach(walk);
    else if (v && typeof v === "object") {
      for (const [k, x] of Object.entries(v)) {
        if (/operator/i.test(k) && typeof x === "string") add(x);
        else walk(x);
      }
    }
  };
  const answer = (e) => {
    const body = Buffer.from(e.body, "base64");
    const type = String(e.headers?.["content-type"] ?? "").toLowerCase();
    if (type.includes("arrow")) {
      const table = tableFromIPC(body);
      for (const f of table.schema.fields.filter((x) => /operator/i.test(x.name))) for (const v of table.getChild(f.name) ?? []) add(v);
    } else if (type.includes("vector-tile")) tileOperators(body, add);
    else if (type.includes("json")) walk(JSON.parse(body.toString("utf8")));
    else if (type.includes("text")) {
      for (const line of body.toString("utf8").split("\n")) if (line.startsWith("data:")) walk(JSON.parse(line.slice(5)));
    }
  };
  for (const d of dirs) {
    for (const f of readdirSync(d).filter((x) => x.endsWith(".json"))) {
      const j = JSON.parse(readFileSync(path.join(d, f), "utf8"));
      if (j && typeof j.route === "string" && typeof j.body === "string") {
        walk(j.params);
        answer(j);
      } else walk(j);
    }
  }
  return [...names];
}
