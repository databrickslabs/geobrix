// What the Strata docs pages show of the app, and where the media live. capture_docs_media.mjs reads it to know what to capture, and
// docs_facts.ts to write the same paths into the docs' facts file, so the two never disagree.
import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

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

/** The clips: the step each shows (by its id in content/acts.yaml), and what it shows, for its aria-label. */
export const CLIPS = [
  { id: "basin-to-pad", step: "reg-zoom", alt: "The map zooms down to one pad, and the geometry stays sharp at every level" },
  { id: "3d-terrain", step: "ras-terrain", alt: "The steep ground of Lease B in 3D, turning slowly, with the aerial photo draped over the elevation" },
  { id: "change", step: "ras-change", alt: "A swipe handle moves across Lease A between two aerial flights and uncovers the new ground" },
  { id: "methane", step: "ras-methane", alt: "The map moves to methane plumes seen from space, with the wells and pads near each one" },
  { id: "replay", step: "tel-replay", alt: "Recorded gauge readings arrive and light each gauge on the map as its row lands" },
  { id: "engine-compare", step: "eng-compare", alt: "One area answered by a SQL warehouse, Lakehouse//RT (Public Preview) and Lakebase, side by side" },
];
/** The diagrams exported as SVG from the app's own components. */
export const DIAGRAMS = [
  { name: "overview", step: "architecture-overview" },
  { name: "pipeline", step: "architecture-pipeline" },
  { name: "agent-wiring", step: "agent-wiring" },
];
/** The hero: the opening view, without the header and footer. */
export const HERO = { step: "architecture-scenario" };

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

/** Every well operator named in the app's fixtures and its e2e recording: a key with "operator" in its name, a value of six characters or more. */
export function operatorNames(dirs = [path.join(APP_DIR, "fixtures/queries"), path.join(APP_DIR, "e2e/fixtures/recording/e2e")]) {
  const names = new Set();
  const walk = (v) => {
    if (Array.isArray(v)) v.forEach(walk);
    else if (v && typeof v === "object") {
      for (const [k, x] of Object.entries(v)) {
        if (/operator/i.test(k) && typeof x === "string" && x.trim().length >= 6 && x.trim() !== "not on file") names.add(x.trim());
        else walk(x);
      }
    }
  };
  for (const d of dirs) for (const f of readdirSync(d).filter((x) => x.endsWith(".json"))) walk(JSON.parse(readFileSync(path.join(d, f), "utf8")));
  return [...names];
}
