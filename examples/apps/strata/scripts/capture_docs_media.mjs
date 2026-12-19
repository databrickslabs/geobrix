/* global document, window, getComputedStyle, XMLSerializer, FileReader, requestAnimationFrame -- the page functions below run in the browser */
// Captures the media of the Strata docs pages from the app in recorded mode: the built client on the fixture server, playing the committed
// e2e recording, so no workspace is called and no workspace URL is on screen. It writes, under docs/static:
//   img/strata/<topic>/<label>.webp         one 1920 x 1080 screenshot per step (dark theme)
//   img/strata/hero.webp                    the opening view, without the header and footer
//   img/strata/diagrams/<name>-<theme>.svg  the overview, pipeline and agent-wiring diagrams, from the app's own SVG, light and dark
//   img/strata/posters/<clip>.webp          the poster of a clip whose last picture is not its step's screenshot (CLIPS with `poster`)
//   media/strata/<clip>.webm                5 to 10 s muted loops of the moments in docs_media.mjs CLIPS, 1280 x 720
// then the facts file (scripts/docs_facts.ts). Every screen is checked for a host, an id, an email or a well operator before anything
// is kept; a clip is checked every 500 ms while it records. The guard reads the DOM's text (not the text a canvas draws). The readouts that
// describe this machine (tile times, the fixture and mode chips, the fixture-window outline) and the fixture-backed "Data in play" chip are hidden.
// The basemap is always answered with flat local tiles, as in the e2e tests: no picture carries a map provider's imagery.
//
// The engine comparison (its screenshot, the poster of its clip and the clip) plays a measured recording instead, because the e2e recording
// holds only the app's own fakes there. Give it a local, read-only copy of a rehearsal recording made on a workspace; it is never committed,
// and its well operators are added to the guard. Without it the engine comparison is not captured, and its committed files stay.
//
//   pnpm build:client && pnpm docs:media --engine-recording <dir> --engine-recording-name <name>    everything
//   pnpm docs:media --only shots|clips|diagrams     one kind (the engine comparison is in shots and clips)
//   pnpm docs:media --steps ras-tiles,ras-bands     only those screenshots (step ids): implies --only shots, no clip or diagram is taken again
//   pnpm docs:media --clips change,screening        only those clips (clip ids): implies --only clips
//                                                   (give --only yourself to override either; both lists together take both kinds)
//   pnpm docs:media --only clips --clips 3d-terrain --record-needs   write the tiles the 3D terrain camera asks for (fixtures/clip_needs.json), for the fixture cut; no clip
//   pnpm docs:media --swiftshader                   software WebGL (a smoke run; clips stutter)
// Needs ffmpeg with libvpx-vp9 and cwebp on PATH (brew install ffmpeg webp).
import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { chromium } from "@playwright/test";
import { parse } from "yaml";
import { APP_DIR, BUDGET, CLIP, CLIPS, DIAGRAMS, ENGINE_STEP, forbiddenIn, HERO, IMG_DIR, MEDIA_DIR, OPERATOR_DIRS, operatorNames, PILL_SHOT, selectCapture, SHOT } from "./docs_media.mjs";
import { slug } from "./slug.mjs";

const args = process.argv.slice(2);
const opt = (name, fallback) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 && args[i + 1] && !args[i + 1].startsWith("--") ? args[i + 1] : fallback;
};
// --steps <ids> and --clips <ids> narrow a run to some screenshots or clips (by step id and clip id, comma-separated), so a changed step is
// taken again without taking every file again. What is not taken stays as it is. --steps alone implies --only shots and --clips alone implies
// --only clips (both together, all); an explicit --only wins.
const list = (name) => opt(name, "").split(",").filter(Boolean);
const onlySteps = list("steps");
const onlyClips = list("clips");
const narrowed = onlySteps.length && onlyClips.length ? "all" : onlySteps.length ? "shots" : onlyClips.length ? "clips" : "all";
const only = opt("only", narrowed);
if (!["all", "shots", "clips", "diagrams"].includes(only)) throw new Error(`--only is shots, clips or diagrams, not ${only}`);
// --record-needs: the 3D terrain clip records the tiles its camera asks for over the path in fixtures/clip_needs.json (the fixture cut reads it) instead of recording.
const recordNeeds = args.includes("--record-needs");
const E2E = "e2e";
const engineDir = opt("engine-recording", "");
const engineName = opt("engine-recording-name", "");
if (!engineDir !== !engineName) throw new Error("--engine-recording <dir> and --engine-recording-name <name> go together");
if (engineName && !/^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/.test(engineName)) throw new Error(`--engine-recording-name ${engineName} is not a recording name`);
if (engineName && !existsSync(path.join(path.resolve(engineDir), engineName))) throw new Error(`PRECONDITION MISSING: no recording ${path.join(engineDir, engineName)}`);
const PORT = Number(process.env.STRATA_CAPTURE_PORT) || 3196;
const origin = `http://localhost:${PORT}`;
const queryOf = (name) => `?recorded=${name}&e2e=1`;
// What the capture hides, one selector each. The readouts of this machine and of this recording: tile times and counts, the chips that say
// "recorded" and "fixtures", the sample-window note. The "Data in play" chip when the scale tables measured nothing for the topic (it shows the
// app's fixture fallback, a few KB and rows). The footer's tile count. The map's credit line: the basemap is answered with flat grey tiles in every
// run, so no pixel of a provider is drawn (a run that drew one would keep it).
const HIDDEN = [".mode-chip", ".badge-recorded", ".badge-fixtures", ".eb-stat", ".eb-counts", ".eb-recorded", ".chip-recorded", ".complex-latency", ".tile-p50", ".map-window-note", '.data-chip[data-measured="0"]', '.size[data-size="tile"]', ".maplibregl-ctrl-attrib"];
const HIDE = `${HIDDEN.join(", ")} { display: none !important; }`;
const NO_CHROME = "header.chrome, footer.foot, .maplibregl-ctrl-top-left { display: none !important; }";
// The Genie Agent's dock shows on every map step: the step pictures keep it out (they were taken without it), except the Genie step's and the one picture of the pill.
const HIDE_DOCK = ".genie-dock { display: none !important; }";
const recordingOf = (stepId) => (stepId === ENGINE_STEP ? engineName : E2E);
const GL = args.includes("--swiftshader") ? ["--use-angle=swiftshader", "--enable-unsafe-swiftshader", "--ignore-gpu-blocklist"] : ["--ignore-gpu-blocklist", "--enable-gpu"];

function need(cmd, argv, what) {
  try {
    return execFileSync(cmd, argv, { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
  } catch {
    throw new Error(`${what}: install it (brew install ffmpeg webp) and run again`);
  }
}
if (!need("ffmpeg", ["-hide_banner", "-encoders"], "ffmpeg is not on PATH").includes("libvpx-vp9")) throw new Error("ffmpeg has no libvpx-vp9 encoder: brew install ffmpeg");
need("cwebp", ["-version"], "cwebp is not on PATH");
if (!existsSync(path.join(APP_DIR, "dist/client/index.html"))) throw new Error("no built client: run pnpm build:client first");

const acts = parse(readFileSync(path.join(APP_DIR, "content/acts.yaml"), "utf8")).acts;
const all = acts.flatMap((a) => a.steps.map((s) => ({ topic: a.id, id: s.id, label: s.label })));
const byId = (id) => {
  const s = all.find((x) => x.id === id);
  if (!s) throw new Error(`no step ${id} in content/acts.yaml`);
  return s;
};
const prevOf = (id) => all[all.findIndex((x) => x.id === id) - 1];
const hashOf = (s) => `#${s.topic}/${slug(s.label)}`;
const operators = operatorNames(engineName ? [...OPERATOR_DIRS, path.join(path.resolve(engineDir), engineName)] : OPERATOR_DIRS);
const tmp = mkdtempSync(path.join(tmpdir(), "strata-docs-"));
// One folder of recordings for the server: the committed one, and the engine one when given, linked and not copied.
const recordingsDir = path.join(tmp, "recordings");
mkdirSync(recordingsDir);
symlinkSync(path.join(APP_DIR, "e2e/fixtures/recording", E2E), path.join(recordingsDir, E2E));
if (engineName) symlinkSync(path.join(path.resolve(engineDir), engineName), path.join(recordingsDir, engineName));
const log = (...m) => console.log(...m);
// With no engine recording the engine comparison is not taken, and its committed screenshot, poster and clip stay as they are.
const chosen = selectCapture({ steps: all, clips: CLIPS, withEngine: !!engineName });
for (const [what, ids, known] of [["step", onlySteps, all.map((x) => x.id)], ["clip", onlyClips, CLIPS.map((x) => x.id)]]) {
  const unknown = ids.filter((x) => !known.includes(x));
  if (unknown.length) throw new Error(`--${what}s names no ${what} ${unknown.join(", ")}; they are ${known.join(", ")}`);
}
const plan = {
  ...chosen,
  steps: onlySteps.length ? chosen.steps.filter((x) => onlySteps.includes(x.id)) : chosen.steps,
  clips: onlyClips.length ? chosen.clips.filter((x) => onlyClips.includes(x.id)) : chosen.clips,
};
if (plan.kept.steps.length) log(`no --engine-recording: the engine comparison is not captured; its committed screenshot and clip stay (${[...plan.kept.steps, ...plan.kept.clips].join(", ")})`);
/** Removes the files of the folder that no step or clip owns any more; the files of a step this run does not take are owned, so they stay. */
const prune = (dir, owned) => {
  if (!existsSync(dir)) return;
  for (const f of readdirSync(dir)) if (!owned.has(f)) rmSync(path.join(dir, f), { force: true, recursive: true });
};

async function newPage(browser, theme) {
  const page = await browser.newPage({ viewport: SHOT, deviceScaleFactor: 1 });
  const grey = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGPQ0tICAAEAAH/YikUSAAAAAElFTkSuQmCC", "base64");
  await page.context().route(/^https:\/\/[\w.-]*arcgisonline\.com\//, (r) => r.fulfill({ status: 200, contentType: "image/png", headers: { "access-control-allow-origin": "*" }, body: grey }));
  await page.addInitScript((t) => {
    try {
      window.localStorage.setItem("strata-theme", t);
    } catch {
      // storage blocked: the dark default stands
    }
  }, theme);
  // The outline of the fixture window is the capture's own artifact. The map is taken the moment the app hands it over, and its addLayer is
  // wrapped so that a layer whose id starts "strata-fixture-window" is born hidden: no frame can show it. Every rendered frame is checked as well.
  await page.addInitScript(() => {
    const PREFIX = "strata-fixture-window";
    const seen = (m) => (m.getStyle()?.layers ?? []).filter((l) => l.id.startsWith(PREFIX) && m.getLayoutProperty(l.id, "visibility") !== "none").length;
    const wrap = (m) => {
      if (!m || m.__gbxWrapped) return m;
      m.__gbxWrapped = true;
      const add = m.addLayer.bind(m);
      m.addLayer = (spec, before) => add(spec && typeof spec.id === "string" && spec.id.startsWith(PREFIX) ? { ...spec, layout: { ...spec.layout, visibility: "none" } } : spec, before);
      for (const l of m.getStyle()?.layers ?? []) if (l.id.startsWith(PREFIX)) m.setLayoutProperty(l.id, "visibility", "none");
      m.on("render", () => {
        const id = `${PREFIX}-line`;
        if (m.getLayer(id) && m.getLayoutProperty(id, "visibility") !== "none") window.__windowShown = (window.__windowShown ?? 0) + 1;
      });
      m.__gbxSeen = () => seen(m);
      return m;
    };
    let held;
    const set = (m) => {
      held = wrap(m);
    };
    Object.defineProperty(window, "__strataMap", { configurable: true, get: () => held, set });
  });
  return page;
}

/** The step is drawn and still: no panel loading, the stage's entrance over, and on a map step its layers on and its tiles in. */
async function still(page) {
  await page.waitForFunction(
    () => {
      if (document.querySelectorAll('.stage [data-state="loading"]').length > 0) return false;
      const s = document.querySelector(".stage");
      if (!s) return false;
      const cs = getComputedStyle(s);
      if (cs.opacity !== "1" || !(cs.transform === "none" || cs.transform === "matrix(1, 0, 0, 1, 0, 0)")) return false;
      const layer = document.querySelector(".map-layer");
      if (!layer?.classList.contains("is-visible")) return true;
      if (layer.dataset.layers && (layer.dataset.applied ?? "") === "") return false;
      const m = window.__strataMap;
      return !!m && !m.isMoving() && m.areTilesLoaded();
    },
    undefined,
    { timeout: 60_000 },
  );
  // The basemap's own tiles, which the map does not count as its layers.
  await page.waitForTimeout(1200);
}

async function open(page, step, { chrome = true, dock = false } = {}) {
  await page.goto(`${origin}/${queryOf(recordingOf(step.id))}${hashOf(step)}`);
  await page.locator(`.app[data-step="${step.id}"]`).waitFor({ timeout: 60_000 });
  await page.addStyleTag({ content: HIDE + (chrome ? "" : NO_CHROME) + (dock || step.id === "agent-genie" ? "" : HIDE_DOCK) });
  await still(page);
}

/**
 * What a screen must be before it is kept, checked on the DOM: its text names no host, id, email or well operator; nothing the capture hides is
 * drawn (the fixture-window outline, the unmeasured "Data in play" chip, the machine's readouts); and the map's style has no text layer. The
 * text check reads the page's DOM text only. The map's canvas labels are the two deck text layers in map/controller.ts, "aois-names" (the
 * counties' names, from the app's style table) and "lease-labels" (Lease A and Lease B); neither carries data from a query, and the map has no
 * MapLibre symbol layer, which the last check holds.
 */
async function problems(page) {
  const found = await page.evaluate((hidden) => {
    const out = [];
    for (const sel of hidden) for (const el of document.querySelectorAll(sel)) if (getComputedStyle(el).display !== "none") out.push(`${sel} is shown`);
    const m = window.__strataMap;
    if (m) {
      if (window.__windowShown) out.push(`the fixture-window outline was drawn in ${window.__windowShown} frames`);
      if (m.__gbxSeen?.()) out.push("a fixture-window layer is visible");
      for (const l of m.getStyle()?.layers ?? []) if (l.type === "symbol") out.push(`style layer ${l.id} is a symbol layer`);
    }
    return { out, text: document.body.innerText };
  }, HIDDEN);
  const hits = forbiddenIn(found.text, operators);
  return [...found.out, ...hits.map((h) => `the screen shows ${h}`)];
}
async function guard(page, what) {
  const bad = await problems(page);
  if (bad.length) throw new Error(`${what}: ${[...new Set(bad)].join("; ")}; nothing kept`);
}
/** The same check every 500 ms while a clip records; `stop()` ends it and throws the first problem it saw. */
function sampler(page, what) {
  let on = true;
  let first;
  const loop = (async () => {
    while (on) {
      try {
        const bad = await problems(page);
        if (bad.length && !first) first = `${what}: ${[...new Set(bad)].join("; ")} during the recording`;
      } catch {
        // the page is between documents: the next sample
      }
      await new Promise((r) => setTimeout(r, 500));
    }
  })();
  return async () => {
    on = false;
    await loop;
    if (first) throw new Error(first);
  };
}

function webp(png, out) {
  const src = path.join(tmp, "shot.png");
  writeFileSync(src, png);
  mkdirSync(path.dirname(out), { recursive: true });
  for (const q of [82, 74, 66, 58, 50]) {
    execFileSync("cwebp", ["-quiet", "-q", String(q), "-m", "6", "-metadata", "none", src, "-o", out]);
    if (statSync(out).size <= BUDGET.image) return q;
  }
  throw new Error(`${out}: over ${BUDGET.image} bytes at quality 50`);
}

/** `cut` is a span of the raw video, in seconds from its start, that is left out (a wait the clip does not need to sit through); the picture before and after it are joined. */
function encode(raw, out, seconds, cut) {
  let kbps = Math.floor((BUDGET.clip * 0.9 * 8) / 1000 / seconds);
  const frame = `fps=${CLIP.fps},scale=${CLIP.width}:${CLIP.height}:flags=lanczos`;
  const filter = cut
    ? ["-filter_complex", `[0:v]trim=0:${cut[0].toFixed(3)},setpts=PTS-STARTPTS[a];[0:v]trim=start=${cut[1].toFixed(3)},setpts=PTS-STARTPTS[b];[a][b]concat=n=2:v=1:a=0,${frame}[v]`, "-map", "[v]"]
    : ["-vf", frame];
  for (let attempt = 0; attempt < 3; attempt++) {
    const common = ["-hide_banner", "-loglevel", "error", "-y", "-i", raw, "-t", seconds.toFixed(2), "-an", ...filter, "-c:v", "libvpx-vp9", "-b:v", `${kbps}k`, "-maxrate", `${Math.round(kbps * 1.3)}k`, "-bufsize", `${kbps * 2}k`, "-pix_fmt", "yuv420p", "-row-mt", "1", "-deadline", "good", "-cpu-used", "2", "-passlogfile", path.join(tmp, "vp9")];
    execFileSync("ffmpeg", [...common, "-pass", "1", "-f", "webm", "/dev/null"]);
    execFileSync("ffmpeg", [...common, "-pass", "2", "-map_metadata", "-1", "-map_chapters", "-1", "-fflags", "+bitexact", "-flags:v", "+bitexact", out]);
    if (statSync(out).size <= BUDGET.clip) return kbps;
    kbps = Math.floor(kbps * 0.8);
  }
  throw new Error(`${out}: over ${BUDGET.clip} bytes after three passes`);
}

/** Moves the pointer from one point to another over `ms`, as a hand would. */
async function glide(page, from, to, y, ms) {
  const n = Math.max(1, Math.round(ms / 40));
  for (let k = 1; k <= n; k++) {
    await page.mouse.move(from + ((to - from) * k) / n, y);
    await page.waitForTimeout(40);
  }
}

/** The three engine cards, as the presenter drives them. The recorded answers are the rehearsal's: the report took 3.7 s and the burst 10 s. */
const btn = (page, name) => page.locator("button.btn", { hasText: name });
const runReport = (page) => btn(page, /Run the report/).click();
const startBurst = (page) => btn(page, /Start the burst/).click();
async function saveAndCount(page) {
  await btn(page, /Save the AOI/).click();
  // Enabled once the save has answered.
  await btn(page, /Count wells with PostGIS/).click();
}
const enginesDone = async (page) => {
  for (const id of ["dbsql", "rt", "lakebase"]) await page.locator(`.engine-${id} .engine-big`).waitFor({ timeout: 60_000 });
};

/** Before the screenshot of a step: what the presenter does there. */
const BEFORE = {
  "eng-compare": async (page) => {
    await runReport(page);
    await startBurst(page);
    await saveAndCount(page);
    await enginesDone(page);
    await page.waitForTimeout(1500);
  },
  // The first question chip, then its answer on the map as it comes (there is no button for it). Q3 names the new ground, which the step does not draw: the Agent turns it
  // on at Ask, and the answer's pads are a focus on it.
  "agent-genie": async (page) => {
    await dockToRight(page);
    await page.locator('button[data-question="q1"]').click();
    await answerComplete(page);
    await still(page);
  },
  "tel-replay": async (page) => {
    await page.locator("button.btn", { hasText: /Start the replay/ }).click();
    await page.waitForTimeout(5000);
  },
  // Closer in than the step opens, on the ground west of Lease B, where the grade is steepest and the lease's own edge still shows. The NAIP fixture tiles
  // reach z13 from this step's views, so z13.4 is the closest the fixtures cover with the photo drawn (from z13.5 the map asks for z14 tiles they lack).
  "ras-tiles": async (page) => {
    await page.evaluate(() => window.__strataMap.jumpTo({ center: [-103.8943, 31.8927], zoom: 13.4 }));
    await still(page);
  },
  // The counties' slope and relief tiles start at z11.5 and z7.5, so the overview (z9.4) shows the relief and the change but not the grade. The shot takes
  // the step's first close view (the densest of the change in Loving, `zoom_in` in content/acts.yaml), a little closer, where the slope draws under the polygons.
  "ras-scale-change": async (page) => {
    await page.evaluate(() => window.__strataMap.jumpTo({ center: [-103.5, 31.8], zoom: 11.8 }));
    await still(page);
  },
  // The switches open on the step's own start (NDVI of 2024; the relief over the photo); the shots take the other flight and the bare relief.
  "ras-bands": async (page) => {
    await page.locator('.map-switch button[data-year="2012"]').click();
    await page.locator('.map-switch button[data-year="2012"][aria-pressed="true"]').waitFor();
    await still(page);
  },
  "ras-micro": async (page) => {
    await page.locator('.map-switch [data-option="bare"]').click();
    await page.locator('.map-switch [data-option="bare"][aria-pressed="true"]').waitFor();
    await still(page);
  },
};
/**
 * The Agent's answer is whole before it is kept: the camera has stopped and its tiles are in (every source on the map, the added layers included), the fit has settled (the answer's
 * extent is the same over three reads), the pulse is over, no legend row is still building, the layers the question turned on are listed, and the dock holds the answer.
 */
async function answerComplete(page) {
  await page.waitForFunction(() => document.querySelector('.agent[data-state="done"]') !== null && (document.querySelector(".map-surface")?.getAttribute("data-answer-places") ?? "") !== "", undefined, { timeout: 60_000 });
  let last = "";
  for (let stable = 0; stable < 3; ) {
    await page.waitForFunction(() => !!window.__strataMap && !window.__strataMap.isMoving() && window.__strataMap.areTilesLoaded(), undefined, { timeout: 60_000 });
    const now = await page.evaluate(() => {
      const el = document.querySelector(".map-surface");
      const m = window.__strataMap;
      const c = m.getCenter();
      return [el?.getAttribute("data-answer-bounds"), el?.getAttribute("data-pulse") ?? "", m.getZoom().toFixed(3), c.lng.toFixed(5), c.lat.toFixed(5), document.querySelectorAll('.map-legend [data-building="1"]').length, document.querySelectorAll('.map-legend li[data-role="added"]').length].join("|");
    });
    stable = now === last && /\|\|/.test(now) ? stable + 1 : 0;
    last = now;
    await page.waitForTimeout(350);
  }
  // The basemap's own tiles, and the gauges' first poll.
  await page.waitForTimeout(1500);
}
/** The open dock moved to the right edge of the stage, as a presenter moves it with the keyboard, so the map keeps the room left of it for an answer. */
async function dockToRight(page) {
  const grip = page.getByRole("button", { name: "Move the Genie dock" });
  await grip.focus();
  for (let i = 0; i < 14; i++) await page.keyboard.press("Shift+ArrowRight");
  await page.evaluate(() => document.activeElement?.blur());
  await page.waitForTimeout(400);
}
/** The dock grows when the answer arrives, after the camera was framed for the room it had: a place it now covers is offered back as "Show them", and the click frames above the dock as the app does. */
async function frameAboveDock(page) {
  const fly = page.locator(".agent-fly");
  if (!(await fly.count())) return;
  await fly.click();
  await page.waitForTimeout(300);
  await page.waitForFunction(() => !window.__strataMap.isMoving());
}
/** How long the burst has run when the engine clip starts its report. */
const ENGINE_HEAD_START = 300;
const AFTER = {
  "tel-replay": async (page) => {
    const stop = page.locator("button.btn", { hasText: /Stop the replay/ });
    if (await stop.count()) await stop.click();
  },
};


/**
 * A pixel inside the polygon of public land called `name`, found from the features the map draws (the tiles' own geometry): the pixel of a grid, in
 * `area` (x0, y0, x1, y1 of the map, clear of the panels), whose top feature is that one and whose nearest other feature is the farthest, so a click
 * there cannot land on a neighbour. A pixel under a card of the page is not offered.
 */
async function insidePolygon(page, name, area) {
  const hit = await page.evaluate(
    ({ name, area }) => {
      const m = window.__strataMap;
      const host = document.querySelector(".map-layer.is-visible .map-canvas").getBoundingClientRect();
      const step = 6;
      const cols = Math.ceil(m.getCanvas().clientWidth / step);
      const rows = Math.ceil(m.getCanvas().clientHeight / step);
      const at = (i, j) => m.queryRenderedFeatures([i * step + step / 2, j * step + step / 2], { layers: ["strata-surface-fill"] })[0]?.properties.name ?? null;
      const grid = [];
      for (let j = 0; j < rows; j++) for (let i = 0; i < cols; i++) grid.push(at(i, j));
      const free = (x, y) => !!document.elementFromPoint(host.left + x, host.top + y)?.closest(".map-canvas");
      let best = null;
      for (let j = 0; j < rows; j++) {
        for (let i = 0; i < cols; i++) {
          const x = i * step + step / 2;
          const y = j * step + step / 2;
          if (grid[j * cols + i] !== name || x < area[0] || x > area[2] || y < area[1] || y > area[3] || !free(x, y)) continue;
          // The distance, in cells, to the nearest cell that is another feature (or none).
          let d = 1;
          for (let found = false; !found && d <= 25; d++) {
            for (let dj = -d; dj <= d && !found; dj++) {
              for (let di = -d; di <= d && !found; di++) {
                if (Math.max(Math.abs(di), Math.abs(dj)) !== d) continue;
                const ii = i + di;
                const jj = j + dj;
                if (ii < 0 || jj < 0 || ii >= cols || jj >= rows || grid[jj * cols + ii] !== name) found = true;
              }
            }
          }
          if (!best || d > best.d) best = { x, y, d };
        }
      }
      return best;
    },
    { name, area },
  );
  if (!hit || hit.d < 3) throw new Error(`no pixel well inside the polygon "${name}" in view (${JSON.stringify(hit)})`);
  return hit;
}

/** Clicks a pixel of the map (container pixels) as a hand would, and holds until the popup that pins says `name` and the map marks that feature. */
async function pickPolygon(page, at, name, ms) {
  const o = await page.evaluate(() => {
    const r = document.querySelector(".map-layer.is-visible .map-canvas").getBoundingClientRect();
    return { x: r.left, y: r.top };
  });
  await page.mouse.move(o.x + at.x, o.y + at.y, { steps: Math.max(1, Math.round(ms / 40)) });
  await page.waitForTimeout(250);
  await page.mouse.click(o.x + at.x, o.y + at.y);
  const title = page.locator(".map-popup .tip-title");
  await title.waitFor({ timeout: 5000 });
  const said = ((await title.innerText()) ?? "").trim();
  if (said.toLowerCase() !== name.toLowerCase()) throw new Error(`the popup says "${said}", not "${name}"`);
  await page.waitForFunction((n) => (document.querySelector(".map-layer.is-visible .map-surface")?.getAttribute("data-selection") ?? "").includes(`name=${n},`), name, { timeout: 5000 });
}

/** The two parcels of public land the Complex polygon clip picks: a national forest, then the dissolved BLM polygon of New Mexico. */
const CIBOLA = "Cibola National Forest";
const BLM = "BLM surface, New Mexico (dissolved)";

/** The map is not moving and holds every tile it asks for, drawn: the tiles loaded and a frame rendered after them. */
async function mapStill(page) {
  await page.waitForFunction(() => !window.__strataMap.isMoving() && window.__strataMap.areTilesLoaded(), undefined, { timeout: 60_000 });
  await page.evaluate(
    () =>
      new Promise((done) => {
        const m = window.__strataMap;
        const t = setTimeout(done, 5000);
        m.once("idle", () => {
          clearTimeout(t);
          done();
        });
        m.triggerRepaint();
      }),
  );
}

/** What the map holds in this view that is not a whole tile: of every picture and elevation source, the tiles in view that are not loaded, hold nothing or are not in the fixture archive. */
function tileGaps(page, held) {
  return page.evaluate((held) => {
    const m = window.__strataMap;
    const full = (t) => !!(t.texture || t.dem || t.latestFeatureIndex || (t.buckets && Object.keys(t.buckets).length));
    const out = [];
    for (const [id, tm] of Object.entries(m.style.tileManagers ?? {})) {
      if (!held[id]) continue;
      for (const c of tm.getVisibleCoordinates()) {
        const t = tm.getTile(c);
        // An image tileset answers an absent tile with an empty picture, which loads: what the archive holds is read from the cut record.
        const kept = held[id].tiles?.[String(c.canonical.z)];
        const isVector = m.getSource(id)?.type === "vector";
        // A vector tile with no features is a place with none (the cut records it as absent from the real archive): it is no hole, and a loaded one has no buckets.
        // A level past the archive's last is drawn from the last one's tile (a vector tile is cut from its parent), so it has nothing of its own to hold.
        const state = isVector ? (t?.state === "loaded" ? (c.canonical.z > held[id].maxzoom || (kept && `${c.canonical.x}/${c.canonical.y}` in kept) ? null : "not in the archive") : (t?.state ?? "none")) : !t || t.state !== "loaded" || !full(t) ? (t?.state ?? "none") : kept && !(`${c.canonical.x}/${c.canonical.y}` in kept) ? "not in the archive" : null;
        if (state) out.push({ id, z: c.canonical.z, x: c.canonical.x, y: c.canonical.y, state });
      }
    }
    return out;
  }, held);
}

/** In the page: eases the camera to `end` and says how many of the frames on the way had a tile still loading. The recording and its rehearsal fly the same way. */
const flyIn = ({ end, ms }) =>
  new Promise((done) => {
    const m = window.__strataMap;
    let frames = 0;
    let waiting = 0;
    const late = [];
    let on = true;
    const tick = () => {
      if (!on) return;
      frames++;
      if (!m.areTilesLoaded()) {
        waiting++;
        late.push(frames);
      }
      requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
    m.easeTo({ center: end.center, zoom: end.zoom, pitch: end.pitch, bearing: end.bearing, duration: ms, easing: (t) => 0.5 - Math.cos(Math.PI * t) / 2 });
    m.once("moveend", () => {
      on = false;
      done({ frames, waiting, late });
    });
  });

/** The 3D terrain clip's camera: the tilt the button reaches, where the camera ends (the lease, along the line the camera looks) and how long the way in takes. */
const TERRAIN_PITCH = 75;
const TERRAIN_END = { center: [-103.8165, 31.8938], zoom: 15.0 };
const TERRAIN_EASE = 6800;
/** The most times the way in is flown before the recording: each flight leaves the page holding more of what the next one reads (a long close path needs a few). */
const TERRAIN_REHEARSALS = 6;
/** The step the 3D terrain clip is on, and the tile sources whose tiles its camera asks for. */
const TERRAIN_STEP = "ras-terrain";
const CLIP_SOURCES = ["naip", "naip_aoi_s", "terrain", "vector_basin"];

/** Each clip: which step it opens on (its own, or the one before), what is set up off camera, and what happens on camera. */
const MOMENTS = {
  "basin-to-pad": {
    // From two zoom levels out (the widest the fixture tiles cover around the pad) down to the step's own view.
    setup: async (page) => {
      const view = await page.evaluate(() => ({ center: window.__strataMap.getCenter().toArray(), zoom: window.__strataMap.getZoom() }));
      await page.evaluate((v) => window.__strataMap.jumpTo({ center: v.center, zoom: v.zoom - 2 }), view);
      await still(page);
      return view;
    },
    act: async (page, view) => {
      await page.evaluate((v) => window.__strataMap.easeTo({ center: v.center, zoom: v.zoom, duration: 5000 }), view);
      await page.waitForTimeout(5200);
      await still(page);
    },
  },
  // The step's own view, then two clicks on the public land: a national forest, then the dissolved BLM polygon (the one the card counts the vertices of).
  // Each click pins its popup and marks the whole feature; the points are found from the drawn features, not typed.
  "complex-polygon": {
    setup: async (page) => ({
      cibola: await insidePolygon(page, CIBOLA, [360, 110, 1480, 700]),
      blm: await insidePolygon(page, BLM, [950, 250, 1480, 700]),
    }),
    act: async (page, at) => {
      await page.waitForTimeout(1400);
      await pickPolygon(page, at.cibola, CIBOLA, 700);
      await page.waitForTimeout(2300);
      await pickPolygon(page, at.blm, BLM, 900);
      await page.waitForTimeout(2800);
    },
  },
  // The step opens low, at a pitch of 70. A press on the tilt-up button takes it to the steepest the map allows (75), and the camera holds a moment; then it
  // moves in slowly over the lease along the way it looks (the bearing and the pitch stay), to the slopes of the breaks where the wells stand. Before the
  // recording the same path is flown once, stop by stop, with every tile of every level in view held until the map is still: the recording starts on a
  // map that has them all, and a tile the fixtures lack stops the run.
  "3d-terrain": {
    setup: async (page) => {
      const start = await page.evaluate(() => {
        const m = window.__strataMap;
        return { center: m.getCenter().toArray(), zoom: m.getZoom(), pitch: m.getPitch(), bearing: m.getBearing() };
      });
      const end = { ...TERRAIN_END, pitch: TERRAIN_PITCH, bearing: start.bearing };
      // The map keeps the tiles it has left behind for about five levels of zoom; this path crosses nine, and a tile it let go is read again (from the page's own
      // cache, but decoded again, a few frames late). For the length of the clip every source keeps what the whole path asks for.
      await page.evaluate((ids) => {
        for (const id of ids) if (window.__strataMap.style.tileManagers[id]) window.__strataMap.style.tileManagers[id]._maxTileCacheZoomLevels = 16;
      }, [...CLIP_SOURCES, "basemap"]);
      // The pointer waits in the sky, off the map's features, until the press.
      const tilt = await page.getByRole("button", { name: "Tilt up" }).boundingBox();
      await page.mouse.move(tilt.x - 260, 130);
      const at = (k) => ({ center: [start.center[0] + (end.center[0] - start.center[0]) * k, start.center[1] + (end.center[1] - start.center[1]) * k], zoom: start.zoom + (end.zoom - start.zoom) * k, pitch: TERRAIN_PITCH, bearing: start.bearing });
      // The way in in steps of 0.2 of a zoom (0.1 when the tiles are being recorded, a finer net, of which the checking steps are a part).
      const stops = Math.ceil((end.zoom - start.zoom) / (recordNeeds ? 0.1 : 0.2));
      const cut = JSON.parse(readFileSync(path.join(APP_DIR, "fixtures/cut_record.json"), "utf8")).tilesets;
      const asked = {};
      const note = async () => {
        const got = await page.evaluate((ids) => {
          const m = window.__strataMap;
          return Object.fromEntries(ids.map((id) => [id, m.style.tileManagers[id].getVisibleCoordinates().map((c) => [c.canonical.z, c.canonical.x, c.canonical.y])]));
        }, CLIP_SOURCES);
        for (const [id, l] of Object.entries(got)) for (const [z, x, y] of l) ((asked[id] ??= {})[z] ??= new Set()).add(`${x}/${y}`);
      };
      if (recordNeeds) {
        // The opening view, as the step draws it and at the pitch the press reaches.
        await note();
        await page.evaluate(() => window.__strataMap.jumpTo({ pitch: 75 }));
        await mapStill(page);
        await note();
      }
      // A tile the real archive itself lacks (the cut record lists it as absent: the edge of the DEM, the end of a flight) is the data's edge, not a tile a fixture dropped.
      const seen = [];
      const edge = new Set();
      for (let i = 0; i <= stops; i++) {
        await page.evaluate((v) => window.__strataMap.jumpTo(v), at(i / stops));
        await mapStill(page);
        if (recordNeeds) await note();
        const gaps = await tileGaps(page, cut);
        for (const g of gaps) {
          const label = `${g.id} ${g.z}/${g.x}/${g.y} ${g.state}`;
          if (cut[g.id]?.absent?.[String(g.z)]?.includes(`${g.x}/${g.y}`)) edge.add(label);
          else seen.push(`zoom ${(start.zoom + ((end.zoom - start.zoom) * i) / stops).toFixed(2)}: ${label}`);
        }
      }
      if (recordNeeds) {
        // What the camera asked for over the path is what the fixtures must hold (the real archive's own gaps are recorded as absent by the cut).
        const file = path.join(APP_DIR, "fixtures/clip_needs.json");
        const all = existsSync(file) ? JSON.parse(readFileSync(file, "utf8")) : {};
        all[TERRAIN_STEP] = Object.fromEntries(Object.entries(asked).map(([id, byZ]) => [id, Object.fromEntries(Object.entries(byZ).filter(([z]) => z >= cut[id].minzoom && z <= cut[id].maxzoom).sort(([a], [b]) => a - b).map(([z, set]) => [z, [...set].sort()]))]));
        writeFileSync(file, `${JSON.stringify(all, null, 1)}\n`);
        log(`3d-terrain: the tiles the camera asked for are in fixtures/clip_needs.json: ${Object.entries(asked).map(([id, byZ]) => `${id} ${Object.values(byZ).reduce((n, set) => n + set.size, 0)}`).join(", ")}; cut the fixtures (scripts/fixtures_from_tiles.py), then record the clip again`);
        return { start, end };
      }
      if (edge.size) console.log(`3d-terrain: ${edge.size} tiles in view the real archives lack (the edge of the data): ${[...edge].slice(0, 6).join(", ")}`);
      if (seen.length) throw new Error(`3d-terrain: tiles the fixtures do not hold on the way in:\n${[...new Set(seen)].slice(0, 20).join("\n")}`);
      // The recording's own flight, once or more before it, in this page: the press, the pause, the way in, over the tiles the stops above loaded. It is repeated
      // from the opening view until no frame of the way in waits on a tile; the page keeps what it loaded, so the recording reads from memory.
      for (let attempt = 1; ; attempt++) {
        await page.evaluate((v) => window.__strataMap.jumpTo(v), start);
        await mapStill(page);
        await page.evaluate(() => window.__strataMap.easeTo({ pitch: 75, duration: 400 }));
        await mapStill(page);
        const rehearsal = await page.evaluate(flyIn, { end, ms: TERRAIN_EASE });
        await mapStill(page);
        if (!rehearsal.waiting) break;
        if (attempt === TERRAIN_REHEARSALS) throw new Error(`3d-terrain: ${rehearsal.waiting} of ${rehearsal.frames} frames of the way in still wait on a tile after ${attempt} rehearsals (frames ${rehearsal.late.join(", ")})`);
      }
      // Back to the opening view, as the step draws it; the tiles the way in needed stay held by the page.
      await page.evaluate((v) => window.__strataMap.jumpTo(v), start);
      await mapStill(page);
      return { start, end };
    },
    act: async (page, { end }) => {
      const up = page.getByRole("button", { name: "Tilt up" });
      const box = await up.boundingBox();
      await page.screencast.showActions({ cursor: "pointer", duration: 350, style: { point: "width: 22px; height: 22px; border-radius: 50%; background: rgba(255, 255, 255, 0.55); border: 2px solid #fff", title: "display: none" } });
      await page.waitForTimeout(250);
      await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2, { steps: 6 });
      await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2);
      await page.waitForFunction(() => window.__strataMap.getPitch() > 74.9);
      // The pointer leaves the button (and its tip) for the sky, where nothing is under it.
      await page.mouse.move(box.x - 260, 130, { steps: 3 });
      await page.waitForTimeout(350);
      const late = await page.evaluate(flyIn, { end, ms: TERRAIN_EASE });
      const cam = await page.evaluate(() => ({ center: window.__strataMap.getCenter().toArray(), zoom: window.__strataMap.getZoom(), pitch: window.__strataMap.getPitch(), bearing: window.__strataMap.getBearing() }));
      console.log(`3d-terrain: ended at ${cam.center.map((c) => c.toFixed(4))}, zoom ${cam.zoom.toFixed(2)}, pitch ${cam.pitch.toFixed(1)}, bearing ${cam.bearing.toFixed(1)}; ${late.waiting} of ${late.frames} frames of the way in had a tile still loading`);
      await page.waitForTimeout(300);
    },
  },
  change: {
    setup: (page) => page.waitForFunction(() => !!window.__strataCompare),
    act: async (page) => {
      const handle = await page.getByRole("slider", { name: /Swipe between/ }).boundingBox();
      const map = await page.locator(".map-surface").boundingBox();
      const y = handle.y + handle.height / 2;
      const x0 = handle.x + handle.width / 2;
      await page.mouse.move(x0, y);
      await page.mouse.down();
      await glide(page, x0, map.x + map.width * 0.25, y, 2200);
      await glide(page, map.x + map.width * 0.25, map.x + map.width * 0.75, y, 3000);
      await glide(page, map.x + map.width * 0.75, map.x + map.width * 0.5, y, 1400);
      await page.mouse.up();
    },
  },
  methane: {
    from: "prev",
    act: async (page) => {
      await page.keyboard.press("ArrowRight");
      await page.locator('.app[data-step="ras-methane"]').waitFor();
      await still(page);
      await page.waitForTimeout(1500);
    },
  },
  replay: {
    act: async (page) => {
      await page.locator("button.btn", { hasText: /Start the replay/ }).click();
      await page.waitForTimeout(8000);
    },
    after: AFTER["tel-replay"],
  },
  // The report's 3.7 s and the first of the burst's 10 s run before the recording, so the clip opens on a result and not on an empty card; the
  // area is saved and the PostGIS count lands, and the lookups finish, on camera.
  "engine-compare": {
    setup: async (page) => {
      await startBurst(page);
      await page.waitForTimeout(ENGINE_HEAD_START);
      await runReport(page);
      await page.locator(".engine-dbsql .engine-big").waitFor({ timeout: 60_000 });
    },
    act: async (page) => {
      await page.waitForTimeout(1500);
      await saveAndCount(page);
      await enginesDone(page);
      await page.waitForTimeout(1500);
    },
  },
  // The overview builds up stage by stage: the engines, the synced tables, then the interfaces.
  "overview-build": {
    init: (page) => page.addInitScript(() => window.localStorage.setItem("strata-step-by-step", "1")),
    act: async (page) => {
      await page.waitForTimeout(1800);
      await page.keyboard.press("ArrowRight");
      await page.locator('.dg-body[data-reveal="2"]').waitFor();
      await page.waitForTimeout(2800);
      await page.keyboard.press("ArrowRight");
      await page.locator('.dg-body[data-reveal="3"]').waitFor();
      await page.waitForTimeout(3000);
    },
  },
  // Three beats: the map before the question (the step's base layers, the dock open at the right edge with Q1 in its box), the question asked (the Agent turns on the gauges, the slope
  // and the new ground as Ask is pressed, and the wait note ticks), and the answer (its text and table in the dock, its circle on the map). The real wait is 15 to 25 s: the
  // recording answers in a few, and what is left is cut out of the video between the second tick and the last moment before the answer (the clock jumps there, as it did).
  // The poster is the last frame: the map with the answer's cells on it, none under the dock.
  "agent-answer": {
    // The base map with the dock open and moved to the right edge: the clip starts on it.
    setup: async (page) => {
      await dockToRight(page);
    },
    poster: async (page) => {
      await dockToRight(page);
      // The pointer marker of the recording is not part of the picture.
      await page.screencast.hideActions?.().catch(() => undefined);
      await page.getByRole("button", { name: "Ask", exact: true }).click();
      await page.locator('.agent[data-state="done"]').waitFor({ timeout: 60_000 });
      await page.waitForFunction(() => (document.querySelector(".map-surface")?.getAttribute("data-answer-places") ?? "") !== "");
      await frameAboveDock(page);
      await answerComplete(page);
      await still(page);
      await page.waitForTimeout(800);
    },
    act: async (page, _state, mark) => {
      // 1. the map before the question
      await page.waitForTimeout(1500);
      // 2. the question: the pointer goes to Ask and presses it
      const ask = page.getByRole("button", { name: "Ask", exact: true });
      const box = await ask.boundingBox();
      await page.screencast.showActions({ cursor: "pointer", duration: 350, style: { point: "width: 22px; height: 22px; border-radius: 50%; background: rgba(255, 255, 255, 0.55); border: 2px solid #fff", title: "display: none" } });
      await page.mouse.move(box.x + box.width + 120, box.y - 90);
      await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2, { steps: 8 });
      await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2);
      await page.locator('.agent[data-state="asking"]').waitFor({ timeout: 10_000 });
      // The dock keeps its height while it waits: the note under the box is brought into view, so the clip shows what Genie is doing.
      await page.locator('.agent .engine-note[role="status"]').scrollIntoViewIfNeeded({ timeout: 3000 }).catch(() => undefined);
      const asked = mark();
      await page.locator('.agent[data-state="done"]').waitFor({ timeout: 60_000 });
      const answered = mark();
      // 3. the answer: the camera eases to fit its cells above the dock while they pulse twice, then the map rests for a moment
      await page.waitForFunction(() => (document.querySelector(".map-surface")?.getAttribute("data-answer-places") ?? "") !== "");
      // The dock shows the answer's words and its table under the box: the wait note it was scrolled to gives way to them.
      await page.locator(".agent-table-wrap").scrollIntoViewIfNeeded().catch(() => undefined);
      await page.waitForTimeout(1300);
      // The answer is whole (its last second and a half is the hold on the finished picture).
      await answerComplete(page);
      // The wait is shown for its first second and a half and its last half second; the rest is cut.
      const SHOWN_FIRST = 1.5;
      const SHOWN_LAST = 0.5;
      return answered - asked > SHOWN_FIRST + SHOWN_LAST + 1 ? { cut: [asked + SHOWN_FIRST, answered - SHOWN_LAST] } : undefined;
    },
  },
  // The map's serving engine is swappable: the best ten are the same whichever engine serves the map, and the footer names it. Lakehouse//RT is chosen and one of the ten is picked, then
  // Lakebase is chosen and another, some 50 km away, is picked. The setup does both on the page (the engines serve the fixtures' tiles, which the page keeps), then enters the step
  // again, so no tile is loading on camera.
  screening: {
    // The recording holds no engine tile (they are not recorded; an engine tile it lacks is read from the Volume and marked "not-recorded"). The tiles of the SQL warehouse, RT and Lakebase are
    // asked of the fixture server's own engines, which read the same cut of the real archive, as a live-mode page would: the request leaves the recorded mode's header off.
    // Nothing is sent to a workspace, and a tile is the tile the Volume gives.
    init: (page) =>
      page.route(/\/api\/tiles\/(dbsql|rt|lakebase)\//, (route) => {
        const { "x-strata-recorded": _on, "x-strata-recording": _name, ...headers } = route.request().headers();
        return route.continue({ headers });
      }),
    setup: async (page) => {
      // The app's tooltip ("Tiles: where the map reads its tiles") shows 350 ms after the pointer settles on the select and would cover the select the clip is about: it is hidden for this clip.
      await page.addStyleTag({ content: "#strata-tip { display: none !important; }" });
      for (const [source, row] of [["rt", SCREENING_FIRST], ["lakebase", SCREENING_SECOND]]) {
        await tilesFrom(page, source);
        await pickRow(page, row);
        await page.waitForTimeout(600);
        await still(page);
      }
      // Back to the step as it opens: the Volume serves the map, no cell is picked and the camera is on the basin. The page is not opened again, so it holds the tiles it read
      // (the app's tile cache is the page's); the step is left and entered by its arrow keys, which empties the card's pick.
      await tilesFrom(page, "volume");
      await page.keyboard.press("ArrowLeft");
      await page.waitForFunction(() => document.querySelector(".app")?.getAttribute("data-step") !== "eng-screening");
      await page.keyboard.press("ArrowRight");
      await page.locator('.app[data-step="eng-screening"]').waitFor();
      await still(page);
      // The pointer rests in the footer's empty middle, off every row and tip.
      await page.mouse.move(1000, 1062);
      await page.waitForTimeout(400);
    },
    act: async (page) => {
      await page.screencast.showActions({ cursor: "pointer", duration: 350, style: { point: "width: 22px; height: 22px; border-radius: 50%; background: rgba(255, 255, 255, 0.55); border: 2px solid #fff", title: "display: none" } });
      // the basin, screened, served by the Volume
      await page.waitForTimeout(600);
      // 1. Lakehouse//RT serves the map; the first cell is picked
      await tilesFrom(page, "rt", { pointer: true });
      await tilesIn(page);
      await page.waitForTimeout(400);
      await pickRow(page, SCREENING_FIRST, { pointer: true });
      await page.waitForTimeout(400);
      // 2. Lakebase serves it; a cell far from the first is picked, and the camera makes the longer flight
      await tilesFrom(page, "lakebase", { pointer: true });
      await tilesIn(page);
      await page.waitForTimeout(400);
      await pickRow(page, SCREENING_SECOND, { pointer: true });
      await page.waitForTimeout(1000);
    },
  },
};

/** The best ten, by rank - 1: the fourth (Loving, the north of the ten) and the eighth (Ward), some 50 km south-east of it. Both frames lie inside the fixtures' vector tiles (the first and the third of the ten, or a pair further apart, reach past them). */
const SCREENING_FIRST = 3;
const SCREENING_SECOND = 7;

/**
 * Chooses the engine that serves the map in the footer's Tiles select; with `pointer`, the pointer goes to it first, as a hand would, and moves on once the choice is made.
 */
async function tilesFrom(page, source, { pointer = false } = {}) {
  const select = page.locator("label.foot-label", { hasText: /^Tiles/ }).locator("select");
  if (pointer) {
    const box = await select.boundingBox();
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2, { steps: 5 });
  }
  await select.selectOption(source);
  if (pointer) await page.mouse.move(1000, 1062, { steps: 3 });
  await page.waitForFunction((s) => document.querySelector(".map-layer")?.getAttribute("data-tile-source") === s, source);
}

/** The map's tiles are in: none loading (the check of `still`, without its wait for the basemap's own tiles). */
const tilesIn = (page) => page.waitForFunction(() => !window.__strataMap.isMoving() && window.__strataMap.areTilesLoaded(), undefined, { timeout: 30_000 });

/** Picks one of the best ten (the pointer hovers it first, with `pointer`): the camera flies to its cell, and the flight is over when this returns. */
async function pickRow(page, k, { pointer = false } = {}) {
  const row = page.locator(".screening-row").nth(k);
  if (pointer) {
    const box = await row.boundingBox();
    await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2, { steps: 5 });
    await page.waitForTimeout(250);
  }
  await row.click();
  await page.waitForTimeout(300);
  await page.waitForFunction(() => !window.__strataMap.isMoving(), undefined, { timeout: 30_000 });
}

async function shots(browser) {
  for (const a of acts) prune(path.join(IMG_DIR, a.id), new Set(all.filter((s) => s.topic === a.id).map((s) => `${slug(s.label)}.webp`)));
  const page = await newPage(browser, "dark");
  log(`WebGL: ${await page.evaluate(() => {
    const gl = document.createElement("canvas").getContext("webgl2");
    const ext = gl?.getExtension("WEBGL_debug_renderer_info");
    return ext ? gl.getParameter(ext.UNMASKED_RENDERER_WEBGL) : "unknown";
  })}`);
  for (const s of plan.steps) {
    await open(page, s);
    await BEFORE[s.id]?.(page);
    await guard(page, `${s.topic}/${slug(s.label)}`);
    const out = path.join(IMG_DIR, s.topic, `${slug(s.label)}.webp`);
    const q = webp(await page.screenshot({ type: "png" }), out);
    log(`${path.relative(APP_DIR, out)}  q${q}  ${(statSync(out).size / 1000).toFixed(0)} KB`);
    await AFTER[s.id]?.(page);
    // What the presenter did stays in the page (an answer on the map, a finished run): the next step opens in a fresh document.
    if (BEFORE[s.id]) await page.goto("about:blank");
  }
  // The Genie Agent minimized, with its step's picture: taken whenever the Genie step's is.
  if (plan.steps.some((s) => s.id === "agent-genie")) {
    await page.goto("about:blank");
    await open(page, byId(PILL_SHOT.step), { dock: true });
    await guard(page, "genie-agent-pill");
    const out = path.join(IMG_DIR, PILL_SHOT.file);
    mkdirSync(path.dirname(out), { recursive: true });
    const q = webp(await page.screenshot({ type: "png" }), out);
    log(`${path.relative(APP_DIR, out)}  q${q}  ${(statSync(out).size / 1000).toFixed(0)} KB`);
  }
  if (!onlySteps.length) {
    const hero = byId(HERO.step);
    await page.goto("about:blank");
    await open(page, hero, { chrome: false });
    await guard(page, "hero");
    webp(await page.screenshot({ type: "png" }), path.join(IMG_DIR, "hero.webp"));
  }
  await page.close();
}

async function clips(browser) {
  mkdirSync(MEDIA_DIR, { recursive: true });
  prune(MEDIA_DIR, new Set(CLIPS.map((c) => `${c.id}.webm`)));
  prune(path.join(IMG_DIR, "posters"), new Set(CLIPS.filter((c) => c.poster).map((c) => `${c.id}.webp`)));
  for (const c of plan.clips) {
    if (recordNeeds && c.id !== "3d-terrain") continue;
    const m = MOMENTS[c.id];
    if (!m) throw new Error(`no moment for clip ${c.id}`);
    const page = await newPage(browser, "dark");
    await m.init?.(page);
    await open(page, m.from === "prev" ? prevOf(c.step) : byId(c.step));
    const state = m.setup ? await m.setup(page) : undefined;
    if (recordNeeds) {
      await page.close();
      continue;
    }
    const raw = path.join(tmp, `${c.id}.raw.webm`);
    const t0 = Date.now();
    await page.screencast.start({ path: raw, size: { width: CLIP.width, height: CLIP.height }, fps: CLIP.fps });
    const stopSampling = sampler(page, c.id);
    const started = Date.now();
    const result = await m.act(page, state, () => (Date.now() - started) / 1000);
    const cut = result?.cut;
    const spent = (Date.now() - t0) / 1000 - (cut ? cut[1] - cut[0] : 0);
    if (spent < CLIP.minSeconds) await page.waitForTimeout((CLIP.minSeconds - spent) * 1000);
    await page.screencast.stop();
    await stopSampling();
    if (spent > CLIP.maxSeconds + 0.5) throw new Error(`${c.id}: the moment took ${spent.toFixed(1)} s, over ${CLIP.maxSeconds} s`);
    await guard(page, c.id);
    // A clip with `poster` has one of its own, taken on a fresh page: the screen the moment's `poster` leaves (the step's screenshot is another answer).
    if (c.poster) {
      await page.goto("about:blank");
      await open(page, byId(c.step));
      await m.poster(page);
      await guard(page, `${c.id} poster`);
      webp(await page.screenshot({ type: "png" }), path.join(IMG_DIR, "posters", `${c.id}.webp`));
    }
    const out = path.join(MEDIA_DIR, `${c.id}.webm`);
    const kbps = encode(raw, out, Math.min(CLIP.maxSeconds, Math.max(CLIP.minSeconds, spent)), cut);
    log(`${path.relative(APP_DIR, out)}  ${spent.toFixed(1)} s  ${kbps} kbit/s  ${(statSync(out).size / 1000).toFixed(0)} KB`);
    await m.after?.(page);
    await page.close();
  }
}

/** The diagram on the stage as a standalone SVG: computed styles inlined, hidden parts, motion and data-docs-omit parts dropped, images inlined. */
async function exportSvg() {
  const src = document.querySelector('.stage svg[role="img"]');
  if (!src) throw new Error("no diagram on the stage");
  const INHERITED = ["fill", "fill-opacity", "stroke", "stroke-opacity", "stroke-width", "stroke-dasharray", "stroke-linecap", "stroke-linejoin", "font-family", "font-size", "font-weight", "font-style", "letter-spacing", "text-anchor", "dominant-baseline", "paint-order"];
  const KEEP_AS_IS = "defs, marker, clipPath, mask, pattern, filter, linearGradient, radialGradient, symbol";
  const SHAPE = ["fill", "fill-opacity", "stroke", "stroke-opacity", "stroke-width"];
  const PAINTED = { stop: ["stop-color", "stop-opacity"], feDropShadow: ["flood-color", "flood-opacity"], feFlood: ["flood-color", "flood-opacity"], path: SHAPE, rect: SHAPE, circle: SHAPE, ellipse: SHAPE, line: SHAPE, polygon: SHAPE, polyline: SHAPE };
  const out = src.cloneNode(true);
  const a = [src, ...src.querySelectorAll("*")];
  const b = [out, ...out.querySelectorAll("*")];
  const drop = [];
  a.forEach((el, k) => {
    const o = b[k];
    if (/^(animate|animateMotion|animateTransform|set|mpath)$/.test(el.tagName)) return drop.push(o);
    // Parts that point at the app itself (its drawer) are marked data-docs-omit and stay out of the exported diagram.
    if (el.hasAttribute("data-docs-omit")) return drop.push(o);
    if (el !== src && el.closest(KEEP_AS_IS)) {
      // A gradient stop, a shadow or a marker's shape keeps its place, with the colours the page's stylesheet gives it in this theme
      // (the light theme recolours the dark tiles' stops by attribute selector, which a standalone SVG does not carry).
      const props = PAINTED[el.tagName];
      if (props) {
        const own = getComputedStyle(el);
        const decl = props.map((p) => `${p}:${own.getPropertyValue(p)}`);
        if (own.opacity !== "1") decl.push(`opacity:${own.opacity}`);
        o.setAttribute("style", decl.join(";"));
      }
      return undefined;
    }
    const cs = getComputedStyle(el);
    if (cs.display === "none" || cs.visibility === "hidden") return drop.push(o);
    const parent = el === src ? null : getComputedStyle(el.parentElement);
    const decl = INHERITED.filter((p) => !parent || parent.getPropertyValue(p) !== cs.getPropertyValue(p)).map((p) => `${p}:${cs.getPropertyValue(p)}`);
    if (cs.opacity !== "1") decl.push(`opacity:${cs.opacity}`);
    if (decl.length) o.setAttribute("style", decl.join(";"));
    else o.removeAttribute("style");
    o.removeAttribute("class");
    for (const at of [...o.attributes]) if (at.name.startsWith("data-")) o.removeAttribute(at.name);
    return undefined;
  });
  for (const o of drop) o.remove();
  for (const img of out.querySelectorAll("image")) {
    const href = img.getAttribute("href");
    if (href && !href.startsWith("data:")) {
      const blob = await (await fetch(href)).blob();
      img.setAttribute("href", await new Promise((r) => {
        const f = new FileReader();
        f.onload = () => r(f.result);
        f.readAsDataURL(blob);
      }));
    }
  }
  const vb = src.viewBox.baseVal;
  out.setAttribute("xmlns", "http://www.w3.org/2000/svg");
  out.setAttribute("width", String(vb.width));
  out.setAttribute("height", String(vb.height));
  return new XMLSerializer().serializeToString(out);
}

async function diagrams(browser) {
  const dir = path.join(IMG_DIR, "diagrams");
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  for (const theme of ["dark", "light"]) {
    const page = await newPage(browser, theme);
    for (const d of DIAGRAMS) {
      await open(page, byId(d.step));
      const svg = await page.evaluate(exportSvg);
      const hits = forbiddenIn(svg, operators);
      if (hits.length) throw new Error(`${d.name}-${theme}.svg names ${hits.join(", ")}; not written`);
      if (Buffer.byteLength(svg) > BUDGET.image) throw new Error(`${d.name}-${theme}.svg is ${Buffer.byteLength(svg)} bytes, over ${BUDGET.image}`);
      writeFileSync(path.join(dir, `${d.name}-${theme}.svg`), svg);
      log(`diagrams/${d.name}-${theme}.svg  ${(Buffer.byteLength(svg) / 1000).toFixed(0)} KB`);
    }
    await page.close();
  }
}

const server = spawn("pnpm", ["exec", "tsx", "server/dev/devServer.ts"], {
  cwd: APP_DIR,
  env: { ...process.env, PORT: String(PORT), STRATA_STATIC: "dist/client", STRATA_RECORDINGS_DIR: recordingsDir },
  stdio: ["ignore", "inherit", "inherit"],
  // Its own process group: `pnpm exec` starts the server as a child, and the whole group is stopped at the end.
  detached: true,
});
let failed;
try {
  for (let i = 0; ; i++) {
    try {
      if ((await fetch(`${origin}/api/strata/config`)).ok) break;
    } catch {
      // not up yet
    }
    if (i > 100) throw new Error("the fixture server did not start");
    await new Promise((r) => setTimeout(r, 300));
  }
  const browser = await chromium.launch({ channel: "chromium", args: GL });
  if (only === "all" || only === "shots") await shots(browser);
  if (only === "all" || only === "diagrams") await diagrams(browser);
  if (only === "all" || only === "clips") await clips(browser);
  await browser.close();
  execFileSync("pnpm", ["exec", "tsx", "scripts/docs_facts.ts", "--write"], { cwd: APP_DIR, stdio: "inherit" });
} catch (e) {
  failed = e;
} finally {
  try {
    process.kill(-server.pid);
  } catch {
    // already gone
  }
  rmSync(tmp, { recursive: true, force: true });
}
if (failed) {
  console.error(failed instanceof Error ? failed.message : failed);
  process.exit(1);
}
