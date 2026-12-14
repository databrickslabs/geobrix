// How the map loads its tiles, and in what order: when the last tile that touches the view at the current zoom landed, against the last tile of any kind,
// and how many tiles that are not in the view were asked for before the view was complete. Run against the fixture server or the deployed app.
//
//   pnpm exec tsx scripts/tile_audit.ts --base http://localhost:3211 --case eng-tiles@12 --source dbsql --passes 5
//   pnpm exec tsx scripts/tile_audit.ts --base https://<app host> --profile oauth-fe --case ras-tiles@1920 --source volume
//
// Cases:  eng-tiles@fly and eng-tiles@wheel (a flight to z10.1, three notches of the wheel), eng-tiles@12 (a cold open of the step), eng-tiles@10.1 (the view zoomed out from 12 to 10.1), ras-tiles@1920 (the step at 1920 x 1080),
//         ras-change (the step after ras-tiles, by the arrow key), ras-timelapse (the step with the hidden frames)
// Options: --source volume|dbsql|rt|lakebase  --passes N  --json  --clear (local only: empty the server caches before each pass)
//
// Each pass is a fresh browser context, so nothing is kept from the one before. Times are ms from the first tile of the pass (a cold open) or from the action (a jump, a key).
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "@playwright/test";
import { parse } from "yaml";
import { tileZxy } from "../server/tiles/tileId";

const here = path.dirname(fileURLToPath(import.meta.url));
const args = Object.fromEntries(
  process.argv.slice(2).flatMap((a, i, all) => (a.startsWith("--") ? [[a.slice(2), all[i + 1] && !all[i + 1].startsWith("--") ? all[i + 1] : "1"]] : [])),
);
const BASE = (args.base ?? "http://localhost:3211").replace(/\/$/, "");
const CASE = args.case ?? "eng-tiles@12";
const SOURCE = args.source ?? "volume";
const PASSES = Number(args.passes ?? 1);
const LOCAL = /localhost|127\.0\.0\.1/.test(BASE);

const acts = parse(readFileSync(path.resolve(here, "../content/acts.yaml"), "utf8")).acts;
const flat = acts.flatMap((a) => a.steps.map((s) => ({ act: a.id, id: s.id })));
const hashOf = (id) => {
  const s = flat.find((x) => x.id === id);
  if (!s) throw new Error(`no step ${id}`);
  return `#${s.act}/${flat.filter((x) => x.act === s.act).findIndex((x) => x.id === id)}`;
};

const RECORDER = () => {
  performance.setResourceTimingBufferSize(20000);
  const tl = { tiles: {}, lastChange: performance.now(), t0: null };
  window.__tl = tl;
  const shown = (m, id) => {
    const layers = m.getStyle().layers.filter((l) => l.source === id);
    return layers.some((l) => (l.layout?.visibility ?? "visible") !== "none" && (l.type !== "raster" || m.getPaintProperty(l.id, "raster-opacity") !== 0));
  };
  // What the map itself wants of a source in the view it has now: its covering tiles (right for a tilted view too, where the far tiles are of a lower zoom).
  const sigOf = (m) => `${m.getCenter().lng},${m.getCenter().lat},${m.getZoom()},${m.getPitch()},${m.getBearing()},${m.getCanvas().width}`;
  const cache = new Map();
  const wanted = (m, id) => {
    const sig = `${sigOf(m)}|${id}`;
    let w = cache.get(sig);
    if (!w) {
      if (cache.size > 200) cache.clear();
      const src = m.getSource(id);
      const set = new Set();
      for (const t of m.coveringTiles({ tileSize: src.tileSize ?? 512, minzoom: src.minzoom, maxzoom: src.maxzoom, roundZoom: src.roundZoom })) set.add(`${t.canonical.z}/${t.canonical.x}/${t.canonical.y}`);
      w = set;
      cache.set(sig, w);
    }
    return w;
  };
  const classIn = (m, id, z, x, y) => {
    if (!shown(m, id)) return "hidden";
    const w = wanted(m, id);
    if (w.has(`${z}/${x}/${y}`)) return "view";
    for (let dx = -1; dx <= 1; dx++) for (let dy = -1; dy <= 1; dy++) if (w.has(`${z}/${x + dx}/${y + dy}`)) return "ring";
    return "other-zoom";
  };
  tl.finalClasses = () => {
    const m = window.__strataMap;
    const out = {};
    for (const [k, t] of Object.entries(tl.tiles)) out[k] = m.getSource(t.id) ? classIn(m, t.id, t.z, t.x, t.y) : "(source gone)";
    return out;
  };
  const keyOf = (e) => `${e.sourceId}|${e.tile.tileID.canonical.z}/${e.tile.tileID.canonical.x}/${e.tile.tileID.canonical.y}`;
  let hooked = null;
  // The map's own events: a tile is "started" the moment the map asks its source for it, in the order it asks, and "done" when it has loaded.
  const hook = (m) => {
    m.on("dataloading", (e) => {
      if (!e.tile || e.dataType !== "source" || e.sourceId === "basemap") return;
      const c = e.tile.tileID.canonical;
      tl.tiles[keyOf(e)] = { id: e.sourceId, z: c.z, x: c.x, y: c.y, s: performance.now(), e: null, cls: classIn(m, e.sourceId, c.z, c.x, c.y), zoom: m.getZoom(), pitch: m.getPitch() };
      tl.lastChange = performance.now();
    });
    const done = (e) => {
      if (!e.tile || e.sourceId === "basemap") return;
      const r = tl.tiles[keyOf(e)];
      if (r && r.e === null) {
        r.e = performance.now();
        tl.lastChange = r.e;
      }
    };
    m.on("data", done);
    m.on("error", done);
  };
  setInterval(() => {
    const m = window.__strataMap;
    if (m && m !== hooked) {
      hooked = m;
      hook(m);
    }
  }, 5);
  // the tiles the map still waits for, now
  tl.pending = () => {
    const m = window.__strataMap;
    const caches = m?.style?.tileManagers ?? m?.style?.sourceCaches ?? {};
    let n = 0;
    for (const [id, sc] of Object.entries(caches)) {
      if (id === "basemap" || !sc._inViewTiles) continue;
      for (const t of Object.values(sc._inViewTiles._tiles)) if (!["loaded", "errored"].includes(t.state)) n++;
    }
    return n;
  };
};

function bearer() {
  if (!args.profile) return null;
  return JSON.parse(execFileSync("databricks", ["auth", "token", "--profile", args.profile, "-o", "json"], { encoding: "utf8" })).access_token;
}
const TOKEN = bearer();

const PNG = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGPQ0tICAAEAAH/YikUSAAAAAElFTkSuQmCC", "base64");

async function idle(page, quiet = 700, limit = 90000) {
  const t = Date.now();
  for (;;) {
    const st = await page.evaluate(() => ({ p: window.__tl.pending(), q: performance.now() - window.__tl.lastChange, n: Object.keys(window.__tl.tiles).length }));
    if (st.n > 0 && st.p === 0 && st.q > quiet) return;
    if (Date.now() - t > limit) throw new Error(`the map did not settle: ${JSON.stringify(st)}`);
    await page.waitForTimeout(100);
  }
}

async function openStep(page, id, view) {
  await page.goto(`${BASE}/?e2e=1${hashOf(id)}`);
  await page.locator(".app").waitFor();
  await page.waitForFunction(() => !!window.__strataMap && document.querySelector(".map-layer.is-visible")?.dataset.applied);
  if (view) await page.setViewportSize(view);
}

async function runPass(browser, k) {
  const view = CASE.includes("1920") ? { width: 1920, height: 1080 } : { width: 1280, height: 720 };
  const ctx = await browser.newContext({ viewport: view, extraHTTPHeaders: TOKEN ? { Authorization: `Bearer ${TOKEN}` } : {} });
  await ctx.route(/^https:\/\/[\w.-]*arcgisonline\.com\//, (r) => r.fulfill({ status: 200, contentType: "image/png", headers: { "access-control-allow-origin": "*" }, body: PNG }));
  // tsx adds `__name` calls to a function it compiles; the page has none
  await ctx.addInitScript("window.__name = (f) => f;");
  await ctx.addInitScript(RECORDER);
  await ctx.addInitScript(() => localStorage.setItem("strata-theme", "dark"));
  const page = await ctx.newPage();
  if (LOCAL && args.clear) await page.request.post(`${BASE}/api/admin/cache/clear`);
  if (LOCAL) await page.request.get(`${BASE}/dev/statements?clear=1`);

  const [name, arg] = CASE.split("@");
  const stepId = name === "ras-change" ? "ras-tiles" : name;
  await openStep(page, stepId === "ras-tiles" || name === "ras-tiles" ? "ras-tiles" : stepId);
  // a different place for each pass on the deployed app, so a tile it has kept is not read again
  const shift = LOCAL ? 0 : k * 0.07;
  if (shift) await page.evaluate((s) => window.__strataMap.jumpTo({ center: [window.__strataMap.getCenter().lng + s, window.__strataMap.getCenter().lat] }), shift);
  let t0Mode = "first";
  if (SOURCE !== "volume") {
    await idle(page);
    await page.evaluate(() => { window.__tl.tiles = {}; window.__tl.t0 = performance.now(); });
    await page.locator("footer label", { hasText: "Tiles" }).locator("select").selectOption(SOURCE);
    t0Mode = "action";
  } else if (name === "ras-change" || arg === "10.1" || arg === "fly" || arg === "wheel") {
    await idle(page);
  }
  if (arg === "fly" || arg === "wheel") {
    // the view moved by the viewer: a flight to z10.1 (a step's camera), or three notches of the wheel out from z12
    await idle(page);
    await page.evaluate(() => { window.__tl.tiles = {}; window.__tl.t0 = performance.now(); });
    if (arg === "fly") await page.evaluate(() => window.__strataMap.flyTo({ zoom: 10.1, duration: 1500, essential: true }));
    else {
      await page.mouse.move(640, 360);
      for (let i = 0; i < 3; i++) {
        await page.mouse.wheel(0, 240);
        await page.waitForTimeout(120);
      }
    }
    await page.waitForFunction(() => !window.__strataMap.isMoving());
    t0Mode = "action";
  }
  if (arg === "10.1") {
    await idle(page);
    await page.evaluate(() => { window.__tl.tiles = {}; window.__tl.t0 = performance.now(); window.__strataMap.jumpTo({ zoom: 10.1 }); });
    t0Mode = "action";
  }
  if (name === "ras-change") {
    await idle(page);
    await page.evaluate(() => { window.__tl.tiles = {}; window.__tl.t0 = performance.now(); });
    await page.keyboard.press("ArrowRight");
    t0Mode = "action";
  }
  if (name === "ras-timelapse") {
    // the step itself: opened cold
  }
  await idle(page);
  const rec = await page.evaluate(() => ({
    final: window.__tl.finalClasses(),
    zoom: window.__strataMap.getZoom(), pitch: window.__strataMap.getPitch(),
    tiles: Object.values(window.__tl.tiles), t0: window.__tl.t0,
    res: performance.getEntriesByType("resource").filter((e) => /\/api\/(tiles|pmtiles)\//.test(e.name)).map((e) => ({ name: e.name, s: e.startTime, rs: e.requestStart, re: e.responseEnd })),
  }));
  const statements = LOCAL ? await (await page.request.get(`${BASE}/dev/statements`)).json() : [];
  await ctx.close();
  return analyse(rec, statements, t0Mode);
}

const TILE_REQ = /\/api\/tiles\/(\w+)\/(\w+)\/(\d+)\/(\d+)\/(\d+)/;

interface Tile {
  id: string; z: number; x: number; y: number; s: number; e: number | null; cls: string; zoom: number; pitch: number;
}

interface Res {
  name: string;
  s: number;
  re: number;
}
interface Rec {
  final: Record<string, string>;
  tiles: Tile[];
  t0: number | null;
  res: Res[];
}
interface Statement {
  tileset: string;
  ids: string[];
}

function analyse(rec: Rec, statements: Statement[], t0Mode: string) {
  // Two views of each tile: against the map as it was when the tile was asked for, and against the map as the pass ended (what the viewer is left looking at).
  const tiles = (rec.tiles as Tile[]).map((t) => ({ ...t, fin: (rec.final[`${t.id}|${t.z}/${t.x}/${t.y}`] as string) ?? "?" }));
  const t0 = t0Mode === "action" && rec.t0 !== null ? rec.t0 : Math.min(...tiles.map((t) => t.s));
  const rel = (v: number) => Math.round(v - t0);
  const count = (key: "cls" | "fin") => tiles.reduce((a: Record<string, number>, t) => ((a[t[key]] = (a[t[key]] ?? 0) + 1), a), {});
  const done = tiles.filter((t) => t.e !== null);
  const tView = (key: "cls" | "fin") => {
    const v = done.filter((t) => t[key] === "view");
    return v.length ? Math.max(...v.map((t) => t.e as number)) : null;
  };
  const tvFin = tView("fin");
  const tAll = Math.max(...done.map((t) => t.e as number));
  const before = (key: "cls" | "fin", tv: number | null) => {
    const o: Record<string, number> = {};
    for (const t of tiles) if (t[key] !== "view" && tv !== null && t.s < tv) o[t[key]] = (o[t[key]] ?? 0) + 1;
    return o;
  };
  // the requests the route saw, each with the class of its tile (against the final view)
  const cls = new Map(tiles.map((t) => [`${t.id}|${t.z}/${t.x}/${t.y}`, t.fin]));
  const eng = rec.res.filter((r) => TILE_REQ.test(r.name) && r.s >= t0 - 50).map((r) => {
    const m = TILE_REQ.exec(r.name) as RegExpExecArray;
    const k = `${m[2]}|${m[3]}/${m[4]}/${m[5]}`;
    return { s: r.s, re: r.re, fin: cls.get(k) ?? "(not in view of the map)" };
  });
  const engViewDone = Math.max(0, ...eng.filter((r) => r.fin === "view").map((r) => r.re));
  const engBefore: Record<string, number> = {};
  for (const r of eng) if (r.fin !== "view" && r.s < engViewDone) engBefore[r.fin] = (engBefore[r.fin] ?? 0) + 1;
  let mixed = 0;
  for (const st of statements) {
    const cs = new Set(st.ids.map((id) => cls.get(`${st.tileset}|${tileZxy(BigInt(id)).join("/")}`) ?? "?"));
    if (cs.has("view") && [...cs].some((c) => c !== "view")) mixed++;
  }
  return {
    t0Mode, tiles: tiles.length, atRequest: count("cls"), againstFinalView: count("fin"),
    viewDoneMs: tvFin === null ? null : rel(tvFin), allDoneMs: rel(tAll),
    viewDoneMsAtRequest: tView("cls") === null ? null : rel(tView("cls") as number),
    startedBeforeViewDone: before("fin", tvFin),
    engineRequests: eng.length, rangeRequests: rec.res.filter((r) => /\/api\/pmtiles\//.test(r.name) && r.s >= t0 - 50).length,
    engineRequestsBeforeViewDone: engBefore,
    statements: statements.length, mixedStatements: mixed, statementSizes: statements.map((x) => x.ids.length),
    order: [...tiles].sort((a, b) => a.s - b.s).slice(0, 400).map((t) => `${rel(t.s)}:${t.fin}:${t.id}/${t.z}/${t.x}/${t.y}:${t.e === null ? "-" : rel(t.e)}`),
  };
}

const browser = await chromium.launch({ args: ["--use-angle=swiftshader", "--enable-unsafe-swiftshader", "--ignore-gpu-blocklist"] });
const out = [];
for (let k = 0; k < PASSES; k++) {
  const r = await runPass(browser, k);
  out.push(r);
  if (!args.json) console.error(`pass ${k + 1}: view ${r.viewDoneMs} ms, all ${r.allDoneMs} ms, tiles ${r.tiles} ${JSON.stringify(r.againstFinalView)}, before view done ${JSON.stringify(r.startedBeforeViewDone)}, mixed statements ${r.mixedStatements}/${r.statements}`);
}
await browser.close();
const med = (v) => {
  const s = v.filter((x) => x !== null).sort((a, b) => a - b);
  return s.length ? (s.length % 2 ? s[(s.length - 1) / 2] : Math.round((s[s.length / 2 - 1] + s[s.length / 2]) / 2)) : null;
};
const summary = { case: CASE, source: SOURCE, base: LOCAL ? "local" : "deployed", passes: PASSES, p50ViewDoneMs: med(out.map((r) => r.viewDoneMs)), p50AllDoneMs: med(out.map((r) => r.allDoneMs)), p50Tiles: med(out.map((r) => r.tiles)) };
console.log(JSON.stringify(args.json ? { summary, passes: out } : summary));
