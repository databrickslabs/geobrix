// How the map loads its tiles, and in what order: when the last tile that touches the view at the current zoom landed, against the last tile of any kind,
// and how many tiles that are not in the view were asked for before the view was complete. Run against the fixture server or the deployed app.
//
//   pnpm exec tsx scripts/tile_audit.ts --base http://localhost:3211 --case eng-tiles@12 --source dbsql --passes 5
//   pnpm exec tsx scripts/tile_audit.ts --base https://<app host> --profile oauth-fe --case ras-tiles@1920 --source volume
//
// Cases:  eng-tiles@12 (a cold open of the step), eng-tiles@10.1 (the view zoomed out from 12 to 10.1), ras-tiles@1920 (the step at 1920 x 1080),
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
import { touches, tileRange, type Bounds } from "../client/src/map/coverage";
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

const touchesAt = (z: number, x: number, y: number, b: Bounds, ring = 0): boolean => {
  if (!ring) return touches(`${z}/${x}/${y}`, b);
  const r = tileRange(b, z, ring);
  return x >= r.x0 && x <= r.x1 && y >= r.y0 && y <= r.y1;
};
const idealZ = (zoom: number, m: { maxzoom: number; tileSize: number }): number => Math.min(m.maxzoom, m.tileSize === 256 ? Math.round(zoom + 1) : Math.floor(zoom));

const RECORDER = () => {
  performance.setResourceTimingBufferSize(20000);
  const tl = { tiles: {}, pending: 0, lastChange: performance.now(), t0: null };
  window.__tl = tl;
  const shown = (m, id) => {
    const layers = m.getStyle().layers.filter((l) => l.source === id);
    if (!layers.length) return false;
    return layers.some((l) => (l.layout?.visibility ?? "visible") !== "none" && (l.type !== "raster" || m.getPaintProperty(l.id, "raster-opacity") !== 0));
  };
  setInterval(() => {
    const m = window.__strataMap;
    if (!m || !m.style) return;
    const caches = m.style.tileManagers ?? m.style.sourceCaches;
    if (!caches) return;
    const now = performance.now();
    let pending = 0;
    for (const [id, sc] of Object.entries(caches)) {
      const src = sc._source;
      if (!src || !["vector", "raster", "raster-dem"].includes(src.type) || String(src.tiles?.[0] ?? "").startsWith("basemap://")) continue;
      for (const t of Object.values(sc._inViewTiles._tiles)) {
        const c = t.tileID.canonical;
        const key = `${id}|${c.z}/${c.x}/${c.y}`;
        let r = tl.tiles[key];
        if (!r) {
          const b = m.getBounds();
          r = tl.tiles[key] = {
            id, z: c.z, x: c.x, y: c.y, s: now, e: null, loading: t.state === "loading",
            bounds: [b.getWest(), b.getSouth(), b.getEast(), b.getNorth()], zoom: m.getZoom(), pitch: m.getPitch(),
            meta: { minzoom: src.minzoom, maxzoom: src.maxzoom, tileSize: src.tileSize }, shown: shown(m, id),
          };
          tl.lastChange = now;
        }
        if (t.state === "loading") pending++;
        else if (r.e === null) {
          r.e = now;
          tl.lastChange = now;
        }
      }
    }
    tl.pending = pending;
  }, 4);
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
    const st = await page.evaluate(() => ({ p: window.__tl.pending, q: performance.now() - window.__tl.lastChange, n: Object.keys(window.__tl.tiles).length }));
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
  const reqs = [];
  page.on("request", (r) => {
    if (/\/api\/(tiles|pmtiles)\//.test(r.url())) reqs.push({ url: r.url(), range: r.headers().range ?? null });
  });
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
  } else if (name === "ras-change" || arg === "10.1") {
    await idle(page);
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
    tiles: Object.values(window.__tl.tiles), t0: window.__tl.t0,
    res: performance.getEntriesByType("resource").filter((e) => /\/api\/(tiles|pmtiles)\//.test(e.name)).map((e) => ({ name: e.name, s: e.startTime, rs: e.requestStart, re: e.responseEnd })),
  }));
  const statements = LOCAL ? await (await page.request.get(`${BASE}/dev/statements`)).json() : [];
  await ctx.close();
  return analyse(rec, reqs, statements, t0Mode);
}

function classOf(t) {
  if (!t.shown) return "hidden";
  const z = idealZ(t.zoom, t.meta);
  if (t.z !== z) return "other-zoom";
  if (touchesAt(t.z, t.x, t.y, t.bounds)) return "view";
  if (touchesAt(t.z, t.x, t.y, t.bounds, 1)) return "ring";
  return "far";
}

function analyse(rec, reqs, statements, t0Mode) {
  const tiles = rec.tiles.filter((t) => t.loading).map((t) => ({ ...t, cls: classOf(t) }));
  const t0 = t0Mode === "action" && rec.t0 !== null ? rec.t0 : Math.min(...tiles.map((t) => t.s));
  const rel = (v) => Math.round(v - t0);
  const by = {};
  for (const t of tiles) by[t.cls] = (by[t.cls] ?? 0) + 1;
  const view = tiles.filter((t) => t.cls === "view" && t.e !== null);
  const tView = view.length ? Math.max(...view.map((t) => t.e)) : null;
  const tAll = Math.max(...tiles.filter((t) => t.e !== null).map((t) => t.e));
  const before = {};
  for (const t of tiles) if (t.cls !== "view" && tView !== null && t.s < tView) before[t.cls] = (before[t.cls] ?? 0) + 1;
  // the network requests of the engine route, each with its tile's class
  const cls = new Map(tiles.map((t) => [`${t.id}|${t.z}/${t.x}/${t.y}`, t.cls]));
  const eng = rec.res.filter((r) => /\/api\/tiles\//.test(r.name)).map((r) => {
    const m = /\/api\/tiles\/(\w+)\/(\w+)\/(\d+)\/(\d+)\/(\d+)/.exec(r.name);
    return { key: `${m[2]}|${m[3]}/${m[4]}/${m[5]}`, s: r.s, re: r.re, cls: cls.get(`${m[2]}|${m[3]}/${m[4]}/${m[5]}`) ?? "?" };
  });
  const engBefore = {};
  let engViewDone = 0;
  for (const r of eng) if (r.cls === "view") engViewDone = Math.max(engViewDone, r.re);
  for (const r of eng) if (r.cls !== "view" && r.s < engViewDone) engBefore[r.cls] = (engBefore[r.cls] ?? 0) + 1;
  // statements that carried a tile of the view and a tile that is not
    let mixed = 0;
  for (const st of statements) {
    const cs = new Set(st.ids.map((id) => cls.get(`${st.tileset}|${tileZxy(BigInt(id)).join("/")}`) ?? "?"));
    if (cs.has("view") && [...cs].some((c) => c !== "view")) mixed++;
  }
  return {
    t0Mode, tiles: tiles.length, byClass: by,
    viewDoneMs: tView === null ? null : rel(tView), allDoneMs: rel(tAll),
    startedBeforeViewDone: before,
    engineRequests: eng.length, rangeRequests: rec.res.length - eng.length,
    engineRequestsBeforeViewDone: engBefore,
    statements: statements.length, mixedStatements: mixed, statementSizes: statements.map((s) => s.ids.length),
    order: tiles.sort((a, b) => a.s - b.s).slice(0, 400).map((t) => `${rel(t.s)}:${t.cls}:${t.id}/${t.z}/${t.x}/${t.y}:${t.e === null ? "-" : rel(t.e)}`),
  };
}

const browser = await chromium.launch({ args: ["--use-angle=swiftshader", "--enable-unsafe-swiftshader", "--ignore-gpu-blocklist"] });
const out = [];
for (let k = 0; k < PASSES; k++) {
  const r = await runPass(browser, k);
  out.push(r);
  if (!args.json) console.error(`pass ${k + 1}: view ${r.viewDoneMs} ms, all ${r.allDoneMs} ms, tiles ${r.tiles} ${JSON.stringify(r.byClass)}, before view done ${JSON.stringify(r.startedBeforeViewDone)}, mixed statements ${r.mixedStatements}/${r.statements}`);
}
await browser.close();
const med = (v) => {
  const s = v.filter((x) => x !== null).sort((a, b) => a - b);
  return s.length ? (s.length % 2 ? s[(s.length - 1) / 2] : Math.round((s[s.length / 2 - 1] + s[s.length / 2]) / 2)) : null;
};
const summary = { case: CASE, source: SOURCE, base: LOCAL ? "local" : "deployed", passes: PASSES, p50ViewDoneMs: med(out.map((r) => r.viewDoneMs)), p50AllDoneMs: med(out.map((r) => r.allDoneMs)), p50Tiles: med(out.map((r) => r.tiles)) };
console.log(JSON.stringify(args.json ? { summary, passes: out } : summary));
