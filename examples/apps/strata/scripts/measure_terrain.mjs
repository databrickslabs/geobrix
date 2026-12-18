/* global window, requestAnimationFrame -- the page functions below run in the browser */
// How the 3D terrain step performs: the frame time while the map is tilted and turned, and the tiles it asked for. Run it against a server that holds the
// real tiles (the dev server with STRATA_PMTILES_DIR, or a deployed app), with a browser that has a GPU:
//
//   node scripts/measure_terrain.mjs [--base http://localhost:3199] [--hash "#raster/3d-terrain"] [--query "recorded=e2e&e2e=1"] [--swiftshader]
//
// It opens the step, waits for the tiles to settle, then pitches 60 -> 20 -> 70 and turns 0 -> 90 -> 0 over about 6 s, and prints the median and
// 95th-percentile frame time, the frames over 33 ms, and the tile requests made. Software rendering (--swiftshader) is for a smoke test only: its times are not the GPU's.
import { chromium } from "@playwright/test";

const arg = (name, fallback) => {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 && process.argv[i + 1] && !process.argv[i + 1].startsWith("--") ? process.argv[i + 1] : fallback;
};
const base = arg("base", "http://localhost:3199");
const hash = arg("hash", "#raster/3d-terrain");
const query = arg("query", "recorded=e2e&e2e=1");
const soft = process.argv.includes("--swiftshader");

const browser = await chromium.launch({ args: soft ? ["--use-angle=swiftshader", "--enable-unsafe-swiftshader", "--ignore-gpu-blocklist"] : [] });
const page = await browser.newPage({ viewport: { width: 1280, height: 720 } });
await page.route(/arcgisonline\.com/, (r) => r.abort("failed"));
let tiles = 0;
page.on("request", (r) => {
  if (/\/api\/(pmtiles|tiles)\//.test(r.url())) tiles++;
});
await page.goto(`${base}/?${query}${hash}`);
await page.waitForFunction(() => !!window.__strataMap?.getTerrain?.());
await page.waitForTimeout(6000);
const settled = tiles;
const frames = await page.evaluate(
  () =>
    new Promise((resolve) => {
      const m = window.__strataMap;
      const times = [];
      let last = performance.now();
      let go = true;
      const tick = (t) => {
        times.push(t - last);
        last = t;
        if (go) requestAnimationFrame(tick);
        else resolve(times);
      };
      requestAnimationFrame(tick);
      const leg = (opts, ms) => new Promise((r) => (m.easeTo({ ...opts, duration: ms }), setTimeout(r, ms + 200)));
      (async () => {
        await leg({ pitch: 20, bearing: 45 }, 1500);
        await leg({ pitch: 70, bearing: 90 }, 1500);
        await leg({ pitch: 60, bearing: 0 }, 1500);
        await leg({ pitch: 60, bearing: 25 }, 1000);
        go = false;
      })();
    }),
);
const sorted = [...frames].sort((a, b) => a - b);
const q = (p) => sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))];
console.log(JSON.stringify({ frames: frames.length, median_ms: +q(50).toFixed(1), p95_ms: +q(95).toFixed(1), over_33_ms: frames.filter((f) => f > 33).length, tile_requests_to_settle: settled, tile_requests_during: tiles - settled, gpu: !soft }, null, 1));
await browser.close();
