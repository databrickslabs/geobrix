// Makes the recording the end-to-end tests play: e2e/fixtures/recording/e2e/. It starts the fixture server in rehearsal
// mode (the same capture a real rehearsal does), walks the presenter path in a browser, starts and stops the replay,
// and stops the rehearsal. Needs the built client (`pnpm build:client`).
//
//   pnpm e2e:fixture
/* global document, window -- the page functions below run in the browser */
import { execFileSync, spawn } from "node:child_process";
import { readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "@playwright/test";
import { parse } from "yaml";

const app = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const root = path.join(app, "e2e/fixtures/recording");
const NAME = "e2e";
const PORT = Number(process.env.STRATA_E2E_PORT) || 3198;
const LIMIT = 1280 * 1024;
const base = `http://localhost:${PORT}`;

const acts = parse(readFileSync(path.join(app, "content/acts.yaml"), "utf8")).acts;
const positions = acts.flatMap((a) => a.steps.flatMap((s) => Array.from({ length: (s.kind === "architecture" ? Math.max(1, s.reveals ?? 1) : 1) - (s.kind === "architecture" ? s.reveal_start ?? 0 : 0) }, (_, k) => k + (s.kind === "architecture" ? s.reveal_start ?? 0 : 0)).map((r) => ({ act: a.id, id: s.id, reveal: r }))));

const server = spawn("pnpm", ["exec", "tsx", "server/dev/devServer.ts"], {
  cwd: app,
  env: { ...process.env, PORT: String(PORT), STRATA_STATIC: "dist/client", STRATA_RECORDINGS_DIR: root, STRATA_REHEARSAL: "1", STRATA_RECORD: "1", STRATA_RECORD_NAME: NAME, STRATA_RECORD_OVERWRITE: "1" },
  stdio: ["ignore", "inherit", "inherit"],
  // Its own process group: `pnpm exec` starts the server as a child, and the whole group is stopped at the end.
  detached: true,
});

async function ready() {
  for (let i = 0; i < 100; i++) {
    try {
      if ((await fetch(`${base}/api/rehearse/status`)).ok) return;
    } catch {
      // not up yet
    }
    await new Promise((r) => setTimeout(r, 300));
  }
  throw new Error("the fixture server did not start");
}

let failed;
try {
  await ready();
  // STRATA_RECORD=1 starts the rehearsal at boot, a moment after the server listens.
  for (let i = 0; i < 30; i++) {
    const st = await (await fetch(`${base}/api/rehearse/status`)).json();
    if (st.recording === NAME) break;
    await new Promise((r) => setTimeout(r, 200));
  }

  const browser = await chromium.launch({ args: ["--use-angle=swiftshader", "--enable-unsafe-swiftshader", "--ignore-gpu-blocklist"] });
  const page = await browser.newPage({ viewport: { width: 1280, height: 720 } });
  // The basemap provider stays off the network here too: the recording holds the app server's answers, and the map's
  // tiles from a third party are not among them. The request fails; the map shows the stage and the layers still draw.
  await page.context().route(/^https:\/\/[\w.-]*arcgisonline\.com\//, (route) => route.abort("failed"));
  // The app tells the server which step is in view so a rehearsal can time the steps; a committed recording holds no times.
  await page.context().route("**/api/rehearse/step", (route) => route.fulfill({ status: 204 }));
  // The walk goes through every stage of every diagram (`positions`), so the stage-by-stage build is on: by default a diagram opens fully built.
  await page.addInitScript(() => window.localStorage.setItem("strata-step-by-step", "1"));
  await page.goto(`${base}/`);
  await page.locator(".app").waitFor();
  await page.waitForTimeout(1500);
  for (const p of positions.slice(1)) {
    await page.keyboard.press("ArrowRight");
    await page.waitForFunction(([a, s]) => document.querySelector(".app")?.getAttribute("data-act") === a && document.querySelector(".app")?.getAttribute("data-step") === s, [p.act, p.id]);
    await page.waitForTimeout(1500);
    // Both preset leases: the stats read for the escarpment, and the screening report for each, are recorded as well as the hero's.
    if (p.id === "ras-tiles") {
      await page.locator('.aoi-opt[data-aoi="escarpment"]').click();
      await page.waitForTimeout(1500);
      await page.locator('.aoi-opt[data-aoi="hero"]').click();
      await page.waitForTimeout(1000);
    }
    if (p.id === "eng-compare") {
      // Ends on the escarpment: the engine map of the next step asks for that lease's wells.
      for (const aoi of ["hero", "escarpment", "hero", "escarpment"]) {
        await page.locator(`.aoi-opt[data-aoi="${aoi}"]`).click();
        await page.locator("button.btn", { hasText: /Run the report/ }).click();
        await page.locator(".engine-dbsql .engine-big").waitFor();
        await page.waitForTimeout(800);
      }
    }
    if (p.id === "eng-tiles") {
      // The wells of the lease chosen on the last step are recorded; back for the hero's.
      await page.keyboard.press("ArrowLeft");
      await page.locator('.aoi-opt[data-aoi="hero"]').click();
      await page.keyboard.press("ArrowRight");
      await page.waitForFunction(() => document.querySelector(".app")?.getAttribute("data-step") === "eng-tiles");
      await page.waitForTimeout(1500);
    }
    if (p.id === "tel-replay") {
      // The replay's own calls, and the sequence of live readings it produces.
      const start = page.locator("button.btn", { hasText: /Start the replay/ });
      if (await start.count()) {
        await start.click();
        await page.waitForTimeout(6000);
        await page.locator("button.btn", { hasText: /Stop the replay/ }).click();
        await page.waitForTimeout(2500);
      }
    }
  }
  await browser.close();
  await fetch(`${base}/api/rehearse/stop`, { method: "POST", headers: { "content-type": "application/json" }, body: "{}" });
  const st = await (await fetch(`${base}/api/rehearse/status`)).json();
  // The Agent's answers (the chips' questions) are added from the fake Genie's canned streams, as a rehearsal keeps them; the walk above asks none.
  execFileSync("pnpm", ["exec", "tsx", "scripts/record_e2e_genie.ts"], { cwd: app, stdio: "inherit" });
  const dir = path.join(root, NAME);
  const files = readdirSync(dir);
  const bytes = files.reduce((n, f) => n + statSync(path.join(dir, f)).size, 0);
  console.log(`recorded ${st.captured} responses in ${files.length} files, ${(bytes / 1024).toFixed(0)} KB (${st.skipped} not kept)`);
  if (bytes >= LIMIT) throw new Error(`the fixture recording is ${bytes} bytes: keep it under 1.25 MB`);
} catch (e) {
  failed = e;
} finally {
  try {
    process.kill(-server.pid);
  } catch {
    // already gone
  }
}
if (failed) {
  console.error(failed instanceof Error ? failed.message : failed);
  process.exit(1);
}
