/* global document, window -- the page functions below run in the browser */
// Exports the opening and closing steps as slides: the first map step of the Registration act and every Architecture step (each at its last
// reveal), as 2560 x 1440 PNGs, into `slides/` (git-ignored). The stage is drawn at 1280 x 720 at twice the pixel density,
// so a slide looks like the talk, sharper.
//
//   pnpm slides                          from the built client and the committed e2e recording (run `pnpm build:client` first)
//   pnpm slides --url http://localhost:3101/#registration/complex-polygon   from a running app instead (its origin; the step is set here)
//   pnpm slides --theme light            the light theme (default dark)
//   pnpm slides --out some/folder        another folder (default slides)
//   pnpm slides --chrome                 keep the act tabs and the footer
import { spawn } from "node:child_process";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "@playwright/test";
import { parse } from "yaml";
import { slug } from "./slug.mjs";

const app = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const args = process.argv.slice(2);
const opt = (name, fallback) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 && args[i + 1] && !args[i + 1].startsWith("--") ? args[i + 1] : fallback;
};
const theme = opt("theme", "dark");
const out = path.resolve(app, opt("out", "slides"));
const keepChrome = args.includes("--chrome");
const WIDTH = 1280;
const HEIGHT = 720;
const SCALE = 2;

const acts = parse(readFileSync(path.join(app, "content/acts.yaml"), "utf8")).acts;
const reveals = (s) => (s.kind === "architecture" ? Math.max(1, s.reveals ?? 1) : 1);
const registration = acts.find((a) => a.id === "registration");
const mapStep = registration.steps.find((s) => s.id === "reg-complex");
const architecture = acts.find((a) => a.id === "architecture");
// [file name, topic, step label in link form, key presses to reach the last reveal]
const slides = [
  [`01-${mapStep.id}`, registration.id, slug(mapStep.label ?? mapStep.title), 0],
  ...architecture.steps.map((s, i) => [`${String(i + 2).padStart(2, "0")}-${s.id}`, architecture.id, slug(s.label ?? s.title), reveals(s) - 1]),
];

let server;
let origin = opt("url", "");
let query = "";
if (origin) {
  origin = new URL(origin).origin;
} else {
  const PORT = Number(process.env.STRATA_SLIDES_PORT) || 3197;
  origin = `http://localhost:${PORT}`;
  query = "?recorded=e2e";
  server = spawn("pnpm", ["exec", "tsx", "server/dev/devServer.ts"], {
    cwd: app,
    env: { ...process.env, PORT: String(PORT), STRATA_STATIC: "dist/client", STRATA_RECORDINGS_DIR: path.join(app, "e2e/fixtures/recording") },
    stdio: ["ignore", "inherit", "inherit"],
    detached: true,
  });
  for (let i = 0; ; i++) {
    try {
      if ((await fetch(`${origin}/api/strata/config`)).ok) break;
    } catch {
      // not up yet
    }
    if (i > 100) throw new Error("the fixture server did not start");
    await new Promise((r) => setTimeout(r, 300));
  }
}

let failed;
try {
  mkdirSync(out, { recursive: true });
  const browser = await chromium.launch({ args: ["--use-angle=swiftshader", "--enable-unsafe-swiftshader", "--ignore-gpu-blocklist"] });
  const page = await browser.newPage({ viewport: { width: WIDTH, height: HEIGHT }, deviceScaleFactor: SCALE, reducedMotion: "reduce" });
  await page.addInitScript((t) => window.localStorage.setItem("strata-theme", t), theme);
  for (const [name, act, label, presses] of slides) {
    await page.goto(`${origin}/${query}#${act}/${label}`);
    await page.locator(".app").waitFor();
    for (let i = 0; i < presses; i++) {
      const before = await page.locator(".app").getAttribute("data-request");
      await page.keyboard.press("ArrowRight");
      await page.waitForFunction((b) => document.querySelector(".app")?.getAttribute("data-request") !== b, before);
    }
    if (!keepChrome) await page.addStyleTag({ content: "header.chrome, footer.foot, .maplibregl-ctrl-top-left, .camera-readout { display: none !important; }" });
    if (act === registration.id) {
      // The map draws its tiles in the background: wait until its layers are on and the tiles have been read.
      await page.waitForFunction(() => (document.querySelector(".map-layer")?.getAttribute("data-applied") ?? "") !== "");
      await page.waitForTimeout(6000);
    } else {
      await page.waitForTimeout(800);
    }
    const png = await page.screenshot({ type: "png" });
    const w = png.readUInt32BE(16);
    const h = png.readUInt32BE(20);
    if (w !== WIDTH * SCALE || h !== HEIGHT * SCALE) throw new Error(`${name}: the picture is ${w}x${h}, not ${WIDTH * SCALE}x${HEIGHT * SCALE}`);
    writeFileSync(path.join(out, `${name}.png`), png);
    console.log(`${path.relative(process.cwd(), path.join(out, `${name}.png`))}  ${w}x${h}  ${(png.length / 1024).toFixed(0)} KB`);
  }
  await browser.close();
} catch (e) {
  failed = e;
} finally {
  if (server) {
    try {
      process.kill(-server.pid);
    } catch {
      // already gone
    }
  }
}
if (failed) {
  console.error(failed instanceof Error ? failed.message : failed);
  process.exit(1);
}
