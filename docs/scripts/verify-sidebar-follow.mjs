#!/usr/bin/env node
/**
 * Checks, in a browser, that the docs sidebar follows navigation: after a link opens a page whose entry is out of the
 * visible part of the sidebar (below it, or above it once the sidebar is scrolled), the entry is scrolled into view
 * and the window does not move. Exit 1 on any failed check.
 *   node scripts/verify-sidebar-follow.mjs --base http://localhost:3001/geobrix [--shots <dir>]
 * Serve the build first: bash scripts/commands/gbx-docs-serve-local.sh --skip-build --port 3001
 *
 * The pages are real links in the docs: api/overview links to api/benchmarking, the last entry of the open Functions
 * section (far below the fold at 1440x900), and api/benchmarking links back up to installation.
 */
import { chromium } from 'playwright';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';

const arg = (n, d) => {
  const i = process.argv.indexOf(`--${n}`);
  return i > 0 && process.argv[i + 1] && !process.argv[i + 1].startsWith('--') ? process.argv[i + 1] : d;
};
const base = arg('base', 'http://localhost:3001/geobrix').replace(/\/$/, '');
const shots = arg('shots', '');
if (shots) mkdirSync(shots, { recursive: true });
const failures = [];
const check = (ok, what, detail = '') => {
  if (!ok) failures.push(what);
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${what}${ok || !detail ? '' : ` (${detail})`}`);
};

const NAV = '.theme-doc-sidebar-container nav.menu';
const ACTIVE = '.theme-doc-sidebar-container a.menu__link--active[aria-current="page"]';
const HOME = `${base}/docs/api/overview`;
const DEEP = `${base}/docs/api/benchmarking`;
const TOP = `${base}/docs/installation`;
const NEAR = `${base}/docs/api/execution-tiers`; // its entry is already in view from api/overview

// The active entry against the sidebar's scroll container, in viewport coordinates.
const measure = (page) =>
  page.evaluate(
    ([navSel, activeSel]) => {
      const nav = document.querySelector(navSel);
      const a = document.querySelector(activeSel);
      if (!nav || !a) return null;
      const n = nav.getBoundingClientRect();
      const r = a.getBoundingClientRect();
      return {
        path: location.pathname,
        entry: a.textContent.trim(),
        href: a.getAttribute('href'),
        entryTop: Math.round(r.top),
        entryBottom: Math.round(r.bottom),
        navTop: Math.round(n.top),
        navBottom: Math.round(n.bottom),
        navScroll: Math.round(nav.scrollTop),
        scrollY: Math.round(window.scrollY),
      };
    },
    [NAV, ACTIVE],
  );
const inView = (m) => m && m.entryTop >= m.navTop && m.entryBottom <= m.navBottom;
const show = (m) => (m ? `entry ${m.entryTop}..${m.entryBottom}, sidebar ${m.navTop}..${m.navBottom}, sidebar scroll ${m.navScroll}, window scrollY ${m.scrollY}` : 'no active entry');

async function open(browser, url, { reducedMotion = 'no-preference' } = {}) {
  const context = await browser.newContext({ viewport: { width: 1440, height: 900 }, reducedMotion });
  const page = await context.newPage();
  const close = page.close.bind(page);
  page.close = async () => { await close(); await context.close(); };
  const errors = [];
  page.on('pageerror', (e) => errors.push(e.message));
  await page.goto(url, { waitUntil: 'networkidle' });
  return { page, errors };
}

// Click the in-content link to `to`, then give the sidebar up to 3 s to bring its entry into view (it scrolls smoothly).
async function follow(page, to) {
  const path = new URL(to).pathname;
  await page.locator(`article a[href="${path}"]`).first().click();
  await page.waitForURL(`**${path}`);
  await page.waitForSelector(ACTIVE);
  await page.waitForFunction(
    ([navSel, activeSel]) => {
      const n = document.querySelector(navSel).getBoundingClientRect();
      const r = document.querySelector(activeSel).getBoundingClientRect();
      return r.top >= n.top && r.bottom <= n.bottom;
    },
    [NAV, ACTIVE],
    { timeout: 3000 },
  ).catch(() => {});
  await page.waitForTimeout(700); // let a smooth scroll and the window's own reset to the top finish
  return measure(page);
}

async function run(browser, label, opts) {
  // down: the entry is below the fold
  let { page, errors } = await open(browser, HOME, opts);
  const before = await measure(page);
  check(before && before.scrollY === 0 && before.entry, `${label}: starts at the top of ${new URL(HOME).pathname}`, show(before));
  let m = await follow(page, DEEP);
  check(m && m.path.endsWith('/api/benchmarking') && m.entry === 'Benchmarking', `${label}: the link opened Benchmarking`, show(m));
  check(inView(m), `${label}: down the sidebar, the active entry is inside the sidebar's visible area`, show(m));
  check(m && m.navScroll > 0, `${label}: the sidebar itself scrolled`, show(m));
  check(m && m.scrollY === 0, `${label}: the window stays at the top`, show(m));
  if (shots && label === 'smooth') await page.screenshot({ path: join(shots, 'down-deep-page.png') });

  // up: the sidebar is scrolled to its end, the target entry is above its visible area
  await page.evaluate((sel) => { const n = document.querySelector(sel); n.scrollTop = n.scrollHeight; }, NAV);
  await page.waitForTimeout(200);
  const scrolled = await measure(page);
  m = await follow(page, TOP);
  check(m && m.path.endsWith('/installation') && m.entry === 'Installation', `${label}: the link back up opened Installation`, show(m));
  check(scrolled && scrolled.navScroll > 0 && inView(m), `${label}: up the sidebar, the active entry is inside the sidebar's visible area (was scrolled to ${scrolled && scrolled.navScroll})`, show(m));
  check(m && m.scrollY === 0, `${label}: the window stays at the top going up`, show(m));
  check(errors.length === 0, `${label}: no page errors`, errors.join(' | '));
  await page.close();

  // an entry already in view does not move the sidebar
  ({ page, errors } = await open(browser, HOME, opts));
  m = await follow(page, NEAR);
  check(m && m.path.endsWith('/api/execution-tiers') && inView(m) && m.navScroll === 0, `${label}: an entry already in view leaves the sidebar where it is`, show(m));
  await page.close();
}

const browser = await chromium.launch({ headless: true });
try {
  await run(browser, 'smooth', {});
  await run(browser, 'reduced-motion', { reducedMotion: 'reduce' });

  // a page opened directly (first load) is handled too
  const { page } = await open(browser, DEEP);
  await page.waitForTimeout(1200);
  const m = await measure(page);
  check(inView(m), 'first load of a deep page: the active entry is inside the sidebar\'s visible area', show(m));
  if (shots) await page.screenshot({ path: join(shots, 'first-load-deep-page.png') });
  await page.close();
} finally {
  await browser.close();
}
console.log(failures.length ? `\n${failures.length} check(s) failed` : '\nall sidebar checks passed');
process.exit(failures.length ? 1 : 0);
