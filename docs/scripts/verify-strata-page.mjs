#!/usr/bin/env node
/**
 * Checks the built Strata docs pages (notebooks/strata, examples/strata-app) in a browser, then saves screenshots of each tab at 1280 and
 * 1920, light and dark, for review. Exit 1 on any failed check.
 *   node scripts/verify-strata-page.mjs --base http://localhost:3001/geobrix [--shots <dir>]
 * Serve the build first: bash scripts/commands/gbx-docs-serve-local.sh --skip-build --port 3001
 */
import { chromium } from 'playwright';
import { mkdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { spellScale } from '../src/components/strata/lookup.mjs';
import { offTopEdge } from './strata-layout.mjs';

const arg = (n, d) => {
  const i = process.argv.indexOf(`--${n}`);
  return i > 0 && process.argv[i + 1] && !process.argv[i + 1].startsWith('--') ? process.argv[i + 1] : d;
};
const base = arg('base', 'http://localhost:3001/geobrix').replace(/\/$/, '');
const shots = arg('shots', '');
const facts = JSON.parse(readFileSync(new URL('../src/components/strata/strata-facts.json', import.meta.url), 'utf8'));
const TEASER = `${base}/docs/notebooks/strata`;
const APP = `${base}/docs/examples/strata-app`;
const failures = [];
const check = (ok, what) => {
  if (!ok) failures.push(what);
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${what}`);
};
const PANEL = '[data-strata-tabs] [role="tabpanel"]:not([hidden])';

async function open(browser, url, { width = 1280, height = 900, theme = 'light', reducedMotion = 'no-preference' } = {}) {
  const page = await browser.newPage({ viewport: { width, height }, reducedMotion });
  await page.addInitScript((t) => window.localStorage.setItem('theme', t), theme);
  const errors = [];
  const webm = [];
  page.on('pageerror', (e) => errors.push(e.message));
  page.on('console', (m) => m.type() === 'error' && errors.push(m.text()));
  page.on('request', (r) => r.url().endsWith('.webm') && webm.push(r.url()));
  await page.goto(url, { waitUntil: 'networkidle' });
  return { page, errors, webm };
}

async function scrollThrough(page) {
  await page.evaluate(async () => {
    for (let y = 0; y < document.body.scrollHeight; y += 500) {
      window.scrollTo(0, y);
      await new Promise((r) => setTimeout(r, 80));
    }
    window.scrollTo(0, 0);
  });
  await page.waitForTimeout(400);
}

const headings = (page) => page.$$eval('main h2', (hs) => hs.map((h) => h.textContent.replace(/[​#]/g, '').trim()));

async function teaserChecks(browser) {
  for (const t of facts.topics) {
    const { page, errors } = await open(browser, `${TEASER}?topic=${t.slug}`);
    const selected = (await page.locator('[data-strata-tabs] [role="tab"][aria-selected="true"]').innerText({ timeout: 3000 }).catch(() => '(no tab)')).trim();
    check(selected === t.title, `?topic=${t.slug} opens the ${t.title} tab (got ${selected})`);
    const labels = await page.locator(`${PANEL} [data-strata-card]`).evaluateAll((els) => els.map((e) => e.getAttribute('data-strata-card')));
    check(JSON.stringify(labels) === JSON.stringify(t.steps.map((s) => s.label)), `${t.title}: one card per label, in the app's order`);
    const boxes = await page.locator(`${PANEL} [data-strata-card]`).evaluateAll((els) => els.map((e) => { const r = e.getBoundingClientRect(); return { top: Math.round(r.top + window.scrollY), bottom: Math.round(r.bottom + window.scrollY) }; }));
    const off = offTopEdge(boxes);
    check(off.length === 0, `${t.title}: the cards of a grid row share one top edge (${off.length} off)`);
    await scrollThrough(page);
    const broken = await page.locator(`${PANEL} img`).evaluateAll((els) => els.filter((e) => !(e.complete && e.naturalWidth > 0)).map((e) => e.getAttribute('src')));
    check(broken.length === 0, `${t.title}: every picture loads ${broken.join(' ')}`);
    const bare = await page.locator('main img').evaluateAll((els) => els.filter((e) => !(e.getAttribute('alt') || '').trim()).length);
    check(bare === 0, `${t.title}: every picture has alt text`);
    const vids = await page.locator(`${PANEL} video`).evaluateAll((els) => els.map((v) => ({ muted: v.muted, loop: v.loop, inline: v.playsInline, poster: !!v.getAttribute('poster'), label: (v.getAttribute('aria-label') || '').length > 0 })));
    check(vids.every((v) => v.muted && v.loop && v.inline && v.poster && v.label), `${t.title}: every clip is muted, loops, plays inline, has a poster and a label`);
    const words = await page.locator(PANEL).innerText({ timeout: 3000 }).catch(() => '');
    check(!OLD_VOCABULARY.test(words), `${t.title}: no "Act" or "Step N" words (the plain word step is fine)`);
    const lead = await page.locator(`${PANEL} > p`).first().innerText({ timeout: 3000 }).catch(() => '');
    check(lead.trim().split(/\s+/).length >= 8, `${t.title}: the tab opens with its own hook, so it stands on its own`);
    check(errors.length === 0, `${t.title}: no page or console errors ${errors.join(' | ')}`);
    await page.close();
  }

  {
    const { page } = await open(browser, `${TEASER}?topic=agent`);
    const panel = await page.locator(PANEL).innerText({ timeout: 3000 }).catch(() => '');
    check((await page.locator(`${PANEL} [data-strata-shot="Genie"] img`).count()) === 1, 'the Agent tab opens on the answer shown on the map');
    check((await page.locator(`${PANEL} [data-strata-diagram="agent-wiring"]`).count()) === 1, 'the Agent tab shows the agent-wiring diagram');
    const want = ['Genie', 'Unity Catalog', String(facts.breadth.ucFunctions), String(facts.breadth.ucRaster)];
    const missing = want.filter((w) => !panel.includes(w));
    check(missing.length === 0, `the Agent tab names Genie, the raster functions in Unity Catalog and their breadth (missing: ${missing.join(', ')})`);
    await page.close();
  }
  {
    const { page } = await open(browser, `${TEASER}?topic=engines`);
    check((await page.locator(`${PANEL} [data-strata-shot="Engine tiles"] img`).count()) === 1, 'the Engines tab opens on the map the engines serve');
    check((await page.locator(`${PANEL} [data-strata-card="Engine compare"] [data-strata-clip="engine-compare"]`).count()) === 1, 'the engine-compare clip is on its card');
    await page.close();
  }
  {
    const { page } = await open(browser, TEASER);
    const text = await page.locator('main').innerText();
    const alts = await page.locator('main [alt], main [aria-label]').evaluateAll((els) => els.map((e) => e.getAttribute('alt') || e.getAttribute('aria-label')));
    const bad = [...text.matchAll(/Lakehouse\/\/RT(?! \(?Public Preview)/g), ...alts.join('\n').matchAll(/Lakehouse\/\/RT(?! \(?Public Preview)/g)];
    check(bad.length === 0, `Lakehouse//RT is always labelled Public Preview (${bad.length} unlabelled)`);
    await page.close();
  }
  {
    const { page, webm } = await open(browser, `${TEASER}?topic=architecture`);
    await page.waitForTimeout(1500);
    check(webm.length === 0, `no clip is fetched before its tab is shown (${webm.length} fetched)`);
    await page.close();
  }
  {
    const { page } = await open(browser, `${TEASER}?topic=raster`);
    const v = page.locator(`${PANEL} video`).first();
    await v.scrollIntoViewIfNeeded({ timeout: 3000 }).catch(() => {});
    const playing = await page.waitForFunction((sel) => { const x = document.querySelector(sel); return x && !x.paused; }, `${PANEL} video`, { timeout: 8000 }).then(() => true, () => false);
    check(playing, 'a clip plays when it is in view');
    await page.close();
  }
  {
    const { page } = await open(browser, `${TEASER}?topic=raster`, { reducedMotion: 'reduce' });
    const videos = await page.locator('video').count();
    const posters = await page.locator(`${PANEL} [data-strata-clip] img`).count();
    check(videos === 0 && posters > 0, `reduced motion shows posters only (${videos} videos, ${posters} posters)`);
    await page.close();
  }
  {
    const { page } = await open(browser, TEASER);
    const tiles = await page.locator('[data-strata-tiles]').innerText({ timeout: 3000 }).catch(() => '');
    const want = [facts.totals.size, spellScale(facts.totals.rows), spellScale(facts.totals.files), spellScale(facts.telemetry.rows), `${facts.talk.topics} topics`, `${facts.talk.steps} steps`, ...facts.engines.map((e) => e.p50)];
    const tileTops = await page.locator('[data-strata-tile]').evaluateAll((els) => els.map((e) => Math.round(e.getBoundingClientRect().top)));
    check(new Set(tileTops.slice(0, 3)).size === 1, `the first row of stat tiles shares one top edge (${tileTops.slice(0, 3).join(', ')})`);
    const missing = want.filter((w) => !tiles.includes(w));
    check(missing.length === 0, `the stat tiles show every fact (missing: ${missing.join(', ')})`);
    const ways = ['zero', 'one', 'two', 'three', 'four', 'five', 'six'][facts.engines.length];
    check(new RegExp(`${ways} ways to serve the map`, 'i').test(tiles), `the engine tile counts "${ways} ways to serve the map", one per engine measured`);
    for (const width of [1280, 1920]) {
      const wide = await open(browser, TEASER, { width });
      const cols = await wide.page.locator('[data-strata-tiles]').evaluate((el) => getComputedStyle(el).gridTemplateColumns.split(' ').length);
      check(cols <= 3, `the stat tiles leave no empty slot at ${width} px (${cols} columns for 3 tiles and a full-width row)`);
      await wide.page.close();
    }
    const deploy = await page.locator('[data-strata-hero] a', { hasText: 'Deploy it' }).getAttribute('href', { timeout: 3000 }).catch(() => '');
    check(/\/docs\/examples\/strata-app#deploy-it$/.test(deploy || ''), `the hero's Deploy it links to the app page's deploy section (${deploy})`);
    const clipIds = await page.locator('[data-strata-clip]').evaluateAll((els) => els.map((e) => e.getAttribute('data-strata-clip')).sort());
    check(JSON.stringify(clipIds) === JSON.stringify(facts.clips.map((c) => c.id).sort()), `every clip is on the page once (${clipIds.join(', ')})`);
    await page.close();
  }
  for (const t of facts.topics) {
    const url = `${TEASER}?topic=${t.slug}`;
    const { page } = await open(browser, url, { width: 390, height: 844 });
    await scrollThrough(page);
    const wide = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
    check(wide <= 1, `no sideways scroll at 390 px: ${t.title} (${wide} px)`);
    await page.close();
  }
}

const SRC = (p) => readFileSync(new URL(`../docs/${p}`, import.meta.url), 'utf8');

/** The app's old vocabulary: "Act", or "act N" and "step N" in any case. The plain words act and step stay allowed. */
const OLD_VOCABULARY = /\bAct\b|\b(?:act|step)\s*\d+\b/i;

/** Words the app page no longer uses: the talk is not a workshop, its parts are topics (not acts), and the app is not a work in progress. */
const APP_WORDS = /workshop|work in progress|\bacts?\b/i;

/** The hand-written prose lines of an MDX page: not front matter, code, imports, JSX, headings, admonition markers, tables or the generated block. */
function prose(mdx) {
  const out = [];
  let fence = false;
  let front = 0;
  let generated = false;
  mdx.split('\n').forEach((line, i) => {
    if (i === 0 && line === '---') { front = 1; return; }
    if (front === 1) { if (line === '---') front = 2; return; }
    if (line.includes('BEGIN GENERATED')) { generated = true; return; }
    if (line.includes('END GENERATED')) { generated = false; return; }
    if (/^\s*(```|~~~)/.test(line)) { fence = !fence; return; }
    if (generated || fence || /^\s*(import |export |<|\{|#|:::|\||$)/.test(line)) return;
    out.push({ n: i + 1, line });
  });
  return out;
}

/** A prose line without what is not typed prose: inline code, link targets, the JSX of <Fact/> and <StepShot/>, and the words that hold a digit. */
const typedText = (line) =>
  line
    .replace(/<(?:Fact|StepShot)\b[^>]*\/>/g, '')
    .replace(/`[^`]*`/g, '')
    .replace(/\]\([^)]*\)/g, ']')
    .replace(/\benvironment \d+\b|\benv\d\b|\b3D\b/g, '');

function sourceChecks() {
  const teaser = SRC('notebooks/strata.mdx');
  const typed = prose(teaser).filter(({ line }) => /\d/.test(typedText(line)));
  check(typed.length === 0, `strata.mdx types no number by hand (numbers come from strata-facts.json): ${typed.map((t) => `line ${t.n}`).join(', ')}`);
  const words = prose(teaser).filter(({ line }) => OLD_VOCABULARY.test(line) || /workshop|work in progress/i.test(line));
  check(words.length === 0, `strata.mdx uses topics and labels, never Act or Step N: ${words.map((w) => `line ${w.n}`).join(', ')}`);
  const app = prose(SRC('examples/strata-app.mdx')).filter(({ line }) => OLD_VOCABULARY.test(line) || APP_WORDS.test(line));
  check(app.length === 0, `strata-app.mdx has no workshop, no acts as the talk's parts, no work in progress, never Act or Step N: ${app.map((w) => `line ${w.n}`).join(', ')}`);
}

async function builtChecks(browser) {
  const { page } = await open(browser, TEASER);
  const order = await headings(page);
  check(JSON.stringify(order) === JSON.stringify(['Explore by topic', "How it's built", 'What this shows', 'Run it yourself']), `the teaser leads, and its generated block follows How it's built (${order.join(' / ')})`);
  const text = await page.locator('main').innerText();
  check(!OLD_VOCABULARY.test(text), 'the teaser says no "Act" or "Step N" anywhere');
  const built = ['The pipeline', 'Serving engines', 'Data in play'];
  const subs = await page.$$eval('main h3', (hs) => hs.map((h) => h.textContent.replace(/[​#]/g, '').trim()));
  check(built.every((h) => subs.includes(h)), `How it's built has ${built.join(', ')} (${subs.join(' / ')})`);
  const engines = await page.locator('[data-strata-engines]').innerText({ timeout: 3000 }).catch(() => '');
  const missing = facts.engines.flatMap((e) => [e.name, e.p50, e.p95]).filter((w) => !engines.includes(w));
  check(facts.engines.length === 4 && missing.length === 0, `the engine table shows the ${facts.engines.length} measured engines with their p50 and p95 (missing: ${missing.join(', ')})`);
  check(engines.includes(facts.enginesMeasured), `the engine table says when it was measured (${facts.enginesMeasured})`);
  const data = await page.locator('[data-strata-data]').innerText({ timeout: 3000 }).catch(() => '');
  const lacking = [...facts.dataInPlay.flatMap((r) => [r.label, r.size, spellScale(r.count), spellScale(r.files)]), facts.totals.size, spellScale(facts.totals.rows), spellScale(facts.totals.files)].filter((w) => !data.includes(w));
  check(!/\d [KMB]\b/.test(data), 'Data in play spells out scale letters (million, not M), so B and M cannot read as bytes');
  check(lacking.length === 0, `Data in play shows every asset class and the totals (missing: ${lacking.join(', ')})`);
  for (const d of facts.diagrams) {
    for (const url of [d.light, d.dark]) {
      const svg = await (await fetch(`${base}${url}`)).text();
      check(!/drawer/i.test(svg) && !/\b(?:one|two|three|four|five|six)\s+engines?\b/i.test(svg), `${url}: no pointer to the app's drawer and no spelled-out engine count`);
    }
  }
  const pipeline = await page.locator('[data-strata-diagram="pipeline"] img').count();
  check(pipeline === 1, 'How it\'s built shows the pipeline diagram');
  await page.close();

  const calls = { architecture: 1, registration: 1, raster: 2, telemetry: 1, engines: 2, agent: 0 };
  for (const t of facts.topics) {
    const { page: p } = await open(browser, `${TEASER}?topic=${t.slug}`);
    const hood = await p.locator(`${PANEL} h4#${t.slug}-under-the-hood`).count();
    check(hood === 1, `${t.title}: has an Under the hood section (#${t.slug}-under-the-hood)`);
    const links = await p.locator(`${PANEL} [data-strata-calls="${t.slug}"] a`).count();
    check(links > 0, `${t.title}: Under the hood lists its calls, each a link (${links})`);
    const blocks = await p.locator(`${PANEL} figure pre`).count();
    check(blocks === calls[t.slug], `${t.title}: Under the hood shows ${calls[t.slug]} excerpt(s) of real files (${blocks})`);
    const cap = await p.locator(`${PANEL} figure figcaption a`).evaluateAll((els) => els.map((e) => e.getAttribute('href')));
    check(cap.every((h) => h.startsWith('https://github.com/databrickslabs/geobrix/blob/main/examples/')), `${t.title}: each excerpt links its file (${cap.length})`);
    await p.close();
  }
  {
    const { page: p } = await open(browser, `${TEASER}?topic=agent`);
    const imgs = await p.locator(`${PANEL} [data-strata-card] img`).count();
    check(imgs === 0, `the Agent tab's cards are text only, so no picture repeats (${imgs})`);
    await p.close();
  }
  const anchored = await open(browser, `${TEASER}#raster-under-the-hood`);
  await anchored.page.waitForTimeout(1500);
  const tab = (await anchored.page.locator('[data-strata-tabs] [role="tab"][aria-selected="true"]').innerText()).trim();
  check(tab === 'Raster', `an anchor inside a hidden tab opens it (#raster-under-the-hood opened ${tab})`);
  await anchored.page.close();
  for (const url of [TEASER, APP]) {
    const { page: p } = await open(browser, url);
    const bad = await p.$$eval('main p, main li, main td, main th, main figcaption, main [data-strata-tile], main [class*="codeBlockTitle"]', (els) =>
      els.filter((e) => e.textContent.includes('Lakehouse//RT') && !e.textContent.includes('Public Preview')).map((e) => e.textContent.trim().slice(0, 90)));
    check(bad.length === 0, `${url}: Lakehouse//RT is labelled Public Preview wherever it is named ${bad.join(' | ')}`);
    await p.close();
  }
}

async function appChecks(browser) {
  const { page, errors } = await open(browser, APP);
  const order = await headings(page);
  check(JSON.stringify(order) === JSON.stringify(['What this shows', 'Deploy it', 'Ways to run', 'Presenter controls', 'Rehearse and record']), `the app page's sections (${order.join(' / ')})`);
  check((await page.locator('#deploy-it').count()) === 1, 'the app page has the #deploy-it anchor the teaser links to');
  const text = await page.locator('main').innerText();
  const raster = facts.topics.find((t) => t.slug === 'raster');
  const link = `#raster/${raster.steps.find((s) => s.label === '3D terrain').slug}`;
  check(text.includes(link), `the app page shows a step link in the app's form (${link})`);
  check(!OLD_VOCABULARY.test(text) && !APP_WORDS.test(text), 'the app page says no workshop, act, "Act N", "Step N" or work in progress');
  const bold = await page.locator('main strong').allInnerTexts();
  const code = await page.locator('main code').allInnerTexts();
  const exact = (list, w) => list.some((t) => t.trim() === w);
  const absent = [
    ...['Build diagrams step by step', 'Clear cache', 'Tailor the talk...', 'Only', 'Show all', 'Save as preset', 'Copy link', 'Show all layers', 'Show on map', 'Show table'].filter((w) => !exact(bold, w)),
    ...['show_recordings', 'rt_recording'].filter((w) => !exact(code, w)),
    ...(code.some((t) => /^\?cut=\S+/.test(t.trim())) ? [] : ['?cut=<list>']),
    ...(/\bSkim\b/.test(text) ? [] : ['Skim']),
  ];
  check(absent.length === 0, `the app page names every presenter control (missing: ${absent.join(', ')})`);
  const first = (await page.locator('main h2#deploy-it').count()) === 1 && (await page.locator('main h2').nth(0).innerText()).includes('What this shows');
  check(first, 'the generated block sits above Deploy it');
  check(errors.length === 0, `the app page has no page or console errors ${errors.join(' | ')}`);
  await page.close();
  const narrow = await open(browser, APP, { width: 390, height: 844 });
  const wide = await narrow.page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
  check(wide <= 1, `no sideways scroll at 390 px: ${APP} (${wide} px)`);
  await narrow.page.close();
}

async function screenshots(browser) {
  if (!shots) return;
  mkdirSync(shots, { recursive: true });
  for (const width of [1280, 1920]) {
    for (const theme of ['light', 'dark']) {
      for (const t of facts.topics) {
        const { page } = await open(browser, `${TEASER}?topic=${t.slug}`, { width, height: 1000, theme });
        await scrollThrough(page);
        await page.screenshot({ path: join(shots, `teaser-${t.slug}-${width}-${theme}.png`), fullPage: true });
        await page.close();
      }
      {
        const { page } = await open(browser, APP, { width, height: 1000, theme });
        await page.screenshot({ path: join(shots, `app-${width}-${theme}.png`), fullPage: true });
        await page.close();
      }
    }
  }
  console.log(`screenshots in ${shots}`);
}

const browser = await chromium.launch({ headless: true });
try {
  sourceChecks();
  await teaserChecks(browser);
  await builtChecks(browser);
  await appChecks(browser);
  await screenshots(browser);
} finally {
  await browser.close();
}
if (failures.length) {
  console.error(`\n${failures.length} check(s) failed:\n- ${failures.join('\n- ')}`);
  process.exit(1);
}
console.log('\nall Strata page checks passed');
