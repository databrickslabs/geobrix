#!/usr/bin/env node
/**
 * Checks the built Strata docs pages (notebooks/strata, examples/strata-app) in a browser, then saves screenshots of each tab at 1280 and
 * 1920, light and dark, for review. Exit 1 on any failed check.
 *   node scripts/verify-strata-page.mjs --base http://localhost:3001/geobrix [--shots <dir>] [--only zoom]
 * Serve the build first: bash scripts/commands/gbx-docs-serve-local.sh --skip-build --port 3001
 */
import { chromium } from 'playwright';
import AxeBuilder from '@axe-core/playwright';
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
const only = arg('only', '');
const facts = JSON.parse(readFileSync(new URL('../src/components/strata/strata-facts.json', import.meta.url), 'utf8'));
const TEASER = `${base}/docs/notebooks/strata`;
const APP = `${base}/docs/examples/strata-app`;
const failures = [];
const check = (ok, what) => {
  if (!ok) failures.push(what);
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${what}`);
};
const PANEL = '[data-strata-tabs] [role="tabpanel"]:not([hidden])';

async function open(browser, url, { width = 1280, height = 900, theme = 'light', reducedMotion = 'no-preference', hasTouch = false } = {}) {
  const context = await browser.newContext({ viewport: { width, height }, reducedMotion, hasTouch, isMobile: hasTouch });
  const page = await context.newPage();
  const closePage = page.close.bind(page);
  page.close = async () => { await closePage(); await context.close(); };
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
    check((await page.locator(`${PANEL} > [data-strata-clip="agent-answer"]`).count()) === 1, 'the Agent tab opens on the clip of a chip answered and shown on the map');
    check((await page.locator(`${PANEL} [data-strata-diagram="agent-wiring"]`).count()) === 1, 'the Agent tab shows the agent-wiring diagram');
    const want = ['Genie', 'Unity Catalog', String(facts.breadth.ucFunctions), String(facts.breadth.ucRaster)];
    const missing = want.filter((w) => !panel.includes(w));
    check(missing.length === 0, `the Agent tab names Genie, the raster functions in Unity Catalog and their breadth (missing: ${missing.join(', ')})`);
    await page.close();
  }
  {
    const { page } = await open(browser, `${TEASER}?topic=registration`);
    check((await page.locator(`${PANEL} [data-strata-card="Complex polygon"] [data-strata-clip="complex-polygon"]`).count()) === 1, 'the Complex polygon card holds its clip');
    await page.close();
  }
  {
    const { page } = await open(browser, `${TEASER}?topic=engines`);
    check((await page.locator(`${PANEL} > [data-strata-clip="screening"]`).count()) === 1, 'the Engines tab opens on the screening clip, the swap-the-engine one');
    check((await page.locator(`${PANEL} [data-strata-card="Screening"] img`).count()) === 1 && (await page.locator(`${PANEL} [data-strata-card="Screening"] [data-strata-clip]`).count()) === 0, 'the Screening card shows its still, as its clip leads the tab');
    check((await page.locator(`${PANEL} [data-strata-card="Engine compare"] [data-strata-clip="engine-compare"]`).count()) === 1, 'the Engine compare card holds its clip');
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
    check(webm.length <= 1 && webm.every((u) => u.endsWith('/overview-build.webm')), `no clip is fetched before its tab is shown: only the Architecture lead, which is in view (${webm.map((u) => u.split('/').pop()).join(', ') || 'none'} fetched)`);
    await page.close();
  }
  {
    // Every tab leads with a clip, the lead of the topic; each clip is on its tab once, as the lead or as a card.
    const lead = { architecture: 'overview-build', registration: 'basin-to-pad', raster: 'change', telemetry: 'replay', engines: 'screening', agent: 'agent-answer' };
    for (const t of facts.topics) {
      const { page } = await open(browser, `${TEASER}?topic=${t.slug}`);
      const first = await page.locator(`${PANEL} > [data-strata-clip]`).first().getAttribute('data-strata-clip').catch(() => '');
      check(first === lead[t.slug], `${t.title}: the tab leads with the ${lead[t.slug]} clip (got ${first || 'none'})`);
      await page.close();
    }
    const { page } = await open(browser, `${TEASER}?topic=raster`);
    const card = (label) => page.locator(`${PANEL} [data-strata-card="${label}"]`);
    check((await card('3D terrain').locator('[data-strata-clip="3d-terrain"]').count()) === 1, 'the 3D terrain card holds the 3d-terrain clip');
    check((await card('Change').locator('img').count()) === 1 && (await card('Change').locator('[data-strata-clip]').count()) === 0, 'the Change card shows its still, as its clip leads the tab');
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
  for (const t of facts.topics) {
    const { page: p } = await open(browser, `${TEASER}?topic=${t.slug}`);
    const bare = await p.locator(`${PANEL} [data-strata-card]`).evaluateAll((els) => els.filter((e) => !e.querySelector('img, video')).map((e) => e.getAttribute('data-strata-card')));
    check(bare.length === 0, `${t.title}: every card shows its own picture or clip (without: ${bare.join(', ') || 'none'})`);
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
    ...['Build diagrams step by step', 'Clear cache', 'Tailor the talk...', 'Only', 'Show all', 'Save as preset', 'Copy link', 'Show all layers', 'Genie Agent', 'Show table', 'Fly to them', 'Clear'].filter((w) => !exact(bold, w)),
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

const SHEET = `${TEASER}?topic=raster`;
const settle = (page, sel) => page.evaluate(async (q) => { const el = document.querySelector(q); if (el) await Promise.all(el.getAnimations({ subtree: true }).map((a) => a.finished.catch(() => {}))); }, sel);
const cardBoxes = (page) => page.locator(`${PANEL} [data-strata-card]`).evaluateAll((els) => els.map((e) => { const r = e.getBoundingClientRect(); return [r.left, r.top, r.width, r.height].map((n) => Math.round(n * 2) / 2); }));
const contentWidth = (page) => page.evaluate(() => document.querySelector('main .container').getBoundingClientRect().width);
const trigger = (page, label) => page.locator(`${PANEL} [data-strata-card="${label}"] [data-strata-zoom]`);
const stepOf = (topic, label) => facts.topics.find((t) => t.slug === topic).steps.find((s) => s.label === label);
const gone = (page, sel) => page.waitForSelector(sel, { state: 'detached', timeout: 3000 }).catch(() => {});

/** The card zoom: a hover and focus preview at half the content width, and a click-open lightbox at the media's own size. */
async function zoomChecks(browser) {
  // Every card has a trigger named for it; the lead visuals, diagrams and hero have none.
  for (const t of facts.topics) {
    const { page } = await open(browser, `${TEASER}?topic=${t.slug}`);
    const named = await page.locator(`${PANEL} [data-strata-card]`).evaluateAll((els) => els.map((e) => [e.getAttribute('data-strata-card'), e.querySelector('button[data-strata-zoom]')?.getAttribute('aria-label')]));
    const bad = named.filter(([l, a]) => a !== `Enlarge ${l}`);
    check(named.length === t.steps.length && bad.length === 0, `${t.title}: every card's picture is a button named "Enlarge <label>" (${bad.length} off)`);
    const lead = await page.locator(`${PANEL} [data-strata-shot] button, ${PANEL} [data-strata-diagram] button, [data-strata-hero] button[data-strata-zoom]`).count();
    check(lead === 0, `${t.title}: the lead visual, the diagrams and the hero are not zoomable (${lead})`);
    await page.close();
  }

  const label = 'Imagery & slope';
  const raster = facts.topics.find((t) => t.slug === 'raster').steps;
  for (const [width, height] of [[1280, 900], [1920, 1080]]) {
    const { page, errors } = await open(browser, SHEET, { width, height });
    await scrollThrough(page);
    const step = stepOf('raster', label);
    const col = await contentWidth(page);
    await trigger(page, label).scrollIntoViewIfNeeded();
    const before = await cardBoxes(page);
    await trigger(page, label).hover();
    await page.waitForSelector('[data-strata-preview]', { timeout: 3000 }).catch(() => {});
    await settle(page, '[data-strata-preview]');
    const pv = await page.evaluate(() => {
      const e = document.querySelector('[data-strata-preview]');
      if (!e) return null;
      const r = e.getBoundingClientRect();
      return { width: e.offsetWidth, left: r.left, top: r.top, right: r.right, bottom: r.bottom, vw: innerWidth, vh: innerHeight, shadow: getComputedStyle(e).boxShadow };
    });
    check(!!pv, `${width}: hovering a card picture shows a preview`);
    if (pv) {
      check(Math.abs(pv.width / col - 0.5) <= 0.02, `${width}: the preview is 50% of the content area (${Math.round(pv.width)} of ${Math.round(col)} px)`);
      check(pv.left >= 0 && pv.top >= 0 && pv.right <= pv.vw && pv.bottom <= pv.vh, `${width}: the preview stays inside the viewport`);
      check(pv.shadow !== 'none', `${width}: the preview has a soft shadow`);
    }
    const after = await cardBoxes(page);
    check(JSON.stringify(before) === JSON.stringify(after), `${width}: the gallery grid does not move while a preview shows`);
    await page.mouse.move(2, 2);
    await gone(page, '[data-strata-preview]');
    check((await page.locator('[data-strata-preview]').count()) === 0, `${width}: the preview leaves on mouse-out`);
    // The first and last cards sit at the edges of the grid; their previews stay inside the viewport too.
    for (const l of [raster[0].label, raster.at(-1).label]) {
      await trigger(page, l).scrollIntoViewIfNeeded();
      await trigger(page, l).hover();
      await page.waitForSelector('[data-strata-preview]', { timeout: 3000 }).catch(() => {});
      await settle(page, '[data-strata-preview]');
      const inside = await page.evaluate(() => { const e = document.querySelector('[data-strata-preview]')?.getBoundingClientRect(); return e ? e.left >= 0 && e.top >= 0 && e.right <= innerWidth && e.bottom <= innerHeight : false; });
      check(inside, `${width}: the preview of "${l}" stays inside the viewport`);
      await page.mouse.move(2, 2);
      await gone(page, '[data-strata-preview]');
    }
    // Keyboard focus previews as hover does, and Escape dismisses it.
    await trigger(page, label).scrollIntoViewIfNeeded();
    await page.keyboard.press('Tab');
    await trigger(page, label).focus();
    await page.waitForSelector('[data-strata-preview]', { timeout: 3000 }).catch(() => {});
    check((await page.locator('[data-strata-preview]').count()) === 1, `${width}: keyboard focus on a card picture shows the preview`);
    await page.keyboard.press('Escape');
    check((await page.locator('[data-strata-preview]').count()) === 0, `${width}: Escape dismisses the focus preview`);

    // Click opens the lightbox at the media's own size, within the viewport.
    await trigger(page, label).click();
    await page.waitForSelector('[role="dialog"]', { timeout: 3000 }).catch(() => {});
    await page.mouse.move(2, 2);
    await settle(page, '[data-strata-lightbox]');
    const d = await page.evaluate(() => {
      const dlg = document.querySelector('[role="dialog"]');
      if (!dlg) return null;
      const m = dlg.querySelector('img, video');
      const r = m.getBoundingClientRect();
      const st = dlg.querySelector('[data-strata-lightbox-stage]').getBoundingClientRect();
      const cap = document.getElementById(dlg.getAttribute('aria-labelledby') || '');
      return { modal: dlg.getAttribute('aria-modal'), cap: cap?.textContent.trim(), alt: m.getAttribute('alt'), w: r.width, h: r.height, stageW: st.width, stageH: st.height, inside: r.left >= 0 && r.top >= 0 && r.right <= innerWidth && r.bottom <= innerHeight, src: m.getAttribute('src') };
    });
    check(!!d, `${width}: clicking a card picture opens a dialog`);
    if (d) {
      check(d.modal === 'true' && d.cap === label, `${width}: the dialog is modal and labelled by the card's label (${d.cap})`);
      check(d.alt === step.alt, `${width}: the lightbox picture has the card's alt text`);
      const tight = Math.abs(d.w - d.stageW) <= 2 || Math.abs(d.h - d.stageH) <= 2;
      check(d.w <= step.width + 1 && d.inside && (Math.abs(d.w - step.width) <= 2 || tight), `${width}: the lightbox shows ${Math.round(d.w)} px of the media's ${step.width} px: never larger, as large as the viewport allows`);
      const cardSrc = await page.locator(`${PANEL} [data-strata-card="${label}"] img`).getAttribute('src');
      check(d.src === cardSrc, `${width}: the lightbox reuses the card's file (${d.src})`);
    }
    // Focus stays in the dialog, and arrow keys step through the tab's cards.
    const inDialog = [];
    for (let i = 0; i < 6; i++) { await page.keyboard.press('Tab'); inDialog.push(await page.evaluate(() => !!document.activeElement.closest('[role="dialog"]'))); }
    check(inDialog.every(Boolean), `${width}: Tab keeps focus inside the dialog`);
    const idx = raster.findIndex((x) => x.label === label);
    await page.keyboard.press('ArrowRight');
    await page.waitForFunction((w) => document.querySelector('[data-strata-lightbox-caption]')?.textContent.trim() === w, raster[idx + 1].label, { timeout: 3000 }).catch(() => {});
    const cap = () => page.locator('[data-strata-lightbox-caption]').innerText().catch(() => '');
    check((await cap()) === raster[idx + 1].label, `${width}: the right arrow steps to the next card ("${raster[idx + 1].label}")`);
    await page.keyboard.press('ArrowLeft');
    await page.waitForFunction((w) => document.querySelector('[data-strata-lightbox-caption]')?.textContent.trim() === w, label, { timeout: 3000 }).catch(() => {});
    check((await cap()) === label, `${width}: the left arrow steps back`);
    await page.keyboard.press('Escape');
    await gone(page, '[role="dialog"]');
    check((await page.locator('[role="dialog"]').count()) === 0, `${width}: Escape closes the dialog`);
    check(await trigger(page, label).evaluate((el) => document.activeElement === el), `${width}: focus returns to the card's picture`);
    await page.waitForTimeout(400);
    check((await page.locator('[data-strata-preview]').count()) === 0, `${width}: returning focus does not reopen the preview`);
    await trigger(page, label).click();
    await page.waitForSelector('[role="dialog"]');
    await page.locator('[role="dialog"] button[data-strata-lightbox-close]').click();
    await gone(page, '[role="dialog"]');
    check((await page.locator('[role="dialog"]').count()) === 0, `${width}: the close button closes the dialog`);
    await trigger(page, label).click();
    await page.waitForSelector('[role="dialog"]');
    await page.mouse.click(3, height - 3);
    await gone(page, '[role="dialog"]');
    check((await page.locator('[role="dialog"]').count()) === 0, `${width}: a click on the backdrop closes the dialog`);
    check(errors.length === 0, `${width}: zoom raises no page or console errors ${errors.join(' | ')}`);
    await page.close();
  }

  // A clip enlarges as a clip: it plays, muted and looping, in the lightbox.
  {
    const { page } = await open(browser, SHEET);
    const clip = facts.clips.find((c) => c.id === '3d-terrain');
    await trigger(page, clip.label).scrollIntoViewIfNeeded();
    await trigger(page, clip.label).click();
    await page.waitForSelector('[role="dialog"] video', { timeout: 3000 }).catch(() => {});
    const playing = await page.waitForFunction(() => { const v = document.querySelector('[role="dialog"] video'); return v && !v.paused; }, null, { timeout: 8000 }).then(() => true, () => false);
    const flags = await page.evaluate(() => { const v = document.querySelector('[role="dialog"] video'); return v ? { muted: v.muted, loop: v.loop, w: Math.round(v.getBoundingClientRect().width) } : null; });
    check(playing && !!flags && flags.muted && flags.loop && flags.w <= clip.width + 1, `a clip plays in the lightbox, muted and looping, within its ${clip.width} px (${JSON.stringify(flags)})`);
    await page.close();
  }

  // Reduced motion: no scale animation or transition on the preview, the lightbox or its backdrop.
  {
    const { page } = await open(browser, SHEET, { reducedMotion: 'reduce' });
    await trigger(page, label).scrollIntoViewIfNeeded();
    await trigger(page, label).hover();
    await page.waitForSelector('[data-strata-preview]', { timeout: 3000 }).catch(() => {});
    const motion = (sel) => page.evaluate((q) => [...document.querySelectorAll(q)].flatMap((e) => [e, ...e.querySelectorAll('*')]).map((e) => { const c = getComputedStyle(e); return `${c.animationName}|${c.transitionDuration}`; }).filter((x) => x !== 'none|0s'), sel);
    const shown = await page.locator('[data-strata-preview]').count();
    const pm = await motion('[data-strata-preview]');
    check(shown === 1 && pm.length === 0, `reduced motion: the preview has no animation or transition (${shown} shown; ${pm.join(',')})`);
    await page.mouse.move(2, 2);
    await trigger(page, label).click();
    await page.waitForSelector('[role="dialog"]', { timeout: 3000 }).catch(() => {});
    const lm = await motion('[data-strata-lightbox]');
    check((await page.locator('[role="dialog"]').count()) === 1 && lm.length === 0, `reduced motion: the lightbox has no animation or transition (${lm.join(',')})`);
    await page.close();
  }

  // Phone width: no hover preview, a tap opens the lightbox, and nothing scrolls sideways.
  for (const t of facts.topics) {
    const { page } = await open(browser, `${TEASER}?topic=${t.slug}`, { width: 390, height: 844, hasTouch: true });
    await scrollThrough(page);
    const first = page.locator(`${PANEL} [data-strata-card] [data-strata-zoom]`).first();
    await first.scrollIntoViewIfNeeded();
    await first.tap();
    await page.waitForSelector('[role="dialog"]', { timeout: 3000 }).catch(() => {});
    check((await page.locator('[role="dialog"]').count()) === 1 && (await page.locator('[data-strata-preview]').count()) === 0, `390 px: ${t.title}: a tap opens the lightbox and no preview shows`);
    const wide = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
    check(wide <= 1, `390 px: ${t.title}: no sideways scroll with the lightbox open (${wide} px)`);
    await page.close();
  }

  // Both themes: the cards, the preview and the lightbox are axe clean.
  for (const theme of ['light', 'dark']) {
    const { page } = await open(browser, SHEET, { theme });
    await scrollThrough(page);
    const scan = async (what, include) => {
      const res = await new AxeBuilder({ page }).include(include).analyze();
      check(res.violations.length === 0, `${theme}: ${what} is axe clean ${res.violations.map((v) => `${v.id}(${v.nodes.length})`).join(', ')}`);
    };
    await scan('the card grid', `${PANEL} [data-strata-gallery]`);
    await trigger(page, label).scrollIntoViewIfNeeded();
    await trigger(page, label).hover();
    await page.waitForSelector('[data-strata-preview]', { timeout: 3000 }).catch(() => {});
    await settle(page, '[data-strata-preview]');
    await scan('the preview', '[data-strata-preview]');
    await page.mouse.move(2, 2);
    await trigger(page, label).click();
    await page.waitForSelector('[role="dialog"]', { timeout: 3000 }).catch(() => {});
    await settle(page, '[data-strata-lightbox]');
    await scan('the lightbox', '[data-strata-lightbox]');
    await page.close();
  }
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
  for (const width of [1280, 1920]) {
    for (const theme of ['light', 'dark']) {
      const { page } = await open(browser, SHEET, { width, height: width === 1280 ? 900 : 1080, theme });
      await trigger(page, 'Imagery & slope').scrollIntoViewIfNeeded();
      await trigger(page, 'Imagery & slope').hover();
      await page.waitForSelector('[data-strata-preview]', { timeout: 3000 });
      await settle(page, '[data-strata-preview]');
      await page.screenshot({ path: join(shots, `zoom-preview-${width}-${theme}.png`) });
      await page.mouse.move(2, 2);
      await trigger(page, 'Imagery & slope').click();
      await page.waitForSelector('[role="dialog"]', { timeout: 3000 });
      await settle(page, '[data-strata-lightbox]');
      await page.screenshot({ path: join(shots, `zoom-lightbox-${width}-${theme}.png`) });
      await page.close();
    }
  }
  console.log(`screenshots in ${shots}`);
}

const browser = await chromium.launch({ headless: true });
try {
  if (only === 'zoom') {
    await zoomChecks(browser);
  } else {
    sourceChecks();
    await teaserChecks(browser);
    await builtChecks(browser);
    await appChecks(browser);
    await zoomChecks(browser);
    await screenshots(browser);
  }
} finally {
  await browser.close();
}
if (failures.length) {
  console.error(`\n${failures.length} check(s) failed:\n- ${failures.join('\n- ')}`);
  process.exit(1);
}
console.log('\nall Strata page checks passed');
