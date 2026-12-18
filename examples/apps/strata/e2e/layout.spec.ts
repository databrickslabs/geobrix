// A layout audit of the whole app (layoutAudit.ts): every step of every topic, with the drawer ("Under the hood") closed and open at the
// step and at each of its components, at both sizes of the room, in both themes. One page for each size and theme walks the steps.
// A finding is a block on top of another, a block flush on the next, words or a card cut off, a scrollbar nobody asked for, or
// something past the box it sits in or past the window. What is on purpose is in ALLOWED below, each with its reason.
import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test } from "@playwright/test";
import { audit, type Allow, type Finding } from "./layoutAudit";
import { hashOf, openApp, ready, steps, THEMES, VIEWPORTS, watch } from "./helpers";

const here = path.dirname(fileURLToPath(import.meta.url));

/** What the audit lets through, and why. Keep it short: a new entry is a decision that something is meant to look like this. */
const ALLOWED: Allow[] = [
  { kind: "overlap", a: ".map-layer", why: "the map is under every card of a map step: the cards are drawn over it on purpose" },
  { kind: "overlap", a: ".genie-pill", b: ".genie-pill-actions", why: "the Clear button (and Reset map) sit on the right end of the Genie pill, which leaves room for them" },
  { kind: "overlap", a: ".genie-pill", b: ".genie-pill-ideas", why: "the ideas button sits on the right end of the Genie pill, which leaves room for it" },
  { kind: "overlap", a: ".stage-panel.over-map", own: true, why: "a panel over the map is a scrim over the whole stage: the cards and docks are drawn over it" },
  { kind: "overflow", a: ".lg-list", why: "the legend lists every layer of a step and scrolls inside its own height when there are more than fit" },
  { kind: "overflow", a: ".lg-panel-body", why: "the Layers panel lists every layer the map can add and scrolls inside its own height" },
  { kind: "overlap", a: "#strata-tip", why: "a tooltip is drawn over whatever it describes" },
  { kind: "overflow", a: ".genie-body", why: "the Genie dock lists its suggestions and its conversation in a body that scrolls inside the dock's own height" },
  { kind: "overflow", a: ".src-meta, .src-use, .src-licence", why: "on a short stage the Sources cards cut a long line to one or two lines, with the whole text in the card's tooltip (sources.css says so)" },
  { kind: "touching", a: "main.stage-host", b: "header.chrome, footer.foot", why: "the app frame: the header, the stage and the footer meet edge to edge" },
];

/** A step the run is limited to (`QA_STEPS=ras-change,eng-tiles`), for working on one. */
const ONLY = (process.env.QA_STEPS ?? "").split(",").filter(Boolean);

/** What was found, once for each thing and where it is: the same card in every tab of a drawer is one finding. */
function collector() {
  const found = new Map<string, { f: Finding; where: Set<string> }>();
  return {
    note(where: string, fs: Finding[]) {
      for (const f of fs) {
        const key = `${f.kind}: ${f.a}${f.b ? ` / ${f.b}` : ""} (${f.detail})`;
        const at = found.get(key) ?? { f, where: new Set<string>() };
        at.where.add(where);
        found.set(key, at);
      }
    },
    /** The findings as lines (and in test-results/layout-<name>.json). */
    lines(name: string): string[] {
      mkdirSync(path.resolve(here, "../test-results"), { recursive: true });
      writeFileSync(path.resolve(here, `../test-results/layout-${name}.json`), JSON.stringify([...found].map(([key, { where }]) => ({ key, where: [...where] })), null, 1));
      return [...found].map(([key, { where }]) => `${key}  @ ${[...where].slice(0, 3).join("; ")}${where.size > 3 ? ` (+${where.size - 3} more)` : ""}`);
    },
  };
}

for (const viewport of VIEWPORTS) {
  for (const theme of THEMES) {
    test(`no overlap, spill or cut-off anywhere, every step, drawer closed and open: ${theme} theme at ${viewport.width}x${viewport.height}`, async ({ page }) => {
      test.setTimeout(900_000);
      const w = watch(page);
      await page.setViewportSize(viewport);
      const all = steps().filter((s) => !ONLY.length || ONLY.includes(s.id));
      await openApp(page, { theme, hash: hashOf(all[0].id), query: "e2e=1", stepByStep: false });
      const found = collector();
      for (const s of all) {
        await page.evaluate((h) => (window.location.hash = h), hashOf(s.id));
        await expect(page.locator(".app")).toHaveAttribute("data-step", s.id);
        await ready(page);
        // The diagrams fit themselves after their entrance, and the map settles.
        await page.waitForTimeout(s.kind === "architecture" ? 1900 : 500);
        found.note(`${s.id} (${s.kind}) closed`, await audit(page, { scope: ".app", allow: ALLOWED }));
        // Under the hood: the step as a whole, then each component's tab.
        await page.keyboard.press("u");
        const dialog = page.locator("dialog.hood-sheet");
        await expect(dialog).toBeVisible();
        await page.evaluate(() => Promise.all((document.querySelector("dialog.hood-sheet")?.getAnimations() ?? []).map((a) => a.finished.catch(() => undefined))));
        const tabs = await dialog.locator(".hood-list .hood-item").count();
        for (let i = 0; i < Math.max(1, tabs); i++) {
          if (tabs) await dialog.locator(".hood-list .hood-item").nth(i).click();
          const label = tabs ? ((await dialog.locator(".hood-list .hood-item").nth(i).textContent()) ?? `tab ${i}`).trim() : "step";
          await page.waitForTimeout(80);
          found.note(`${s.id} (${s.kind}) hood open at "${label}"`, await audit(page, { scope: "dialog.hood-sheet", allow: ALLOWED }));
        }
        await page.keyboard.press("Escape");
        await expect(dialog).toBeHidden();
      }
      test.info().annotations.push({ type: "audited", description: `${all.length} steps` });
      const lines = found.lines(`${theme}-${viewport.width}`);
      expect(lines, "layout findings: what, then where (step, the drawer closed or open at a tab)").toEqual([]);
      expect(w.errors).toEqual([]);
    });
  }
}

// The map steps with the Genie dock open (the pill grows into a card over the map) and with layers added from "+ Layers" (the legend gains
// its Added section, and the panel opens beside it): the states a presenter reaches by one key or one click.
for (const viewport of VIEWPORTS) {
  for (const theme of THEMES) {
    test(`no overlap, spill or cut-off with the Genie dock open and layers added, every map step: ${theme} theme at ${viewport.width}x${viewport.height}`, async ({ page }) => {
      test.setTimeout(900_000);
      const w = watch(page);
      await page.setViewportSize(viewport);
      const maps = steps().filter((s) => (s.kind === "map" || s.overMap) && (!ONLY.length || ONLY.includes(s.id)));
      await openApp(page, { theme, hash: hashOf(maps[0].id), query: "e2e=1", stepByStep: false });
      const found = collector();
      for (const s of maps) {
        await page.evaluate((h) => (window.location.hash = h), hashOf(s.id));
        await expect(page.locator(".app")).toHaveAttribute("data-step", s.id);
        await ready(page);
        await page.waitForTimeout(500);
        // The dock open: one key.
        await page.keyboard.press("/");
        await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "open");
        await page.waitForTimeout(300);
        found.note(`${s.id} dock open`, await audit(page, { scope: ".app", allow: ALLOWED }));
        await page.keyboard.press("Escape");
        // Layers added: the panel open, then the first three it offers on, then the panel closed again.
        if ((await page.locator(".map-legend .lg-add").count()) === 0) continue;
        await page.locator(".map-legend .lg-add").click();
        await expect(page.locator(".lg-panel")).toBeVisible();
        const boxes = page.locator(".lg-panel input[type=checkbox]:not(:disabled):not(:checked)");
        for (let i = 0; i < Math.min(3, await boxes.count()); i++) await boxes.first().check();
        await page.waitForTimeout(400);
        found.note(`${s.id} layers added, panel open`, await audit(page, { scope: ".app", allow: ALLOWED }));
        await page.keyboard.press("Escape");
        await expect(page.locator(".lg-panel")).toHaveCount(0);
        found.note(`${s.id} layers added`, await audit(page, { scope: ".app", allow: ALLOWED }));
      }
      expect(found.lines(`map-${theme}-${viewport.width}`), "layout findings with the dock open and layers added").toEqual([]);
      expect(w.errors).toEqual([]);
    });
  }
}

// The Genie Agent after a question: the open dock with its answer (the header's Clear and Reset map), and on another map the pill answering, with its seconds, and with an answer ready.
for (const viewport of VIEWPORTS) {
  for (const theme of THEMES) {
    test(`no overlap or cut-off with an answer in the dock and the pill answering and ready on another map: ${theme} theme at ${viewport.width}x${viewport.height}`, async ({ page }) => {
      const w = watch(page);
      await page.setViewportSize(viewport);
      await page.clock.install();
      let release: () => void = () => undefined;
      const gate = new Promise<void>((r) => (release = r));
      await page.route("**/api/genie/default/messages", async (route) => {
        await gate;
        await route.continue().catch(() => undefined);
      });
      await openApp(page, { theme, hash: hashOf("agent-genie"), query: "e2e=1", stepByStep: false });
      const found = collector();
      await page.locator('button[data-question="q12"]').click();
      await expect(page.locator(".agent")).toHaveAttribute("data-state", "asking");
      found.note("agent step, asking", await audit(page, { scope: ".app", allow: ALLOWED }));
      for (const other of ["ras-change", "eng-tiles"]) {
        await page.evaluate((h) => (window.location.hash = h), hashOf(other));
        await expect(page.locator(".app")).toHaveAttribute("data-step", other);
        await ready(page);
        await expect(page.locator(".genie-pill")).toHaveAttribute("data-pill", "asking");
        await page.clock.fastForward(75_000);
        await expect(page.locator(".genie-pill")).toHaveText(/^Genie is answering · \d+ min( \d+ s)?$/);
        found.note(`${other} pill answering`, await audit(page, { scope: ".app", allow: ALLOWED }));
        if (other === "ras-change") await page.screenshot({ path: path.resolve(here, `../test-results/pill-answering-${theme}-${viewport.width}.png`) });
      }
      release();
      for (const other of ["eng-tiles", "ras-change"]) {
        await page.evaluate((h) => (window.location.hash = h), hashOf(other));
        await expect(page.locator(".app")).toHaveAttribute("data-step", other);
        await ready(page);
        await expect(page.locator(".genie-pill")).toHaveAttribute("data-pill", "ready");
        found.note(`${other} pill ready`, await audit(page, { scope: ".app", allow: ALLOWED }));
        if (other === "ras-change") await page.screenshot({ path: path.resolve(here, `../test-results/pill-ready-${theme}-${viewport.width}.png`) });
      }
      await page.evaluate((h) => (window.location.hash = h), hashOf("agent-genie"));
      await expect(page.locator(".app")).toHaveAttribute("data-step", "agent-genie");
      await ready(page);
      await expect(page.locator(".agent-table tbody tr")).toHaveCount(10);
      await page.waitForTimeout(1500);
      found.note("agent step, answered", await audit(page, { scope: ".app", allow: ALLOWED }));
      // minimized on the Agent step: the pill with Reset map and Clear
      await page.getByRole("button", { name: "Minimize the Genie Agent" }).click();
      await expect(page.locator(".genie-dock")).toHaveAttribute("data-state", "min");
      await page.waitForTimeout(400);
      found.note("agent step, minimized", await audit(page, { scope: ".app", allow: ALLOWED }));
      expect(found.lines(`pill-${theme}-${viewport.width}`), "layout findings with an answer and the pill states").toEqual([]);
      expect(w.errors).toEqual([]);
    });
  }
}
