// The sheet covers the right of the stage; on an explain step the drawing moves so the component
// the sheet is about stays in view to the left of it, for every component with an entry, and goes back when the sheet closes.
import { expect, test } from "@playwright/test";
import { hashOf, openApp, VIEWPORTS, watch } from "./helpers";
import { parse } from "yaml";
import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));
const acts = (parse(readFileSync(path.resolve(here, "../content/acts.yaml"), "utf8")) as { acts: { steps: { id: string; kind: string; drawer?: { target?: string }[] }[] }[] }).acts;
// Every component of every explain step that has an entry.
const COMPONENTS = acts.flatMap((a) => a.steps).filter((s) => s.kind === "architecture").flatMap((s) => [...new Set((s.drawer ?? []).flatMap((d) => (d.target ? [d.target] : [])))].map((t) => ({ step: s.id, target: t })));

for (const vp of VIEWPORTS) {
  test(`the component the sheet is about stays in view left of it at ${vp.width} wide`, async ({ page }) => {
    test.setTimeout(240_000);
    const w = watch(page);
    expect(COMPONENTS.length).toBeGreaterThanOrEqual(4);
    await page.setViewportSize(vp);
    const moved: string[] = [];
    for (const c of COMPONENTS) {
      await openApp(page, { hash: hashOf(c.step) });
      // The last part of the step, so every node is there.
      for (let i = 0; i < 4 && (await page.locator(".dg-progress").count()) > 0; i++) {
        const text = (await page.locator(".dg-progress").textContent()) ?? "";
        const m = /(\d+) of (\d+)/.exec(text);
        if (!m || m[1] === m[2]) break;
        await page.keyboard.press("ArrowRight");
        await page.waitForTimeout(300);
      }
      await page.waitForTimeout(1900);
      const marker = page.locator(`.hood-layer .hood-mark[data-target-of="${c.target}"]`);
      await marker.click();
      const sheet = page.locator("dialog.hood-sheet");
      await expect(sheet).toBeVisible();
      const where = `${c.step} / ${c.target}`;
      const read = () =>
        page.evaluate((t) => {
          const el = document.querySelector(`.dg-body [data-target="${t}"]`)!.getBoundingClientRect();
          const s = document.querySelector("dialog.hood-sheet")!.getBoundingClientRect();
          return { left: el.left, right: el.right, sheetLeft: s.left, panned: document.querySelector(".dg-body")!.getAttribute("data-panned") };
        }, c.target);
      // (It moves in about 200 ms, once the sheet is in; wait for it on the page, not on the clock.)
      await expect.poll(async () => { const x = await read(); return x.right <= x.sheetLeft - 8 && x.left >= 8; }, { message: `${where}: the component stays in view`, timeout: 8000 }).toBe(true);
      await page.waitForTimeout(300);
      const r = await read();
      expect(r.right, `${where}: the component ends before the sheet (${JSON.stringify(r)})`).toBeLessThanOrEqual(r.sheetLeft - 8);
      expect(r.left, `${where}: the component starts inside the window`).toBeGreaterThanOrEqual(8);
      // Never scaled: the text of the drawing is still at the floor with the sheet open.
      expect(r.panned, `${where}: the drawing moves, it does not shrink`).not.toBe("scaled");
      const smallest = await page.evaluate(() => {
        const svg = document.querySelector<SVGSVGElement>(".dg-body > svg")!;
        const scale = svg.getScreenCTM()!.a;
        return Math.min(...[...svg.querySelectorAll<SVGTextElement>("text")].filter((t) => !t.closest(".gone") && getComputedStyle(t).display !== "none" && t.getBoundingClientRect().width > 0).map((t) => parseFloat(getComputedStyle(t).fontSize) * scale));
      });
      expect(smallest, `${where}: the smallest word with the sheet open`).toBeGreaterThanOrEqual((vp.width >= 1800 ? 16 : 13) - 0.06);
      if (r.panned) moved.push(`${where}: ${r.panned}`);
      await page.keyboard.press("Escape");
      await expect(sheet).toBeHidden();
      // Back where it was.
      expect(await page.locator(".dg-body").first().evaluate((e) => (e as HTMLElement).style.transform), `${where}: the drawing goes back`).toBe("");
    }
    test.info().annotations.push({ type: "moved", description: moved.join("; ") });
    expect(w.errors).toEqual([]);
  });
}
